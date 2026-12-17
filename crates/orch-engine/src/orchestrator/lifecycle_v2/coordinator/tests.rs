use super::*;
use crate::container::diagnostic_fixture::Fixture;
use crate::container::finish_spool::port as spool_port;
use crate::container::held_launch::tests::{factory_for, real};
use orch_core::store::{
    CommitEvidence, Lane, ReadSnapshot, StorageExt, WriteWork,
    leases::{ClaimOutcome, NewLease},
};
use orch_core::test_support::{FakeSkillLoader, FixedClock, SeqIdGenerator};
use std::sync::atomic::{AtomicUsize, Ordering};

mod disposal;
mod elapsed_stop;
mod regressions;
mod renewal_overload;

pub(super) use regressions::OriginalProof;
use regressions::{BlobHash, BoundFixture, Proof, SettleStage, finish_file_name};

struct ObservedFinishSpool {
    inner: Arc<dyn FinishSpool>,
    submissions: AtomicUsize,
}

#[async_trait::async_trait]
impl FinishSpool for ObservedFinishSpool {
    async fn persist(&self, finish: FinishRecord) -> spool_port::Result<()> {
        self.submissions.fetch_add(1, Ordering::SeqCst);
        self.inner.persist(finish).await
    }

    async fn select(&self) -> spool_port::Result<spool_port::Selection> {
        self.inner.select().await
    }

    async fn traverse(
        &self,
        cursor: &spool_port::FinishTraversal,
    ) -> spool_port::Result<spool_port::TraversalStep> {
        self.inner.traverse(cursor).await
    }

    async fn select_exact(
        &self,
        finish: FinishRecord,
    ) -> spool_port::Result<Option<Arc<dyn spool_port::SelectedFinish>>> {
        self.inner.select_exact(finish).await
    }
}

#[test]
fn criterion_launch_custody_preserves_failure_type_without_overriding_fatal_primaries() {
    let record = LaunchRecord::new();
    let cleanup = start::unconfirmed_launch_after(
        record.clone(),
        orch_core::Error::Domain(orch_domain::DomainError::Workspace {
            message: "synthetic workspace refusal".into(),
            hint: None,
        }),
    );
    assert_eq!(
        start::retained_launch(&cleanup).unwrap().state(),
        record.state()
    );
    assert!(matches!(
        start::retained_launch_cause(&cleanup),
        Some(orch_core::Error::Domain(orch_domain::DomainError::Workspace { message, hint: None }))
            if message == "synthetic workspace refusal"
    ));
    let unresolved = Error::Reap {
        primary: Some("criterion hold: synthetic workspace refusal".into()),
        cleanup,
    };
    assert!(matches!(
        classify_worker_failure(&unresolved, false),
        WorkerFailure::CustodyOnly
    ));
    let failure = Error::Completion {
        primary: Box::new(Error::Store(StoreError::StaleEpoch)),
        finish: Disposition::Committed,
        cleanup: Some(Box::new(unresolved)),
    };
    assert!(matches!(
        classify_worker_failure(&failure, false),
        WorkerFailure::Fatal
    ));
}

#[test]
fn live_collector_tail_preserves_sequences_and_bounds_event_count() {
    let mut live = LiveEvents::default();
    for seq in 1..=300 {
        live.push(
            seq,
            &orch_domain::RunEvent {
                timestamp: "2026-12-09T00:00:00Z".into(),
                event_type: orch_domain::RunEventType::AgentOutput,
                data: serde_json::json!({"text": format!("line {seq}")}),
            },
        );
    }
    let rows = live.snapshot();
    assert_eq!(rows.len(), 256);
    assert_eq!(
        rows.iter().map(|row| row.seq).collect::<Vec<_>>(),
        (45..=300).collect::<Vec<_>>()
    );
    assert_eq!(rows[0].event.data, serde_json::json!({"text": "line 45"}));
    assert!(live.bytes <= 1024 * 1024);
}

#[test]
fn live_collector_tail_bounds_bytes_and_marks_an_oversized_event_at_its_sequence() {
    let mut live = LiveEvents::default();
    let mut event = orch_domain::RunEvent {
        timestamp: "2026-12-09T00:00:00Z".into(),
        event_type: orch_domain::RunEventType::Done,
        data: serde_json::json!({"result": "x".repeat(400_000)}),
    };
    for seq in 1..=3 {
        live.push(seq, &event);
    }
    assert_eq!(
        live.snapshot()
            .iter()
            .map(|row| row.seq)
            .collect::<Vec<_>>(),
        vec![2, 3]
    );
    assert!(live.bytes <= 1024 * 1024);
    event.data = serde_json::json!({"result": "x".repeat(3 * 1024 * 1024)});
    live.push(4, &event);
    let rows = live.snapshot();
    let marker = rows.last().unwrap();
    assert_eq!(marker.seq, 4);
    assert_eq!(marker.event.event_type, orch_domain::RunEventType::Done);
    assert_eq!(marker.event.data["truncated"], true);
    assert!(serde_json::to_vec(&marker.event).unwrap().len() <= 256);
    assert!(live.bytes <= 1024 * 1024);
}

#[test]
fn reap_diagnostics_without_same_child_proof_are_fatal() {
    let error = Error::Reap {
        primary: None,
        cleanup: orch_core::Error::other("reap unavailable"),
    };
    assert!(matches!(
        classify_worker_failure(&error, false),
        WorkerFailure::Fatal
    ));
}

/// Feed the supervision mapper each independent cause alongside the real
/// Pending or Lost capability returned by the regular-agent fixture.
fn assert_supervision_reap_precedence(unresolved: &ReapUnresolved) {
    for (origin, stopped_now) in [
        (Some(RenewError::Store(StoreError::StaleEpoch)), true),
        (Some(RenewError::Stopped), false),
        (None, true),
    ] {
        let result = after_reap(Err(unresolved.clone().into()), origin, &None, stopped_now)
            .expect("supervision must retain the failed reap");
        assert!(matches!(
            classify_worker_failure(&result, false),
            WorkerFailure::Fatal
        ));
        let secondary = match &result {
            Error::RenewalReap {
                primary, cleanup, ..
            } => {
                assert!(matches!(primary.as_ref(), StoreError::StaleEpoch));
                cleanup
            }
            Error::ElapsedStopped(stop) => stop.cleanup.as_ref().unwrap(),
            _ => panic!("supervision lost the independent cause: {result:?}"),
        };
        assert_eq!(ReapUnresolved::of(secondary), Some(unresolved));
    }
}

fn assert_start_reap_precedence(observed: &start::ClaimFailure, unresolved: &ReapUnresolved) {
    let failure = |cause| {
        Box::new(start::ClaimFailure {
            claim: observed.claim.clone(),
            phase: observed.phase,
            cause: Box::new(cause),
            cleanup: observed
                .cleanup
                .as_ref()
                .and_then(start::retained_launch)
                .cloned()
                .map(start::unconfirmed_launch),
            delivery_cleanup: Some(unresolved.clone().into()),
        })
    };
    let stopped = Error::elapsed_stopped_start(failure(StartError::Cancelled));
    let independently_failed = Error::Start(Box::new(StartError::AfterClaim(failure(
        StartError::Store(StoreError::StaleEpoch),
    ))));
    for result in [stopped, independently_failed] {
        assert!(matches!(
            classify_worker_failure(&result, false),
            WorkerFailure::Fatal
        ));
        let start = match &result {
            Error::ElapsedStopped(stop) => stop.start.as_deref().unwrap(),
            Error::Start(start) => start.as_ref(),
            _ => unreachable!(),
        };
        let StartError::AfterClaim(after_claim) = start else {
            panic!("{start:?}")
        };
        assert_eq!(
            after_claim
                .delivery_cleanup
                .as_ref()
                .and_then(ReapUnresolved::of),
            Some(unresolved)
        );
    }
}

struct MetadataFault {
    at: usize,
    cancel: Option<Arc<Control>>,
}
struct PausedReceipt {
    inner: Arc<dyn Storage>,
    writes: AtomicUsize,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    revoke_at_finish: bool,
    unknown_prepare: bool,
    entities: AtomicUsize,
    before_claim: std::sync::Mutex<Option<&'static str>>,
    metadata_fault: std::sync::Mutex<Option<MetadataFault>>,
    cancel_on_read: std::sync::Mutex<Option<Arc<Control>>>,
}
#[async_trait::async_trait]
impl Storage for PausedReceipt {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        let control = self.cancel_on_read.lock().unwrap().take();
        if let Some(control) = control {
            assert!(control.cancel());
        }
        self.inner.read(caller).await
    }
    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        if lane != Lane::Claims {
            return self.inner.write(caller, lane, work).await;
        }
        let mutate = self.before_claim.lock().unwrap().take();
        if let Some(kind) = mutate {
            self.inner
                .transaction(caller.clone(), Lane::Entities, move |u| {
                    let id = if kind == "goal" {
                        "goal_policy"
                    } else {
                        "tsk_policy_other"
                    };
                    let row = u
                        .get(
                            if kind == "goal" {
                                EntityKind::Goal
                            } else {
                                EntityKind::Task
                            },
                            id,
                        )?
                        .unwrap();
                    let mut entity = row.entity;
                    match &mut entity {
                        Entity::Goal(g) => g.status = orch_domain::GoalStatus::Paused,
                        Entity::Task(t) => {
                            t.status = if kind == "dependency" {
                                TaskStatus::Todo
                            } else {
                                TaskStatus::InProgress
                            }
                        }
                        _ => unreachable!(),
                    }
                    u.update(entity, row.revision)?;
                    Ok(())
                })
                .await?;
        }
        let n = self.writes.fetch_add(1, Ordering::SeqCst);
        self.inner.write(caller, lane, work).await?;
        if n == 0 && self.unknown_prepare {
            return Err(StoreError::Backend(orch_core::Error::other(
                "lost preparing receipt",
            )));
        }
        if n == 1 {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(())
    }
    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        let n = if lane == Lane::Entities {
            self.entities.fetch_add(1, Ordering::SeqCst)
        } else {
            usize::MAX
        };
        let fault = {
            let mut pending = self.metadata_fault.lock().unwrap();
            if pending.as_ref().is_some_and(|fault| fault.at == n) {
                pending.take()
            } else {
                None
            }
        };
        if let Some(fault) = fault {
            if let Some(control) = fault.cancel {
                assert!(control.cancel());
            } else {
                self.inner
                    .transaction(caller.clone(), Lane::Entities, |u| {
                        let row = u.get(EntityKind::Task, "tsk_review01")?.unwrap();
                        let Entity::Task(mut task) = row.entity else {
                            panic!()
                        };
                        task.review_criteria = Some(vec![
                            orch_domain::ReviewCriterion::Lint,
                            orch_domain::ReviewCriterion::TestPass,
                        ]);
                        u.update(Entity::Task(task), row.revision)?;
                        Ok(())
                    })
                    .await?;
            }
        }
        if lane == Lane::Entities && n == 1 && self.revoke_at_finish {
            self.inner
                .transaction(caller.clone(), Lane::Entities, |u| {
                    let row = u.get(EntityKind::Config, "preapproval")?.unwrap();
                    u.update(
                        Entity::Config(orch_core::store::ConfigEntry {
                            key: "preapproval".into(),
                            value: "false".into(),
                        }),
                        row.revision,
                    )?;
                    Ok(())
                })
                .await?;
        }
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}
fn caller() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "daemon".into(),
        },
    }
}

// Invoked by the existing native lifecycle test, preserving its independently
// registered isolation identity. Each case uses the real native child/adapter.
pub(in crate::orchestrator::lifecycle_v2) async fn native_owned_runtime() {
    for kind in ["memory", "file", "sqlite"] {
        for (worktree, approve, revoke, criteria, unknown_prepare) in [
            (false, false, 0, 0, false),
            (true, false, 0, 0, false),
            (true, true, 0, 0, false),
            (true, true, 1, 0, false),
            (true, true, 2, 0, false),
            (true, true, 0, 1, false),
            (true, true, 0, 2, false),
            (false, false, 0, 0, true),
        ] {
            for cancel in [false, true] {
                let f = Fixture::new(kind).await;
                let root = tempfile::tempdir().unwrap();
                std::fs::create_dir(root.path().join(".orchestry")).unwrap();
                if worktree {
                    std::fs::write(root.path().join("base"), b"synthetic base").unwrap();
                    for args in [
                        vec!["init", "-b", "main"],
                        // The checked merge-back runs with no global, system or
                        // environment identity, so it needs one in the repository.
                        vec!["config", "user.name", "Synthetic"],
                        vec!["config", "user.email", "synthetic@example.invalid"],
                        vec!["add", "base"],
                        vec![
                            "-c",
                            "user.name=Synthetic",
                            "-c",
                            "user.email=synthetic@example.invalid",
                            "commit",
                            "-m",
                            "base",
                        ],
                    ] {
                        let output = std::process::Command::new("/usr/bin/git")
                            .args(args)
                            .current_dir(root.path())
                            .env_clear()
                            .env("PATH", "/usr/bin:/bin")
                            .env("HOME", root.path())
                            .env("GIT_CONFIG_GLOBAL", "/dev/null")
                            .env("GIT_CONFIG_NOSYSTEM", "1")
                            .output()
                            .unwrap();
                        assert!(
                            output.status.success(),
                            "{}",
                            String::from_utf8_lossy(&output.stderr)
                        );
                    }
                }
                use std::os::unix::fs::PermissionsExt;
                let npm = root.path().join("npm");
                std::fs::write(&npm,b"#!/bin/sh\nprintf c > criteria-marker\n/usr/bin/git add criteria-marker\n/usr/bin/git -c user.name=Synthetic -c user.email=synthetic@example.invalid commit -m criteria >/dev/null\nprintf criterion-in-task\n").unwrap();
                std::fs::set_permissions(npm, std::fs::Permissions::from_mode(0o700)).unwrap();
                std::fs::create_dir(root.path().join("outside")).unwrap();
                std::fs::write(root.path().join("outside/canary"), b"outside unchanged").unwrap();
                let working = if worktree {
                    root.path().join(".orchestry/workspaces/tsk_rt00001")
                } else {
                    root.path().to_path_buf()
                };
                let lineage = f
                .storage
                .transaction(caller(), Lane::Entities, move |u| {
                    if approve {u.create(Entity::Config(orch_core::store::ConfigEntry{key:"preapproval".into(),value:"true".into()}))?;}
                    let mut task = orch_core::test_support::make_task();
                    task.id = "tsk_rt00001".into();
                    task.status = TaskStatus::Todo;
                    task.assignee = None;
                    task.attempts = 0;
                    if criteria>0 {task.review_criteria=Some(vec![orch_domain::ReviewCriterion::Lint]);}
                    task.workspace_mode = Some(if worktree {orch_domain::WorkspaceMode::Worktree}else{orch_domain::WorkspaceMode::Shared});
                    u.create(Entity::Task(Box::new(task)))?;
                    let mut agent = orch_core::test_support::make_agent();
                    agent.id = "agent".into();
                    agent.adapter = "shell".into();
                    agent.status = orch_domain::AgentStatus::Idle;
                    agent.current_task = None;
                    agent.config.command = Some(if worktree {"printf x >> marker; /usr/bin/git add marker; /usr/bin/git -c user.name=Synthetic -c user.email=synthetic@example.invalid commit -m produced >/dev/null; printf actual-output"}else{"printf x >> marker; printf actual-output"}.into());
                    u.create(Entity::Agent(Box::new(agent)))?;
                    let ClaimOutcome::Granted(lease) = u.claim_lease(
                        &NewLease {
                            task: "probe".into(),
                            agent: "probe".into(),
                            run: "probe".into(),
                        },
                        0,
                    )?
                    else {
                        panic!()
                    };
                    u.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
                    Ok(lease.lineage)
                })
                .await
                .unwrap();
                let storage = Arc::new(PausedReceipt {
                    inner: f.storage.clone(),
                    writes: AtomicUsize::new(0),
                    entered: tokio::sync::Notify::new(),
                    release: tokio::sync::Notify::new(),
                    revoke_at_finish: revoke == 2,
                    entities: AtomicUsize::new(0),
                    unknown_prepare,
                    before_claim: std::sync::Mutex::new(None),
                    metadata_fault: std::sync::Mutex::new(None),
                    cancel_on_read: std::sync::Mutex::new(None),
                });
                let (manager, work, _seal) = real(root.path());
                let ports =
                    crate::container::diagnostic_fixture::native_runtime_ports(root.path()).await;
                let factory = Arc::new(factory_for(ports.process, manager.clone(), 2));
                let workspace = ports.workspace;
                let spool = ports.spool;
                let runtime = Arc::new(
                    Runtime::new(
                        Dependencies {
                            normal: None,
                            inbound: None,
                            storage: storage.clone(),
                            caller: caller(),
                            scratch: f.scratch.clone(),
                            process: manager.clone(),
                            factory,
                            workspace,
                            admission: Arc::new(orch_core::process::NoopSpawnAdmission),
                            config: orch_domain::default_config(),
                            templates: ports.templates,
                            skills: Arc::new(FakeSkillLoader::new()),
                            clock: Arc::new(FixedClock::new()),
                            ids: Arc::new(SeqIdGenerator::new()),
                            events: Arc::new(crate::events::EventBus::new()),
                            drop_completion_workspace: criteria == 2,
                        },
                        spool,
                        lineage,
                    )
                    .unwrap(),
                );
                let mut job = runtime
                    .dispatch(Dispatch {
                        task: "tsk_rt00001".into(),
                        agent: "agent".into(),
                        key: "synthetic-owned-1".into(),
                        explicit: false,
                    })
                    .await
                    .unwrap();
                tokio::select! {
                    result=tokio::time::timeout(std::time::Duration::from_secs(10),storage.entered.notified())=>result.unwrap(),
                    result=&mut job.response=>panic!("job refused before actual native start: {result:?}"),
                }
                // A durable request receipt precedes mutable active-task or
                // worker availability, including while the original waiter is held.
                let replay = runtime
                    .dispatch(Dispatch {
                        task: "tsk_rt00001".into(),
                        agent: "agent".into(),
                        key: "synthetic-owned-1".into(),
                        explicit: false,
                    })
                    .await
                    .expect("committed active request must replay")
                    .wait()
                    .await
                    .unwrap();
                assert!(
                    matches!(replay.as_ref(),Ok(Outcome::Replay(Some(run))) if run=="run_0000001")
                );
                assert!(!working.join("marker").exists());
                if criteria > 0 {
                    let outside = root.path().join("outside").display().to_string();
                    f.storage
                        .transaction(caller(), Lane::Entities, move |u| {
                            let row = u.get(EntityKind::Task, "tsk_rt00001")?.unwrap();
                            let Entity::Task(mut task) = row.entity else {
                                panic!("task")
                            };
                            task.workspace = Some(outside);
                            task.title = "renamed during run".into();
                            u.update(Entity::Task(task), row.revision)?;
                            Ok(())
                        })
                        .await
                        .unwrap();
                }
                if revoke == 1 {
                    f.storage
                        .transaction(caller(), Lane::Entities, |u| {
                            let row = u.get(EntityKind::Config, "preapproval")?.unwrap();
                            u.update(
                                Entity::Config(orch_core::store::ConfigEntry {
                                    key: "preapproval".into(),
                                    value: "false".into(),
                                }),
                                row.revision,
                            )?;
                            Ok(())
                        })
                        .await
                        .unwrap();
                }
                drop(job); // Losing the API waiter does not lose the owned launch.
                let report = if cancel {
                    let owner = runtime.clone();
                    let drainer = tokio::spawn(async move { owner.drain().await });
                    tokio::time::timeout(std::time::Duration::from_secs(5), async {
                        loop {
                            if runtime.workers.try_lock().is_err() {
                                break;
                            }
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .unwrap();
                    // A drain observer must not prevent a concurrent stop request.
                    assert!(
                        tokio::time::timeout(
                            std::time::Duration::from_secs(1),
                            runtime.cancel("tsk_rt00001")
                        )
                        .await
                        .expect("cancel blocked behind drain")
                    );
                    storage.release.notify_one();
                    drainer.await.unwrap()
                } else {
                    storage.release.notify_one();
                    runtime.drain().await
                };
                assert_eq!(report.failed, 0, "{kind} cancel={cancel}: {report:?}");
                assert_eq!(report.completed, 1);
                assert!(work.is_idle());
                let view = f.storage.read(caller()).await.unwrap();
                let run = view
                    .get(EntityKind::Run, "run_0000001")
                    .await
                    .unwrap()
                    .unwrap();
                assert!(
                    matches!(run.entity,Entity::Run(r) if r.status == if cancel {RunStatus::Cancelled} else {RunStatus::Succeeded})
                );
                assert!(view.read_leases().await.unwrap().is_empty());
                if approve && !cancel {
                    let row = view
                        .get(EntityKind::Task, "tsk_rt00001")
                        .await
                        .unwrap()
                        .unwrap();
                    assert!(
                        matches!(row.entity,Entity::Task(t) if t.status==if revoke==0 && criteria!=2 {TaskStatus::Done}else{TaskStatus::Review}),
                        "revoked policy must not grant automatic completion"
                    );
                    assert!(view.read_pending_intents(0,1000).await.unwrap().iter().all(|intent|!matches!(&intent.payload,orch_core::store::intents::IntentPayload::WorkspaceRemove{task} if task=="tsk_rt00001")),"completed cleanup must durably retire its own intent");
                }
                if worktree && !cancel {
                    let record = view
                        .get(EntityKind::Task, "tsk_rt00001")
                        .await
                        .unwrap()
                        .unwrap();
                    let Entity::Task(task) = record.entity else {
                        panic!("task")
                    };
                    let proof = task.proof.unwrap();
                    assert!(
                        proof
                            .branch
                            .as_deref()
                            .unwrap()
                            .starts_with("orchestry/tsk_rt00001/")
                    );
                    if criteria == 2 {
                        assert!(
                            proof
                                .test_results
                                .as_deref()
                                .unwrap()
                                .contains("not executed")
                        );
                        assert!(task.review_results.is_none());
                    } else {
                        let expected = if criteria == 1 {
                            vec!["criteria-marker", "marker"]
                        } else {
                            vec!["marker"]
                        };
                        assert_eq!(
                            proof.files_changed, expected,
                            "actual completion must consume checked diff"
                        );
                        if criteria == 1 {
                            assert!(
                                task.review_results
                                    .as_ref()
                                    .unwrap()
                                    .iter()
                                    .all(|r| r.passed)
                            );
                        }
                    }
                }
                drop(view);
                if cancel {
                    assert!(!working.join("marker").exists());
                } else {
                    assert_eq!(
                        std::fs::read(if approve && revoke != 1 && criteria != 2 {
                            root.path().join("marker")
                        } else {
                            working.join("marker")
                        })
                        .unwrap(),
                        b"x"
                    );
                }
                assert_eq!(
                    storage.writes.load(Ordering::SeqCst),
                    2,
                    "one prepare and one running write"
                );
                f.storage
                    .transaction(caller(), Lane::Entities, |u| {
                        let mut task = orch_core::test_support::make_task();
                        task.id = "tsk_ex00001".into();
                        task.status = TaskStatus::Retrying;
                        task.attempts = 3;
                        task.max_attempts = 3;
                        task.assignee = None;
                        u.create(Entity::Task(Box::new(task)))?;
                        Ok(())
                    })
                    .await
                    .unwrap();
                let job = runtime
                    .dispatch(Dispatch {
                        task: "tsk_ex00001".into(),
                        agent: "agent".into(),
                        key: "synthetic-exhaustion-1".into(),
                        explicit: false,
                    })
                    .await
                    .unwrap();
                let result = job.wait().await.unwrap();
                assert!(
                    matches!(result.as_ref(), Ok(Outcome::Exhausted(1))),
                    "{result:?}"
                );
                assert_eq!(runtime.drain().await.failed, 0);
                assert!(work.is_idle());
                let view = f.storage.read(caller()).await.unwrap();
                assert!(
                    matches!(view.get(EntityKind::Task,"tsk_ex00001").await.unwrap().unwrap().entity,Entity::Task(t) if t.status==TaskStatus::Failed)
                );
                assert!(
                    view.get(EntityKind::Run, "run_0000002")
                        .await
                        .unwrap()
                        .is_none()
                );
                drop(view);
                assert_eq!(
                    std::fs::read(root.path().join("outside/canary")).unwrap(),
                    b"outside unchanged"
                );
                assert!(!root.path().join("outside/criteria-marker").exists());
                if criteria == 1 && !cancel {
                    assert_eq!(
                        std::fs::read(root.path().join("criteria-marker")).unwrap(),
                        b"c"
                    );
                }
                if criteria == 2 {
                    assert!(!working.join("criteria-marker").exists());
                }
                f.storage
                    .transaction(caller(), Lane::Entities, |u| {
                        u.create(Entity::Config(orch_core::store::ConfigEntry {
                            key: "run_cap".into(),
                            value: "0".into(),
                        }))?;
                        let mut task = orch_core::test_support::make_task();
                        task.id = "tsk_cp00001".into();
                        task.status = TaskStatus::Todo;
                        task.assignee = None;
                        task.attempts = 0;
                        u.create(Entity::Task(Box::new(task)))?;
                        Ok(())
                    })
                    .await
                    .unwrap();
                let capped = runtime
                    .dispatch(Dispatch {
                        task: "tsk_cp00001".into(),
                        agent: "agent".into(),
                        key: "synthetic-capped-1".into(),
                        explicit: false,
                    })
                    .await
                    .unwrap()
                    .wait()
                    .await
                    .unwrap();
                assert!(
                    matches!(capped.as_ref(), Ok(Outcome::AtCapacity)),
                    "owner run_cap=0 must refuse before native preparation: {capped:?}"
                );
                assert_eq!(runtime.drain().await.failed, 0);
                if !worktree && !cancel && !unknown_prepare {
                    for kind in ["dependency", "goal", "scope"] {
                        f.storage
                            .transaction(caller(), Lane::Entities, move |u| {
                                let cap = u.get(EntityKind::Config, "run_cap")?.unwrap();
                                u.update(
                                    Entity::Config(orch_core::store::ConfigEntry {
                                        key: "run_cap".into(),
                                        value: "null".into(),
                                    }),
                                    cap.revision,
                                )?;
                                for id in ["tsk_policy", "tsk_policy_other"] {
                                    if let Some(row) = u.get(EntityKind::Task, id)? {
                                        u.delete(EntityKind::Task, id, row.revision)?;
                                    }
                                }
                                if let Some(row) = u.get(EntityKind::Goal, "goal_policy")? {
                                    u.delete(EntityKind::Goal, "goal_policy", row.revision)?;
                                }
                                let mut root = orch_core::test_support::make_task();
                                root.id = "tsk_policy".into();
                                root.status = TaskStatus::Todo;
                                root.assignee = None;
                                root.attempts = 0;
                                root.scope = Some(vec!["policy/**".into()]);
                                let mut other = root.clone();
                                other.id = "tsk_policy_other".into();
                                other.status = if kind == "dependency" {
                                    TaskStatus::Done
                                } else {
                                    TaskStatus::Todo
                                };
                                if kind == "dependency" {
                                    root.depends_on = vec![other.id.clone()];
                                }
                                if kind == "goal" {
                                    root.goal_id = Some("goal_policy".into());
                                    u.create(Entity::Goal(Box::new(orch_domain::Goal {
                                        id: "goal_policy".into(),
                                        title: "synthetic".into(),
                                        description: String::new(),
                                        status: orch_domain::GoalStatus::Active,
                                        assignee: None,
                                        created_at: "synthetic".into(),
                                        updated_at: None,
                                    })))?;
                                }
                                u.create(Entity::Task(Box::new(root)))?;
                                u.create(Entity::Task(Box::new(other)))?;
                                Ok(())
                            })
                            .await
                            .unwrap();
                        *storage.before_claim.lock().unwrap() = Some(kind);
                        let outcome = runtime
                            .dispatch(Dispatch {
                                task: "tsk_policy".into(),
                                agent: "agent".into(),
                                key: format!("synthetic-policy-{kind}"),
                                explicit: false,
                            })
                            .await
                            .unwrap()
                            .wait()
                            .await
                            .unwrap();
                        assert!(
                            matches!(outcome.as_ref(), Ok(Outcome::Blocked(Blocked::Unavailable))),
                            "writer must recheck {kind} changed after selection: {outcome:?}"
                        );
                        assert_eq!(runtime.drain().await.failed, 0);
                    }
                }
                let stop = runtime.shutdown().await;
                assert_eq!(stop.failed, 0);
                assert!(
                    runtime
                        .dispatch(Dispatch {
                            task: "tsk_rt00001".into(),
                            agent: "agent".into(),
                            key: "synthetic-owned-2".into(),
                            explicit: true
                        })
                        .await
                        .is_err()
                );
                if let Some(sql) = &f.sqlite {
                    sql.close().await.unwrap();
                }
                eprintln!(
                    "OWNED_NATIVE kind={kind} worktree={worktree} approve={approve} revoke={revoke} criteria={criteria} unknown_prepare={unknown_prepare} cancel={cancel} dropped_waiter=true settled=true reaped=true"
                );
            }
        }
    }
    regressions::run().await;
}

#[test]
fn supervision_is_published_for_the_released_child_and_withdrawn_by_cancel_or_drop() {
    let lease = Lease {
        task: "tsk_superv01".into(),
        agent: "agt_one".into(),
        run: "run_one".into(),
        lineage: "lineage-one".into(),
        epoch: 7,
        expires_at: 0,
    };
    let supervision = || crate::orchestrator::lifecycle_v2::assembly::Supervision {
        run: "run_one".into(),
        lease: lease.clone(),
        session: Some("worker:nonce".into()),
    };
    let control = Arc::new(Control::new());
    // Before the child is released there is no custody to tell a controller.
    assert!(control.supervision().is_none());
    let guard = control.supervise(supervision());
    let published = control
        .supervision()
        .expect("the child is released and live");
    // It names exactly the task, the run, the authority session and the lease
    // it was launched under. A renewal moves the expiry and is still that
    // lease; another epoch, run, session or task is not.
    assert!(published.covers("tsk_superv01", "run_one", Some("worker:nonce"), &lease));
    assert!(published.covers(
        "tsk_superv01",
        "run_one",
        Some("worker:nonce"),
        &Lease {
            expires_at: 99,
            ..lease.clone()
        }
    ));
    for (task, run, session, held) in [
        (
            "tsk_superv01",
            "run_one",
            Some("other:nonce"),
            lease.clone(),
        ),
        (
            "tsk_superv01",
            "run_two",
            Some("worker:nonce"),
            lease.clone(),
        ),
        (
            "tsk_other001",
            "run_one",
            Some("worker:nonce"),
            lease.clone(),
        ),
        ("tsk_superv01", "run_one", None, lease.clone()),
        (
            "tsk_superv01",
            "run_one",
            Some("worker:nonce"),
            Lease {
                epoch: 8,
                ..lease.clone()
            },
        ),
    ] {
        assert!(
            !published.covers(task, run, session, &held),
            "{task} {run} {session:?} epoch {}",
            held.epoch
        );
    }
    // A cancel asked of the lifecycle ends the custody a controller may be
    // told about, before the reaper has run and while the guard still lives.
    assert!(control.cancel());
    assert!(control.supervision().is_none());
    assert!(
        control
            .supervision
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
    );
    // The reaper's drop clears the record itself.
    drop(guard);
    assert!(
        control
            .supervision
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_none()
    );
    // A dispatch never cancelled publishes until its child is reaped.
    let control = Arc::new(Control::new());
    let guard = control.supervise(supervision());
    assert!(control.supervision().is_some());
    drop(guard);
    assert!(control.supervision().is_none());
}

type BoundInstall =
    Box<dyn FnOnce(&mut Dependencies, Arc<dyn FinishSpool>) -> Arc<dyn FinishSpool> + Send>;
type BoundObserve = Box<dyn FnOnce(&Runtime) + Send>;
type BoundControl = Box<dyn FnOnce(&Arc<Control>) + Send>;
type BoundCommand =
    Box<dyn for<'a> FnOnce(&'a Runtime) -> futures::future::BoxFuture<'a, ()> + Send>;

/// Consumed by one awaited native construction. Subsequent commands and
/// per-task observations belong to that runtime alone.
#[derive(Default)]
pub(super) struct BoundProbe {
    install: std::sync::Mutex<Option<BoundInstall>>,
    observe: std::sync::Mutex<Option<BoundObserve>>,
    controls: std::sync::Mutex<BTreeMap<String, BoundControl>>,
    command: std::sync::Mutex<Option<(Dispatch, BoundCommand)>>,
    claim_wait: std::sync::Mutex<Option<oneshot::Sender<()>>>,
}

impl BoundProbe {
    pub(super) fn install(
        &self,
        deps: &mut Dependencies,
        spool: Arc<dyn FinishSpool>,
    ) -> Arc<dyn FinishSpool> {
        match self.install.lock().unwrap().take() {
            Some(install) => install(deps, spool),
            None => spool,
        }
    }

    pub(super) fn observe(&self, runtime: &Runtime) {
        if let Some(observe) = self.observe.lock().unwrap().take() {
            observe(runtime);
        }
    }

    pub(super) fn prepare_control(&self, request: &Dispatch, control: &Arc<Control>) {
        if let Some(prepare) = self.controls.lock().unwrap().remove(&request.task) {
            prepare(control);
        }
    }

    pub(super) fn observe_claim_wait(&self) {
        if let Some(send) = self.claim_wait.lock().unwrap().take() {
            let _ = send.send(());
        }
    }

    pub(super) fn take_command(&self, request: &Dispatch) -> Option<BoundCommand> {
        let mut command = self.command.lock().unwrap();
        if command.as_ref().is_some_and(|(carrier, _)| {
            (
                &carrier.key,
                &carrier.task,
                &carrier.agent,
                carrier.explicit,
            ) == (
                &request.key,
                &request.task,
                &request.agent,
                request.explicit,
            )
        }) {
            return command.take().map(|(_, command)| command);
        }
        None
    }
}

/// Carry a command past Lifecycle's private Runtime without creating a second
/// owner or granting a real start. The closure and its output are fixture-local.
async fn at_bound_runtime<T: Send + 'static>(
    lifecycle: &super::super::assembly::Lifecycle,
    probe: &BoundProbe,
    command: impl for<'a> FnOnce(&'a Runtime, oneshot::Sender<T>) -> futures::future::BoxFuture<'a, ()>
    + Send
    + 'static,
) -> T {
    let (send, result) = oneshot::channel();
    let request = super::super::assembly::Request {
        task: "tsk_testcarrier".into(),
        agent: "test-carrier".into(),
        key: "test-carrier".into(),
        explicit: false,
    };
    let carrier = Dispatch {
        task: request.task.clone(),
        agent: request.agent.clone(),
        key: request.key.clone(),
        explicit: request.explicit,
    };
    assert!(
        probe
            .command
            .lock()
            .unwrap()
            .replace((carrier, Box::new(move |runtime| command(runtime, send)),))
            .is_none()
    );
    assert!(lifecycle.dispatch(request).await.is_err());
    result.await.expect("typed outcome from the one command")
}

type ConsumedAdvisory = (
    Lease,
    orch_core::process::ProcessIdentity,
    Option<orch_core::process::ExitOutcome>,
);

struct ChildObservation {
    proof: oneshot::Receiver<ProofWitness>,
    control: oneshot::Receiver<Arc<Control>>,
    reap_outcome: oneshot::Receiver<Option<orch_core::process::ProcessIdentity>>,
    advisory: oneshot::Receiver<ConsumedAdvisory>,
    trigger: oneshot::Sender<AdvisoryStop>,
    stopped: oneshot::Receiver<AdvisoryStop>,
}

fn observe_child(probe: &BoundProbe, task: &str) -> ChildObservation {
    let (proof_ready, proof) = oneshot::channel();
    let (control_ready, control) = oneshot::channel();
    let (outcome, reap_outcome) = oneshot::channel();
    let (consumed, advisory) = oneshot::channel();
    let (trigger, after_advisory) = oneshot::channel();
    let (stop, stopped) = oneshot::channel();
    let previous = probe.controls.lock().unwrap().insert(
        task.into(),
        Box::new(move |control| {
            let seams = &control.seams;
            let _ = control_ready.send(control.clone());
            *seams.worker_outcome.lock().unwrap() = Some(Box::new(move |result| {
                let identity = match result {
                    Err(Error::Reap { cleanup, .. }) => ReapUnresolved::of(cleanup)
                        .filter(|reap| reap.completion().identity() == &reap.identity)
                        .map(|reap| reap.identity.clone()),
                    _ => None,
                };
                let _ = outcome.send(identity);
            }));
            *seams.original_proof.lock().unwrap() = Some(proof_ready);
            *seams.after_advisory.lock().unwrap() = Some(after_advisory);
            *seams.advisory_stop.lock().unwrap() = Some(stop);
            *seams.ordinary_unconfirmed_exit.lock().unwrap() =
                Some(Box::new(move |lease, id, outcome| {
                    let _ = consumed.send((lease.clone(), id.clone(), outcome));
                }));
        }),
    );
    assert!(previous.is_none());
    ChildObservation {
        proof,
        control,
        reap_outcome,
        advisory,
        trigger,
        stopped,
    }
}

const ORIGINAL_TASK: &str = "tsk_joinoriginal";
const COMPETING_TASK: &str = "tsk_joincompetitor";

fn child_request(task: &str) -> super::super::assembly::Request {
    super::super::assembly::Request {
        task: task.into(),
        agent: format!("{task}-agent"),
        key: format!("{task}-start"),
        explicit: false,
    }
}

/// Hang guard for every wait in the bound-child tests. It is never a measurement: each wait ends on
/// an observable event (a child-authored marker, a proof, a settlement, a barrier entered) and the
/// assertions check order and custody, never how long a step took. A loaded host may delay any step
/// for many seconds; only a lost wake runs this out.
pub(super) const HANG_GUARD: std::time::Duration = std::time::Duration::from_secs(120);

async fn seed_bound_children(storage: &dyn Storage) {
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            for (task_id, marker) in [(ORIGINAL_TASK, "original"), (COMPETING_TASK, "competitor")] {
                let request = child_request(task_id);
                let mut task = orch_core::test_support::make_task();
                task.id = request.task;
                task.status = TaskStatus::Todo;
                task.assignee = None;
                task.attempts = 0;
                task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
                unit.create(Entity::Task(Box::new(task)))?;
                let mut agent = orch_core::test_support::make_agent();
                agent.id = request.agent;
                agent.adapter = "shell".into();
                agent.status = orch_domain::AgentStatus::Idle;
                agent.current_task = None;
                // Keep lifecycle timers from ending the child before the controller guard.
                let guard_ms = HANG_GUARD.as_millis() as u64;
                agent.config.timeout_ms = Some(guard_ms);
                agent.config.stall_timeout_ms = Some(guard_ms);
                agent.config.command = Some(format!(
                    r#"printf ready > "$HOME/{marker}.ready"
while :; do
    if [ -f "$HOME/{marker}.exit" ]; then
        printf '%s' "$$" > "$HOME/{marker}.exiting"
        printf finished
        exit 0
    fi
    if [ -f "$HOME/{marker}.arm" ]; then printf '%s' "$$" > "$HOME/{marker}.armed-ready"; fi
    if [ -f "$HOME/{marker}.ping" ]; then printf alive > "$HOME/{marker}.alive"; fi
    /bin/sleep 0.04
done"#
                ));
                unit.create(Entity::Agent(Box::new(agent)))?;
            }
            Ok(())
        })
        .await
        .unwrap();
}

async fn marker(root: &std::path::Path, name: &str, contents: &[u8]) {
    tokio::time::timeout(HANG_GUARD, async {
        loop {
            if std::fs::read(root.join(name))
                .as_deref()
                .is_ok_and(|value| value == contents)
            {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("child-authored marker {name} missing"));
}

async fn running_footprint(
    storage: &dyn Storage,
    lease: &Lease,
    proof: &OriginalProof,
) -> (Record, Record) {
    let view = storage.read(caller()).await.unwrap();
    let run = view
        .get(EntityKind::Run, &lease.run)
        .await
        .unwrap()
        .unwrap();
    let task = view
        .get(EntityKind::Task, &lease.task)
        .await
        .unwrap()
        .unwrap();
    let live = view.read_lease(&lease.task).await.unwrap().unwrap();
    assert_eq!(
        (
            &live.task,
            &live.agent,
            &live.run,
            &live.lineage,
            live.epoch
        ),
        (
            &lease.task,
            &lease.agent,
            &lease.run,
            &lease.lineage,
            lease.epoch
        )
    );
    assert!(matches!(&run.entity, Entity::Run(row)
        if row.status == RunStatus::Running && row.pid == Some(proof.identity().pid)
        && row.process_start.as_deref() == Some(proof.identity().start.as_str())));
    (run, task)
}

#[derive(Clone, Copy)]
enum NativeAdvisory {
    Normal,
    EarlyLoss,
    Empty,
    ProofBeforeDrop,
}

#[tokio::test]
async fn bound_original_early_loss_keeps_a_live_same_manager_competitor() {
    bound_child_advisory(NativeAdvisory::EarlyLoss, None, false).await;
}

#[tokio::test]
async fn bound_original_empty_advisory_keeps_a_live_same_manager_competitor() {
    bound_child_advisory(NativeAdvisory::Empty, None, false).await;
}

#[tokio::test]
async fn bound_original_native_drop_follows_proof_with_competitor_live() {
    bound_child_advisory(NativeAdvisory::ProofBeforeDrop, None, false).await;
}

#[tokio::test]
async fn bound_original_early_loss_bounded_cancel_keeps_exact_custody() {
    bound_child_advisory(NativeAdvisory::EarlyLoss, Some(AdvisoryStop::Cancel), false).await;
}

#[tokio::test]
async fn bound_original_empty_bounded_deadline_keeps_exact_custody() {
    bound_child_advisory(NativeAdvisory::Empty, Some(AdvisoryStop::Deadline), false).await;
}

#[tokio::test]
async fn bound_original_empty_bounded_stall_keeps_exact_custody() {
    bound_child_advisory(NativeAdvisory::Empty, Some(AdvisoryStop::Stall), false).await;
}

#[tokio::test]
async fn bound_original_normal_advisory_settles_with_competitor_live() {
    bound_child_advisory(NativeAdvisory::Normal, None, false).await;
}

#[tokio::test]
async fn bound_original_empty_bounded_cancel_keeps_exact_custody() {
    bound_child_advisory(NativeAdvisory::Empty, Some(AdvisoryStop::Cancel), false).await;
}

#[tokio::test]
async fn bound_original_early_loss_bounded_deadline_keeps_exact_custody() {
    bound_child_advisory(
        NativeAdvisory::EarlyLoss,
        Some(AdvisoryStop::Deadline),
        false,
    )
    .await;
}

#[tokio::test]
async fn bound_original_early_loss_bounded_stall_keeps_exact_custody() {
    bound_child_advisory(NativeAdvisory::EarlyLoss, Some(AdvisoryStop::Stall), false).await;
}

#[tokio::test]
async fn bound_early_loss_rejects_selection_of_the_competing_child() {
    bound_child_advisory(NativeAdvisory::EarlyLoss, None, true).await;
}

async fn bound_child_advisory(
    fault: NativeAdvisory,
    bounded: Option<AdvisoryStop>,
    wrong_exit: bool,
) {
    exercise_bound_child_advisory(fault, bounded, wrong_exit, false, None).await;
}

#[tokio::test]
async fn bound_x5_early_loss_same_original_commits_then_retries_ack_and_retires() {
    exercise_bound_child_advisory(NativeAdvisory::EarlyLoss, None, false, true, None).await;
}

#[tokio::test]
async fn bound_x5_empty_same_original_commits_then_retries_ack_and_retires() {
    exercise_bound_child_advisory(NativeAdvisory::Empty, None, false, true, None).await;
}

#[tokio::test]
async fn bound_x5_normal_same_original_commits_then_retries_ack_and_retires() {
    exercise_bound_child_advisory(NativeAdvisory::Normal, None, false, true, None).await;
}

#[tokio::test]
async fn bound_x5_proof_before_drop_same_original_commits_then_retries_ack_and_retires() {
    exercise_bound_child_advisory(NativeAdvisory::ProofBeforeDrop, None, false, true, None).await;
}

#[tokio::test]
async fn bound_x5_empty_waits_for_the_actual_coordinator_return() {
    exercise_bound_child_advisory(
        NativeAdvisory::Empty,
        None,
        false,
        true,
        Some(disposal::BoundReturn::Ordinary),
    )
    .await;
}

#[tokio::test]
async fn bound_x5_early_loss_waits_for_the_actual_coordinator_return() {
    exercise_bound_child_advisory(
        NativeAdvisory::EarlyLoss,
        None,
        false,
        true,
        Some(disposal::BoundReturn::Ordinary),
    )
    .await;
}

#[tokio::test]
async fn bound_x5_empty_waits_for_the_actual_ack_retry_return() {
    exercise_bound_child_advisory(
        NativeAdvisory::Empty,
        None,
        false,
        true,
        Some(disposal::BoundReturn::AckRetry),
    )
    .await;
}

#[tokio::test]
async fn bound_x5_early_loss_waits_for_the_actual_ack_retry_return() {
    exercise_bound_child_advisory(
        NativeAdvisory::EarlyLoss,
        None,
        false,
        true,
        Some(disposal::BoundReturn::AckRetry),
    )
    .await;
}

async fn exercise_bound_child_advisory(
    fault: NativeAdvisory,
    bounded: Option<AdvisoryStop>,
    wrong_exit: bool,
    joined_finish: bool,
    held_return: Option<disposal::BoundReturn>,
) {
    use crate::container::held_launch::HoldGate;
    use futures::FutureExt;
    use std::{panic::AssertUnwindSafe, time::Duration};

    let fixture = BoundFixture::new();
    let root = fixture.root.path();
    let (gate, mut held) = HoldGate::new();
    let joined = joined_finish.then(|| JoinedChildFinish::install(&fixture, held_return));
    let (owner, writer) = fixture.build(Some(gate)).await;
    seed_bound_children(owner.storage.as_ref()).await;
    if joined.is_some() {
        prepare_joined_child_worktree(owner.storage.as_ref()).await;
    }
    let mut original = observe_child(&fixture.probe, ORIGINAL_TASK);
    let mut competitor = observe_child(&fixture.probe, COMPETING_TASK);

    // Always open both child exit gates and resume the manager before joining
    // the runtime, including when an assertion in the selected window fails.
    let mut handle = None;
    let mut proofs = None;
    let mut named_outcome = false;
    let mut competitor_teardown = None;
    let scenario = AssertUnwindSafe(async {
        let original_job = owner.lifecycle.dispatch(child_request(ORIGINAL_TASK)).await.unwrap();
        let original_control = original.control.await.unwrap();
        let first = held.recv().await.expect("held original");
        let original_id = first.identity.clone();
        let faults = first.reap_faults();
        handle = Some(faults.clone());
        assert!(!root.join("original.ready").exists());
        first.proceed();
        let (original_lease, original_proof) = original.proof.await.unwrap();
        let original_proof = original_proof.unwrap();
        assert_eq!(original_proof.identity(), &original_id);
        marker(root, "original.ready", b"ready").await;
        let before_original = running_footprint(owner.storage.as_ref(), &original_lease, &original_proof).await;

        let competitor_job = owner.lifecycle.dispatch(child_request(COMPETING_TASK)).await.unwrap();
        let competitor_control = competitor.control.await.unwrap();
        let second = held.recv().await.expect("held competitor");
        let competitor_id = second.identity.clone();
        assert_ne!(original_id, competitor_id);
        assert!(Arc::ptr_eq(&faults, &second.reap_faults()));
        assert!(!root.join("competitor.ready").exists());
        second.proceed();
        let (competitor_lease, competitor_proof) = competitor.proof.await.unwrap();
        let competitor_proof = competitor_proof.unwrap();
        assert_eq!(competitor_proof.identity(), &competitor_id);
        marker(root, "competitor.ready", b"ready").await;
        let before_competitor = running_footprint(owner.storage.as_ref(), &competitor_lease, &competitor_proof).await;
        proofs = Some((original_proof.clone(), competitor_proof.clone()));
        assert_eq!(faults.release_frames(), [original_id.clone(), competitor_id.clone()]);
        eprintln!(
            "before readiness: original={original_id:?} {:?}, competitor={competitor_id:?} {:?}, manager signals={}, cancelled={:?}, worker outcome witnesses empty={:?}",
            original_proof.state(), competitor_proof.state(), faults.signals_sent(),
            (original_control.token.is_cancelled(), competitor_control.token.is_cancelled()),
            (original.reap_outcome.is_empty(), competitor.reap_outcome.is_empty()),
        );
        // E323: only the X5 fixture may take the one named outcome, and only
        // when every link of the chain is proven. Anything else, including a
        // partial chain, falls through to the unchanged assertion below.
        if joined.is_some() && original_proof.state() != Proof::Pending {
            let readiness = renewal_overload::Readiness {
                original: original_proof.state(),
                competitor: competitor_proof.state(),
                original_child: original_id.clone(),
                original_lease: original_lease.clone(),
                witness: original_control.seams.renewal.snapshot(),
                original_cancelled: original_control.token.is_cancelled(),
                competitor_cancelled: competitor_control.token.is_cancelled(),
                original_exit_marker: root.join("original.exit").exists(),
                competitor_exit_marker: root.join("competitor.exit").exists(),
                original_finish_submissions: original_control.seams.finish_submissions.load(Ordering::SeqCst),
                competitor_finish_submissions: competitor_control.seams.finish_submissions.load(Ordering::SeqCst),
                competitor_worker_returned: !competitor.reap_outcome.is_empty(),
                signals_sent: faults.signals_sent(),
                fault_activity: !faults.advisory_dropped_before_proof().is_empty()
                    || faults.inconclusive_wait_seen()
                    || faults.settle_paused_at().is_some(),
            };
            if readiness.classify().is_ok() {
                // The coordinator failed closed: no finish was committed and
                // both Running rows and exact leases are as they were.
                assert_eq!(running_footprint(owner.storage.as_ref(), &original_lease, &original_proof).await, before_original);
                assert_eq!(running_footprint(owner.storage.as_ref(), &competitor_lease, &competitor_proof).await, before_competitor);
                let result = original_job.wait().await.unwrap();
                assert_eq!(result.typed(), renewal_overload::overloaded_result());
                competitor_teardown = renewal_overload::observe_competitor_teardown(
                    &competitor_control,
                    competitor_proof.clone(),
                );
                renewal_overload::announce(&readiness);
                named_outcome = true;
                return;
            }
        }
        assert_eq!(
            (original_proof.state(), competitor_proof.state()),
            (Proof::Pending, Proof::Pending),
            "both exact children must remain pending before reap fault readiness",
        );
        assert!(!root.join("original.exit").exists());
        assert!(!root.join("competitor.exit").exists());

        if matches!(fault, NativeAdvisory::Normal) {
            assert!(bounded.is_none() && !wrong_exit);
            drop(original.trigger);
            drop(competitor.trigger);
            if let Some(joined) = &joined {
                joined.select(&original_lease, &before_original, &writer);
            }
            std::fs::write(root.join("original.exit"), []).unwrap();
            let result = if let Some(joined) = &joined {
                joined.await_retirement(
                    original_job,
                    joined.complete(
                        &owner, &fixture, &original_lease, &original_proof,
                        &competitor_lease, &competitor_proof, &before_competitor,
                    ),
                    &original_lease.run,
                ).await
            } else {
                original_job.wait().await.unwrap()
            };
            assert!(!result.failed() && !result.blocked(), "{result:?}");
            assert!(matches!(original_proof.state(), Proof::Reaped(_)));
            assert!(faults.advisory_dropped_before_proof().is_empty());
            assert!(!faults.inconclusive_wait_seen());
            assert_eq!(original_control.seams.finish_submissions.load(Ordering::SeqCst), 1);
            assert_eq!(competitor_control.seams.finish_submissions.load(Ordering::SeqCst), 0);
            std::fs::write(root.join("competitor.ping"), []).unwrap();
            marker(root, "competitor.alive", b"alive").await;
            assert_eq!(competitor_proof.state(), Proof::Pending);
            assert_eq!(running_footprint(owner.storage.as_ref(), &competitor_lease, &competitor_proof).await, before_competitor);
            let view = owner.storage.read(caller()).await.unwrap();
            let finished = view.get(EntityKind::Run, &original_lease.run).await.unwrap().unwrap();
            assert!(matches!(finished.entity, Entity::Run(run) if run.status == RunStatus::Succeeded));
            assert!(view.read_lease(ORIGINAL_TASK).await.unwrap().is_none());
            drop(view);
            std::fs::write(root.join("competitor.exit"), []).unwrap();
            let result = competitor_job.wait().await.unwrap();
            assert!(!result.failed() && !result.blocked(), "{result:?}");
            return;
        }

        let (exit, waiting, advisory, selected_lease, selected_id) = if wrong_exit {
            ("competitor.exit", "original", &mut competitor.advisory, &competitor_lease, &competitor_id)
        } else {
            ("original.exit", "competitor", &mut original.advisory, &original_lease, &original_id)
        };
        // Refresh both child-authored identities after competitor admission.
        for (name, id) in [("original", &original_id), ("competitor", &competitor_id)] {
            std::fs::write(root.join(format!("{name}.arm")), []).unwrap();
            marker(root, &format!("{name}.armed-ready"), id.pid.to_string().as_bytes()).await;
        }
        assert_eq!(
            (original_proof.state(), competitor_proof.state()),
            (Proof::Pending, Proof::Pending),
            "both exact children must remain pending at reap fault arm",
        );
        assert_eq!(faults.signals_sent(), 0, "manager signalled before fault arm");
        eprintln!("arming reap fault for {selected_id:?} with both exact children ready");
        match fault {
            NativeAdvisory::Normal => unreachable!("normal advisory settled above"),
            NativeAdvisory::EarlyLoss => {
                faults.drop_advisory_notifier_before_proof();
                faults.pause_settle(SettleStage::BeforeProof);
            }
            NativeAdvisory::Empty => faults.inject_inconclusive_wait(),
            NativeAdvisory::ProofBeforeDrop => faults.drop_advisory_notifier(),
        }
        std::fs::write(root.join(exit), []).unwrap();
        let (lease, consumed_by, value) = advisory.await.expect("selected Control consumed advisory");
        assert_eq!((&lease, &consumed_by), (selected_lease, selected_id));
        let exit_receipt = std::fs::read(root.join(exit.replace(".exit", ".exiting"))).ok();
        eprintln!(
            "consumed reap fault: child={consumed_by:?}, advisory={value:?}, exit receipt={exit_receipt:?}, manager signals={}",
            faults.signals_sent(),
        );
        assert_eq!(
            exit_receipt.as_deref(),
            Some(selected_id.pid.to_string().as_bytes()),
            "fault consumption requires the selected child's requested exit receipt",
        );
        assert_eq!(faults.signals_sent(), 0, "manager signalled before fault consumption");
        match fault {
            NativeAdvisory::Normal => unreachable!("normal advisory settled above"),
            NativeAdvisory::EarlyLoss => {
                assert!(value.is_none());
                assert_eq!(faults.advisory_dropped_before_proof().as_slice(), std::slice::from_ref(&consumed_by));
                assert_eq!(faults.settle_paused_at(), Some(SettleStage::BeforeProof));
            }
            NativeAdvisory::Empty => {
                assert_eq!(value, Some(orch_core::process::ExitOutcome::default()));
                assert!(faults.inconclusive_wait_seen());
            }
            NativeAdvisory::ProofBeforeDrop => {
                assert!(value.is_none());
                assert!(matches!(original_proof.state(), Proof::Reaped(_)));
                assert!(faults.advisory_dropped_before_proof().is_empty());
            }
        }
        if wrong_exit {
            let mut original_advisory = original.advisory;
            assert_ne!(consumed_by, original_id, "the exact identity rejects competitor attribution");
            assert!(matches!(original_advisory.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
        }
        std::fs::write(root.join(format!("{waiting}.ping")), []).unwrap();
        marker(root, &format!("{waiting}.alive"), b"alive").await;
        assert!(!root.join(format!("{waiting}.exit")).exists());
        let independence = if wrong_exit { &original_proof } else { &competitor_proof };
        assert_eq!(independence.state(), Proof::Pending);
        if !matches!(fault, NativeAdvisory::ProofBeforeDrop) {
            assert_eq!(original_proof.state(), Proof::Pending);
        }
        assert_eq!(running_footprint(owner.storage.as_ref(), &original_lease, &original_proof).await, before_original);
        assert_eq!(running_footprint(owner.storage.as_ref(), &competitor_lease, &competitor_proof).await, before_competitor);
        assert_eq!(original_control.seams.finish_submissions.load(Ordering::SeqCst), 0);
        assert_eq!(competitor_control.seams.finish_submissions.load(Ordering::SeqCst), 0);
        eprintln!("advisory consumed by {consumed_by:?}, independent child responded with its proof pending");

        if let Some(stop) = bounded {
            if stop == AdvisoryStop::Cancel {
                assert!(owner.lifecycle.cancel(ORIGINAL_TASK).await);
            }
            original.trigger.send(stop).unwrap();
            assert_eq!(original.stopped.await.unwrap(), stop);
            let bounded_result = original_job.wait().await.unwrap();
            use super::super::assembly::typed::{Failure, Settled};
            assert_eq!(bounded_result.typed(), Settled::Failed(Failure::Reap));
            assert_eq!(original.reap_outcome.await.unwrap(), Some(original_id.clone()));
            assert_eq!(original_control.seams.finish_submissions.load(Ordering::SeqCst), 0);
            assert_eq!(original_proof.state(), Proof::Pending);
            assert_eq!(running_footprint(owner.storage.as_ref(), &original_lease, &original_proof).await, before_original);
            eprintln!(
                "bounded {stop:?}: child={original_id:?}, same reap custody pending, same Running footprint, zero finish submissions",
            );
            faults.resume_reap();
        } else {
            if let Some(joined) = &joined {
                joined.select(&original_lease, &before_original, &writer);
            }
            faults.resume_reap();
            // Dropping the post-advisory trigger lets the ordinary caller continue.
            drop(original.trigger);
            drop(competitor.trigger);
            std::fs::write(root.join("original.exit"), []).unwrap();
            let result = if let Some(joined) = &joined {
                joined.await_retirement(
                    original_job,
                    joined.complete(
                        &owner, &fixture, &original_lease, &original_proof,
                        &competitor_lease, &competitor_proof, &before_competitor,
                    ),
                    &original_lease.run,
                ).await
            } else {
                original_job.wait().await.unwrap()
            };
            assert!(!result.failed() && !result.blocked(), "{result:?}");
        }
        // Even a death after the exit receipt could consume the shared fault.
        // Require definitive proof of the requested exit before teardown.
        let selected_proof = if wrong_exit { &competitor_proof } else { &original_proof };
        // The enclosing scenario guards this wait along with the readiness checks.
        let selected_outcome = loop {
            let outcome = selected_proof.state();
            if outcome != Proof::Pending {
                break outcome;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        assert_eq!(
            selected_outcome,
            Proof::Reaped(orch_core::process::ExitOutcome { code: Some(0), signal: None }),
            "fault consumption requires the selected child's normal exit",
        );
        eprintln!("definitive selected exit: child={selected_id:?}, outcome={selected_outcome:?}");
        std::fs::write(root.join("competitor.exit"), []).unwrap();
        let result = competitor_job.wait().await.unwrap();
        assert!(!result.failed() && !result.blocked(), "{result:?}");
    }).catch_unwind();
    let scenario = tokio::time::timeout(HANG_GUARD, scenario).await;

    if let Some(faults) = &handle {
        faults.resume_reap();
    }
    if let Some(joined) = &joined {
        joined.unblock();
    }
    std::fs::write(root.join("original.exit"), []).unwrap();
    std::fs::write(root.join("competitor.exit"), []).unwrap();
    let report = tokio::time::timeout(HANG_GUARD, owner.lifecycle.shutdown())
        .await
        .expect("joined native lifecycle during teardown");
    if let Some((original, competitor)) = proofs {
        for proof in [original, competitor] {
            let outcome = proof.wait_within(HANG_GUARD).await;
            eprintln!("joined child: {:?} {outcome:?}", proof.identity());
            assert!(matches!(outcome, Proof::Reaped(_)));
        }
    }
    if let Some(faults) = handle {
        assert!(faults.unproved().is_empty());
    }
    if named_outcome {
        // Shutdown has joined the workers, so a missing witness is ambiguous.
        let competitor = competitor_teardown
            .and_then(|mut witness| witness.try_recv().ok())
            .flatten();
        let errors = owner
            .lifecycle
            .take_errors()
            .await
            .iter()
            .map(|error| error.typed())
            .collect::<Vec<_>>();
        assert!(
            renewal_overload::only_the_named_outcome_and_its_teardown(&errors, competitor),
            "retained errors: {errors:?}; competitor teardown: {competitor:?}"
        );
        assert_eq!(report.failed(), errors.len(), "{report:?}");
    }
    if !matches!(&scenario, Ok(Ok(()))) {
        eprintln!(
            "native controller failure after joined teardown: {:?}",
            owner.lifecycle.take_errors().await
        );
    }
    fixture.close(owner).await;
    eprintln!("native teardown joined both exact children and released data-directory custody");
    if let Err(panic) = scenario.expect("bounded native child controller") {
        std::panic::resume_unwind(panic);
    }
    if !named_outcome {
        assert_eq!(
            report.completed(),
            if bounded.is_some() { 1 } else { 2 },
            "{report:?}"
        );
    }
}

struct E7Finish {
    record: FinishRecord,
    lease: Lease,
    run: Record,
    task: Record,
    authority: Option<crate::container::assembly::CommitControl>,
}

struct E7Completion {
    before: orch_core::store::intents::Intent,
    after: orch_core::store::intents::Intent,
    done_task: Record,
}

struct E7Gate {
    selection: std::sync::OnceLock<E7Finish>,
    executes: AtomicUsize,
    retried_finish: tokio::sync::Notify,
    completions: AtomicUsize,
    terminal_reentries: AtomicUsize,
    completion: std::sync::OnceLock<E7Completion>,
    evidence: AtomicUsize,
    evidence_entered: tokio::sync::Notify,
    evidence_release: tokio::sync::Semaphore,
    cleanup_entered: tokio::sync::Notify,
    cleanup_release: tokio::sync::Semaphore,
    cleanup_calls: AtomicUsize,
    cleanup_refusals: usize,
    delivered_cleanup_refusals: AtomicUsize,
    cleanup_before_refusal: bool,
    completion_refusals: usize,
    refused_completions: AtomicUsize,
    evidence_refusals: usize,
    refused_evidence: AtomicUsize,
    fault: Option<crate::container::assembly::CommitFault>,
    fault_completion: bool,
    fault_finish_and_completion: bool,
    native_child_finish: bool,
}

impl E7Gate {
    fn new() -> Self {
        Self {
            selection: Default::default(),
            executes: Default::default(),
            retried_finish: Default::default(),
            completions: Default::default(),
            terminal_reentries: Default::default(),
            completion: Default::default(),
            evidence: Default::default(),
            evidence_entered: Default::default(),
            evidence_release: tokio::sync::Semaphore::new(0),
            cleanup_entered: Default::default(),
            cleanup_release: tokio::sync::Semaphore::new(0),
            cleanup_calls: Default::default(),
            cleanup_refusals: 0,
            delivered_cleanup_refusals: Default::default(),
            cleanup_before_refusal: false,
            completion_refusals: 0,
            refused_completions: Default::default(),
            evidence_refusals: 1,
            refused_evidence: Default::default(),
            fault: Some(crate::container::assembly::CommitFault::CommittedUnknown),
            fault_completion: false,
            fault_finish_and_completion: false,
            native_child_finish: false,
        }
    }
}

struct E7Storage {
    inner: Arc<dyn Storage>,
    gate: Arc<E7Gate>,
}

struct E7Evidence {
    inner: Arc<dyn CommitEvidence>,
    selected: Arc<AtomicBool>,
    gate: Arc<E7Gate>,
}

#[async_trait::async_trait]
impl CommitEvidence for E7Evidence {
    async fn committed(&self, view: &dyn ReadSnapshot) -> orch_core::store::Result<bool> {
        if self.selected.load(Ordering::Acquire) {
            assert_eq!(view.caller(), &caller());
            let readback = self.gate.evidence.fetch_add(1, Ordering::SeqCst);
            self.gate.evidence_entered.notify_one();
            self.gate.evidence_release.acquire().await.unwrap().forget();
            if readback < self.gate.evidence_refusals {
                self.gate.refused_evidence.fetch_add(1, Ordering::SeqCst);
                return Err(StoreError::Backend(orch_core::Error::other(
                    "synthetic finish evidence refusal",
                )));
            }
            let prior_finish_readback = usize::from(
                self.gate.fault_finish_and_completion
                    && self.gate.completions.load(Ordering::SeqCst) != 0,
            );
            assert_eq!(
                readback,
                self.gate.evidence_refusals + prior_finish_readback
            );
        }
        let answer = self.inner.committed(view).await;
        if self.selected.load(Ordering::Acquire) {
            let target = self.gate.selection.get().unwrap();
            eprintln!("{}: delegated evidence {answer:?}", target.record.run);
        }
        answer
    }
}

#[async_trait::async_trait]
impl Storage for E7Storage {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }

    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        self.inner.write(caller, lane, work).await
    }

    async fn write_daemon_owned(
        &self,
        who: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        let gate = self.gate.clone();
        let selected = Arc::new(AtomicBool::new(false));
        let selection = selected.clone();
        let evidence = Arc::new(E7Evidence {
            inner: evidence,
            selected: selected.clone(),
            gate: gate.clone(),
        });
        let exact_caller = who == caller();
        let result = self.inner.write_daemon_owned(who.clone(), lane, Box::new(move |unit| {
            let Some(target) = gate.selection.get().filter(|_| exact_caller) else {
                return work(unit);
            };
            let record = &target.record;
            let exact_lease = unit.get_lease(&record.task)?.is_some_and(|lease| {
                if gate.native_child_finish {
                    start::same_lease(&lease, &target.lease)
                } else {
                    lease == target.lease
                }
            });
            let before = exact_lease
                && unit.get(EntityKind::Run, &record.run)?.as_ref() == Some(&target.run)
                && unit.get(EntityKind::Task, &record.task)?.as_ref() == Some(&target.task);
            if !before {
                let matching = if let Some(completion) = gate.completion.get() {
                    unit.get_intent(completion.before.id)?.as_ref() == Some(&completion.before)
                        && unit.get(EntityKind::Task, &record.task)?.as_ref() == Some(&completion.done_task)
                        && unit.get_lease(&record.task)?.is_none()
                } else {
                    false
                };
                if matching && gate.refused_completions.load(Ordering::SeqCst) < gate.completion_refusals {
                    gate.refused_completions.fetch_add(1, Ordering::SeqCst);
                    return Err(StoreError::Backend(orch_core::Error::other(
                        "synthetic exact B9 noncommit before executing work",
                    )));
                }
                let terminal = unit.get_lease(&record.task)?.is_none()
                    && unit.get(EntityKind::Run, &record.run)?.is_some_and(|row| {
                        row.revision == target.run.revision.next().unwrap()
                            && matches!(row.entity, Entity::Run(run) if run.status == record.outcome.status)
                    })
                    && unit.get(EntityKind::Task, &record.task)?.is_some_and(|row| {
                        row.revision == target.task.revision.next().unwrap()
                            && matches!(row.entity, Entity::Task(task) if task.status == TaskStatus::Done)
                    });
                let executed = work(unit);
                let changed_intent = if matching {
                    let completion = gate.completion.get().unwrap();
                    unit.get_intent(completion.after.id)?.as_ref() == Some(&completion.after)
                } else {
                    false
                };
                if terminal && !changed_intent {
                    gate.terminal_reentries.fetch_add(1, Ordering::SeqCst);
                    eprintln!("{}: actual writer callback reentered the terminal attempt: {executed:?}", record.run);
                }
                executed?;
                if changed_intent {
                    let completion = gate.completion.get().unwrap();
                    assert_eq!(unit.get(EntityKind::Task, &record.task)?.as_ref(), Some(&completion.done_task));
                    assert!(unit.get_lease(&record.task)?.is_none());
                    let attempt = gate.completions.fetch_add(1, Ordering::SeqCst);
                    if (gate.fault_completion || gate.fault_finish_and_completion) && attempt == 0 {
                        select_episode_fault(target, gate.fault.expect("completion fault"), &selected)?;
                    }
                }
                return Ok(());
            }

            work(unit)?;
            let run = unit.get(EntityKind::Run, &record.run)?.unwrap();
            let task = unit.get(EntityKind::Task, &record.task)?.unwrap();
            let staged = unit.get_lease(&record.task)?.is_none()
                && run.revision == target.run.revision.next().unwrap()
                && task.revision == target.task.revision.next().unwrap()
                && matches!(run.entity, Entity::Run(ref run)
                    if run.status == record.outcome.status && run.agent_id == record.agent
                    && run.task_id == record.task)
                && matches!(task.entity, Entity::Task(ref task) if task.status == TaskStatus::Done);
            if staged {
                let attempt = gate.executes.fetch_add(1, Ordering::SeqCst);
                if attempt == 1 {
                    gate.retried_finish.notify_one();
                }
                if attempt == 0 && (!gate.fault_completion || gate.fault_finish_and_completion) && let Some(fault) = gate.fault {
                    select_episode_fault(target, fault, &selected)?;
                }
            }
            Ok(())
        }), evidence.clone()).await;
        let simulated = self
            .gate
            .selection
            .get()
            .is_some_and(|target| target.authority.is_none())
            && selection.load(Ordering::Acquire);
        if simulated {
            let committed =
                self.gate.fault == Some(crate::container::assembly::CommitFault::CommittedUnknown);
            assert_eq!(result.is_ok(), committed, "FileStorage publication script");
            // FileStorage answers from its transaction directly. Only this
            // decorator withholds that answer and asks genuine readback.
            for pass in 0..=self.gate.evidence_refusals {
                let view = self.inner.read(who.clone()).await?;
                let answer = evidence.committed(view.as_ref()).await;
                if pass == self.gate.evidence_refusals {
                    assert_eq!(answer?, committed, "FileStorage independent readback");
                } else {
                    assert!(matches!(answer, Err(StoreError::Backend(_))));
                }
            }
        }
        result
    }
}

fn select_episode_fault(
    target: &E7Finish,
    fault: crate::container::assembly::CommitFault,
    selected: &AtomicBool,
) -> orch_core::store::Result<()> {
    selected.store(true, Ordering::Release);
    if let Some(physical) = &target.authority {
        physical.arm(fault).unwrap();
    } else if fault == crate::container::assembly::CommitFault::RolledBackUnknown {
        return Err(StoreError::Backend(orch_core::Error::other(
            "scripted FileStorage callback abort before publication",
        )));
    }
    Ok(())
}

struct E7Workspace {
    inner: Arc<dyn orch_core::workspace::TaskWorkspaceManager>,
    gate: Arc<E7Gate>,
}

#[async_trait::async_trait]
impl orch_core::workspace::TaskWorkspaceManager for E7Workspace {
    async fn prepare_for_task(
        &self,
        task: &Task,
        agent: &Agent,
        config: &OrchestratorConfig,
    ) -> orch_core::Result<orch_core::workspace::LocalWorkspace> {
        self.inner.prepare_for_task(task, agent, config).await
    }

    async fn changed_files_for_task(
        &self,
        task: &str,
        branch: &str,
    ) -> orch_core::Result<Vec<String>> {
        self.inner.changed_files_for_task(task, branch).await
    }

    async fn merge_back_for_task(
        &self,
        task: &str,
        branch: &str,
    ) -> orch_core::Result<orch_core::workspace::MergeResult> {
        self.inner.merge_back_for_task(task, branch).await
    }

    async fn cleanup_for_task(&self, task: &str, branch: Option<&str>) -> orch_core::Result<()> {
        let target = self
            .gate
            .selection
            .get()
            .expect("bound e7 cleanup identity");
        assert_eq!(task, target.record.task);
        let attempt = self.gate.cleanup_calls.fetch_add(1, Ordering::SeqCst);
        self.gate.cleanup_entered.notify_one();
        self.gate.cleanup_release.acquire().await.unwrap().forget();
        if attempt < self.gate.cleanup_refusals {
            if self.gate.cleanup_before_refusal {
                self.inner.cleanup_for_task(task, branch).await?;
            }
            self.gate
                .delivered_cleanup_refusals
                .fetch_add(1, Ordering::SeqCst);
            return Err(orch_core::Error::other("synthetic checked cleanup refusal"));
        }
        self.inner.cleanup_for_task(task, branch).await
    }
}

#[tokio::test]
async fn bound_r2_e7_original_recovery_waits_through_disposal_and_succeeds() {
    use futures::FutureExt;
    use std::panic::AssertUnwindSafe;

    let fixture = BoundFixture::new();
    fixture.init_git();
    let canary = fixture.root.path().join("outside-canary");
    std::fs::write(&canary, b"retained").unwrap();
    let gate = Arc::new(E7Gate::new());
    let resources = Arc::new(std::sync::OnceLock::new());
    *fixture.probe.install.lock().unwrap() = Some(Box::new({
        let gate = gate.clone();
        let resources = resources.clone();
        move |deps, spool| {
            deps.storage = Arc::new(E7Storage {
                inner: deps.storage.clone(),
                gate: gate.clone(),
            });
            deps.workspace = Arc::new(E7Workspace {
                inner: deps.workspace.clone(),
                gate,
            });
            let observed = Arc::new(ObservedFinishSpool {
                inner: spool,
                submissions: AtomicUsize::new(0),
            });
            assert!(resources.set(observed.clone()).is_ok());
            observed
        }
    }));
    let (owner, faults) = fixture.build(None).await;
    let spool = resources.get().unwrap().clone();
    drop(resources);
    let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let spool_dir = fixture.root.path().join("data/spool/finish");
    let scenario = AssertUnwindSafe(at_bound_runtime(&owner.lifecycle, &fixture.probe, {
        let gate = gate.clone();
        let observed = observed.clone();
        move |runtime, send| {
            Box::pin(async move {
                let report = staged_e7(runtime, gate, faults, spool, spool_dir, observed).await;
                let _ = send.send(report);
            })
        }
    }))
    .catch_unwind();
    let scenario = tokio::time::timeout(HANG_GUARD, scenario).await;
    gate.evidence_release.add_permits(2);
    gate.cleanup_release.add_permits(1);
    let _report = owner.lifecycle.shutdown().await;
    assert_eq!(std::fs::read(&canary).unwrap(), b"retained");
    fixture.close(owner).await;
    let recovery = scenario
        .expect("e7 controller deadline")
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
    assert_eq!(recovery.restart_remaining, 0);
    assert!(recovery.finish.claims_allowed());
}

struct StagedWorkspaceFinish {
    record: FinishRecord,
    lease: Lease,
    run: Record,
    task: Record,
    path: std::path::PathBuf,
    branch: Option<String>,
}

async fn stage_workspace_finish(
    deps: &Dependencies,
    run_id: &str,
    task_id: &str,
    agent_id: &str,
) -> StagedWorkspaceFinish {
    use super::super::finish::disposal_record_for;
    use crate::container::finish_spool::port::DecisionContext;
    use orch_core::workspace::LocalWorkspace;

    let storage = deps.storage.as_ref();
    let mut record = disposal_record_for(storage, "p", run_id, task_id, agent_id).await;
    record.outcome.status = RunStatus::Succeeded;
    record.outcome.error = None;
    record.outcome.error_kind = None;
    record.policy.retry = None;
    record.policy.completion_override = Some(TaskStatus::Done);
    record.policy.remove_workspace = true;
    record.policy.decision = Some(DecisionContext::ExplicitOverride);

    storage
        .transaction(caller(), Lane::Entities, {
            let task = record.task.clone();
            move |unit| {
                let Record {
                    entity: Entity::Task(mut task),
                    revision,
                    ..
                } = unit.get(EntityKind::Task, &task)?.unwrap()
                else {
                    unreachable!()
                };
                task.workspace_mode = Some(orch_domain::WorkspaceMode::Worktree);
                unit.update(Entity::Task(task), revision)?;
                Ok(())
            }
        })
        .await
        .unwrap();
    let view = storage.read(caller()).await.unwrap();
    let lease = view.read_lease(&record.task).await.unwrap().unwrap();
    let run = view
        .get(EntityKind::Run, &record.run)
        .await
        .unwrap()
        .unwrap();
    let task = view
        .get(EntityKind::Task, &record.task)
        .await
        .unwrap()
        .unwrap();
    let agent = view
        .get(EntityKind::Agent, &record.agent)
        .await
        .unwrap()
        .unwrap();
    drop(view);
    let (Entity::Task(row), Entity::Agent(agent)) = (&task.entity, &agent.entity) else {
        unreachable!()
    };
    let LocalWorkspace::TaskDirectory {
        display_path,
        branch,
        ..
    } = deps
        .workspace
        .prepare_for_task(row, agent, &deps.config)
        .await
        .unwrap()
    else {
        panic!("e7 requires a checked worktree")
    };
    let path = std::path::PathBuf::from(display_path);
    assert!(path.is_dir());
    let task = storage
        .transaction(caller(), Lane::Entities, {
            let branch = branch.clone();
            move |unit| {
                let Record {
                    entity: Entity::Task(mut task),
                    revision,
                    ..
                } = task
                else {
                    unreachable!()
                };
                task.proof.get_or_insert_with(Default::default).branch = branch;
                unit.update(Entity::Task(task), revision)
            }
        })
        .await
        .unwrap();

    StagedWorkspaceFinish {
        record,
        lease,
        run,
        task,
        path,
        branch,
    }
}

async fn staged_e7(
    runtime: &Runtime,
    gate: Arc<E7Gate>,
    faults: crate::container::assembly::CommitControl,
    spool: Arc<ObservedFinishSpool>,
    spool_dir: std::path::PathBuf,
    observed: Arc<std::sync::Mutex<Vec<super::super::finish::owner::FinishEvent>>>,
) -> Report {
    let (fresh, fresh_intent, retained) = staged_e2(runtime, &spool).await;
    finish_staged_e7(
        runtime,
        gate,
        Some(faults),
        spool,
        spool_dir,
        observed,
        (fresh, fresh_intent, retained),
    )
    .await
}

async fn staged_e2(
    runtime: &Runtime,
    spool: &ObservedFinishSpool,
) -> (
    FinishRecord,
    orch_core::store::intents::Intent,
    std::path::PathBuf,
) {
    let stage =
        stage_workspace_finish(&runtime.deps, "run_join_e2", "tsk_join_e2", "agt_join_e2").await;
    let intent = replay_staged_e2(runtime, spool, &stage).await;
    (stage.record, intent, stage.path)
}

async fn replay_staged_e2(
    runtime: &Runtime,
    spool: &ObservedFinishSpool,
    stage: &StagedWorkspaceFinish,
) -> orch_core::store::intents::Intent {
    let fresh = &stage.record;
    spool.persist(fresh.clone()).await.unwrap();
    drop(
        runtime
            .admit_claim()
            .await
            .unwrap()
            .expect("e2 actual replay admission"),
    );
    let intent = runtime.finish.workspace_intent(&fresh.run).await.unwrap();
    assert!(
        !runtime.continuations.disposals.holds(&stage.lease, &intent),
        "e2 ticket must not imply a registered disposal"
    );
    assert!(matches!(
        runtime.resolve_disposal(&fresh.run, intent.id).await,
        Err(Error::Store(StoreError::StaleEpoch))
    ));
    assert!(stage.path.is_dir());
    assert!(spool.select_exact(fresh.clone()).await.unwrap().is_none());
    intent
}

async fn finish_staged_e7(
    runtime: &Runtime,
    gate: Arc<E7Gate>,
    faults: Option<crate::container::assembly::CommitControl>,
    spool: Arc<ObservedFinishSpool>,
    spool_dir: std::path::PathBuf,
    observed: Arc<std::sync::Mutex<Vec<super::super::finish::owner::FinishEvent>>>,
    (fresh, fresh_intent, retained): (
        FinishRecord,
        orch_core::store::intents::Intent,
        std::path::PathBuf,
    ),
) -> Report {
    use super::super::finish::owner::FinishEvent;
    use crate::container::finish_spool::port::StoredFinish;
    use orch_core::store::intents::IntentPayload;

    let storage = runtime.deps.storage.as_ref();
    assert_eq!(runtime.authority.is_some(), faults.is_some());
    let publications_before = spool.submissions.load(Ordering::SeqCst);
    let StagedWorkspaceFinish {
        record,
        lease,
        run,
        task,
        path,
        branch,
    } = stage_workspace_finish(&runtime.deps, "run_join_e7", "tsk_join_e7", "agt_join_e7").await;
    if let Some(authority) = &runtime.authority {
        assert_eq!(record.lineage, authority.session.lineage);
    }
    let envelope = spool_dir.join(finish_file_name(&record.project, &record.run));
    assert!(
        gate.selection
            .set(E7Finish {
                record: record.clone(),
                lease: lease.clone(),
                run,
                task,
                authority: faults,
            })
            .is_ok()
    );
    *runtime.finish.finish_observer.lock().unwrap() = Some(Box::new({
        let observed = observed.clone();
        move |event| observed.lock().unwrap().push(event)
    }));
    let guard = runtime.serial.lock().await;
    assert!(runtime.cancels.lock().unwrap().is_empty());
    assert!(!runtime.continuations.disposals.pending());

    let (returned, mut early_return) = oneshot::channel();
    let settlement = async {
        let result = settle_completed(
            &runtime.deps,
            &runtime.finish,
            &runtime.continuations.disposals,
            lease.clone(),
            Ok(super::super::completion::Effects {
                branch,
                approved: true,
                remove: true,
            }),
            record.clone(),
            Collector::default(),
        )
        .await;
        let _ = returned.send(());
        result
    };
    let recovery = runtime.recover_startup();
    tokio::pin!(recovery);
    let controller = async {
        let mut held_envelope = None;
        gate.evidence_entered.notified().await;
        eprintln!("e7: first selected evidence reached");
        for readback in 1..=2 {
            if readback == 2 {
                gate.evidence_entered.notified().await;
            }
            assert!(futures::poll!(&mut recovery).is_pending());
            assert_eq!(gate.evidence.load(Ordering::SeqCst), readback);
            assert_eq!(gate.executes.load(Ordering::SeqCst), 1);
            assert_eq!(gate.completions.load(Ordering::SeqCst), 0);
            assert!(runtime.cancels.lock().unwrap().is_empty());
            assert!(runtime.finish.holds_unconfirmed_finish(&record).await);
            assert!(!runtime.continuations.disposals.pending());
            assert!(path.is_dir());
            let selected = spool.select_exact(record.clone()).await.unwrap().unwrap();
            assert_eq!(
                selected.record(),
                &StoredFinish::V2(Box::new(record.clone()))
            );

            let bytes = std::fs::read(&envelope).unwrap();
            let fingerprint = (bytes.len(), BlobHash::of(&bytes));
            if let Some(first) = &held_envelope {
                assert_eq!(&fingerprint, first);
            } else {
                eprintln!(
                    "e7 checked finish record bytes={} sha256={}",
                    fingerprint.0, fingerprint.1
                );
                held_envelope = Some(fingerprint);
            }
            let snapshot = storage.read(caller()).await.unwrap();
            assert!(snapshot.read_lease(&record.task).await.unwrap().is_none());
            assert_eq!(
                snapshot.read_run_usage(&record.run).await.unwrap(),
                Some(record.usage.clone())
            );
            assert_eq!(
                observed.lock().unwrap().len(),
                1,
                "e7 must hold delivery before evidence"
            );
            gate.evidence_release.add_permits(1);
        }
        tokio::select! {
            _ = gate.cleanup_entered.notified() => {}
            _ = &mut early_return => {
                let intent = runtime.finish.workspace_intent(&record.run).await.unwrap();
                let snapshot = storage.read(caller()).await.unwrap();
                assert_eq!(snapshot.read_intent(intent.id).await.unwrap().as_ref(), Some(&intent));
                assert!(path.is_dir());
                panic!("e7 settlement returned while exact open intent and worktree remained");
            }
        }
        eprintln!("e7: checked cleanup reached with original recovery pending");
        // The same recovery waiter remains live while the checked workspace
        // call is held. An accidentally admitted fast recovery can surface
        // its actual result here, before any B9 write is allowed.
        tokio::select! {
            report = &mut recovery => {
                assert!(path.is_dir());
                assert_eq!(gate.completions.load(Ordering::SeqCst), 0);
                panic!("e7 original recovery returned before guarded retirement: {report:?}");
            }
            _ = tokio::time::sleep(std::time::Duration::from_millis(75)) => {}
        }
        assert!(runtime.cancels.lock().unwrap().is_empty());
        let intent = runtime.finish.workspace_intent(&record.run).await.unwrap();
        assert!(runtime.continuations.disposals.holds(&lease, &intent));
        assert_eq!(
            intent.payload,
            IntentPayload::WorkspaceRemove {
                task: record.task.clone()
            }
        );
        assert!(path.is_dir());
        assert!(spool.select_exact(record.clone()).await.unwrap().is_none());
        assert_eq!(gate.completions.load(Ordering::SeqCst), 0);
        let snapshot = storage.read(caller()).await.unwrap();
        assert_eq!(
            snapshot.read_intent(intent.id).await.unwrap().as_ref(),
            Some(&intent)
        );
        let done_task = snapshot
            .get(EntityKind::Task, &record.task)
            .await
            .unwrap()
            .unwrap();
        let mut done = intent.clone();
        done.done_at = Some(runtime.deps.clock.now_ms());
        assert!(
            gate.completion
                .set(E7Completion {
                    before: intent.clone(),
                    after: done,
                    done_task
                })
                .is_ok()
        );
        drop(snapshot);
        gate.cleanup_release.add_permits(1);

        // Retire the exact disposal while recovery is still waiting for the guard.
        while runtime.continuations.disposals.pending() {
            tokio::task::yield_now().await;
        }
        assert!(futures::poll!(&mut recovery).is_pending());
        assert!(runtime.cancels.lock().unwrap().is_empty());
        assert!(runtime.finish.workspace_intent(&record.run).await.is_none());
        assert!(!path.exists());
        let mut done = intent.clone();
        done.done_at = Some(runtime.deps.clock.now_ms());
        let snapshot = storage.read(caller()).await.unwrap();
        assert_eq!(snapshot.read_intent(intent.id).await.unwrap(), Some(done));
        drop(snapshot);
        intent
    };
    let (settled, intent) = tokio::join!(settlement, controller);
    assert!(
        matches!(settled, Ok(Outcome::Finished(Disposition::Committed))),
        "{settled:?}"
    );
    drop(guard);
    let report = recovery
        .await
        .expect("e7 original recovery did not deliver success after guarded retirement");
    let report = require_e7_recovery(true, Some(report));
    eprintln!("e7: original waiter returned after guarded retirement");
    assert_eq!(
        gate.terminal_reentries.load(Ordering::SeqCst),
        0,
        "R3 recovery reentered the writer for the already retired exact attempt"
    );
    assert_eq!(gate.executes.load(Ordering::SeqCst), 1);
    assert_eq!(gate.completions.load(Ordering::SeqCst), 1);
    assert_eq!(
        spool.submissions.load(Ordering::SeqCst),
        publications_before + 1
    );
    assert_eq!(
        runtime.finish.workspace_intent(&fresh.run).await.as_ref(),
        Some(&fresh_intent)
    );
    assert!(retained.is_dir());
    assert!(
        storage
            .read(caller())
            .await
            .unwrap()
            .read_leases()
            .await
            .unwrap()
            .is_empty()
    );
    assert!(matches!(observed.lock().unwrap().as_slice(), [
        FinishEvent::Published(published),
        FinishEvent::SettlementConsumed(delivered),
        FinishEvent::Ack(acknowledged, Ok(())),
        FinishEvent::CoordinatorReturn(returned, Ok(Disposition::Committed)),
        FinishEvent::Forgot(run, id),
    ] if [published, delivered, acknowledged, returned].iter().all(|r| *r == &record)
        && run == &record.run && *id == intent.id));
    let before = storage
        .read(caller())
        .await
        .unwrap()
        .read_totals()
        .await
        .unwrap();
    let repeated = runtime.recover_startup().await.unwrap();
    assert_eq!(repeated.restart_remaining, 0);
    assert!(repeated.finish.claims_allowed());
    let after = storage.read(caller()).await.unwrap();
    assert_eq!(after.read_totals().await.unwrap(), before);
    assert_eq!(gate.terminal_reentries.load(Ordering::SeqCst), 0);
    assert_eq!(gate.cleanup_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        after.read_intent(fresh_intent.id).await.unwrap().as_ref(),
        Some(&fresh_intent)
    );
    assert!(retained.is_dir());
    report
}

fn require_e7_recovery(retired_under_guard: bool, original: Option<Report>) -> Report {
    assert!(
        retired_under_guard,
        "e7 recovery success preceded guarded retirement"
    );
    let report = original.expect("e7 missing success from the original pending recovery future");
    assert_eq!(report.restart_remaining, 0);
    assert!(report.finish.claims_allowed());
    report
}

#[tokio::test]
async fn bound_c0_automatic_admission_retires_the_checked_worktree() {
    bound_c0(false, true, None, false).await;
}

#[tokio::test]
async fn bound_c0_explicit_admission_replays_the_original_start_receipt() {
    bound_c0(true, true, None, false).await;
}

#[tokio::test]
async fn bound_c0_manual_review_keeps_the_checked_worktree() {
    bound_c0(true, false, None, false).await;
}

#[tokio::test]
async fn bound_c0_automatic_without_preapproval_keeps_the_checked_worktree() {
    bound_c0(false, false, None, false).await;
}

#[derive(Clone, Copy)]
enum AckWake {
    Timer,
    Replay,
}

#[tokio::test]
async fn bound_d5a_timer_retries_ack_without_reexecuting_finish() {
    bound_c0(false, true, Some(AckWake::Timer), false).await;
}

#[tokio::test]
async fn bound_d5b_duplicate_start_wakes_ack_only_with_the_timer_frozen() {
    bound_c0(false, true, Some(AckWake::Replay), false).await;
}

async fn bound_c0(explicit: bool, preapproved: bool, wake: Option<AckWake>, x6: bool) {
    bound_c0_case(explicit, preapproved, wake, x6, C0Completion::Success).await;
}

#[derive(Clone, Copy, Debug)]
enum C0Completion {
    Success,
    DeniedCriteria,
    Retry,
    RejectedStart(X6StartChange),
    ReadStartIntent(X6IntentResponse),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum X6IntentResponse {
    Matched,
    Payload,
    Identity,
    CreatedAt,
    DoneAt,
}

impl X6IntentResponse {
    fn offer(
        self,
        original: &orch_core::store::intents::Intent,
    ) -> orch_core::store::intents::Intent {
        use orch_core::store::intents::IntentPayload;

        let mut offered = original.clone();
        match self {
            Self::Matched => {}
            Self::Payload => {
                offered.payload = IntentPayload::ProcessStart {
                    run: "run_other_x6_intent".into(),
                };
            }
            Self::Identity => offered.id = original.id.checked_add(1).unwrap(),
            Self::CreatedAt => {
                // Keep completion consistent with the returned creation time.
                offered.created_at = original.created_at.checked_add(1).unwrap();
                offered.done_at = Some(offered.created_at);
            }
            Self::DoneAt => offered.done_at = Some(original.created_at.checked_add(1).unwrap()),
        }
        offered.payload.validate().unwrap();
        assert_eq!(offered.id != original.id, self == Self::Identity);
        assert_eq!(offered.payload != original.payload, self == Self::Payload);
        assert_eq!(
            offered.created_at != original.created_at,
            self == Self::CreatedAt
        );
        assert_eq!(
            offered.done_at != original.done_at,
            matches!(self, Self::CreatedAt | Self::DoneAt)
        );
        offered
    }
}

#[derive(Clone, Copy, Debug)]
enum X6StartChange {
    RunRevision,
    ProcessStart,
    Lease,
    Intent,
    Task,
    Agent,
}

impl X6StartChange {
    async fn publish(self, storage: &dyn Storage, lease: &Lease, intent: u64) {
        let lease = lease.clone();
        storage
            .transaction(caller(), Lane::Entities, move |unit| {
                match self {
                    Self::RunRevision | Self::ProcessStart => {
                        let row = unit.get(EntityKind::Run, &lease.run)?.unwrap();
                        let Entity::Run(mut run) = row.entity else {
                            unreachable!()
                        };
                        if matches!(self, Self::ProcessStart) {
                            run.process_start = Some("different-synthetic-start".into());
                        }
                        unit.update(Entity::Run(run), row.revision)?;
                    }
                    Self::Lease => {
                        assert_eq!(
                            unit.release_lease(&lease.task, &lease.lineage, lease.epoch)?,
                            lease
                        );
                    }
                    Self::Intent => {
                        let original = unit.get_intent(intent)?.unwrap();
                        assert_eq!(
                            unit.delete_finished_intents(
                                original.done_at.unwrap()
                                    + orch_core::store::intents::DONE_RETENTION_MS,
                                2,
                            )?,
                            1
                        );
                    }
                    Self::Task => {
                        let row = unit.get(EntityKind::Task, &lease.task)?.unwrap();
                        let Entity::Task(mut task) = row.entity else {
                            unreachable!()
                        };
                        task.proof.as_mut().unwrap().branch = Some("orch/crossed-receipt".into());
                        unit.update(Entity::Task(task), row.revision)?;
                    }
                    Self::Agent => {
                        let row = unit.get(EntityKind::Agent, &lease.agent)?.unwrap();
                        let Entity::Agent(mut agent) = row.entity else {
                            unreachable!()
                        };
                        agent.current_task = Some("other-synthetic-task".into());
                        unit.update(Entity::Agent(agent), row.revision)?;
                    }
                }
                Ok(())
            })
            .await
            .unwrap();
    }
}

async fn x6_stored_session(
    storage: &dyn Storage,
) -> orch_core::store::leases::restart::RestartSession {
    storage
        .transaction(caller(), Lane::Entities, |unit| unit.get_restart_session())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn join_e117_unbound_mirror_cannot_enter_local_selection_on_both_ports() {
    for kind in ["sqlite", "file"] {
        let f = Fixture::new(kind).await;
        let workspace = BoundFixture::new();
        let deps = elapsed_stop::dependencies_for(&f, workspace.root.path()).await;
        deps.storage
            .transaction(caller(), Lane::Entities, |unit| {
                let mut agent = orch_core::test_support::make_agent();
                agent.id = "agt_e117".into();
                agent.status = orch_domain::AgentStatus::Idle;
                agent.current_task = None;
                unit.create(Entity::Agent(Box::new(agent)))?;
                let mut task = orch_core::test_support::make_task();
                task.id = "tsk_e117_local".into();
                task.status = TaskStatus::Todo;
                task.assignee = None;
                task.attempts = 0;
                unit.create(Entity::Task(Box::new(task.clone())))?;
                task.id = "tsk_e117_mirror".into();
                task.labels.push("remote-ctl:synthetic-unbound".into());
                unit.create(Entity::Task(Box::new(task)))?;
                Ok(())
            })
            .await
            .unwrap();

        for explicit in [false, true] {
            let mut request = Dispatch {
                task: "tsk_e117_local".into(),
                agent: "agt_e117".into(),
                key: format!("e117-{explicit}"),
                explicit,
            };
            let selected = select(&deps, &request).await.unwrap();
            assert!(matches!(selected, Ok(local) if local.task.entity.id() == request.task));
            request.task = "tsk_e117_mirror".into();
            assert!(
                matches!(select(&deps, &request).await, Ok(Err(Blocked::Remote))),
                "E117 inactive mirror admitted as a local task"
            );
        }
        let view = deps.storage.read(caller()).await.unwrap();
        assert!(view.read_leases().await.unwrap().is_empty());
        assert_eq!(view.read_totals().await.unwrap().runs, 0);
        drop(view);
        drop(deps);
        if let Some(sql) = f.sqlite {
            sql.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn bound_c0_denied_criteria_preserve_review_and_the_worktree() {
    bound_c0_case(true, false, None, false, C0Completion::DeniedCriteria).await;
}

#[tokio::test]
async fn bound_c0_failed_agent_writes_the_exact_retry_and_keeps_the_worktree() {
    bound_c0_case(false, true, None, false, C0Completion::Retry).await;
}

#[tokio::test]
async fn bound_c0_explicit_preapproved_failure_records_one_retry() {
    bound_c0_case(true, true, None, false, C0Completion::Retry).await;
}

#[tokio::test]
async fn bound_c0_automatic_without_preapproval_records_one_retry() {
    bound_c0_case(false, false, None, false, C0Completion::Retry).await;
}

#[tokio::test]
async fn bound_c0_explicit_without_preapproval_records_one_retry() {
    bound_c0_case(true, false, None, false, C0Completion::Retry).await;
}

#[tokio::test]
async fn bound_c0_automatic_denied_criteria_keep_review_and_the_worktree() {
    bound_c0_case(false, false, None, false, C0Completion::DeniedCriteria).await;
}

async fn bound_c0_case(
    explicit: bool,
    preapproved: bool,
    wake: Option<AckWake>,
    x6: bool,
    case: C0Completion,
) {
    use super::super::finish::owner::FinishEvent;
    use crate::container::finish_spool::port::{CriteriaState, DecisionContext};
    use crate::container::held_launch::HoldGate;
    use futures::FutureExt;
    use orch_core::store::request_keys::{KeyCheck, RequestScope};
    use orch_domain::ReviewCriterion;
    use std::os::unix::fs::MetadataExt;
    use std::{panic::AssertUnwindSafe, time::Duration};

    let fixture = BoundFixture::new();
    fixture.init_git();
    let root = fixture.root.path();
    let denied = matches!(case, C0Completion::DeniedCriteria);
    let retries = matches!(case, C0Completion::Retry);
    let retires = preapproved && !retries;
    let check_retention = retries || denied;
    let retry_delay_ms = 20_000;
    if denied {
        use std::os::unix::fs::PermissionsExt;
        let npm = root.join("npm");
        std::fs::write(
            &npm,
            b"#!/bin/sh\nprintf denied > \"$HOME/criterion.denied\"\nexit 1\n",
        )
        .unwrap();
        std::fs::set_permissions(&npm, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let fixture_prompt = "exact synthetic X6 prompt λ";
    if retries {
        std::fs::write(
            root.join(".orchestry/config.yml"),
            "scheduling:\n  max_concurrent_agents: 2\n  retry_base_delay_ms: 10000\n  retry_max_delay_ms: 300000\n",
        )
        .unwrap();
    }
    if x6 {
        std::fs::write(root.join(".orchestry/config.yml"), format!(
            "scheduling:\n  max_concurrent_agents: 2\nprompt:\n  template: '{fixture_prompt}'\n",
        )).unwrap();
    }
    let mut confirmed_start_intent = None;
    let canary = root.join("outside");
    std::fs::write(&canary, b"unchanged").unwrap();
    let (gate, mut held) = HoldGate::new();
    let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let native_session = Arc::new(std::sync::OnceLock::new());
    let x6_finish = x6.then(|| Arc::new(X6Finish::new()));
    let intent_read = Arc::new(std::sync::Mutex::new(None));
    let mut intent_reap = None;
    let mut matched_intent = None;
    let mut x6_start = None;
    let (spool_send, x6_spool) = oneshot::channel();
    if let Some(cut) = &x6_finish {
        let cut = cut.clone();
        let intent_read = intent_read.clone();
        *fixture.probe.install.lock().unwrap() = Some(Box::new(move |deps, spool| {
            assert!(spool_send.send(spool.clone()).is_ok());
            deps.storage = Arc::new(X6FinishStore {
                inner: deps.storage.clone(),
                cut,
                intent_read,
            });
            spool
        }));
    }
    *fixture.probe.observe.lock().unwrap() = Some(Box::new({
        let observed = observed.clone();
        let x6_finish = x6_finish.clone();
        let native_session = native_session.clone();
        move |runtime| {
            assert_eq!(runtime.deps.caller, caller());
            let authority = runtime.authority.as_ref().unwrap();
            assert!(authority.storage(&caller()).is_ok());
            let mut crossed = caller();
            crossed.principal = orch_core::store::Principal::Owner {
                identity: "other-owner".into(),
            };
            assert!(matches!(
                authority.storage(&crossed),
                Err(StoreError::StaleEpoch)
            ));
            crossed = caller();
            crossed.project = "other-project".into();
            assert!(matches!(
                authority.storage(&crossed),
                Err(StoreError::StaleEpoch)
            ));
            assert!(authority.sample().is_ok());
            assert!(!authority.stopped());
            native_session.set(authority.session.clone()).unwrap();
            *runtime.finish.finish_observer.lock().unwrap() = Some(Box::new(move |event| {
                if let Some(cut) = &x6_finish
                    && let FinishEvent::Published(record) = &event
                    && record.outcome.status == RunStatus::Succeeded
                    && record.policy.remove_workspace
                {
                    assert!(cut.record.set(record.clone()).is_ok());
                }
                observed.lock().unwrap().push(event);
            }));
        }
    }));
    let ack_fault = wake.map(|wake| (disposal::BoundAck::inject(&fixture.probe), wake));
    let (owner, writer) = fixture.build(Some(gate)).await;
    if let Some(cut) = &x6_finish {
        assert!(cut.writer.set(writer.clone()).is_ok());
    }

    owner.storage.transaction(caller(), Lane::Entities, move |unit| {
        let mut task = orch_core::test_support::make_task();
        task.id = ORIGINAL_TASK.into();
        task.status = TaskStatus::Todo;
        task.assignee = None;
        task.attempts = 0;
        if denied {
            task.review_criteria = Some(vec![ReviewCriterion::Lint]);
        }
        if retries {
            task.max_attempts = 3;
        }
        task.workspace_mode = Some(orch_domain::WorkspaceMode::Worktree);
        unit.create(Entity::Task(Box::new(task)))?;
        let mut agent = orch_core::test_support::make_agent();
        agent.id = child_request(ORIGINAL_TASK).agent;
        agent.status = orch_domain::AgentStatus::Idle;
        agent.current_task = None;
        agent.adapter = "shell".into();
        agent.config.approval_policy = Some(ApprovalPolicy::Auto);
        agent.config.command = Some(r#"
printf body > child-output
/usr/bin/git add child-output
/usr/bin/git -c user.name=Synthetic -c user.email=synthetic@example.invalid commit -m child >/dev/null || exit 71
printf '%s\n' "$$" >> "$HOME/child.starts"
printf ready > "$HOME/child.ready"
for attempt in $(/usr/bin/seq 1 15000); do
    if [ -f "$HOME/child.exit" ]; then
        printf 'joined output\n'
        IFS= read -r code < "$HOME/child.exit" || code=0
        exit "$code"
    fi
    /bin/sleep 0.04
done
exit 72"#.into());
        unit.create(Entity::Agent(Box::new(agent)))?;
        unit.create(Entity::Config(orch_core::store::ConfigEntry {
            key: "preapproval".into(),
            value: preapproved.to_string(),
        }))?;
        Ok(())
    }).await.unwrap();

    let request = || {
        let mut request = child_request(ORIGINAL_TASK);
        request.explicit = explicit;
        request
    };
    let child = observe_child(&fixture.probe, ORIGINAL_TASK);
    let scenario = AssertUnwindSafe(async {
        let job = owner.lifecycle.dispatch(request()).await.unwrap();
        let control = child.control.await.unwrap();
        let ack = held.recv().await.unwrap();
        let identity = ack.identity.clone();
        assert!(!root.join("child.ready").exists());
        let reap_faults = ack.reap_faults();
        if x6 {
            let view = owner.storage.read(caller()).await.unwrap();
            let claim = view.read_lease(ORIGINAL_TASK).await.unwrap().unwrap();
            let [intent] = view.read_pending_intents(0, 2).await.unwrap().try_into()
                .expect("one original ProcessStart intent");
            let agent = view.get(EntityKind::Agent, &claim.agent).await.unwrap();
            let intent_ticket = if matches!(case, C0Completion::ReadStartIntent(_)) {
                let original = request();
                assert_eq!(claim.task, original.task);
                assert_eq!(claim.agent, original.agent);
                assert_eq!(intent.payload, orch_core::store::intents::IntentPayload::ProcessStart { run: claim.run.clone() });
                assert_eq!(intent.done_at, None);
                assert_eq!(view.read_intent(intent.id).await.unwrap().as_ref(), Some(&intent));
                assert_eq!(reap_faults.unproved().as_slice(), std::slice::from_ref(&identity));
                let scope = RequestScope::of(&caller(), &original.key).unwrap();
                let digest = request_hash(&Dispatch {
                    task: original.task, agent: original.agent, key: original.key, explicit: original.explicit,
                }).unwrap();
                Some((scope, digest))
            } else {
                None
            };
            drop(view);
            let cut = Arc::new(start::X6Start {
                process: identity.clone(),
                claim,
                writer,
                readback: Default::default(),
                confirm: tokio::sync::Semaphore::new(0),
            });
            x6_start = Some(cut.clone());
            *control.seams.x6_start.lock().unwrap() = Some(cut.clone());
            let stored_ticket = || {
                let (scope, digest) = intent_ticket.clone().unwrap();
                owner.storage.transaction(caller(), Lane::Entities, move |unit|
                    unit.check_request_key(&scope, "run.start", &digest, FixedClock::new().now_ms())
                )
            };
            if intent_ticket.is_some() {
                assert_eq!(stored_ticket().await.unwrap(), KeyCheck::Replay(cut.claim.run.clone()));
            }
            ack.proceed();
            cut.readback.notified().await;
            assert!(!root.join("child.starts").exists());
            assert!(reap_faults.release_frames().is_empty());
            assert!(!root.join("child.ready").exists());
            let committed = owner.storage.read(caller()).await.unwrap();
            let row = committed.get(EntityKind::Run, &cut.claim.run).await.unwrap().unwrap();
            let Entity::Run(running) = row.entity else { unreachable!() };
            assert_eq!((running.status, running.pid, running.process_start.as_deref()),
                (RunStatus::Running, Some(identity.pid), Some(identity.start.as_str())));
            assert_eq!(running.prompt.as_bytes(), fixture_prompt.as_bytes(), "X6 durable Running prompt differs from the independent input");
            let hash = BlobHash::of(fixture_prompt.as_bytes());
            let bytes = regressions::read_bound_prompt_blob(root, &hash);
            assert_eq!(bytes.len(), fixture_prompt.len());
            assert_eq!(bytes, fixture_prompt.as_bytes());
            eprintln!("X6 start identity={identity:?} run={} lineage={} epoch={}; prompt bytes={} sha256={hash}",
                cut.claim.run, cut.claim.lineage, cut.claim.epoch, bytes.len());
            let mut done: orch_core::store::intents::Intent = intent;
            done.done_at = Some(done.created_at);
            assert_eq!(committed.read_intent(done.id).await.unwrap().as_ref(), Some(&done),
                "X6 durable ProcessStart completion differs from the original intent");
            assert_eq!(committed.read_lease(ORIGINAL_TASK).await.unwrap().as_ref(), Some(&cut.claim));
            assert_eq!(committed.get(EntityKind::Agent, &cut.claim.agent).await.unwrap(), agent);
            if let C0Completion::ReadStartIntent(response) = case {
                use super::super::assembly::typed::{Failure, Phase, Settled, Start, Store};

                let before = x6_start_rows(committed.as_ref(), &cut.claim, done.id).await;
                drop(committed);
                let (_, digest) = intent_ticket.as_ref().unwrap();
                assert_eq!(stored_ticket().await.unwrap(), KeyCheck::Replay(cut.claim.run.clone()));
                let offered = response.offer(&done);
                let selected = Arc::new(regressions::X6IntentRead::new(done.clone(), offered.clone()));
                assert!(intent_read.lock().unwrap().replace(selected.clone()).is_none());
                eprintln!("X6 {response:?} intent read simulation, original={done:?}, offered={offered:?}, ticket={digest}");

                if response == X6IntentResponse::Matched {
                    matched_intent = Some((selected, before));
                    confirmed_start_intent = Some(done);
                    cut.confirm.add_permits(1);
                } else {
                    intent_reap = Some(reap_faults.clone());
                    reap_faults.pause_settle(SettleStage::BeforeProof);
                    cut.confirm.add_permits(1);
                    let wait_for_reap = async {
                        while reap_faults.settle_paused_at() != Some(SettleStage::BeforeProof) {
                            tokio::task::yield_now().await;
                        }
                    };
                    let mut completion = std::pin::pin!(job.wait());
                    tokio::select! {
                        biased;
                        Ok((lease, proof)) = child.proof => {
                            selected.assert_once();
                            assert_eq!(lease, cut.claim);
                            assert_eq!(proof.unwrap().identity(), &identity);
                            assert_eq!(reap_faults.release_frames().as_slice(), std::slice::from_ref(&identity));
                            panic!("X6 {response:?} corrected read admitted the original child");
                        }
                        result = &mut completion => panic!("X6 {response:?} answered before the exact reap proof: {result:?}"),
                        () = wait_for_reap => {}
                    }
                    selected.assert_once();
                    assert!(intent_read.lock().unwrap().is_none());
                    assert_eq!(reap_faults.unproved().as_slice(), std::slice::from_ref(&identity));
                    assert!(reap_faults.release_frames().is_empty());
                    assert!(!root.join("child.starts").exists());
                    assert!(!root.join("child.ready").exists());
                    assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 0);
                    let after = owner.storage.read(caller()).await.unwrap();
                    assert_eq!(x6_start_rows(after.as_ref(), &cut.claim, done.id).await, before,
                        "X6 simulated intent mismatch changed the committed receipt");
                    if response == X6IntentResponse::Identity {
                        assert_eq!(after.read_intent(offered.id).await.unwrap(), None);
                    }
                    drop(after);
                    eprintln!("X6 {response:?}: one selected read, exact committed rows retained, original child awaiting reap proof with zero release frames and markers");
                    reap_faults.resume_reap();
                    let typed = completion.await.unwrap().typed();
                    let start = match &typed {
                        Settled::Failed(Failure::Start(start)) => start,
                        Settled::Failed(Failure::UnconfirmedStart { start, .. }) => start.as_ref(),
                        other => panic!("X6 {response:?} expected typed start refusal: {other:?}"),
                    };
                    assert!(matches!(start, Start::AfterClaim {
                        phase: Phase::CommitUnknown, cause, cleanup: None, delivery_cleanup: None,
                    } if matches!(cause.as_ref(), Start::Store(Store::Backend(_)))), "{typed:?}");
                    assert!(reap_faults.unproved().is_empty());
                    assert!(reap_faults.release_frames().is_empty());
                    assert!(!root.join("child.starts").exists());
                    assert!(!root.join("child.ready").exists());
                    let joined = owner.lifecycle.drain().await;
                    assert_eq!(joined.failed(), 1);
                    assert!(reap_faults.unproved().is_empty());
                    let after = owner.storage.read(caller()).await.unwrap();
                    assert_eq!(after.read_intent(done.id).await.unwrap(), Some(done));
                    assert_eq!(stored_ticket().await.unwrap(), KeyCheck::Replay(cut.claim.run.clone()));
                    eprintln!("X6 {response:?}: typed refusal, exact original intent and ticket at join, no unproved child; {typed:?}");
                    return;
                }
            } else {
            if let C0Completion::RejectedStart(change) = case {
                use super::super::assembly::typed::{Failure, Phase, Settled, Start, Store};
                let before = x6_start_rows(committed.as_ref(), &cut.claim, done.id).await;
                drop(committed);
                change.publish(owner.storage.as_ref(), &cut.claim, done.id).await;
                let changed = owner.storage.read(caller()).await.unwrap();
                let after = x6_start_rows(changed.as_ref(), &cut.claim, done.id).await;
                let mut expected = before.clone();
                match change {
                    X6StartChange::RunRevision | X6StartChange::ProcessStart => {
                        let row = expected.0.as_mut().unwrap();
                        row.revision = row.revision.next().unwrap();
                        if matches!(change, X6StartChange::ProcessStart) {
                            let Entity::Run(run) = &mut row.entity else { unreachable!() };
                            run.process_start = Some("different-synthetic-start".into());
                        }
                    }
                    X6StartChange::Lease => expected.1 = None,
                    X6StartChange::Intent => expected.2 = None,
                    X6StartChange::Task => {
                        let row = expected.3.as_mut().unwrap();
                        row.revision = row.revision.next().unwrap();
                        let Entity::Task(task) = &mut row.entity else { unreachable!() };
                        task.proof.as_mut().unwrap().branch = Some("orch/crossed-receipt".into());
                    }
                    X6StartChange::Agent => {
                        let row = expected.4.as_mut().unwrap();
                        row.revision = row.revision.next().unwrap();
                        let Entity::Agent(agent) = &mut row.entity else { unreachable!() };
                        agent.current_task = Some("other-synthetic-task".into());
                    }
                }
                assert_ne!(before, expected);
                assert_eq!(after, expected, "X6 {change:?} crossed more than its selected durable row");
                assert_eq!(&x6_stored_session(owner.storage.as_ref()).await, native_session.get().unwrap());
                drop(changed);
                cut.confirm.add_permits(1);
                let completion = tokio::select! {
                    Ok(_) = child.proof => panic!("X6 {change:?} admitted mismatched start custody"),
                    completion = job.wait() => completion.unwrap(),
                };
                let typed = completion.typed();
                let start = match &typed {
                    Settled::Failed(Failure::Start(start)) => start,
                    Settled::Failed(Failure::UnconfirmedStart { start, .. }) => start.as_ref(),
                    other => panic!("X6 {change:?} expected typed start refusal: {other:?}"),
                };
                assert!(matches!(start, Start::AfterClaim {
                    phase: Phase::CommitUnknown, cause, cleanup: None, delivery_cleanup: None,
                } if matches!(cause.as_ref(), Start::Store(Store::Backend(_)))),
                    "X6 {change:?} failed outside fresh receipt reconciliation: {typed:?}");
                assert!(reap_faults.release_frames().is_empty());
                assert!(reap_faults.unproved().is_empty());
                assert!(!root.join("child.starts").exists());
                eprintln!("X6 {change:?}: exact changed durable state, fresh receipt rejected, no release and no unproved child; {typed:?}");
                return;
            }
            let session = native_session.get().unwrap();
            let lease = cut.claim.clone();
            let binding = owner.storage.transaction(caller(), Lane::Entities, {
                let lease = lease.clone();
                move |unit| Ok(unit.get_restart_binding(&lease.task)?.unwrap())
            }).await.unwrap();
            assert_eq!(binding.lease, lease);
            assert_eq!(binding.session, session.sequence);
            let mut crossed_session = session.clone();
            crossed_session.sequence = crossed_session.sequence.checked_add(1).unwrap();
            let mut crossed_fence = lease.clone();
            crossed_fence.epoch = crossed_fence.epoch.checked_add(1).unwrap();
            for (field, offered_session, offered_lease) in [
                ("session", crossed_session, lease.clone()),
                ("fence", session.clone(), crossed_fence),
            ] {
                let evidence = binding.evidence.clone();
                let refusal = owner.storage.transaction(caller(), Lane::Entities, move |unit|
                    unit.renew_restart_binding(
                        &offered_session, &offered_lease, &evidence, FixedClock::new().now_ms()
                    )
                ).await;
                assert!(matches!(refusal, Err(StoreError::StaleEpoch)),
                    "X6 crossed {field} candidate reached restart renewal: {refusal:?}");
                let task = lease.task.clone();
                let current = owner.storage.transaction(caller(), Lane::Entities, move |unit|
                    unit.get_restart_binding(&task)
                ).await.unwrap();
                assert_eq!(current.as_ref(), Some(&binding));
                assert_eq!(&x6_stored_session(owner.storage.as_ref()).await, session);
                assert!(reap_faults.release_frames().is_empty());
                eprintln!("X6 crossed {field} candidate refused with durable binding and stored session unchanged");
            }
            confirmed_start_intent = Some(done);
            cut.confirm.add_permits(1);
            }
        } else {
            ack.proceed();
        }
        let (lease, proof) = child.proof.await.unwrap();
        let proof = proof.unwrap();
        assert_eq!(proof.identity(), &identity);
        if let Some((selected, before)) = matched_intent.take() {
            selected.assert_once();
            assert!(intent_read.lock().unwrap().is_none());
            assert_eq!(reap_faults.release_frames().as_slice(), std::slice::from_ref(&identity));
            let after = owner.storage.read(caller()).await.unwrap();
            assert_eq!(x6_start_rows(after.as_ref(), &lease, confirmed_start_intent.as_ref().unwrap().id).await, before);
            eprintln!("X6 matched intent: one selected read, exact committed rows retained, one original child release");
        }
        let session = native_session.get().unwrap();
        let durable_session = owner.storage.transaction(caller(), Lane::Entities, |unit| {
            unit.get_restart_session()
        }).await.unwrap().unwrap();
        assert_eq!(&durable_session, session, "S3 native binding disagrees with the exact stored session");
        assert_eq!(lease.lineage, session.lineage, "S3 original lease used a different session lineage");
        marker(root, "child.ready", b"ready").await;
        if x6 {
            assert_eq!(
                std::fs::read_to_string(root.join("child.starts")).unwrap(),
                format!("{}\n", identity.pid),
                "X6 must observe exactly one child-authored start marker for the original PID"
            );
        }

        let request = request();
        let hash = request_hash(&Dispatch {
            task: request.task.clone(),
            agent: request.agent.clone(),
            key: request.key.clone(),
            explicit: request.explicit,
        }).unwrap();
        let scope = RequestScope::of(&caller(), &request.key).unwrap();
        let before = owner.storage.read(caller()).await.unwrap();
        let run = before.get(EntityKind::Run, &lease.run).await.unwrap().unwrap();
        let Entity::Run(running) = &run.entity else { unreachable!() };
        assert_eq!(running.status, RunStatus::Running);
        assert_eq!(running.process_start.as_deref(), Some(identity.start.as_str()));
        let workspace = std::path::PathBuf::from(&running.workspace_path);
        assert!(workspace.is_dir());
        let workspace_identity = if check_retention {
            assert_eq!(
                (running.task_id.as_str(), running.agent_id.as_str(), running.attempt),
                (request.task.as_str(), request.agent.as_str(), 1),
            );
            assert!(matches!(
                before.get(EntityKind::Config, "preapproval").await.unwrap().unwrap().entity,
                Entity::Config(config) if config.value == preapproved.to_string()
            ));
            assert_eq!(reap_faults.release_frames().as_slice(), std::slice::from_ref(&identity));
            assert_eq!(std::fs::read_to_string(root.join("child.starts")).unwrap(), format!("{}\n", identity.pid));
            assert_eq!(std::fs::read(workspace.join("child-output")).unwrap(), b"body");
            let dir = std::fs::symlink_metadata(&workspace).unwrap();
            Some((dir.dev(), dir.ino()))
        } else {
            None
        };
        assert_eq!(
            owner.storage.transaction(caller(), Lane::Entities, move |unit| {
                unit.check_request_key(&scope, "run.start", &hash, FixedClock::new().now_ms())
            }).await.unwrap(),
            KeyCheck::Replay(lease.run.clone()),
        );
        let replay = owner.lifecycle.dispatch(request).await.unwrap().wait().await.unwrap();
        assert!(replay.replayed(), "{replay:?}");
        let mut changed = child_request(ORIGINAL_TASK);
        changed.explicit = !explicit;
        assert!(owner.lifecycle.dispatch(changed).await.is_err());
        let still = owner.storage.read(caller()).await.unwrap();
        assert_eq!(still.get(EntityKind::Run, &lease.run).await.unwrap(), Some(run));
        assert_eq!(still.read_leases().await.unwrap().len(), 1);
        assert!(observed.lock().unwrap().is_empty());
        assert_eq!(still.read_totals().await.unwrap().runs, 0);
        drop(before);
        drop(still);

        std::fs::write(root.join("child.exit"), if retries { b"9\n" } else { b"0\n" }).unwrap();
        if let Some((fault, wake)) = &ack_fault {
            fault.first().await;
            assert!(workspace.is_dir());
            assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 1);
            assert!(matches!(observed.lock().unwrap().as_slice(), [
                FinishEvent::Published(_), FinishEvent::SettlementConsumed(_),
            ]));
            fault.release();
            fault.retry_refused().await;
            assert!(workspace.is_dir());
            assert!(matches!(observed.lock().unwrap().as_slice(), [
                FinishEvent::Published(_), FinishEvent::SettlementConsumed(_),
                FinishEvent::Ack(_, Err(FinishFailure::Spool(_))),
                FinishEvent::CoordinatorReturn(_, Err(FinishFailure::Spool(_))),
                FinishEvent::AckRetry(_, _), FinishEvent::Ack(_, Err(FinishFailure::Spool(_))),
            ]));
            tokio::time::pause();
            let frozen = tokio::time::Instant::now();
            match wake {
                AckWake::Timer => tokio::time::advance(Duration::from_millis(101)).await,
                AckWake::Replay => {
                    let repeat = owner.lifecycle.dispatch(child_request(ORIGINAL_TASK));
                    tokio::pin!(repeat);
                    let expiry = std::time::Instant::now() + HANG_GUARD;
                    let job = loop {
                        if let std::task::Poll::Ready(job) = futures::poll!(&mut repeat) {
                            break job.unwrap();
                        }
                        assert!(std::time::Instant::now() < expiry, "ack wake: replay receipt missing");
                        tokio::task::yield_now().await;
                    };
                    assert!(job.wait().await.unwrap().replayed());
                    let removed = fault.removed();
                    tokio::pin!(removed);
                    while futures::poll!(&mut removed).is_pending() {
                        assert!(std::time::Instant::now() < expiry, "ack wake: real replay did not remove the exact spool entry");
                        tokio::task::yield_now().await;
                    }
                    assert_eq!(tokio::time::Instant::now(), frozen);
                }
            }
            tokio::time::resume();
        }
        if denied {
            let criterion = held.recv().await.unwrap();
            assert_ne!(criterion.identity, identity);
            assert!(!root.join("criterion.denied").exists());
            criterion.proceed();
        }
        let completion = job.wait();
        tokio::pin!(completion);
        if let Some(cut) = &x6_finish {
            tokio::select! {
                _ = cut.readback.notified() => {}
                answer = &mut completion => panic!("X6 original returned without selected finish evidence: {answer:?}"),
            }
            let missing = owner.storage.read(caller()).await.unwrap();
            let row = missing.get(EntityKind::Run, &lease.run).await.unwrap().unwrap();
            assert!(matches!(row.entity, Entity::Run(run) if run.status == RunStatus::Running
                && run.pid == Some(identity.pid) && run.process_start.as_deref() == Some(identity.start.as_str())));
            assert!(missing.read_lease(ORIGINAL_TASK).await.unwrap().is_some_and(|held| start::same_lease(&held, &lease)));
            assert_eq!(missing.read_totals().await.unwrap().runs, 0);
            assert_eq!(cut.executions.load(Ordering::SeqCst), 1);
            let record = cut.record.get().unwrap();
            let start_intent = confirmed_start_intent.as_ref().unwrap();
            assert_eq!(missing.read_intent(start_intent.id).await.unwrap().as_ref(), Some(start_intent));
            assert!(!missing.read_pending_intents(0, 16).await.unwrap().iter().any(|intent|
                matches!(&intent.payload, orch_core::store::intents::IntentPayload::WorkspaceRemove { task } if task == ORIGINAL_TASK)));
            let held_output = missing.read_events(&lease.run, 0, 100).await.unwrap();
            assert!(held_output.iter().any(|event| event.event.data.to_string().contains("joined output")));
            eprintln!("X6 held finish readback: start intent={} durable event tail={:?}",
                start_intent.id, held_output.last().map(|event| event.seq));
            assert_eq!(
                record.last_event_number, held_output.last().map(|event| event.seq),
                "X6 persisted finish watermark differs from the independent durable event tail"
            );
            assert!(record.event_gaps.is_empty());
            let name = finish_file_name(&record.project, &record.run);
            let envelope = root.join("data/spool/finish").join(name);
            let bytes = std::fs::read(&envelope).unwrap();
            let spool = x6_spool.await.unwrap();
            let checked = spool.select_exact(record.clone()).await
                .expect("X6 checked spool rejected the selected persisted finish")
                .expect("X6 persisted finish unavailable before readback");
            assert!(matches!(checked.record(),
                crate::container::finish_spool::port::StoredFinish::V2(body) if body.as_ref() == record));
            drop(checked);
            use crate::container::finish_spool::port::SpoolError;
            let mut wrong_lineage = record.clone();
            wrong_lineage.lineage = "different-synthetic-lineage".into();
            let mut wrong_epoch = record.clone();
            wrong_epoch.epoch = wrong_epoch.epoch.checked_add(1).unwrap();
            let mut wrong_task = record.clone();
            wrong_task.task = "different-synthetic-task".into();
            let mut wrong_agent = record.clone();
            wrong_agent.agent = "different-synthetic-agent".into();
            for (field, candidate) in [
                ("lineage", wrong_lineage), ("epoch", wrong_epoch),
                ("task", wrong_task), ("agent", wrong_agent),
            ] {
                assert!(matches!(spool.select_exact(candidate).await, Err(SpoolError::Conflict)),
                    "X6 crossed checked finish {field} did not conflict");
            }
            let mut longer = bytes.clone();
            longer.push(b' ');
            assert_eq!(serde_json::from_slice::<serde_json::Value>(&longer).unwrap(),
                serde_json::from_slice::<serde_json::Value>(&bytes).unwrap());
            std::fs::write(&envelope, &longer).unwrap();
            let length_conflict = spool.select_exact(record.clone()).await;
            let actual_longer = std::fs::read(&envelope).unwrap();
            std::fs::write(&envelope, &bytes).unwrap();
            assert_eq!(actual_longer, longer);
            assert!(matches!(length_conflict, Err(SpoolError::Conflict)),
                "X6 checked selection accepted changed stored envelope length");
            assert_eq!(std::fs::read(&envelope).unwrap(), bytes);
            assert!(spool.select_exact(record.clone()).await.unwrap().is_some());
            let still_unsettled = owner.storage.read(caller()).await.unwrap();
            assert_eq!(x6_start_rows(still_unsettled.as_ref(), &lease, start_intent.id).await,
                x6_start_rows(missing.as_ref(), &lease, start_intent.id).await,
                "X6 checked candidate conflicts changed durable evidence");
            drop(spool);
            eprintln!("X6 checked finish candidate conflicts and stored length conflict; restored length={} sha256={}", bytes.len(), BlobHash::of(&bytes));
            assert!(matches!(observed.lock().unwrap().as_slice(), [FinishEvent::Published(_)]));
            assert_eq!(reap_faults.release_frames().as_slice(), std::slice::from_ref(&identity));
            cut.confirm.add_permits(1);
        }
        let completed = completion.await.unwrap();
        if let Some(cut) = &x6_finish {
            assert_eq!(cut.executions.load(Ordering::SeqCst), 2);
            assert_eq!(&x6_stored_session(owner.storage.as_ref()).await, session);
            let release_frames = reap_faults.release_frames();
            assert_eq!(release_frames.as_slice(), std::slice::from_ref(&identity), "X6 exact physical release count");
        }
        assert!(!completed.failed() && !completed.blocked(), "{completed:?}");
        let report = owner.lifecycle.drain().await;
        assert_eq!(report.completed(), 1);
        let after = owner.storage.read(caller()).await.unwrap();
        let terminal = after.get(EntityKind::Run, &lease.run).await.unwrap().unwrap();
        let Entity::Run(terminal_run) = terminal.entity else { unreachable!() };
        let expected_run = if retries { RunStatus::Failed } else { RunStatus::Succeeded };
        assert_eq!(terminal_run.status, expected_run, "C0 durable run branch");
        let task = after.get(EntityKind::Task, ORIGINAL_TASK).await.unwrap().unwrap();
        let Entity::Task(task) = task.entity else { unreachable!() };
        let expected = match case {
            C0Completion::Retry => TaskStatus::Retrying,
            _ if retires => TaskStatus::Done,
            _ => TaskStatus::Review,
        };
        assert_eq!(task.status, expected, "C0 durable task policy branch");
        assert_eq!(task.attempts, 1);
        let retry = after.read_retry(ORIGINAL_TASK).await.unwrap();
        if denied {
            assert_eq!(std::fs::read(root.join("criterion.denied")).unwrap(), b"denied");
            let [criterion] = task.review_results.as_deref().unwrap() else {
                panic!("C0 requires exactly one durable denied criterion");
            };
            assert_eq!(criterion.criterion, ReviewCriterion::Lint);
            assert!(!criterion.passed, "C0 denied criterion acquired approval");
        }
        assert!(after.read_lease(ORIGINAL_TASK).await.unwrap().is_none());
        assert_eq!(after.read_totals().await.unwrap().runs, 1);
        assert!(after.read_run_result(&lease.run).await.unwrap().is_none());
        let output = after.read_events(&lease.run, 0, 100).await.unwrap();
        assert!(output.iter().any(|entry| entry.event.data.to_string().contains("joined output")));
        if let Some(intent) = &confirmed_start_intent {
            assert_eq!(after.read_intent(intent.id).await.unwrap().as_ref(), Some(intent));
            let terminal = after.get(EntityKind::Run, &lease.run).await.unwrap().unwrap();
            assert!(matches!(terminal.entity, Entity::Run(run) if run.prompt.as_bytes() == fixture_prompt.as_bytes()));
        }
        assert!(output.windows(2).all(|pair| pair[0].seq.checked_add(1) == Some(pair[1].seq)));
        let pending = after.read_pending_intents(0, 16).await.unwrap();
        assert!(
            !pending.iter().any(|intent| matches!(
                &intent.payload,
                orch_core::store::intents::IntentPayload::WorkspaceRemove { task }
                    if task == ORIGINAL_TASK
            )),
            "C0 committed finish left the exact disposal intent open after coordinator quiescence"
        );
        assert_eq!(workspace.is_dir(), !retires);
        assert_eq!(root.join("child-output").is_file(), retires);
        if let Some(workspace_identity) = workspace_identity {
            let dir = std::fs::symlink_metadata(&workspace).unwrap();
            assert_eq!((dir.dev(), dir.ino()), workspace_identity, "C0 exact native worktree identity");
            assert_eq!(std::fs::read(workspace.join("child-output")).unwrap(), b"body");
            assert!(reap_faults.unproved().is_empty());
            assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 1);
            assert_eq!(terminal_run.attempt, 1);
            let Entity::Agent(agent) = after.get(EntityKind::Agent, &lease.agent).await.unwrap().unwrap().entity else {
                unreachable!()
            };
            assert_eq!(agent.status, orch_domain::AgentStatus::Idle);
            assert!(agent.current_task.is_none());
            assert_eq!(
                (agent.stats.total_runs, agent.stats.tasks_completed, agent.stats.tasks_failed),
                (1, u64::from(denied), u64::from(retries)),
            );
            let totals = after.read_totals().await.unwrap();
            assert_eq!((totals.runs, totals.tasks_completed, totals.tasks_failed), (1, u64::from(denied), 0));
            let page = after.read_retries(None, 2).await.unwrap();
            assert!(page.next.is_none());
            assert_eq!(page.rows.first(), retry.as_ref());
            assert_eq!(page.rows.len(), usize::from(retries));
        }
        let trace = observed.lock().unwrap().clone();
        if let Some(cut) = &x6_finish {
            let record = cut.record.get().unwrap();
            assert_eq!(
                record.last_event_number, output.last().map(|event| event.seq),
                "X6 post-B7 event reader disagrees with the exact persisted watermark"
            );
        }
        assert_eq!(
            trace.iter().filter(|event| matches!(event,
                FinishEvent::SettlementConsumed(record) if record.run == lease.run)).count(),
            1,
            "C0 requires exactly one native B7 delivery for the original run"
        );
        let retirement = if let Some((fault, _)) = &ack_fault {
            fault.verify(&lease.run);
            assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 1);
            let [
                FinishEvent::Published(published), FinishEvent::SettlementConsumed(delivered),
                FinishEvent::Ack(_, Err(FinishFailure::Spool(_))),
                FinishEvent::CoordinatorReturn(_, Err(FinishFailure::Spool(_))),
                FinishEvent::AckRetry(_, first), FinishEvent::Ack(_, Err(FinishFailure::Spool(_))),
                FinishEvent::AckRetry(_, second), FinishEvent::Ack(acknowledged, Ok(())),
                FinishEvent::AckRetryReturned(returned, intent), FinishEvent::Forgot(run, forgotten),
            ] = trace.as_slice() else { panic!("ack-only handoff transcript: {trace:?}") };
            assert_eq!((first, second, intent), (forgotten, forgotten, forgotten));
            assert_eq!(run, &lease.run);
            assert_eq!((published, delivered, acknowledged), (returned, returned, returned));
            assert!(owner.lifecycle.dispatch(child_request(ORIGINAL_TASK)).await.unwrap().wait().await.unwrap().replayed());
            assert_eq!(observed.lock().unwrap().len(), trace.len());
            eprintln!("D5: one finish delivery, three exact ack attempts, ack retry returned before retirement");
            &trace[9..]
        } else {
            assert!(matches!(&trace[..4], [
                FinishEvent::Published(published),
                FinishEvent::SettlementConsumed(delivered),
                FinishEvent::Ack(acknowledged, Ok(())),
                FinishEvent::CoordinatorReturn(returned, Ok(Disposition::Committed)),
            ] if [published, delivered, acknowledged, returned].iter().all(|record| {
                record.run == lease.run && record.task == lease.task && record.agent == lease.agent
                    && record.lineage == lease.lineage && record.epoch == lease.epoch
            })));
            &trace[4..]
        };
        let FinishEvent::Published(record) = &trace[0] else { unreachable!() };
        assert_eq!(record.outcome.status, expected_run);
        if denied {
            assert!(matches!(&record.policy.decision,
                Some(DecisionContext::Criteria { configuration, observation })
                    if configuration == &[ReviewCriterion::Lint]
                        && observation.state == CriteriaState::Observed
                        && observation.results.as_slice() == [crate::container::finish_spool::port::CriterionOutcome {
                            criterion: ReviewCriterion::Lint,
                            passed: false,
                        }]), "C0 denied criteria provenance");
            assert_eq!(record.policy.completion_override, Some(TaskStatus::Review));
            assert!(!record.policy.remove_workspace);
        }
        if retries {
            let retry = retry.expect("C0 failed child did not leave its durable retry");
            let sampled = record.policy.retry.as_ref().unwrap();
            assert_eq!(record.policy.now_ms, FixedClock::new().now_ms());
            assert_eq!(sampled.next_attempt, 2);
            assert_eq!(sampled.sampled_delay_ms, retry_delay_ms);
            assert_eq!(retry.due_at, FixedClock::new().now_ms() + i64::try_from(retry_delay_ms).unwrap());
            assert_eq!(retry.error, "Shell command exited with code 9", "C0 native retry must carry the original child exit");
            assert_eq!(record.outcome.error.as_deref(), Some(retry.error.as_str()));
            assert_eq!(record.policy.decision, Some(DecisionContext::Ordinary));
            assert_eq!(record.policy.completion_override, None);
            assert!(!record.policy.remove_workspace);
            assert_eq!((retry.task.as_str(), retry.attempt), (ORIGINAL_TASK, 2));
            assert_eq!(retry.error, terminal_run.error.unwrap());
            assert_eq!(retry.due_at, sampled.due_at_ms);
            assert_eq!(sampled.due_at_ms, record.policy.now_ms + i64::try_from(sampled.sampled_delay_ms).unwrap());
        } else {
            assert!(retry.is_none());
        }
        if retires {
            let [FinishEvent::Forgot(run, intent)] = retirement else { panic!("exact retirement") };
            assert_eq!(run, &lease.run);
            let durable = after.read_intent(*intent).await.unwrap().unwrap();
            assert!(durable.done_at.is_some());
        } else {
            assert!(retirement.is_empty());
        }
        eprintln!("C0 {case:?} explicit={explicit} preapproved={preapproved}: one run, original receipt replayed, changed body refused; terminal task {expected:?}");
    }).catch_unwind();
    let result = tokio::time::timeout(HANG_GUARD, scenario).await;
    drop(held);
    std::fs::write(root.join("child.exit"), []).unwrap();
    if let Some((fault, _)) = &ack_fault {
        fault.release();
    }
    if let Some(cut) = x6_start {
        cut.confirm.add_permits(1);
    }
    if let Some(cut) = &x6_finish {
        cut.confirm.add_permits(1);
    }
    if let Some(faults) = intent_reap {
        faults.resume_reap();
    }
    owner.lifecycle.shutdown().await;
    assert_eq!(std::fs::read(&canary).unwrap(), b"unchanged");
    fixture.close(owner).await;
    if let Err(panic) = result.expect("bounded C0 controller") {
        std::panic::resume_unwind(panic);
    }
}

/// The public authority fields and the identity of its existing publication
/// lock. The weak reference observes lifetime without extending custody.
struct S3Authority {
    owner: std::sync::Weak<crate::container::restart_authority::Authority>,
    session: orch_core::store::leases::restart::RestartSession,
    publication: std::sync::Weak<std::sync::Mutex<()>>,
}

impl S3Authority {
    fn capture(runtime: &Runtime) -> Self {
        let authority = runtime.authority.as_ref().unwrap();
        let observed = Self {
            owner: Arc::downgrade(authority),
            session: authority.session.clone(),
            publication: Arc::downgrade(&authority.publication()),
        };
        observed.check(runtime);
        observed
    }

    fn check(&self, runtime: &Runtime) {
        assert_eq!(
            runtime.deps.caller,
            caller(),
            "S3 exact construction and operation caller"
        );
        let authority = runtime.authority.as_ref().unwrap();
        assert!(authority.storage(&caller()).is_ok());
        assert!(
            self.owner.ptr_eq(&Arc::downgrade(authority)),
            "S3 native authority changed"
        );
        assert_eq!(
            authority.session, self.session,
            "S3 authority session changed"
        );
        assert!(
            self.publication
                .ptr_eq(&Arc::downgrade(&authority.publication())),
            "S3 publication guard identity changed"
        );
        assert!(!authority.stopped());
        assert!(authority.sample().is_ok());
    }
}

#[derive(Debug, PartialEq)]
struct S3Rows {
    run: Record,
    task: Record,
    agent: Record,
    lease: Option<Lease>,
    result: Option<orch_core::store::finish::RunResult>,
    usage: Option<orch_core::RunUsage>,
    retry: Option<orch_core::store::retries::Retry>,
    totals: orch_core::store::finish::ProjectTotals,
}

async fn s3_rows(view: &dyn ReadSnapshot, lease: &Lease) -> S3Rows {
    S3Rows {
        run: view
            .get(EntityKind::Run, &lease.run)
            .await
            .unwrap()
            .unwrap(),
        task: view
            .get(EntityKind::Task, &lease.task)
            .await
            .unwrap()
            .unwrap(),
        agent: view
            .get(EntityKind::Agent, &lease.agent)
            .await
            .unwrap()
            .unwrap(),
        lease: view.read_lease(&lease.task).await.unwrap(),
        result: view.read_run_result(&lease.run).await.unwrap(),
        usage: view.read_run_usage(&lease.run).await.unwrap(),
        retry: view.read_retry(&lease.task).await.unwrap(),
        totals: view.read_totals().await.unwrap(),
    }
}

async fn s3_binding(
    storage: &dyn Storage,
    authority: &S3Authority,
) -> Option<orch_core::store::leases::restart::RestartBinding> {
    let (session, binding) = storage
        .transaction(caller(), Lane::Entities, |unit| {
            Ok((
                unit.get_restart_session()?,
                unit.get_restart_binding(ORIGINAL_TASK)?,
            ))
        })
        .await
        .unwrap();
    assert_eq!(
        session.as_ref(),
        Some(&authority.session),
        "S3 durable session mismatch"
    );
    binding
}

struct B2Retry {
    local_callbacks: std::sync::Mutex<Vec<(Caller, Lease)>>,
    selection: std::sync::OnceLock<(Lease, Record)>,
    callbacks: AtomicUsize,
    retry_arrived: tokio::sync::Notify,
    retry_release: tokio::sync::Semaphore,
}

struct B2RetryStore {
    inner: Arc<dyn Storage>,
    retry: Arc<B2Retry>,
}

#[async_trait::async_trait]
impl Storage for B2RetryStore {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }

    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        self.inner.write(caller, lane, work).await
    }

    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        if self.retry.callbacks.load(Ordering::SeqCst) == 1 {
            self.retry.retry_arrived.notify_one();
            self.retry.retry_release.acquire().await.unwrap().forget();
        }
        let submitted_by = caller.clone();
        let retry = self.retry.clone();
        self.inner
            .write_daemon_owned(
                caller,
                lane,
                Box::new(move |unit| {
                    if let Some((lease, old)) = retry.selection.get()
                        && retry.callbacks.load(Ordering::SeqCst) < 2
                    {
                        assert_eq!(unit.get_lease(&lease.task)?.as_ref(), Some(lease));
                        assert_eq!(
                            unit.get(EntityKind::Run, old.entity.id())?.as_ref(),
                            Some(old)
                        );
                        let attempt = retry.callbacks.fetch_add(1, Ordering::SeqCst);
                        work(unit)?;
                        assert_ne!(
                            unit.get(EntityKind::Run, old.entity.id())?.as_ref(),
                            Some(old)
                        );
                        assert_eq!(unit.get_lease(&lease.task)?.as_ref(), Some(lease));
                        if attempt == 0 {
                            return Err(StoreError::Backend(orch_core::Error::other(
                                "roll back the selected old finish callback",
                            )));
                        }
                        return Ok(());
                    }
                    if let Some(lease) = unit.get_lease(ORIGINAL_TASK)? {
                        work(unit)?;
                        if unit.get_lease(ORIGINAL_TASK)?.is_none() {
                            retry
                                .local_callbacks
                                .lock()
                                .unwrap()
                                .push((submitted_by, lease));
                        }
                        return Ok(());
                    }
                    work(unit)
                }),
                evidence,
            )
            .await
    }
}

fn bound_finish_record(lease: &Lease) -> FinishRecord {
    use crate::container::finish_spool::port::DecisionContext;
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
            finished_at: "2026-01-01T00:00:00Z".into(),
            error: None,
            error_kind: None,
            tokens: None,
        },
        result: Some("synthetic result".into()),
        usage: Default::default(),
        last_event_number: None,
        event_gaps: vec![],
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
            now_ms: FixedClock::new().now_ms(),
            retry: None,
        },
    }
}

async fn stage_b2_retained_retry(storage: &dyn Storage) -> (Lease, Record) {
    use orch_core::store::leases::ClaimedRunOutcome;

    storage
        .transaction(caller(), Lane::Claims, |unit| {
            let mut old = orch_core::test_support::make_run();
            old.id = "run_b2_retained_retry".into();
            old.task_id = ORIGINAL_TASK.into();
            old.agent_id = child_request(ORIGINAL_TASK).agent;
            old.status = RunStatus::Running;
            let ClaimedRunOutcome::Granted { lease, record } =
                unit.allocate_claimed_run(old, FixedClock::new().now_ms())?
            else {
                panic!("stage the prior claim before local admission");
            };
            unit.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
            Ok((lease, record))
        })
        .await
        .unwrap()
}

async fn assert_b2_retained_retry(
    fixture: &BoundFixture,
    owner: &crate::container::assembly::Inactive,
    live: &Lease,
    prior: (Lease, Record),
    retry: &Arc<B2Retry>,
    spool: &dyn FinishSpool,
    assert_held: impl Fn(),
) -> FinishRecord {
    let (old_lease, old) = prior;
    assert_eq!(
        (&old_lease.task, &old_lease.agent, &old_lease.lineage),
        (&live.task, &live.agent, &live.lineage)
    );
    assert!(old_lease.epoch < live.epoch && old_lease.run != live.run);
    let record = bound_finish_record(&old_lease);
    retry.selection.set((live.clone(), old.clone())).unwrap();
    let finish = at_bound_runtime(&owner.lifecycle, &fixture.probe, {
        let record = record.clone();
        move |runtime, result| {
            Box::pin(async move {
                let _ = result.send(runtime.finish.submit(record).await);
            })
        }
    });
    tokio::pin!(finish);
    tokio::select! {
        _ = retry.retry_arrived.notified() => {}
        answer = &mut finish => panic!("retained retry did not arrive: {answer:?}"),
    }
    assert_held();
    assert_eq!(retry.callbacks.load(Ordering::SeqCst), 1);
    assert!(spool.select_exact(record.clone()).await.unwrap().is_some());
    let after_rollback = owner.storage.read(caller()).await.unwrap();
    assert_eq!(
        after_rollback
            .get(EntityKind::Run, &record.run)
            .await
            .unwrap(),
        Some(old.clone())
    );
    assert_eq!(
        after_rollback
            .read_lease(&record.task)
            .await
            .unwrap()
            .as_ref(),
        Some(live)
    );
    assert_eq!(after_rollback.read_totals().await.unwrap().runs, 0);
    drop(after_rollback);

    retry.retry_release.add_permits(1);
    assert_eq!(finish.await.unwrap(), Disposition::Committed);
    assert_held();
    assert_eq!(retry.callbacks.load(Ordering::SeqCst), 2);
    assert!(spool.select_exact(record.clone()).await.unwrap().is_none());
    let after = owner.storage.read(caller()).await.unwrap();
    let ended = after
        .get(EntityKind::Run, &record.run)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ended.revision, old.revision.next().unwrap());
    assert!(matches!(ended.entity, Entity::Run(ref row) if row.status == RunStatus::Succeeded));
    assert_eq!(
        after.read_lease(&record.task).await.unwrap().as_ref(),
        Some(live)
    );
    assert_eq!(after.read_totals().await.unwrap().runs, 0);
    eprintln!(
        "B2 retained async retry: rolled-back callback then committed old run {}, live fence {}:{} held across both",
        record.run, live.run, live.epoch
    );
    record
}

#[derive(Clone, Copy, Debug)]
enum B2Revoker {
    Cancel,
    Shutdown,
    Elapsed,
}

fn b2_elapsed(clock: Arc<std::sync::atomic::AtomicU64>) -> crate::container::assembly::ElapsedSeam {
    use orch_core::clock::{ElapsedOrigin, ElapsedSample};

    crate::container::assembly::ElapsedSeam::scripted(move |session| {
        Ok(ElapsedSample {
            origin: ElapsedOrigin {
                boot_id: "synthetic-boot".into(),
                session: session.into(),
            },
            millis: clock.load(Ordering::SeqCst),
        })
    })
}

async fn latch_b2_elapsed(
    owner: &crate::container::assembly::Inactive,
    fixture: &BoundFixture,
    clock: &std::sync::atomic::AtomicU64,
) {
    clock.store(900, Ordering::SeqCst);
    let latched = at_bound_runtime(&owner.lifecycle, &fixture.probe, |runtime, send| {
        Box::pin(async move {
            let _ = send.send(runtime.authority.as_ref().unwrap().sample());
        })
    })
    .await;
    assert!(latched.is_err(), "scripted elapsed regression latched");
}

macro_rules! b2_bound_case {
    ($name:ident, $revoker:ident, $release_first:expr) => {
        #[tokio::test]
        async fn $name() {
            bound_b2_order(B2Revoker::$revoker, $release_first).await;
        }
    };
}

b2_bound_case!(bound_b2_cancel_first_aborts_the_held_child, Cancel, false);
b2_bound_case!(
    bound_b2_cancel_after_release_reaps_the_original,
    Cancel,
    true
);
b2_bound_case!(
    bound_b2_shutdown_first_aborts_the_held_child,
    Shutdown,
    false
);
b2_bound_case!(
    bound_b2_shutdown_after_release_reaps_the_original,
    Shutdown,
    true
);
b2_bound_case!(bound_b2_elapsed_first_aborts_the_held_child, Elapsed, false);
b2_bound_case!(
    bound_b2_elapsed_after_release_reaps_the_original,
    Elapsed,
    true
);

async fn bound_b2_order(revoker: B2Revoker, release_first: bool) {
    use super::super::assembly::typed::{Failure, Settled};
    use super::super::finish::owner::FinishEvent;
    use crate::container::held_launch::HoldGate;
    use futures::FutureExt;
    use orch_core::store::request_keys::{KeyCheck, RequestScope};
    use std::panic::AssertUnwindSafe;

    let fixture = BoundFixture::new();
    let root = fixture.root.path();
    let clock = Arc::new(std::sync::atomic::AtomicU64::new(1_000));
    let elapsed = b2_elapsed(clock.clone());
    let (gate, mut held) = HoldGate::new();
    let s3_authority = Arc::new(std::sync::OnceLock::new());
    let retry = Arc::new(B2Retry {
        local_callbacks: Default::default(),
        selection: Default::default(),
        callbacks: Default::default(),
        retry_arrived: Default::default(),
        retry_release: tokio::sync::Semaphore::new(0),
    });
    let settlements = Arc::new(std::sync::Mutex::new(Vec::new()));
    *fixture.probe.observe.lock().unwrap() = Some(Box::new({
        let s3_authority = s3_authority.clone();
        let settlements = settlements.clone();
        move |runtime| {
            assert!(s3_authority.set(S3Authority::capture(runtime)).is_ok());
            *runtime.finish.finish_observer.lock().unwrap() = Some(Box::new(move |event| {
                if let FinishEvent::SettlementConsumed(record) = event {
                    settlements.lock().unwrap().push(record);
                }
            }));
        }
    }));
    let (spool_send, spool) = oneshot::channel();
    *fixture.probe.install.lock().unwrap() = Some(Box::new({
        let retry = retry.clone();
        move |deps, spool| {
            deps.storage = Arc::new(B2RetryStore {
                inner: deps.storage.clone(),
                retry,
            });
            assert!(spool_send.send(spool.clone()).is_ok());
            spool
        }
    }));
    let (owner, _) = fixture.build_with_elapsed(Some(gate), elapsed).await;
    let spool = spool.await.unwrap();
    let authority = s3_authority.get().unwrap();
    assert!(
        s3_binding(owner.storage.as_ref(), authority)
            .await
            .is_none()
    );
    seed_bound_children(owner.storage.as_ref()).await;
    let prior = stage_b2_retained_retry(owner.storage.as_ref()).await;
    let (ready, b2) = oneshot::channel();
    let (proceed, wait) = oneshot::channel();
    let (control_send, control) = oneshot::channel();
    *fixture.probe.controls.lock().unwrap() = BTreeMap::from([(
        ORIGINAL_TASK.into(),
        Box::new(move |control: &Arc<Control>| {
            *control.seams.before_release.lock().unwrap() = Some((ready, wait));
            let _ = control_send.send(control.clone());
        }) as BoundControl,
    )]);
    let mut reap_faults = None;
    let mut proceed = Some(proceed);
    let run = AssertUnwindSafe(async {
        let job = owner.lifecycle.dispatch(child_request(ORIGINAL_TASK)).await.unwrap();
        let control = control.await.unwrap();
        let ack = held.recv().await.unwrap();
        let identity = ack.identity.clone();
        let faults = ack.reap_faults();
        reap_faults = Some(faults.clone());
        use orch_core::store::intents::IntentPayload;

        let offered = child_request(ORIGINAL_TASK);
        let claimed = owner.storage.read(caller()).await.unwrap();
        let held_claim = claimed.read_lease(ORIGINAL_TASK).await.unwrap().unwrap();
        assert_eq!(held_claim.agent, offered.agent);
        let mut start_intent = claimed
            .read_pending_intents(0, 16)
            .await
            .unwrap()
            .into_iter()
            .find(|intent| matches!(&intent.payload, IntentPayload::ProcessStart { run } if run == &held_claim.run))
            .expect("S3 exact pending ProcessStart intent for the held helper");
        assert!(start_intent.done_at.is_none());
        drop(claimed);
        ack.proceed();
        b2.await.expect("actual final observation barrier");
        assert!(faults.release_frames().is_empty());
        assert!(!root.join("original.ready").exists());
        let view = owner.storage.read(caller()).await.unwrap();
        let lease = view.read_lease(ORIGINAL_TASK).await.unwrap().unwrap();
        let row = view.get(EntityKind::Run, &lease.run).await.unwrap().unwrap();
        assert!(matches!(&row.entity, Entity::Run(run) if run.status == RunStatus::Running
            && run.pid == Some(identity.pid) && run.process_start.as_deref() == Some(identity.start.as_str())));
        assert!(view.read_lease(COMPETING_TASK).await.unwrap().is_none());
        drop(view);

        use orch_core::store::leases::restart::ExecutionIdentity;

        let bound = s3_binding(owner.storage.as_ref(), authority).await.unwrap();
        assert_eq!(bound.lease, lease, "S3 held claim differs from the native binding");
        assert_eq!(bound.session, authority.session.sequence, "S3 held binding session mismatch");
        assert_eq!(bound.lease.lineage, authority.session.lineage);
        let ExecutionIdentity::Local { boot_id, pid, start_ticks } = &bound.evidence else {
            panic!("S3 native binding must identify the real held child");
        };
        assert_eq!(*pid, identity.pid);
        assert_eq!(format!("linux:{boot_id}:{start_ticks}"), identity.start.as_str());
        let snapshot = owner.storage.read(caller()).await.unwrap();
        assert!(start::same_lease(&held_claim, &lease));
        start_intent.done_at = Some(FixedClock::new().now_ms());
        assert_eq!(snapshot.read_intent(start_intent.id).await.unwrap().as_ref(), Some(&start_intent));
        let snapshot = s3_rows(snapshot.as_ref(), &lease).await;
        let exact_authority = s3_authority.clone();
        let ordinary_control = control.clone();
        let (entered, waiting) = oneshot::channel();
        let recovery = at_bound_runtime(&owner.lifecycle, &fixture.probe, move |runtime, send| {
            Box::pin(async move {
                exact_authority.get().unwrap().check(runtime);
                assert!(runtime.cancels.lock().unwrap().contains_key(ORIGINAL_TASK));
                assert!(runtime.serial.try_lock().is_err(), "S3 ordinary start did not hold serial");
                let recover = runtime.recover_startup();
                tokio::pin!(recover);
                assert!(futures::poll!(&mut recover).is_pending());
                eprintln!("S3 original recovery pending behind ordinary native start");
                let _ = entered.send(());
                if release_first {
                    // This carrier is next polled after ordinary supervision appears.
                    // The child waits for the fixture's exit marker. There is
                    // no other local worker. Revocation and drain start only
                    // after this returns. Outbound admission does not change either
                    // registry. The current-thread test cannot run the worker
                    // between these synchronous observations and a ready poll.
                    let check_admission = |cut| {
                        assert!(
                            !runtime.continuations.disposals.pending(),
                            "S3 pending disposal at {cut}"
                        );
                        let cancels = runtime.cancels.lock().unwrap();
                        assert_eq!(cancels.len(), 1, "S3 expected one ordinary registration at {cut}");
                        assert!(
                            cancels.get(ORIGINAL_TASK).is_some_and(|entry| Arc::ptr_eq(entry, &ordinary_control)),
                            "S3 original ordinary control mismatch at {cut}"
                        );
                    };
                    let recovered = std::future::poll_fn(|cx| {
                        check_admission("before recovery poll");
                        let result = std::future::Future::poll(recover.as_mut(), cx);
                        if result.is_ready() {
                            check_admission("after recovery poll");
                            exact_authority.get().unwrap().check(runtime);
                        }
                        result
                    })
                    .await;
                    eprintln!("S3 original recovery readback: no pending disposal, sole exact ordinary control, same reachable authority");
                    let _ = send.send(recovered);
                    return;
                }
                let _ = send.send(recover.await);
            })
        });
        tokio::pin!(recovery);
        assert!(futures::poll!(&mut recovery).is_pending());
        waiting.await.expect("competing recovery reached serial while B2 held");
        assert!(faults.release_frames().is_empty());

        super::super::finish::assert_b2_writer_exclusions(owner.storage.clone(), &lease, &prior.0).await;
        assert!(faults.release_frames().is_empty());
        assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 0);

        let retained = assert_b2_retained_retry(&fixture, &owner, &lease, prior, &retry, spool.as_ref(), || {
            assert!(faults.release_frames().is_empty());
            assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 0);
        }).await;

        use super::super::outbound::{Dispatched, Request};
        let remote = Request {
            task: ORIGINAL_TASK.into(),
            agent: "synthetic-agent@fixture".into(),
            key: "synthetic-bound-outbound".into(),
            explicit: false,
        };
        let outbound = owner.outbound.dispatch(remote);
        tokio::pin!(outbound);
        let compete = release_first;
        if compete {
            let (arrive, mut arrived) = oneshot::channel();
            *fixture.probe.claim_wait.lock().unwrap() = Some(arrive);
            loop {
                assert!(futures::poll!(&mut outbound).is_pending(), "outbound returned while B2 retained the serial guard");
                if arrived.try_recv().is_ok() {
                    break;
                }
                tokio::task::yield_now().await;
            }
            assert!(faults.release_frames().is_empty());
            let view = owner.storage.read(caller()).await.unwrap();
            assert_eq!(view.read_leases().await.unwrap().as_slice(), std::slice::from_ref(&lease));
            assert!(view.read_peer_reservation("fixture", "synthetic-bound-outbound").await.unwrap().is_none());
        }
        let mut recovery_result = None;
        if release_first {
            proceed.take().unwrap().send(()).unwrap();
            marker(root, "original.ready", b"ready").await;
            assert_eq!(faults.release_frames().as_slice(), std::slice::from_ref(&identity));
            while owner.lifecycle.supervision(ORIGINAL_TASK).is_none() {
                tokio::task::yield_now().await;
            }
            if compete {
                let (recovered, refused) = tokio::join!(recovery.as_mut(), outbound);
                assert!(matches!(&recovered, Err(Error::Stopped)),
                    "S3 original recovery must refuse while the ordinary control is live: {recovered:?}");
                assert_eq!(s3_binding(owner.storage.as_ref(), authority).await.as_ref(), Some(&bound));
                let view = owner.storage.read(caller()).await.unwrap();
                assert_eq!(s3_rows(view.as_ref(), &lease).await, snapshot,
                    "S3 refused recovery changed the durable ordinary attempt");
                assert_eq!(view.read_intent(start_intent.id).await.unwrap().as_ref(), Some(&start_intent));
                assert!(retry.local_callbacks.lock().unwrap().is_empty());
                eprintln!("S3 live ordinary control excluded the original recovery; exact binding and durable rows retained");
                recovery_result = Some(recovered);
                assert_eq!(refused.unwrap(), Dispatched::Blocked("unavailable"));
                let view = owner.storage.read(caller()).await.unwrap();
                assert_eq!(view.read_leases().await.unwrap().as_slice(), std::slice::from_ref(&lease));
                assert!(view.read_peer_reservation("fixture", "synthetic-bound-outbound").await.unwrap().is_none());
                eprintln!("X3a: outbound reached the real claim gate before release and refused with the live local lease");
            }
        }
        let drain = owner.lifecycle.shutdown();
        tokio::pin!(drain);
        match revoker {
            B2Revoker::Cancel => assert!(owner.lifecycle.cancel(ORIGINAL_TASK).await),
            B2Revoker::Shutdown => {
                assert!(futures::poll!(&mut drain).is_pending());
                assert!(control.token.is_cancelled());
            }
            B2Revoker::Elapsed => latch_b2_elapsed(&owner, &fixture, &clock).await,
        }
        if let Some(proceed) = proceed.take() {
            assert!(faults.release_frames().is_empty());
            assert!(control.seams.completed_b2_aborts.lock().unwrap().is_empty());
            faults.pause_settle(SettleStage::BeforeProof);
            proceed.send(()).unwrap();
            while faults.settle_paused_at() != Some(SettleStage::BeforeProof) {
                tokio::task::yield_now().await;
            }
            assert_eq!(faults.unproved().as_slice(), std::slice::from_ref(&identity));
            assert!(control.seams.completed_b2_aborts.lock().unwrap().is_empty());
            assert!(
                futures::poll!(&mut recovery).is_pending(),
                "B2 abort released its serial owner before the exact reap proof"
            );
            assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 0);
            faults.resume_reap();
        }
        let recovered = match recovery_result {
            Some(result) => result,
            None => recovery.await,
        };
        assert!(matches!(recovered, Err(Error::Stopped)));
        if release_first {
            std::fs::write(root.join("original.exit"), []).unwrap();
        }
        let answer = job.wait().await.unwrap();
        let expected_frames = if release_first { std::slice::from_ref(&identity) } else { &[][..] };
        assert_eq!(
            faults.release_frames().as_slice(),
            expected_frames,
            "GD10 B2 physical release frame disagrees with the admitted revoker order",
        );
        let expected_aborts = if release_first { &[][..] } else { std::slice::from_ref(&identity) };
        assert_eq!(
            control.seams.completed_b2_aborts.lock().unwrap().as_slice(),
            expected_aborts,
            "B2 requires exactly one awaited abort of the held child before return, or zero after release",
        );
        assert!(faults.unproved().is_empty(), "original reap before returning");
        assert_eq!(
            control.seams.finish_submissions.load(Ordering::SeqCst),
            usize::from(!matches!(revoker, B2Revoker::Elapsed)),
            "X4 {revoker:?} needs one admitted local terminal settlement after the exact release/reap, or zero on elapsed stop",
        );
        assert_eq!(root.join("original.ready").exists(), release_first);
        assert!(authority.publication.upgrade().is_some(), "S3 authority dropped before ordinary completion");
        {
            let callbacks = retry.local_callbacks.lock().unwrap();
            if matches!(revoker, B2Revoker::Elapsed) {
                assert!(callbacks.is_empty(), "S3 elapsed refusal executed an ordinary finish");
            } else {
                let [(who, finished)] = callbacks.as_slice() else {
                    panic!("S3 expected one physical ordinary finish callback: {callbacks:?}");
                };
                assert_eq!(who, &caller(), "S3 physical writer caller mismatch");
                assert!(start::same_lease(finished, &lease), "S3 physical callback used a different fence");
                eprintln!("S3 physical ordinary finish: one exact callback for {}", lease.run);
            }
        }
        let binding_after = s3_binding(owner.storage.as_ref(), authority).await;
        // The restart binding records historical identity. Terminal finish
        // releases the live lease, while this original binding stays readable.
        assert_eq!(binding_after.as_ref(), Some(&bound));
        let after = owner.storage.read(caller()).await.unwrap();
        assert_eq!(after.read_intent(start_intent.id).await.unwrap().as_ref(), Some(&start_intent));
        let terminal = after.get(EntityKind::Run, &lease.run).await.unwrap().unwrap();
        let Entity::Run(terminal) = terminal.entity else { unreachable!() };
        if matches!(revoker, B2Revoker::Elapsed) {
            assert!(matches!(answer.typed(), Settled::Failed(Failure::ElapsedStopped { .. })), "{answer:?}");
            assert_eq!(terminal.status, RunStatus::Running);
            assert_eq!(after.read_lease(ORIGINAL_TASK).await.unwrap().unwrap().epoch, lease.epoch);
        } else {
            assert!(matches!(terminal.status, RunStatus::Cancelled | RunStatus::Failed), "{answer:?}, {terminal:?}");
            assert!(after.read_lease(ORIGINAL_TASK).await.unwrap().is_none());
            assert_eq!(after.read_totals().await.unwrap().runs, 1);
            let trace = settlements.lock().unwrap();
            if let Some(delivered) = trace.iter().find(|record| record.run == lease.run) {
                assert_eq!((&delivered.task, &delivered.agent, &delivered.lineage, delivered.epoch),
                    (&lease.task, &lease.agent, &lease.lineage, lease.epoch));
                assert_eq!(delivered.outcome.status, terminal.status);
            }
        }
        {
            let settlements = settlements.lock().unwrap();
            assert_eq!(
                settlements.iter().filter(|record| record.run == lease.run).count(),
                usize::from(!matches!(revoker, B2Revoker::Elapsed)),
                "X4 duplicate or missing actual settlement consumption after B2",
            );
            assert_eq!(
                settlements.iter().filter(|record| *record == &retained).count(),
                1,
                "the retained old finish has one B7 delivery after two physical callbacks",
            );
        }
        let offer = child_request(ORIGINAL_TASK);
        let scope = RequestScope::of(&caller(), &offer.key).unwrap();
        let hash = request_hash(&Dispatch {
            task: offer.task,
            agent: offer.agent,
            key: offer.key,
            explicit: offer.explicit,
        }).unwrap();
        assert_eq!(
            owner.storage.transaction(caller(), Lane::Entities, move |unit| {
                unit.check_request_key(&scope, "run.start", &hash, FixedClock::new().now_ms())
            }).await.unwrap(),
            KeyCheck::Replay(lease.run.clone()),
        );
        let live_after = after.read_lease(ORIGINAL_TASK).await.unwrap();
        let totals_after = after.read_totals().await.unwrap();
        let old_after = after.get(EntityKind::Run, &retained.run).await.unwrap().unwrap();
        drop(after);
        super::super::finish::assert_b2_late_retry(owner.storage.as_ref(), caller(), retained.clone()).await;
        let after_replay = owner.storage.read(caller()).await.unwrap();
        assert_eq!(after_replay.get(EntityKind::Run, &retained.run).await.unwrap(), Some(old_after));
        assert_eq!(after_replay.read_lease(ORIGINAL_TASK).await.unwrap(), live_after);
        assert_eq!(after_replay.read_totals().await.unwrap(), totals_after);
        assert_eq!(
            settlements.lock().unwrap().len(),
            1 + usize::from(!matches!(revoker, B2Revoker::Elapsed)),
            "post-resolution writer replay cannot deliver another B7",
        );
        assert!(spool.select_exact(retained).await.unwrap().is_none());
        eprintln!("B2 revoker={revoker:?} release_first={release_first}: recovery refused on the same runtime, exact release frames={}, terminal={:?}",
            faults.release_frames().len(), terminal.status);
        if matches!(revoker, B2Revoker::Shutdown) {
            let _ = drain.await;
        }
    }).catch_unwind();
    let result = tokio::time::timeout(HANG_GUARD, run).await;
    retry.retry_release.add_permits(1);
    if let Some(proceed) = proceed.take() {
        let _ = owner.lifecycle.cancel(ORIGINAL_TASK).await;
        let _ = proceed.send(());
    }
    if let Some(faults) = &reap_faults {
        faults.resume_reap();
    }
    std::fs::write(root.join("original.exit"), []).unwrap();
    tokio::time::timeout(HANG_GUARD, owner.lifecycle.shutdown())
        .await
        .unwrap();
    if let Some(faults) = reap_faults {
        assert!(faults.unproved().is_empty());
    }
    drop(spool);
    fixture.close(owner).await;
    assert!(
        authority.publication.upgrade().is_none(),
        "S3 publication guard retained after joined fixture close"
    );
    assert!(
        authority.owner.upgrade().is_none(),
        "S3 native authority retained after joined fixture close"
    );
    eprintln!("S3 publication guard released after joined fixture close");
    if let Err(panic) = result.expect("bounded B2 controller") {
        std::panic::resume_unwind(panic);
    }
}

struct DisposalCut {
    commit: bool,
    physical: Option<crate::container::assembly::CommitControl>,
    intent: std::sync::OnceLock<E7Completion>,
    callbacks: AtomicUsize,
    readbacks: AtomicUsize,
    entered: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
}

impl DisposalCut {
    fn new(commit: bool, physical: Option<crate::container::assembly::CommitControl>) -> Self {
        Self {
            commit,
            physical,
            intent: Default::default(),
            callbacks: Default::default(),
            readbacks: Default::default(),
            entered: Default::default(),
            release: tokio::sync::Semaphore::new(0),
        }
    }
}

struct DisposalCutStore {
    inner: Arc<dyn Storage>,
    cut: Arc<DisposalCut>,
}

struct DisposalCutWorkspace {
    inner: Arc<dyn orch_core::workspace::TaskWorkspaceManager>,
    storage: Arc<dyn Storage>,
    cut: Arc<DisposalCut>,
    clock: Arc<dyn Clock>,
}

#[async_trait::async_trait]
impl orch_core::workspace::TaskWorkspaceManager for DisposalCutWorkspace {
    async fn prepare_for_task(
        &self,
        task: &Task,
        agent: &Agent,
        config: &OrchestratorConfig,
    ) -> orch_core::Result<orch_core::workspace::LocalWorkspace> {
        self.inner.prepare_for_task(task, agent, config).await
    }

    async fn changed_files_for_task(
        &self,
        task: &str,
        branch: &str,
    ) -> orch_core::Result<Vec<String>> {
        self.inner.changed_files_for_task(task, branch).await
    }

    async fn merge_back_for_task(
        &self,
        task: &str,
        branch: &str,
    ) -> orch_core::Result<orch_core::workspace::MergeResult> {
        self.inner.merge_back_for_task(task, branch).await
    }

    async fn cleanup_for_task(&self, task: &str, branch: Option<&str>) -> orch_core::Result<()> {
        use orch_core::store::intents::IntentPayload;

        let view = self.storage.read(caller()).await.unwrap();
        let [before] = view
            .read_pending_intents(0, 2)
            .await
            .unwrap()
            .try_into()
            .expect("one pending intent in the isolated disposal fixture");
        assert_eq!(
            before.payload,
            IntentPayload::WorkspaceRemove { task: task.into() }
        );
        let done_task = view.get(EntityKind::Task, task).await.unwrap().unwrap();
        assert!(
            matches!(&done_task.entity, Entity::Task(row) if row.status == TaskStatus::Done
            && row.proof.as_ref().and_then(|proof| proof.branch.as_deref()) == branch)
        );
        assert!(view.read_lease(task).await.unwrap().is_none());
        drop(view);
        let mut after = before.clone();
        after.done_at = Some(self.clock.now_ms());
        if let Some(expected) = self.cut.intent.get() {
            assert_eq!(
                (&before, &after, &done_task),
                (&expected.before, &expected.after, &expected.done_task)
            );
        } else {
            assert!(
                self.cut
                    .intent
                    .set(E7Completion {
                        before,
                        after,
                        done_task
                    })
                    .is_ok()
            );
        }
        self.inner.cleanup_for_task(task, branch).await
    }
}

fn install_disposal_cut(deps: &mut Dependencies, cut: Arc<DisposalCut>) {
    deps.workspace = Arc::new(DisposalCutWorkspace {
        inner: deps.workspace.clone(),
        storage: deps.storage.clone(),
        clock: deps.clock.clone(),
        cut: cut.clone(),
    });
    deps.storage = Arc::new(DisposalCutStore {
        inner: deps.storage.clone(),
        cut,
    });
}

struct DisposalCutEvidence {
    inner: Arc<dyn CommitEvidence>,
    cut: Arc<DisposalCut>,
    selected: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl CommitEvidence for DisposalCutEvidence {
    async fn committed(&self, snapshot: &dyn ReadSnapshot) -> orch_core::store::Result<bool> {
        if !self.selected.load(Ordering::Acquire) {
            return self.inner.committed(snapshot).await;
        }
        assert_eq!(snapshot.caller(), &caller());
        self.cut.readbacks.fetch_add(1, Ordering::SeqCst);
        self.cut.entered.notify_one();
        self.cut.release.acquire().await.unwrap().forget();
        let confirmed = self.inner.committed(snapshot).await?;
        assert_eq!(confirmed, self.cut.commit);
        Ok(confirmed)
    }
}

#[async_trait::async_trait]
impl Storage for DisposalCutStore {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }

    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        self.inner.write(caller, lane, work).await
    }

    async fn write_daemon_owned(
        &self,
        who: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        let cut = self.cut.clone();
        let selected = Arc::new(AtomicBool::new(false));
        let evidence = Arc::new(DisposalCutEvidence {
            inner: evidence,
            cut: cut.clone(),
            selected: selected.clone(),
        });
        let owner = who == caller();
        let work = Box::new(move |unit: &mut dyn orch_core::store::UnitOfWork| {
            use orch_core::store::intents::IntentPayload;

            let Some(intent) = cut.intent.get().filter(|_| owner) else {
                return work(unit);
            };
            let IntentPayload::WorkspaceRemove { task } = &intent.before.payload else {
                unreachable!()
            };
            let before = unit.get_intent(intent.before.id)?.as_ref() == Some(&intent.before)
                && unit.get_lease(task)?.is_none()
                && unit.get(EntityKind::Task, task)?.as_ref() == Some(&intent.done_task);
            work(unit)?;
            if before
                && unit.get_intent(intent.after.id)?.as_ref() == Some(&intent.after)
                && unit.get_lease(task)?.is_none()
                && unit.get(EntityKind::Task, task)?.as_ref() == Some(&intent.done_task)
                && cut.callbacks.fetch_add(1, Ordering::SeqCst) == 0
            {
                if let Some(physical) = &cut.physical {
                    let fault = if cut.commit {
                        crate::container::assembly::CommitFault::CommittedUnknown
                    } else {
                        crate::container::assembly::CommitFault::RolledBackUnknown
                    };
                    physical.arm(fault).unwrap();
                }
                selected.store(true, Ordering::Release);
                if cut.physical.is_none() && !cut.commit {
                    return Err(StoreError::Backend(orch_core::Error::other(
                        "scripted file intent rollback before publication",
                    )));
                }
            }
            Ok(())
        });
        let result = self
            .inner
            .write_daemon_owned(who.clone(), lane, work, evidence.clone())
            .await;
        if self.cut.physical.is_none() && evidence.selected.load(Ordering::Acquire) {
            assert_eq!(result.is_ok(), self.cut.commit);
            let readback = self.inner.read(who).await?;
            assert_eq!(
                evidence.committed(readback.as_ref()).await?,
                self.cut.commit
            );
        }
        result
    }
}

#[tokio::test]
async fn join_d3a_common_port_confirms_the_exact_completed_intent() {
    bound_disposal_cut(true).await;
    file_disposal_cut(true).await;
}

#[tokio::test]
async fn join_d3b_common_port_retries_the_exact_open_intent_after_absence() {
    bound_disposal_cut(false).await;
    file_disposal_cut(false).await;
}

#[tokio::test]
async fn join_d3b_file_retries_after_durable_absence() {
    file_disposal_cut(false).await;
}

async fn bound_disposal_cut(commit: bool) {
    use futures::FutureExt;
    use std::panic::AssertUnwindSafe;

    let fixture = BoundFixture::new();
    fixture.init_git();
    // The construction exposes the existing writer control before it calls
    // new_bound. Receive it in that one construction's dependency decorator.
    let (send, faults) = std::sync::mpsc::channel();
    let cut = Arc::new(std::sync::OnceLock::new());
    *fixture.probe.install.lock().unwrap() = Some(Box::new({
        let cut = cut.clone();
        move |deps, spool| {
            let selected = Arc::new(DisposalCut::new(commit, Some(faults.try_recv().unwrap())));
            install_disposal_cut(deps, selected.clone());
            assert!(cut.set(selected).is_ok());
            spool
        }
    }));
    let owner = fixture
        .build_with_fault_sender(
            None,
            crate::container::assembly::ElapsedSeam::default(),
            send,
        )
        .await;
    let cut = cut.get().unwrap().clone();
    let result = tokio::time::timeout(
        HANG_GUARD,
        AssertUnwindSafe(at_bound_runtime(&owner.lifecycle, &fixture.probe, {
            let cut = cut.clone();
            move |runtime, send| {
                Box::pin(async move {
                    audit_disposal_cut(runtime, cut).await;
                    let _ = send.send(());
                })
            }
        }))
        .catch_unwind(),
    )
    .await;
    cut.release.add_permits(1);
    owner.lifecycle.shutdown().await;
    fixture.close(owner).await;
    if let Err(panic) = result.expect("native completion evidence deadline") {
        std::panic::resume_unwind(panic);
    }
}

async fn file_disposal_cut(commit: bool) {
    use futures::FutureExt;
    use std::panic::AssertUnwindSafe;

    let fixture = BoundFixture::new();
    fixture.init_git();
    let file = Fixture::new("file").await;
    let cut = Arc::new(DisposalCut::new(commit, None));
    let mut deps = elapsed_stop::dependencies_for(&file, fixture.root.path()).await;
    // The synthetic FileStorage session uses the same settlement and disposal
    // owner as the native arm. It has its own checked worktree and real spool.
    let lineage = file
        .storage
        .transaction(caller(), Lane::Claims, |unit| {
            let ClaimOutcome::Granted(lease) = unit.claim_lease(
                &NewLease {
                    task: "lineage".into(),
                    agent: "lineage".into(),
                    run: "lineage".into(),
                },
                0,
            )?
            else {
                unreachable!()
            };
            unit.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
            Ok(lease.lineage)
        })
        .await
        .unwrap();
    install_disposal_cut(&mut deps, cut.clone());
    let spool = crate::orchestrator::lifecycle_v2::finish::disposal_test_spool(&file).await;
    let runtime = Runtime::new(deps, spool, lineage).unwrap();
    let result = tokio::time::timeout(
        HANG_GUARD,
        AssertUnwindSafe(audit_disposal_cut(&runtime, cut.clone())).catch_unwind(),
    )
    .await;
    cut.release.add_permits(1);
    runtime.shutdown().await;
    if let Err(panic) = result.expect("file completion evidence deadline") {
        std::panic::resume_unwind(panic);
    }
}

async fn audit_disposal_cut(runtime: &Runtime, cut: Arc<DisposalCut>) {
    use super::super::finish::owner::FinishEvent;

    let StagedWorkspaceFinish {
        record,
        lease,
        path,
        branch,
        ..
    } = stage_workspace_finish(&runtime.deps, "run_join_d3", "tsk_join_d3", "agt_join_d3").await;
    assert!(path.is_dir());
    let storage = runtime.deps.storage.clone();
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    *runtime.finish.finish_observer.lock().unwrap() = Some(Box::new({
        let events = events.clone();
        move |event| events.lock().unwrap().push(event)
    }));
    let effects = Ok(super::super::completion::Effects {
        branch,
        approved: true,
        remove: true,
    });
    let settle = settle_completed(
        &runtime.deps,
        &runtime.finish,
        &runtime.continuations.disposals,
        lease.clone(),
        effects,
        record.clone(),
        Collector::default(),
    );
    let observe = async {
        cut.entered.notified().await;
        let intent = cut.intent.get().unwrap();
        assert!(!path.exists());
        assert!(
            runtime
                .continuations
                .disposals
                .holds(&lease, &intent.before)
        );
        assert_eq!(
            runtime.finish.workspace_intent(&record.run).await.as_ref(),
            Some(&intent.before),
            "D3 must retain the exact Owner ticket while B9 evidence is still pending"
        );
        let snapshot = storage.read(caller()).await.unwrap();
        let expected = if cut.commit {
            &intent.after
        } else {
            &intent.before
        };
        assert_eq!(
            snapshot.read_intent(expected.id).await.unwrap().as_ref(),
            Some(expected)
        );
        assert!(snapshot.read_lease(&record.task).await.unwrap().is_none());
        assert_eq!(cut.callbacks.load(Ordering::SeqCst), 1);
        assert!(
            !events
                .lock()
                .unwrap()
                .iter()
                .any(|event| matches!(event, FinishEvent::Forgot(..)))
        );
        cut.release.add_permits(1);
    };
    let (settled, ()) = tokio::join!(settle, observe);
    assert!(
        matches!(settled, Ok(Outcome::Finished(Disposition::Committed))),
        "{settled:?}"
    );
    let completed = &cut.intent.get().unwrap().after;
    assert_eq!(
        storage
            .read(caller())
            .await
            .unwrap()
            .read_intent(completed.id)
            .await
            .unwrap()
            .as_ref(),
        Some(completed),
        "D3 cannot report success or forget with the exact durable intent still open"
    );
    assert_eq!(
        cut.callbacks.load(Ordering::SeqCst),
        if cut.commit { 1 } else { 2 }
    );
    assert_eq!(cut.readbacks.load(Ordering::SeqCst), 1);
    assert!(!runtime.continuations.disposals.pending());
    assert!(runtime.finish.workspace_intent(&record.run).await.is_none());
    assert!(matches!(events.lock().unwrap().as_slice(), [
        FinishEvent::Published(_), FinishEvent::SettlementConsumed(_), FinishEvent::Ack(_, Ok(())),
        FinishEvent::CoordinatorReturn(_, Ok(Disposition::Committed)), FinishEvent::Forgot(run, id),
    ] if run == &record.run && *id == completed.id));
    eprintln!(
        "D3 commit={} backend={}: exact intent completed once; callbacks={}",
        cut.commit,
        if cut.physical.is_some() {
            "physical SQLite"
        } else {
            "FileStorage simulation"
        },
        cut.callbacks.load(Ordering::SeqCst)
    );
}

struct X6Finish {
    writer: std::sync::OnceLock<crate::container::assembly::CommitControl>,
    record: std::sync::OnceLock<FinishRecord>,
    executions: AtomicUsize,
    readback: tokio::sync::Notify,
    confirm: tokio::sync::Semaphore,
}

impl X6Finish {
    fn new() -> Self {
        Self {
            writer: Default::default(),
            record: Default::default(),
            executions: Default::default(),
            readback: Default::default(),
            confirm: tokio::sync::Semaphore::new(0),
        }
    }
}

struct X6FinishStore {
    inner: Arc<dyn Storage>,
    cut: Arc<X6Finish>,
    intent_read: Arc<std::sync::Mutex<Option<Arc<regressions::X6IntentRead>>>>,
}

struct X6FinishEvidence {
    inner: Arc<dyn CommitEvidence>,
    cut: Arc<X6Finish>,
    selected: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl CommitEvidence for X6FinishEvidence {
    async fn committed(&self, view: &dyn ReadSnapshot) -> orch_core::store::Result<bool> {
        if self.selected.load(Ordering::Acquire) {
            assert_eq!(view.caller(), &caller());
            self.cut.readback.notify_one();
            self.cut.confirm.acquire().await.unwrap().forget();
            let confirmed = self.inner.committed(view).await?;
            assert!(!confirmed, "X6 must prove absence before finish retry");
            return Ok(confirmed);
        }
        self.inner.committed(view).await
    }
}

#[async_trait::async_trait]
impl Storage for X6FinishStore {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        let view = self.inner.read(caller).await?;
        let selected = self.intent_read.lock().unwrap().take();
        Ok(match selected {
            Some(selected) => selected.wrap(view),
            None => view,
        })
    }

    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        self.inner.write(caller, lane, work).await
    }

    async fn write_daemon_owned(
        &self,
        who: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        let cut = self.cut.clone();
        let selected = Arc::new(AtomicBool::new(false));
        let evidence = Arc::new(X6FinishEvidence {
            inner: evidence,
            cut: cut.clone(),
            selected: selected.clone(),
        });
        let eligible = who == caller() && lane == Lane::Entities;
        self.inner.write_daemon_owned(who, lane, Box::new(move |unit| {
            let Some(wanted) = cut.record.get().filter(|_| eligible) else {
                return work(unit);
            };
            let (lease, run, task) = (
                unit.get_lease(&wanted.task)?,
                unit.get(EntityKind::Run, &wanted.run)?,
                unit.get(EntityKind::Task, &wanted.task)?,
            );
            let target = lease.is_some_and(|lease| {
                (lease.task, lease.agent, lease.run, lease.lineage, lease.epoch)
                    == (wanted.task.clone(), wanted.agent.clone(), wanted.run.clone(), wanted.lineage.clone(), wanted.epoch)
            }) && matches!(&run, Some(row) if matches!(&row.entity, Entity::Run(run)
                if run.status == RunStatus::Running && run.task_id == wanted.task && run.agent_id == wanted.agent))
                && matches!(&task, Some(row) if matches!(&row.entity, Entity::Task(task)
                    if task.status == TaskStatus::InProgress && task.proof.as_ref().is_some_and(|proof| proof.branch.is_some())));
            work(unit)?;
            if target {
                let after_run = unit.get(EntityKind::Run, &wanted.run)?.unwrap();
                let after_task = unit.get(EntityKind::Task, &wanted.task)?.unwrap();
                assert_eq!(after_run.revision, run.unwrap().revision.next().unwrap());
                assert_eq!(after_task.revision, task.unwrap().revision.next().unwrap());
                assert!(matches!(after_run.entity, Entity::Run(run) if run.status == wanted.outcome.status
                    && run.task_id == wanted.task && run.agent_id == wanted.agent));
                assert!(matches!(after_task.entity, Entity::Task(task) if task.status == TaskStatus::Done));
                assert!(unit.get_lease(&wanted.task)?.is_none());
                if cut.executions.fetch_add(1, Ordering::SeqCst) == 0 {
                    cut.writer.get().unwrap().arm(crate::container::assembly::CommitFault::RolledBackUnknown).unwrap();
                    selected.store(true, Ordering::Release);
                }
            }
            Ok(())
        }), evidence).await
    }
}

async fn x6_start_rows(
    view: &dyn ReadSnapshot,
    claim: &Lease,
    intent: u64,
) -> (
    Option<Record>,
    Option<Lease>,
    Option<orch_core::store::intents::Intent>,
    Option<Record>,
    Option<Record>,
) {
    (
        view.get(EntityKind::Run, &claim.run).await.unwrap(),
        view.read_lease(&claim.task).await.unwrap(),
        view.read_intent(intent).await.unwrap(),
        view.get(EntityKind::Task, &claim.task).await.unwrap(),
        view.get(EntityKind::Agent, &claim.agent).await.unwrap(),
    )
}

#[tokio::test]
async fn bound_x6_rejects_durable_run_revision() {
    bound_c0_case(
        false,
        true,
        None,
        true,
        C0Completion::RejectedStart(X6StartChange::RunRevision),
    )
    .await;
}

#[tokio::test]
async fn bound_x6_rejects_durable_process_start() {
    bound_c0_case(
        false,
        true,
        None,
        true,
        C0Completion::RejectedStart(X6StartChange::ProcessStart),
    )
    .await;
}

#[tokio::test]
async fn bound_x6_rejects_durable_lease_revocation() {
    bound_c0_case(
        false,
        true,
        None,
        true,
        C0Completion::RejectedStart(X6StartChange::Lease),
    )
    .await;
}

#[tokio::test]
async fn bound_x6_rejects_durable_intent_disappearance() {
    bound_c0_case(
        false,
        true,
        None,
        true,
        C0Completion::RejectedStart(X6StartChange::Intent),
    )
    .await;
}

#[tokio::test]
async fn bound_x6_rejects_durable_task_receipt() {
    bound_c0_case(
        false,
        true,
        None,
        true,
        C0Completion::RejectedStart(X6StartChange::Task),
    )
    .await;
}

#[tokio::test]
async fn bound_x6_rejects_durable_agent_receipt() {
    bound_c0_case(
        false,
        true,
        None,
        true,
        C0Completion::RejectedStart(X6StartChange::Agent),
    )
    .await;
}

async fn bound_x6_intent_response(response: X6IntentResponse) {
    bound_c0_case(
        false,
        true,
        None,
        true,
        C0Completion::ReadStartIntent(response),
    )
    .await;
}

#[tokio::test]
async fn bound_x6_present_intent_matched() {
    bound_x6_intent_response(X6IntentResponse::Matched).await;
}

#[tokio::test]
async fn bound_x6_present_intent_payload() {
    bound_x6_intent_response(X6IntentResponse::Payload).await;
}

#[tokio::test]
async fn bound_x6_present_intent_identity() {
    bound_x6_intent_response(X6IntentResponse::Identity).await;
}

#[tokio::test]
async fn bound_x6_present_intent_created_at() {
    bound_x6_intent_response(X6IntentResponse::CreatedAt).await;
}

#[tokio::test]
async fn bound_x6_present_intent_done_at() {
    bound_x6_intent_response(X6IntentResponse::DoneAt).await;
}

#[tokio::test]
async fn bound_x6_reconciles_running_then_retries_only_the_absent_finish() {
    bound_c0(false, true, None, true).await;
}

mod peer_contest {
    use super::*;
    use crate::{
        orchestrator::lifecycle_v2::outbound::{Dispatched, Request},
        peer_facade::runtime::{Error as PeerError, Phase},
    };
    use futures::FutureExt;
    use orch_core::{
        remote::{
            RemoteBridge, RemoteExecuteHandle, RemoteExecutionAuthority, RemoteOutcome,
            RemoteRunEvent, RemoteSubmit,
        },
        store::leases::restart::{
            ExecutionIdentity, KnownPeerClosure, PeerAuthority, PeerReservation,
            PeerReservationState, PeerTransition,
        },
    };
    use std::{panic::AssertUnwindSafe, sync::Mutex as StdMutex};
    use tokio::sync::{Notify, Semaphore, mpsc};

    const ALIAS: &str = "fixture";
    const WORKER: &str = "synthetic-worker";
    const AGENT: &str = "remote-fixture";

    struct Transport {
        controller: String,
        issuer: Box<dyn PeerAuthority>,
        link: StdMutex<Option<Box<dyn orch_core::store::leases::restart::PeerLink>>>,
        pin: StdMutex<Option<String>>,
        submitted: StdMutex<Vec<RemoteSubmit>>,
        events: StdMutex<Option<mpsc::UnboundedSender<RemoteRunEvent>>>,
        crossed: AtomicBool,
        attached: Notify,
        attach_release: Semaphore,
        terminal_queries: StdMutex<Vec<PeerTransition>>,
        acknowledgements: StdMutex<Vec<PeerReservation>>,
        fail_ack: AtomicBool,
        ack_failed: AtomicUsize,
        fail_attachments: AtomicBool,
        cancellations: StdMutex<Vec<(String, String)>>,
        terminal_outcome: StdMutex<Option<RemoteOutcome>>,
    }

    #[async_trait::async_trait]
    impl RemoteBridge for Transport {
        fn submit(&self, _: RemoteSubmit) -> orch_core::Result<RemoteExecuteHandle> {
            panic!("fixture only accepts the native original Submit");
        }

        async fn cancel(&self, alias: &str, key: &str) -> orch_core::Result<()> {
            assert_eq!(alias, ALIAS);
            assert_eq!(self.pin.lock().unwrap().as_deref(), Some(key));
            self.cancellations
                .lock()
                .unwrap()
                .push((alias.into(), key.into()));
            Ok(())
        }

        async fn send_msg(&self, _: &str, _: &orch_domain::Message) -> orch_core::Result<()> {
            panic!("this fixture has no message sender");
        }
    }

    #[async_trait::async_trait]
    impl RemoteExecutionAuthority for Transport {
        fn preflight_original(&self, request: &RemoteSubmit) -> orch_core::Result<()> {
            assert_eq!(
                (request.alias.as_str(), request.agent_id.as_str()),
                (ALIAS, AGENT)
            );
            assert!(!request.prompt.is_empty());
            Ok(())
        }

        fn pin_selected(&self, alias: &str, key: &str, worker: &str) -> orch_core::Result<()> {
            assert_eq!((alias, worker), (ALIAS, WORKER));
            assert!(self.pin.lock().unwrap().replace(key.into()).is_none());
            Ok(())
        }

        fn submit_original(&self, request: RemoteSubmit) -> orch_core::Result<RemoteExecuteHandle> {
            assert_eq!(
                self.pin.lock().unwrap().as_deref(),
                Some(request.exec_key.as_str())
            );
            let (sender, events) = mpsc::unbounded_channel();
            assert!(self.events.lock().unwrap().replace(sender).is_none());
            self.submitted.lock().unwrap().push(request);
            Ok(RemoteExecuteHandle {
                pid: 0,
                events: Box::pin(futures::stream::unfold(events, |mut events| async move {
                    events.recv().await.map(|event| (event, events))
                })),
            })
        }

        fn original_binding(&self, alias: &str, key: &str) -> orch_core::Result<ExecutionIdentity> {
            assert_eq!(alias, ALIAS);
            assert_eq!(self.pin.lock().unwrap().as_deref(), Some(key));
            Ok(ExecutionIdentity::PeerV2 {
                controller_id: self.controller.clone(),
                alias: alias.into(),
                execution_key: if self.crossed.load(Ordering::SeqCst) {
                    "other-fixture-run".into()
                } else {
                    key.into()
                },
                worker_task_id: "tsk_synthetic_mirror".into(),
                session: format!("worker:{}", "n".repeat(32)),
            })
        }

        async fn observe(&self, transition: PeerTransition) -> orch_core::Result<()> {
            let mut link = self.link.lock().unwrap();
            let link = link.get_or_insert_with(|| self.issuer.link(ALIAS).unwrap());
            link.challenge(transition).unwrap().confirm().unwrap();
            Ok(())
        }

        async fn observe_terminal(
            &self,
            transition: PeerTransition,
        ) -> orch_core::Result<Arc<RemoteOutcome>> {
            self.terminal_queries
                .lock()
                .unwrap()
                .push(transition.clone());
            let challenge = self
                .link
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .challenge(transition)
                .unwrap();
            self.attached.notify_one();
            self.attach_release.acquire().await.unwrap().forget();
            if self.fail_attachments.load(Ordering::SeqCst) {
                return Err(orch_core::Error::other("synthetic terminal Attach failure"));
            }
            let outcome = self
                .terminal_outcome
                .lock()
                .unwrap()
                .clone()
                .unwrap_or_else(|| RemoteOutcome::Succeeded {
                    summary: "confirmed peer result".into(),
                    files_changed: vec![],
                    branch: None,
                    review_results: None,
                    tokens: None,
                });
            Ok(challenge.confirm_terminal(outcome).unwrap())
        }

        fn acknowledge_closed(&self, closure: &KnownPeerClosure) -> orch_core::Result<()> {
            self.acknowledgements
                .lock()
                .unwrap()
                .push(closure.reservation().clone());
            if self.fail_ack.load(Ordering::SeqCst) {
                self.ack_failed.fetch_add(1, Ordering::SeqCst);
                return Err(orch_core::Error::other(
                    "synthetic closure acknowledgement failure",
                ));
            }
            self.events.lock().unwrap().take();
            Ok(())
        }
    }

    async fn install_transport(
        owner: &crate::container::assembly::Inactive,
        controller: String,
    ) -> Arc<Transport> {
        let transport = Arc::new(Transport {
            controller,
            issuer: owner.peer.take_issuer().unwrap(),
            link: Default::default(),
            pin: Default::default(),
            submitted: Default::default(),
            events: Default::default(),
            crossed: Default::default(),
            attached: Default::default(),
            attach_release: Semaphore::new(0),
            terminal_queries: Default::default(),
            acknowledgements: Default::default(),
            fail_ack: Default::default(),
            ack_failed: Default::default(),
            fail_attachments: Default::default(),
            cancellations: Default::default(),
            terminal_outcome: Default::default(),
        });
        assert!(owner.peer.prepare().await.unwrap().is_empty());
        owner
            .peer
            .install(transport.clone(), transport.clone(), vec![])
            .unwrap();
        transport
    }

    fn assert_x3a_transcript(released: bool, answered: bool, submits: usize) {
        assert!(
            released || !answered,
            "X3a refusal preceded local B2 release"
        );
        assert_eq!(submits, 0, "X3a GD8 recorded an unauthorized peer Submit");
    }

    async fn assert_x3a_only_local(view: &dyn ReadSnapshot, original: &Record, lease: &Lease) {
        let runs = rows(
            view,
            Filter::Runs {
                task: None,
                agent: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(&runs, std::slice::from_ref(original));
        assert_eq!(
            view.read_leases().await.unwrap().as_slice(),
            std::slice::from_ref(lease)
        );
        assert!(
            view.read_peer_reservation(ALIAS, &lease.run)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn bound_x3a_local_first_refuses_after_b2_with_no_peer_submit() {
        use crate::container::held_launch::HoldGate;

        let fixture = BoundFixture::new();
        let root = fixture.root.path();
        let directory = regressions::BoundPeerDirectory::publish(root, ALIAS, WORKER, AGENT).await;
        let (gate, mut held) = HoldGate::new();
        let (owner, _) = fixture.build(Some(gate)).await;
        let transport = install_transport(&owner, directory.peer_id().await).await;
        seed_bound_children(owner.storage.as_ref()).await;
        let (ready, b2) = oneshot::channel();
        let (proceed, wait) = oneshot::channel();
        let mut proceed = Some(proceed);
        fixture.probe.controls.lock().unwrap().insert(
            ORIGINAL_TASK.into(),
            Box::new(move |control| {
                *control.seams.before_release.lock().unwrap() = Some((ready, wait));
            }),
        );

        let scenario = AssertUnwindSafe(async {
            let job = owner.lifecycle.dispatch(child_request(ORIGINAL_TASK)).await.unwrap();
            let ack = held.recv().await.unwrap();
            let identity = ack.identity.clone();
            let faults = ack.reap_faults();
            ack.proceed();
            b2.await.unwrap();

            let remote = Request {
                task: ORIGINAL_TASK.into(),
                agent: format!("{AGENT}@{ALIAS}"),
                key: "joined-x3a-local-first".into(),
                explicit: false,
            };
            let (arrive, mut arrived) = oneshot::channel();
            *fixture.probe.claim_wait.lock().unwrap() = Some(arrive);
            let outbound = owner.outbound.dispatch(remote.clone());
            tokio::pin!(outbound);
            loop {
                let polled = futures::poll!(&mut outbound);
                let submits = transport.submitted.lock().unwrap().len();
                assert_x3a_transcript(false, polled.is_ready(), submits);
                match arrived.try_recv() {
                    Ok(()) => break,
                    Err(oneshot::error::TryRecvError::Empty) => tokio::task::yield_now().await,
                    Err(error) => panic!("X3a outbound claim observer closed: {error}"),
                }
            }
            assert!(faults.release_frames().is_empty());
            let view = owner.storage.read(caller()).await.unwrap();
            let lease = view.read_lease(ORIGINAL_TASK).await.unwrap().unwrap();
            let running = view.get(EntityKind::Run, &lease.run).await.unwrap().unwrap();
            assert!(matches!(&running.entity, Entity::Run(run) if run.status == RunStatus::Running
                && run.pid == Some(identity.pid) && run.process_start.as_deref() == Some(identity.start.as_str())));
            assert_x3a_only_local(view.as_ref(), &running, &lease).await;
            drop(view);
            eprintln!("X3a original local held at B2, actual outbound reached serial with zero reservation and Submit");

            proceed.take().unwrap().send(()).unwrap();
            marker(root, "original.ready", b"ready").await;
            let answer = outbound.await.unwrap();
            assert_eq!(answer, Dispatched::Blocked("unavailable"));
            assert_eq!(faults.release_frames(), [identity]);
            let view = owner.storage.read(caller()).await.unwrap();
            assert_x3a_only_local(view.as_ref(), &running, &lease).await;
            assert!(transport.pin.lock().unwrap().is_none());
            assert_x3a_transcript(true, true, transport.submitted.lock().unwrap().len());
            drop(view);
            let scope = orch_core::store::request_keys::RequestScope::of(&caller(), &remote.key).unwrap();
            let digest = request_hash(&Dispatch {
                task: remote.task,
                agent: remote.agent,
                key: remote.key,
                explicit: remote.explicit,
            }).unwrap();
            assert_eq!(
                owner.storage.transaction(caller(), Lane::Entities, move |unit| {
                    unit.check_request_key(&scope, "run.start", &digest, FixedClock::new().now_ms())
                }).await.unwrap(),
                orch_core::store::request_keys::KeyCheck::New,
                "X3a refused outbound must leave its original request key fresh",
            );
            eprintln!("X3a actual typed refusal after release, original lease retained, zero peer Submit");

            std::fs::write(root.join("original.exit"), []).unwrap();
            let result = job.wait().await.unwrap();
            assert!(!result.failed() && !result.blocked(), "{result:?}");
            assert!(faults.unproved().is_empty());
        }).catch_unwind();
        let result = tokio::time::timeout(HANG_GUARD, scenario).await;
        if let Some(proceed) = proceed {
            let _ = owner.lifecycle.cancel(ORIGINAL_TASK).await;
            let _ = proceed.send(());
        }
        std::fs::write(root.join("original.exit"), []).unwrap();
        tokio::time::timeout(HANG_GUARD, owner.lifecycle.shutdown())
            .await
            .unwrap();
        owner.peer.shutdown().await;
        drop(transport);
        directory.close().await;
        fixture.close(owner).await;
        if let Err(panic) = result.expect("X3a controller watchdog") {
            std::panic::resume_unwind(panic);
        }
    }

    #[tokio::test]
    async fn bound_x3b_held_peer_attach_refuses_local_and_replays_exact_close() {
        bound_peer_contest(None).await;
    }

    #[tokio::test]
    async fn bound_b2_peer_close_reaches_writer_while_local_release_is_held() {
        bound_peer_contest(Some((B2Revoker::Cancel, false))).await;
    }

    #[tokio::test]
    async fn bound_b2_local_release_precedes_independent_peer_close() {
        bound_peer_contest(Some((B2Revoker::Cancel, true))).await;
    }

    #[tokio::test]
    async fn bound_b2_peer_close_then_shutdown_refuses_local_release() {
        bound_peer_contest(Some((B2Revoker::Shutdown, false))).await;
    }

    #[tokio::test]
    async fn bound_b2_local_release_precedes_peer_close_then_shutdown() {
        bound_peer_contest(Some((B2Revoker::Shutdown, true))).await;
    }

    #[tokio::test]
    async fn bound_b2_peer_close_then_elapsed_refuses_local_release() {
        bound_peer_contest(Some((B2Revoker::Elapsed, false))).await;
    }

    #[tokio::test]
    async fn bound_b2_local_release_precedes_peer_close_then_elapsed() {
        bound_peer_contest(Some((B2Revoker::Elapsed, true))).await;
    }

    struct PeerB2<'a> {
        hold: &'a mut mpsc::UnboundedReceiver<crate::container::held_launch::HoldAck>,
        writer: &'a crate::container::assembly::CommitControl,
        revoker: B2Revoker,
        release_first: bool,
        clock: Arc<std::sync::atomic::AtomicU64>,
    }

    #[derive(Clone, Copy)]
    enum PeerTail {
        LostResult,
        FailedAck,
        FailedAttach,
        FailedAttachThenCancel,
    }

    #[tokio::test]
    async fn bound_peer_terminal_survives_lost_result_and_interrupted_drain() {
        bound_peer_scenario(None, Some(PeerTail::LostResult)).await;
    }

    #[tokio::test]
    async fn bound_peer_terminal_keeps_primary_close_across_secondary_ack_error() {
        bound_peer_scenario(None, Some(PeerTail::FailedAck)).await;
    }

    #[tokio::test]
    async fn bound_peer_failed_terminal_attach_retains_the_owned_error() {
        bound_peer_scenario(None, Some(PeerTail::FailedAttach)).await;
    }

    #[tokio::test]
    async fn bound_peer_failed_attach_then_cancellation_and_failed_ack_keep_exact_close() {
        bound_peer_scenario(None, Some(PeerTail::FailedAttachThenCancel)).await;
    }

    async fn bound_peer_contest(order: Option<(B2Revoker, bool)>) {
        bound_peer_scenario(order, None).await;
    }

    async fn bound_peer_scenario(order: Option<(B2Revoker, bool)>, tail: Option<PeerTail>) {
        use crate::container::held_launch::HoldGate;

        let fixture = BoundFixture::new();
        let canary = fixture.root.path().join("peer-owner-canary");
        std::fs::write(&canary, b"peer owner retained").unwrap();
        let directory =
            regressions::BoundPeerDirectory::publish(fixture.root.path(), ALIAS, WORKER, AGENT)
                .await;
        let (gate, mut hold) = HoldGate::new();
        let clock = Arc::new(std::sync::atomic::AtomicU64::new(1_000));
        let (owner, writer) = fixture
            .build_with_elapsed(order.map(|_| gate), b2_elapsed(clock.clone()))
            .await;
        seed_bound_children(owner.storage.as_ref()).await;
        let transport = install_transport(&owner, directory.peer_id().await).await;
        let b2 = order.map(|(revoker, release_first)| PeerB2 {
            hold: &mut hold,
            writer: &writer,
            revoker,
            release_first,
            clock,
        });
        let scenario =
            AssertUnwindSafe(contest(&fixture, &owner, &transport, b2, tail)).catch_unwind();
        let result = tokio::time::timeout(HANG_GUARD, scenario).await;
        transport.attach_release.add_permits(1);
        owner.peer.shutdown().await;
        std::fs::write(fixture.root.path().join("competitor.exit"), []).unwrap();
        owner.lifecycle.shutdown().await;
        let remaining_transport = Arc::downgrade(&transport);
        assert_eq!(
            Arc::strong_count(&transport),
            1,
            "only the fixture still owns transport after the joined drain"
        );
        drop(transport);
        assert!(
            remaining_transport.upgrade().is_none(),
            "peer transport retained past its joined shutdown"
        );
        directory.close().await;
        assert_eq!(std::fs::read(&canary).unwrap(), b"peer owner retained");
        fixture.close(owner).await;
        if let Err(panic) = result.expect("peer-first watchdog") {
            std::panic::resume_unwind(panic);
        }
    }

    async fn contest(
        fixture: &BoundFixture,
        owner: &crate::container::assembly::Inactive,
        transport: &Transport,
        b2: Option<PeerB2<'_>>,
        tail: Option<PeerTail>,
    ) {
        let b2_test = b2.is_some();
        let remote = Request {
            task: ORIGINAL_TASK.into(),
            agent: format!("{AGENT}@{ALIAS}"),
            key: "joined-peer-first".into(),
            explicit: false,
        };
        let sent = owner.outbound.dispatch(remote.clone()).await.unwrap();
        let Dispatched::Submitted {
            task,
            run,
            agent,
            alias,
            epoch,
        } = sent
        else {
            panic!("expected the original submission, got {sent:?}");
        };
        assert_eq!(
            (&task, &agent, alias.as_str()),
            (&remote.task, &remote.agent, ALIAS)
        );
        let storage = owner.storage.as_ref();
        let view = storage.read(caller()).await.unwrap();
        let row = view
            .read_peer_reservation(ALIAS, &run)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.state, PeerReservationState::Uncertain);
        let reservation = row.reservation;
        assert_eq!(reservation.controller_id, transport.controller);
        assert_eq!(reservation.execution_key, run);
        assert_eq!(reservation.lease.epoch, epoch);
        assert_eq!(
            view.read_leases().await.unwrap().as_slice(),
            std::slice::from_ref(&reservation.lease)
        );
        assert!(view.get(EntityKind::Agent, &agent).await.unwrap().is_none());
        let task_before = view.get(EntityKind::Task, &task).await.unwrap();
        let run_before = view.get(EntityKind::Run, &run).await.unwrap();
        assert!(
            matches!(run_before.as_ref().map(|r| &r.entity), Some(Entity::Run(r)) if r.pid.is_none() && r.agent_id == agent)
        );
        drop(view);
        assert!(matches!(
            owner
                .peer
                .bind(reservation.clone())
                .unwrap()
                .wait()
                .await
                .unwrap()
                .as_ref(),
            Ok(Phase::Bound)
        ));

        let mut record = bound_finish_record(&reservation.lease);
        record.result = Some("unconfirmed hint".into());
        transport
            .events
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .send(RemoteRunEvent::terminal_hint(
                record.outcome.finished_at.clone(),
            ))
            .unwrap();
        assert!(
            owner
                .peer
                .next(ALIAS, &run)
                .await
                .unwrap()
                .unwrap()
                .is_terminal_hint()
        );
        let config = OrchestratorConfig::default();
        transport.crossed.store(true, Ordering::SeqCst);
        let wrong = owner
            .peer
            .settle(reservation.clone(), record.clone(), &config.scheduling)
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(
            matches!(wrong.as_ref(), Err(PeerError::Association)),
            "X3b pre-close association refusal: {wrong:?}"
        );
        assert!(transport.terminal_queries.lock().unwrap().is_empty());
        assert!(transport.acknowledgements.lock().unwrap().is_empty());

        transport.crossed.store(false, Ordering::SeqCst);
        let mut phase = owner
            .peer
            .settle(reservation.clone(), record.clone(), &config.scheduling)
            .unwrap();
        transport.attached.notified().await;
        let local = owner
            .lifecycle
            .dispatch(child_request(ORIGINAL_TASK))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(
            local.block_kind(),
            Some("unavailable"),
            "held peer attempt must refuse the local worker: {local:?}"
        );
        let held = storage.read(caller()).await.unwrap();
        assert_eq!(held.get(EntityKind::Run, &run).await.unwrap(), run_before);
        assert_eq!(
            held.get(EntityKind::Task, &task).await.unwrap(),
            task_before
        );
        assert_eq!(
            held.read_leases().await.unwrap().as_slice(),
            std::slice::from_ref(&reservation.lease)
        );
        assert!(
            matches!(held.read_peer_reservation(ALIAS, &run).await.unwrap(),
            Some(row) if row.state == PeerReservationState::Bound && row.reservation == reservation)
        );
        assert_eq!(held.read_totals().await.unwrap().runs, 0);
        assert!(transport.acknowledgements.lock().unwrap().is_empty());
        assert!(!fixture.root.path().join("original.ready").exists());
        drop(held);

        if let Some(PeerTail::FailedAttach | PeerTail::FailedAttachThenCancel) = tail {
            transport.fail_attachments.store(true, Ordering::SeqCst);
            transport.attach_release.add_permits(1);
            let failed = phase.wait().await.unwrap();
            assert!(matches!(failed.as_ref(), Err(PeerError::Transport(error))
                if error.to_string().contains("synthetic terminal Attach failure")));
            let after_failure = storage.read(caller()).await.unwrap();
            assert_eq!(
                after_failure.get(EntityKind::Run, &run).await.unwrap(),
                run_before
            );
            assert_eq!(
                after_failure.get(EntityKind::Task, &task).await.unwrap(),
                task_before
            );
            assert_eq!(
                after_failure.read_lease(&task).await.unwrap().as_ref(),
                Some(&reservation.lease)
            );
            assert!(
                matches!(after_failure.read_peer_reservation(ALIAS, &run).await.unwrap(),
                Some(row) if row.state == PeerReservationState::Bound && row.reservation == reservation)
            );
            assert_eq!(after_failure.read_totals().await.unwrap().runs, 0);
            assert!(transport.acknowledgements.lock().unwrap().is_empty());
            drop(after_failure);

            if matches!(tail, Some(PeerTail::FailedAttachThenCancel)) {
                transport.fail_attachments.store(false, Ordering::SeqCst);
                let cancelled = owner
                    .peer
                    .cancel(ALIAS.into(), run.clone())
                    .unwrap()
                    .wait()
                    .await
                    .unwrap();
                assert!(matches!(cancelled.as_ref(), Ok(Phase::CancellationPending)));
                let after_cancel = storage.read(caller()).await.unwrap();
                assert_eq!(
                    after_cancel.get(EntityKind::Run, &run).await.unwrap(),
                    run_before
                );
                assert_eq!(
                    after_cancel.get(EntityKind::Task, &task).await.unwrap(),
                    task_before
                );
                assert_eq!(
                    after_cancel.read_lease(&task).await.unwrap().as_ref(),
                    Some(&reservation.lease)
                );
                assert_eq!(after_cancel.read_totals().await.unwrap().runs, 0);
                assert!(transport.acknowledgements.lock().unwrap().is_empty());
                drop(after_cancel);

                *transport.terminal_outcome.lock().unwrap() = Some(RemoteOutcome::Cancelled {
                    reason: "confirmed synthetic cancellation".into(),
                });
                transport.fail_ack.store(true, Ordering::SeqCst);
                let retry = owner
                    .peer
                    .settle(reservation.clone(), record.clone(), &config.scheduling)
                    .unwrap();
                transport.attached.notified().await;
                transport.attach_release.add_permits(1);
                let settled = retry.wait().await.unwrap();
                assert!(matches!(settled.as_ref(), Ok(Phase::Settled)));
                assert_eq!(transport.ack_failed.load(Ordering::SeqCst), 1);
                let closed = storage.read(caller()).await.unwrap();
                let terminal = closed.get(EntityKind::Run, &run).await.unwrap().unwrap();
                assert_eq!(
                    terminal.revision,
                    run_before.as_ref().unwrap().revision.next().unwrap()
                );
                assert!(
                    matches!(&terminal.entity, Entity::Run(row)
                    if row.status == RunStatus::Cancelled
                        && row.error.as_deref() == Some("confirmed synthetic cancellation")),
                    "GM10 owned peer terminal outcome differs from the expected cancellation: {:?}",
                    terminal.entity
                );
                let terminal_task = closed.get(EntityKind::Task, &task).await.unwrap();
                assert!(closed.read_lease(&task).await.unwrap().is_none());
                assert_eq!(closed.read_totals().await.unwrap().runs, 1);
                assert!(
                    matches!(closed.read_peer_reservation(ALIAS, &run).await.unwrap(),
                    Some(row) if row.state == PeerReservationState::Closed && row.reservation == reservation)
                );
                drop(closed);

                transport.fail_ack.store(false, Ordering::SeqCst);
                let replay = owner
                    .peer
                    .settle(reservation.clone(), record, &config.scheduling)
                    .unwrap()
                    .wait()
                    .await
                    .unwrap();
                assert!(matches!(replay.as_ref(), Ok(Phase::AlreadyClosed)));
                let after_replay = storage.read(caller()).await.unwrap();
                assert_eq!(
                    after_replay.get(EntityKind::Run, &run).await.unwrap(),
                    Some(terminal)
                );
                assert_eq!(
                    after_replay.get(EntityKind::Task, &task).await.unwrap(),
                    terminal_task
                );
                assert_eq!(after_replay.read_totals().await.unwrap().runs, 1);
                assert_eq!(
                    &*transport.cancellations.lock().unwrap(),
                    &[(ALIAS.into(), run.clone())]
                );
                assert_eq!(
                    &*transport.acknowledgements.lock().unwrap(),
                    &[reservation.clone(), reservation.clone()]
                );
                let queries = transport.terminal_queries.lock().unwrap();
                assert_eq!(queries.len(), 2);
                assert_eq!(queries[0].lease, reservation.lease);
                assert_eq!(queries[0].lease, queries[1].lease);
                assert_eq!(queries[0].evidence, queries[1].evidence);
            } else {
                assert!(transport.cancellations.lock().unwrap().is_empty());
                assert_eq!(transport.terminal_queries.lock().unwrap().len(), 1);
            }
            let joined = owner.peer.shutdown().await;
            assert_eq!(
                joined
                    .iter()
                    .filter(|result| matches!(result, Ok(result) if Arc::ptr_eq(result, &failed)))
                    .count(),
                1
            );
            eprintln!("owned peer drain retained the original typed Attach error for {run}");
            return;
        }

        if let Some(tail) = tail {
            let failed_ack = matches!(tail, PeerTail::FailedAck);
            transport.fail_ack.store(failed_ack, Ordering::SeqCst);
            if failed_ack {
                transport.attach_release.add_permits(1);
                let result = phase.wait().await.unwrap();
                assert!(matches!(result.as_ref(), Ok(Phase::Settled)));
                assert_eq!(transport.ack_failed.load(Ordering::SeqCst), 1);
                transport.fail_ack.store(false, Ordering::SeqCst);
                let replay = owner
                    .peer
                    .settle(reservation.clone(), record, &config.scheduling)
                    .unwrap()
                    .wait()
                    .await
                    .unwrap();
                assert!(matches!(replay.as_ref(), Ok(Phase::AlreadyClosed)));
            } else {
                drop(phase);
                {
                    let interrupted = owner.peer.shutdown();
                    tokio::pin!(interrupted);
                    assert!(futures::poll!(&mut interrupted).is_pending());
                    assert!(transport.acknowledgements.lock().unwrap().is_empty());
                    let held = storage.read(caller()).await.unwrap();
                    assert_eq!(held.get(EntityKind::Run, &run).await.unwrap(), run_before);
                    assert_eq!(
                        held.read_lease(&task).await.unwrap().as_ref(),
                        Some(&reservation.lease)
                    );
                }
                transport.attach_release.add_permits(1);
            }
            let joined = owner.peer.shutdown().await;
            let committed = joined.iter().filter(|item| {
                matches!(item, Ok(result) if matches!(result.as_ref(), Ok(Phase::Settled)))
            }).count();
            assert_eq!(
                committed, 1,
                "owned drain retains exactly one original peer close"
            );
            let repeated = owner.peer.shutdown().await;
            assert_eq!(joined.len(), repeated.len());
            assert!(joined.iter().zip(repeated).all(|(original, again)| {
                matches!((original, again), (Ok(original), Ok(again)) if Arc::ptr_eq(original, &again))
            }));
            let after = storage.read(caller()).await.unwrap();
            let finished = after.get(EntityKind::Run, &run).await.unwrap().unwrap();
            assert_eq!(
                finished.revision,
                run_before.unwrap().revision.next().unwrap()
            );
            assert!(
                matches!(finished.entity, Entity::Run(row) if row.status == RunStatus::Succeeded)
            );
            assert!(after.read_lease(&task).await.unwrap().is_none());
            assert!(
                matches!(after.read_peer_reservation(ALIAS, &run).await.unwrap(),
                Some(row) if row.state == PeerReservationState::Closed && row.reservation == reservation)
            );
            assert_eq!(after.read_totals().await.unwrap().runs, 1);
            assert_eq!(transport.submitted.lock().unwrap().len(), 1);
            assert_eq!(transport.terminal_queries.lock().unwrap().len(), 1);
            let expected_acks = if failed_ack {
                vec![reservation.clone(), reservation]
            } else {
                vec![reservation]
            };
            assert_eq!(
                transport.acknowledgements.lock().unwrap().as_slice(),
                expected_acks.as_slice()
            );
            eprintln!(
                "peer terminal: secondary acknowledgement failed={failed_ack}, one durable close survived the joined drain"
            );
            return;
        }

        let local_b2 = if let Some(PeerB2 {
            hold,
            writer,
            revoker,
            release_first,
            clock,
        }) = b2
        {
            use crate::container::assembly::CommitFault;

            let (ready, arrived) = oneshot::channel();
            let (proceed, wait) = oneshot::channel();
            let (observe_control, control) = oneshot::channel();
            *fixture.probe.controls.lock().unwrap() = BTreeMap::from([(
                COMPETING_TASK.into(),
                Box::new(move |control: &Arc<Control>| {
                    *control.seams.before_release.lock().unwrap() = Some((ready, wait));
                    assert!(observe_control.send(control.clone()).is_ok());
                }) as BoundControl,
            )]);
            let job = owner
                .lifecycle
                .dispatch(child_request(COMPETING_TASK))
                .await
                .unwrap();
            let control = control.await.unwrap();
            let ack = hold.recv().await.unwrap();
            let identity = ack.identity.clone();
            let faults = ack.reap_faults();
            ack.proceed();
            arrived.await.unwrap();
            assert!(faults.release_frames().is_empty());

            let held = storage.read(caller()).await.unwrap();
            let lease = held.read_lease(COMPETING_TASK).await.unwrap().unwrap();
            let running = held
                .get(EntityKind::Run, &lease.run)
                .await
                .unwrap()
                .unwrap();
            assert!(
                matches!(&running.entity, Entity::Run(row) if row.status == RunStatus::Running
                && row.pid == Some(identity.pid)
                && row.process_start.as_deref() == Some(identity.start.as_str()))
            );
            assert_ne!(lease.run, reservation.lease.run);
            assert_ne!(lease.task, reservation.lease.task);
            assert_ne!(lease.agent, reservation.lease.agent);
            drop(held);

            writer.arm(CommitFault::RolledBackUnknown).unwrap();
            transport.attach_release.add_permits(1);
            let rolled_back = phase.wait().await.unwrap();
            assert!(
                matches!(rolled_back.as_ref(), Err(PeerError::Store(_))),
                "{rolled_back:?}"
            );
            let unchanged = storage.read(caller()).await.unwrap();
            assert_eq!(
                unchanged.get(EntityKind::Run, &run).await.unwrap(),
                run_before
            );
            assert_eq!(
                unchanged.get(EntityKind::Task, &task).await.unwrap(),
                task_before
            );
            assert_eq!(
                unchanged.read_lease(&task).await.unwrap().as_ref(),
                Some(&reservation.lease)
            );
            assert_eq!(
                unchanged.read_lease(COMPETING_TASK).await.unwrap().as_ref(),
                Some(&lease)
            );
            assert!(
                matches!(unchanged.read_peer_reservation(ALIAS, &run).await.unwrap(),
                Some(row) if row.reservation == reservation && row.state == PeerReservationState::Bound)
            );
            assert!(transport.acknowledgements.lock().unwrap().is_empty());
            drop(unchanged);

            phase = owner
                .peer
                .settle(reservation.clone(), record.clone(), &config.scheduling)
                .unwrap();
            transport.attached.notified().await;
            let proceed = if release_first {
                proceed.send(()).unwrap();
                marker(fixture.root.path(), "competitor.ready", b"ready").await;
                assert_eq!(
                    faults.release_frames().as_slice(),
                    std::slice::from_ref(&identity)
                );
                None
            } else {
                Some(proceed)
            };
            Some((
                job, proceed, identity, faults, lease, running, control, revoker, clock,
            ))
        } else {
            None
        };
        transport.attach_release.add_permits(1);
        let settled = phase.wait().await.unwrap();
        assert!(
            matches!(settled.as_ref(), Ok(Phase::Settled)),
            "{settled:?}"
        );
        let closed = storage.read(caller()).await.unwrap();
        assert!(
            matches!(closed.read_peer_reservation(ALIAS, &run).await.unwrap(),
            Some(row) if row.state == PeerReservationState::Closed && row.reservation == reservation)
        );
        assert!(closed.read_lease(&task).await.unwrap().is_none());
        if let Some((_, proceed, identity, faults, lease, running, _, _, _)) = &local_b2 {
            let frames = if proceed.is_none() {
                std::slice::from_ref(identity)
            } else {
                &[]
            };
            assert_eq!(faults.release_frames().as_slice(), frames);
            assert_eq!(
                closed.read_leases().await.unwrap().as_slice(),
                std::slice::from_ref(lease)
            );
            assert_eq!(
                closed
                    .get(EntityKind::Run, &lease.run)
                    .await
                    .unwrap()
                    .as_ref(),
                Some(running)
            );
            assert_eq!(
                fixture.root.path().join("competitor.ready").exists(),
                proceed.is_none()
            );
            eprintln!(
                "B2 peer close: exact reservation {}:{} rolled back then closed, local {}:{} release preceded close={}",
                reservation.lease.run,
                reservation.lease.epoch,
                lease.run,
                lease.epoch,
                proceed.is_none()
            );
        } else {
            assert!(closed.read_leases().await.unwrap().is_empty());
        }
        let first = closed.get(EntityKind::Run, &run).await.unwrap().unwrap();
        let terminal_task = closed.get(EntityKind::Task, &task).await.unwrap().unwrap();
        assert!(matches!(&first.entity, Entity::Run(r) if r.status == RunStatus::Succeeded));
        assert_eq!(first.revision, run_before.unwrap().revision.next().unwrap());
        drop(closed);

        let mut retained = None;
        if let Some((job, proceed, identity, faults, lease, _, control, revoker, clock)) = local_b2
        {
            let drain = owner.lifecycle.shutdown();
            tokio::pin!(drain);
            match revoker {
                B2Revoker::Cancel => assert!(owner.lifecycle.cancel(COMPETING_TASK).await),
                B2Revoker::Shutdown => {
                    assert!(futures::poll!(&mut drain).is_pending());
                    assert!(control.token.is_cancelled());
                }
                B2Revoker::Elapsed => latch_b2_elapsed(owner, fixture, &clock).await,
            }
            let release_first = proceed.is_none();
            if let Some(proceed) = proceed {
                proceed.send(()).unwrap();
            } else {
                std::fs::write(fixture.root.path().join("competitor.exit"), []).unwrap();
            }
            let answer = job.wait().await.unwrap();
            let expected = if release_first {
                &[][..]
            } else {
                std::slice::from_ref(&identity)
            };
            assert_eq!(
                control.seams.completed_b2_aborts.lock().unwrap().as_slice(),
                expected
            );
            assert_eq!(faults.release_frames().len(), usize::from(release_first));
            assert!(faults.unproved().is_empty());
            assert_eq!(
                fixture.root.path().join("competitor.ready").exists(),
                release_first
            );
            let observed = storage.read(caller()).await.unwrap();
            let local = observed
                .get(EntityKind::Run, &lease.run)
                .await
                .unwrap()
                .unwrap();
            let Entity::Run(row) = local.entity else {
                unreachable!()
            };
            assert_eq!(row.pid, Some(identity.pid));
            if matches!(revoker, B2Revoker::Elapsed) {
                use super::super::super::assembly::typed::{Failure, Settled};
                assert!(matches!(
                    answer.typed(),
                    Settled::Failed(Failure::ElapsedStopped { .. })
                ));
                assert_eq!(row.status, RunStatus::Running);
                assert_eq!(
                    observed.read_lease(COMPETING_TASK).await.unwrap().as_ref(),
                    Some(&lease)
                );
                retained = Some(lease);
            } else {
                assert!(matches!(
                    row.status,
                    RunStatus::Cancelled | RunStatus::Failed
                ));
                assert!(observed.read_lease(COMPETING_TASK).await.unwrap().is_none());
            }
            eprintln!(
                "B2 local revoker={revoker:?} release_first={release_first} terminal={:?}",
                row.status
            );
        }

        let mut other_hint = record;
        other_hint.result = Some("different hint after close".into());
        let replay = owner
            .peer
            .settle(reservation.clone(), other_hint, &config.scheduling)
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(
            owner.outbound.dispatch(remote).await.unwrap(),
            Dispatched::Replay(Some(run.clone()))
        );
        let after = storage.read(caller()).await.unwrap();
        assert_eq!(after.get(EntityKind::Run, &run).await.unwrap(), Some(first));
        assert_eq!(
            after.get(EntityKind::Task, &task).await.unwrap(),
            Some(terminal_task)
        );
        assert_eq!(
            after.read_leases().await.unwrap().as_slice(),
            retained.as_slice()
        );
        let submissions = transport.submitted.lock().unwrap().clone();
        assert_eq!(
            submissions.len(),
            1,
            "GD8 exclusion requires exactly one peer submission across local contention and replay"
        );
        {
            let attaches = transport.terminal_queries.lock().unwrap();
            assert_eq!(attaches.len(), if b2_test { 2 } else { 1 });
            for attach in attaches.iter() {
                assert_eq!(attach.lease, reservation.lease);
                assert_eq!(
                    attach.evidence,
                    transport.original_binding(ALIAS, &run).unwrap()
                );
            }
        }
        {
            let acknowledgements = transport.acknowledgements.lock().unwrap();
            if retained.is_some() {
                assert_eq!(
                    acknowledgements.as_slice(),
                    std::slice::from_ref(&reservation)
                );
                assert!(matches!(
                    replay.as_ref(),
                    Err(PeerError::Store(StoreError::StaleEpoch))
                ));
                eprintln!(
                    "B2 elapsed: original peer closure preserved, replay refused before new acknowledgement"
                );
            } else {
                assert_eq!(
                    acknowledgements.as_slice(),
                    [reservation.clone(), reservation]
                );
                let replay_phase = replay.as_ref().as_ref().ok();
                assert!(
                    matches!(replay_phase, Some(Phase::AlreadyClosed)),
                    "GM11 exact correlated replay must be AlreadyClosed: {replay:?}"
                );
            }
        }
        assert!(matches!(
            owner.peer.next(ALIAS, &run).await,
            Err(PeerError::Association)
        ));
        eprintln!(
            "X3b: genuine peer allocation; crossed original refused; local unavailable during held Attach; one terminal revision and two correlated acknowledgements"
        );
    }
}

type ChildFootprint = (Record, Record);

struct JoinedChildFinish {
    ack: disposal::BoundAck,
    held_return: Option<disposal::BoundReturn>,
    cut: Arc<E7Gate>,
    events: Arc<std::sync::Mutex<Vec<super::super::finish::owner::FinishEvent>>>,
    selected: Arc<
        std::sync::OnceLock<(
            Lease,
            ChildFootprint,
            crate::container::assembly::CommitControl,
        )>,
    >,
}

impl JoinedChildFinish {
    fn install(fixture: &BoundFixture, held_return: Option<disposal::BoundReturn>) -> Self {
        use super::super::finish::owner::FinishEvent;
        fixture.init_git();
        let ack = disposal::BoundAck::install(&fixture.probe, held_return);
        let cut = Arc::new(E7Gate {
            evidence_refusals: 0,
            native_child_finish: true,
            ..E7Gate::new()
        });
        let selected = Arc::new(std::sync::OnceLock::<(
            Lease,
            ChildFootprint,
            crate::container::assembly::CommitControl,
        )>::new());
        let events = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut install = fixture.probe.install.lock().unwrap();
        let wrap_ack = install.take().unwrap();
        *install = Some(Box::new({
            let cut = cut.clone();
            move |deps, spool| {
                deps.storage = Arc::new(E7Storage {
                    inner: deps.storage.clone(),
                    gate: cut.clone(),
                });
                deps.workspace = Arc::new(E7Workspace {
                    inner: deps.workspace.clone(),
                    gate: cut,
                });
                wrap_ack(deps, spool)
            }
        }));
        *fixture.probe.observe.lock().unwrap() = Some(Box::new({
            let cut = cut.clone();
            let selected = selected.clone();
            let events = events.clone();
            move |runtime| {
                *runtime.finish.finish_observer.lock().unwrap() = Some(Box::new(move |event| {
                    if let FinishEvent::Published(record) = &event {
                        if record.task != ORIGINAL_TASK {
                            return;
                        }
                        let (lease, (run, task), writer) =
                            selected.get().expect("selected original");
                        assert_eq!(
                            (&record.run, &record.agent, &record.lineage, record.epoch),
                            (&lease.run, &lease.agent, &lease.lineage, lease.epoch)
                        );
                        if let Some(first) = cut.selection.get() {
                            assert_eq!(
                                &first.record, record,
                                "repeated X5 publication changed identity"
                            );
                        } else {
                            assert!(
                                cut.selection
                                    .set(E7Finish {
                                        record: record.clone(),
                                        lease: lease.clone(),
                                        run: run.clone(),
                                        task: task.clone(),
                                        authority: Some(writer.clone()),
                                    })
                                    .is_ok()
                            );
                        }
                    }
                    events.lock().unwrap().push(event);
                }));
            }
        }));
        Self {
            ack,
            held_return,
            cut,
            events,
            selected,
        }
    }

    fn select(
        &self,
        lease: &Lease,
        before: &ChildFootprint,
        writer: &crate::container::assembly::CommitControl,
    ) {
        // Checked completion saves the changed-file proof before publishing
        // the finish. Predict that exact update from the fixture's one file.
        let (run, mut task) = before.clone();
        let Entity::Task(row) = &mut task.entity else {
            unreachable!()
        };
        row.proof.as_mut().unwrap().files_changed = vec!["original-output".into()];
        task.revision = task.revision.next().unwrap();
        assert!(
            self.selected
                .set((lease.clone(), (run, task), writer.clone()))
                .is_ok()
        );
    }

    async fn await_retirement(
        &self,
        original: super::super::assembly::Job,
        retirement: impl std::future::Future<Output = ()>,
        run: &str,
    ) -> super::super::assembly::Completion {
        use super::super::finish::owner::FinishEvent;

        let result = original.wait();
        tokio::pin!(result, retirement);
        let answer = tokio::select! {
            answer = &mut result => {
                let deliveries = self.events.lock().unwrap().iter().filter(|event| {
                    matches!(event, FinishEvent::SettlementConsumed(body) if body.run == run)
                }).count();
                assert_eq!(
                    deliveries, 1,
                    "X5 definitive original returned without exactly one B7: {answer:?}"
                );
                assert!(
                    answer.as_ref().is_ok_and(|status| !status.failed() && !status.blocked()),
                    "X5 committed original returned without the B11 retry continuation: {answer:?}"
                );
                retirement.await;
                answer
            }
            () = &mut retirement => result.await,
        };
        answer.unwrap()
    }

    fn unblock(&self) {
        self.cut.evidence_release.add_permits(2);
        self.cut.cleanup_release.add_permits(2);
        self.ack.release();
        self.ack.release_return();
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "the original and competitor capabilities are read independently"
    )]
    async fn complete(
        &self,
        owner: &crate::container::assembly::Inactive,
        fixture: &BoundFixture,
        original: &Lease,
        proof: &OriginalProof,
        competitor: &Lease,
        competing_proof: &OriginalProof,
        competing_before: &ChildFootprint,
    ) {
        use super::super::finish::owner::FinishEvent;
        tokio::time::timeout(
            std::time::Duration::from_secs(90),
            self.cut.evidence_entered.notified(),
        )
        .await
        .expect("X5 original proof consumption did not reach finish readback");
        assert_eq!(self.cut.executes.load(Ordering::SeqCst), 1);
        assert_eq!(self.cut.evidence.load(Ordering::SeqCst), 1);
        assert_eq!(self.cut.cleanup_calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            proof.state(),
            Proof::Reaped(orch_core::process::ExitOutcome {
                code: Some(0),
                signal: None
            })
        );
        assert_eq!(competing_proof.state(), Proof::Pending);
        assert_eq!(
            &running_footprint(owner.storage.as_ref(), competitor, competing_proof).await,
            competing_before
        );
        let record = &self.cut.selection.get().unwrap().record;
        assert!(matches!(self.events.lock().unwrap().as_slice(),
            [FinishEvent::Published(body)] if body == record));
        let view = owner.storage.read(caller()).await.unwrap();
        let terminal = view
            .get(EntityKind::Run, &original.run)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(terminal.entity, Entity::Run(run) if run.status == RunStatus::Succeeded));
        assert!(view.read_lease(&original.task).await.unwrap().is_none());
        let workspace = match &self.selected.get().unwrap().1.0.entity {
            Entity::Run(row) => std::path::PathBuf::from(&row.workspace_path),
            _ => unreachable!(),
        };
        drop(view);
        assert!(workspace.is_dir());
        self.cut.evidence_release.add_permits(1);
        if self.held_return != Some(disposal::BoundReturn::Ordinary) {
            self.ack.first().await;
            assert_eq!(self.cut.cleanup_calls.load(Ordering::SeqCst), 0);
            self.ack.release();
            self.ack.retry_refused().await;
        }
        let exact_file = fixture
            .root
            .path()
            .join("data/spool/finish")
            .join(finish_file_name(&record.project, &record.run));
        if let Some(held_return) = self.held_return {
            tokio::select! {
                biased;
                () = self.cut.cleanup_entered.notified() => {
                    panic!("X5 B8 began before the actual selected return");
                }
                () = self.ack.return_held() => {}
            }
            let pending = self.events.lock().unwrap().clone();
            assert!(
                matches!(&pending[..2], [
                FinishEvent::Published(published), FinishEvent::SettlementConsumed(delivered),
            ] if published == record && delivered == record),
                "X5 B7 delivered an altered record before the selected return"
            );
            assert!(
                !pending.iter().any(|event| match event {
                    FinishEvent::CoordinatorReturn(_, _) =>
                        held_return == disposal::BoundReturn::Ordinary,
                    FinishEvent::AckRetryReturned(_, _) =>
                        held_return == disposal::BoundReturn::AckRetry,
                    _ => false,
                }),
                "X5 selected return was already observed at its gate"
            );
            assert_eq!(
                self.cut.cleanup_calls.load(Ordering::SeqCst),
                0,
                "X5 B8 began before the actual selected return"
            );
            assert!(!exact_file.exists());
            assert!(workspace.is_dir());
            let held = owner.storage.read(caller()).await.unwrap();
            let intents = held.read_pending_intents(0, 16).await.unwrap();
            let matching: Vec<_> = intents.iter().filter(|intent| matches!(&intent.payload,
                orch_core::store::intents::IntentPayload::WorkspaceRemove { task } if task == &original.task
            )).collect();
            assert_eq!(matching.len(), 1);
            assert!(matching[0].done_at.is_none());
            assert_eq!(competing_proof.state(), Proof::Pending);
            assert_eq!(
                &running_footprint(owner.storage.as_ref(), competitor, competing_proof).await,
                competing_before
            );
            eprintln!(
                "X5 physical B11 removal precedes the held return with the exact open intent {} and no B8",
                matching[0].id
            );
            drop(held);
            self.ack.release_return();
        }
        self.cut.cleanup_entered.notified().await;
        let before_remove = self.events.lock().unwrap().clone();
        let view = owner.storage.read(caller()).await.unwrap();
        let id = match before_remove.as_slice() {
            [
                FinishEvent::Published(published),
                FinishEvent::SettlementConsumed(delivered),
                FinishEvent::Ack(acked, Ok(())),
                FinishEvent::CoordinatorReturn(returned, Ok(Disposition::Committed)),
            ] => {
                assert!(self.held_return == Some(disposal::BoundReturn::Ordinary));
                assert!(
                    [published, delivered, acked]
                        .into_iter()
                        .all(|body| body == record),
                    "X5 B7/B11 changed the original persisted payload"
                );
                check_x5_submitted_return(returned, record);
                let intents = view.read_pending_intents(0, 16).await.unwrap();
                let [intent] = intents.as_slice() else {
                    panic!("expected one exact cleanup intent: {intents:?}")
                };
                intent.id
            }
            [
                FinishEvent::Published(published),
                FinishEvent::SettlementConsumed(delivered),
                FinishEvent::Ack(first_failure, Err(FinishFailure::Spool(_))),
                FinishEvent::CoordinatorReturn(initial_return, Err(FinishFailure::Spool(_))),
                FinishEvent::AckRetry(first_retry, first),
                FinishEvent::Ack(second_failure, Err(FinishFailure::Spool(_))),
                FinishEvent::AckRetry(second_retry, second),
                FinishEvent::Ack(acked, Ok(())),
                FinishEvent::AckRetryReturned(returned, id),
            ] => {
                assert!(self.held_return != Some(disposal::BoundReturn::Ordinary));
                assert_eq!(
                    (first, second),
                    (id, id),
                    "X5 ack-retry returned the wrong intent identity"
                );
                check_x5_submitted_return(initial_return, record);
                assert!(
                    [
                        published,
                        delivered,
                        first_failure,
                        first_retry,
                        second_failure,
                        second_retry,
                        acked,
                        returned
                    ]
                    .into_iter()
                    .all(|body| body == record),
                    "X5 B7/B11 or ack-retry return changed the original payload"
                );
                *id
            }
            _ => panic!("X5 exact B7, B11 and acknowledgement return before B8: {before_remove:?}"),
        };
        let events = view.read_events(&original.run, 0, 100).await.unwrap();
        assert_eq!(
            record.last_event_number,
            events.last().map(|event| event.seq)
        );
        assert!(record.event_gaps.is_empty());
        let intent = view.read_intent(id).await.unwrap().unwrap();
        assert!(intent.done_at.is_none());
        assert!(workspace.is_dir());
        assert_eq!(competing_proof.state(), Proof::Pending);
        drop(view);

        assert!(
            !exact_file.try_exists().unwrap(),
            "X5 B8 started while the acknowledgement still owned the exact spool file"
        );
        self.ack.verify(&original.run);

        self.cut.cleanup_release.add_permits(1);
        // A B7 receiver can finish before a retained acknowledgement and
        // disposal return. Wait on the real forget event and then read storage.
        loop {
            if self.events.lock().unwrap().iter().any(|event| matches!(event, FinishEvent::Forgot(run, intent) if run == &original.run && *intent == id)) {
                break;
            }
            tokio::task::yield_now().await;
        }
        let view = owner.storage.read(caller()).await.unwrap();
        assert!(
            view.read_intent(id)
                .await
                .unwrap()
                .unwrap()
                .done_at
                .is_some()
        );
        assert_eq!(view.read_totals().await.unwrap().runs, 1);
        assert!(!workspace.exists());
        assert_eq!(competing_proof.state(), Proof::Pending);
        assert_eq!(self.events.lock().unwrap().len(), before_remove.len() + 1);
        assert!(fixture.root.path().join("original.exiting").is_file());
        eprintln!(
            "X5 original {:?}: definitive exit before B6, one physical finish, ordered B11 retry and checked retirement with competitor {:?} live",
            proof.identity(),
            competing_proof.identity()
        );
    }
}

fn check_x5_submitted_return(submitted: &FinishRecord, persisted: &FinishRecord) {
    // CoordinatorReturn carries the submitted body. The collector adds its
    // watermark before the Owner publishes the durable finish.
    let mut expected = persisted.clone();
    expected.last_event_number = submitted.last_event_number;
    assert_eq!(
        submitted, &expected,
        "X5 coordinator return changed the submitted payload"
    );
}

async fn prepare_joined_child_worktree(storage: &dyn Storage) {
    storage.transaction(caller(), Lane::Entities, |unit| {
        let row = unit.get(EntityKind::Task, ORIGINAL_TASK)?.unwrap();
        let Entity::Task(mut task) = row.entity else { unreachable!() };
        task.workspace_mode = Some(orch_domain::WorkspaceMode::Worktree);
        unit.update(Entity::Task(task), row.revision)?;
        let agent = child_request(ORIGINAL_TASK).agent;
        let row = unit.get(EntityKind::Agent, &agent)?.unwrap();
        let Entity::Agent(mut agent) = row.entity else { unreachable!() };
        agent.config.approval_policy = Some(ApprovalPolicy::Auto);
        let command = agent.config.command.take().unwrap();
        agent.config.command = Some(format!(
            "printf original > original-output\n/usr/bin/git add original-output\n/usr/bin/git -c user.name=Synthetic -c user.email=synthetic@example.invalid commit -m original >/dev/null || exit 71\n{command}"
        ));
        unit.update(Entity::Agent(agent), row.revision)?;
        unit.create(Entity::Config(orch_core::store::ConfigEntry {
            key: "preapproval".into(), value: "true".into()
        }))?;
        Ok(())
    }).await.unwrap();
}
