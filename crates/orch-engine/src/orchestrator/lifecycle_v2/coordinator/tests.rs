use super::*;
use crate::container::diagnostic_fixture::Fixture;
use crate::container::held_launch::tests::{factory_for, real};
use orch_core::store::{
    CommitEvidence, Lane, ReadSnapshot, StorageExt, WriteWork,
    leases::{ClaimOutcome, NewLease},
};
use orch_core::test_support::{FakeSkillLoader, FixedClock, SeqIdGenerator};
use std::sync::atomic::{AtomicUsize, Ordering};

mod elapsed_stop;
mod regressions;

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
