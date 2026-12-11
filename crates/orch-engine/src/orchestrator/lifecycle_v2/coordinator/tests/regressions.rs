//! Native review regressions, called by the existing registered lifecycle test.
use super::*;
use std::path::Path;

struct MissingObservation(Arc<dyn HeldProcessManager>);
#[async_trait::async_trait]
impl HeldProcessManager for MissingObservation {
    async fn spawn_held(
        &self,
        admission: Box<dyn orch_core::process::SpawnReservation>,
        request: orch_core::process::HeldSpawn<'_>,
    ) -> orch_core::Result<orch_core::process::HeldChild> {
        self.0.spawn_held(admission, request).await
    }
    fn observe(&self, _: u32) -> orch_core::Result<Option<orch_core::process::ProcessStart>> {
        Ok(None)
    }
    async fn stop_identified(
        &self,
        identity: &orch_core::process::ProcessIdentity,
        grace: std::time::Duration,
    ) -> orch_core::Result<orch_core::process::IdentifiedStop> {
        self.0.stop_identified(identity, grace).await
    }
}

struct MergeGate {
    inner: Arc<dyn orch_core::workspace::TaskWorkspaceManager>,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}
#[async_trait::async_trait]
impl orch_core::workspace::TaskWorkspaceManager for MergeGate {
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
        self.entered.notify_one();
        self.release.notified().await;
        self.inner.merge_back_for_task(task, branch).await
    }
    async fn cleanup_for_task(&self, task: &str, branch: Option<&str>) -> orch_core::Result<()> {
        self.inner.cleanup_for_task(task, branch).await
    }
}

fn git(root: &Path, args: &[&str]) {
    let result = std::process::Command::new("/usr/bin/git")
        .args(args)
        .current_dir(root)
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", root)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}
async fn appeared(path: &Path) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !path.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}
pub(super) async fn run() {
    mailbox_faults().await;
    for case in [
        "failure_retry",
        "failure_final",
        "post_cancel",
        "replay",
        "stale_criteria",
        "criterion_output",
        "criterion_limit",
        "cancel_criteria",
        "cancel_persist",
        "cancel_before_merge",
        "criteria_writer_race",
        "criteria_finish_race",
        "empty_finish_race",
        "criterion_stderr",
        "criterion_stderr_limit",
        "criterion_multiline_limit",
        "cancel_between_criteria",
        "merge_admitted",
    ] {
        for kind in ["memory", "file", "sqlite"] {
            one(case, kind).await;
        }
    }
    for case in [
        "restart_wake",
        "restart_prior",
        "restart_cancel",
        "restart_observation",
        "restart_exit_race",
        "restart_replaced",
        "restart_lost",
        "restart_replaced_exit",
        "restart_chatter",
        "restart_overflow",
    ] {
        one(case, "sqlite").await;
    }
}
async fn one(case: &str, kind: &str) {
    use std::os::unix::fs::PermissionsExt;
    let f = Fixture::new(kind).await;
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    std::fs::write(root.path().join("base"), b"synthetic").unwrap();
    git(root.path(), &["init", "-b", "main"]);
    // The checked merge-back runs with no global, system or environment
    // identity, so it needs one in the repository.
    git(root.path(), &["config", "user.name", "Synthetic"]);
    git(
        root.path(),
        &["config", "user.email", "synthetic@example.invalid"],
    );
    git(root.path(), &["add", "base"]);
    git(
        root.path(),
        &[
            "-c",
            "user.name=Synthetic",
            "-c",
            "user.email=synthetic@example.invalid",
            "commit",
            "-m",
            "base",
        ],
    );
    let criteria = case.contains("criteria")
        || case.starts_with("criterion_")
        || case == "cancel_persist"
        || case == "cancel_before_merge";
    let gated =
        case == "stale_criteria" || case == "cancel_criteria" || case == "cancel_between_criteria";
    if gated || case == "post_cancel" || case.starts_with("restart_") {
        let output = std::process::Command::new("/usr/bin/mkfifo")
            .arg(root.path().join("gate"))
            .output()
            .unwrap();
        assert!(output.status.success());
    }
    let mut command = String::from(
        "#!/bin/sh\nprintf c > criteria-marker\n/usr/bin/git add criteria-marker\n/usr/bin/git -c user.name=Synthetic -c user.email=synthetic@example.invalid commit -m criterion >/dev/null\n",
    );
    if gated {
        command.push_str(
            "printf ready > \"$HOME/criteria-ready\"\nIFS= read -r ignored < \"$HOME/gate\"\n",
        );
    }
    if case == "criterion_limit" {
        command.push_str("printf '%01048580d' 0\n");
    } else if case == "criterion_stderr_limit" {
        command.push_str("printf '%01048580d' 0 >&2\n");
    } else if case == "criterion_multiline_limit" {
        command.push_str(
            "i=0; while [ \"$i\" -lt 256 ]; do printf '%08191d\\n' 0; i=$((i+1)); done\n",
        );
    } else if case == "criterion_stderr" {
        command.push_str("printf 'stderr-雪\\n' >&2\n");
    } else {
        command.push_str("printf 'criterion-λ\\n'\nprintf 'stderr-雪\\n' >&2\n");
    }
    let npm = root.path().join("npm");
    std::fs::write(&npm, command).unwrap();
    std::fs::set_permissions(npm, std::fs::Permissions::from_mode(0o700)).unwrap();
    let agent_command = if case.starts_with("failure_") {
        "printf x > marker; exit 7"
    } else if case == "restart_chatter" {
        "printf x > marker; while [ ! -f \"$HOME/stop-output\" ]; do printf 'output\\n'; done; IFS= read -r ignored < \"$HOME/gate\"; printf exited > \"$HOME/after-gate\""
    } else if case == "post_cancel" || case.starts_with("restart_") {
        "printf x > marker; IFS= read -r ignored < \"$HOME/gate\"; printf exited > \"$HOME/after-gate\""
    } else {
        "printf x > marker; /usr/bin/git add marker; /usr/bin/git -c user.name=Synthetic -c user.email=synthetic@example.invalid commit -m agent >/dev/null; printf actual-output"
    };
    let case_owned = case.to_owned();
    let lineage = f
        .storage
        .transaction(caller(), Lane::Entities, move |u| {
            if case_owned.starts_with("cancel_")
                || case_owned == "merge_admitted"
                || case_owned == "empty_finish_race"
            {
                u.create(Entity::Config(orch_core::store::ConfigEntry {
                    key: "preapproval".into(),
                    value: "true".into(),
                }))?;
            }
            let mut task = orch_core::test_support::make_task();
            task.id = "tsk_review01".into();
            task.status = TaskStatus::Todo;
            task.assignee = None;
            task.attempts = if case_owned == "failure_final" { 2 } else { 0 };
            task.workspace_mode = Some(orch_domain::WorkspaceMode::Worktree);
            if criteria {
                task.review_criteria = Some(if case_owned == "cancel_between_criteria" {
                    vec![
                        orch_domain::ReviewCriterion::Lint,
                        orch_domain::ReviewCriterion::TestPass,
                    ]
                } else {
                    vec![orch_domain::ReviewCriterion::Lint]
                });
            }
            u.create(Entity::Task(Box::new(task)))?;
            let mut agent = orch_core::test_support::make_agent();
            agent.id = "agent".into();
            agent.adapter = "shell".into();
            agent.status = orch_domain::AgentStatus::Idle;
            agent.current_task = None;
            agent.config.command = Some(agent_command.into());
            u.create(Entity::Agent(Box::new(agent)))?;
            let ClaimOutcome::Granted(probe) = u.claim_lease(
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
            u.release_lease(&probe.task, &probe.lineage, probe.epoch)?;
            Ok(probe.lineage)
        })
        .await
        .unwrap();
    let storage = Arc::new(PausedReceipt {
        inner: f.storage.clone(),
        writes: AtomicUsize::new(0),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
        revoke_at_finish: false,
        unknown_prepare: false,
        entities: AtomicUsize::new(0),
        before_claim: std::sync::Mutex::new(None),
        metadata_fault: std::sync::Mutex::new(None),
        cancel_on_read: std::sync::Mutex::new(None),
    });
    let (manager, work, _seal) = real(root.path());
    let ports = crate::container::diagnostic_fixture::native_runtime_ports(root.path()).await;
    let merge_gate = Arc::new(MergeGate {
        inner: ports.workspace.clone(),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    let workspace: Arc<dyn orch_core::workspace::TaskWorkspaceManager> = if case == "merge_admitted"
    {
        merge_gate.clone()
    } else {
        ports.workspace
    };
    let clock = Arc::new(FixedClock::new());
    let deps = Dependencies {
        normal: None,
        inbound: None,
        storage: storage.clone(),
        caller: caller(),
        scratch: f.scratch.clone(),
        process: if case == "restart_observation" {
            Arc::new(MissingObservation(manager.clone()))
        } else {
            manager.clone()
        },
        factory: Arc::new(factory_for(ports.process, manager, 2)),
        admission: Arc::new(orch_core::process::NoopSpawnAdmission),
        workspace,
        config: orch_domain::default_config(),
        templates: ports.templates,
        skills: Arc::new(FakeSkillLoader::new()),
        clock: clock.clone(),
        ids: Arc::new(SeqIdGenerator::new()),
        events: Arc::new(crate::events::EventBus::new()),
        drop_completion_workspace: false,
    };
    let runtime = if case.starts_with("restart_") {
        if case == "restart_prior" {
            f.storage
                .transaction(caller(), Lane::Entities, |u| {
                    u.claim_lease(
                        &NewLease {
                            task: "prior".into(),
                            agent: "prior".into(),
                            run: "prior".into(),
                        },
                        0,
                    )?;
                    Ok(())
                })
                .await
                .unwrap();
        }
        let authority = Arc::new(
            crate::container::restart_authority::Authority::begin(
                Arc::new(f.sqlite.as_ref().unwrap().clone()),
                caller(),
            )
            .await
            .unwrap(),
        );
        Runtime::new_bound(deps, ports.spool, authority)
            .await
            .unwrap()
    } else {
        Runtime::new(deps, ports.spool, lineage).unwrap()
    };
    let request = Dispatch {
        task: "tsk_review01".into(),
        agent: "agent".into(),
        key: "synthetic-review-request-1".into(),
        explicit: false,
    };
    let job = runtime.dispatch(request.clone()).await.unwrap();
    if case.starts_with("restart_") {
        if case == "restart_observation" {
            let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), job.wait())
                .await
                .unwrap()
                .unwrap();
            let Err(Error::Start(error)) = outcome.as_ref() else {
                panic!("{outcome:?}")
            };
            let StartError::AfterClaim(failure) = error.as_ref() else {
                panic!("{error:?}")
            };
            assert_eq!(failure.phase, start::StartPhase::Preparing);
            assert!(
                failure.claim.process.is_some(),
                "failure must retain original owned child identity"
            );
            assert!(matches!(
                failure.cause.as_ref(),
                StartError::Store(StoreError::StaleEpoch)
            ));
            assert!(failure.cleanup.is_none() && failure.delivery_cleanup.is_none());
            assert!(
                work.is_idle(),
                "observation refusal must definitely reap before reporting"
            );
            assert!(
                !root
                    .path()
                    .join(".orchestry/workspaces/tsk_review01/marker")
                    .exists()
            );
            let report = runtime.drain().await;
            assert_eq!(report.failed, 1);
            let view = f.storage.read(caller()).await.unwrap();
            assert!(view.read_leases().await.unwrap().is_empty());
            let Entity::Run(run) = view
                .get(EntityKind::Run, "run_0000001")
                .await
                .unwrap()
                .unwrap()
                .entity
            else {
                panic!()
            };
            assert_eq!(run.status, RunStatus::Failed);
            drop(view);
            let replay = runtime
                .dispatch(request.clone())
                .await
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert!(
                matches!(replay.as_ref(), Ok(Outcome::Replay(_))),
                "durable receipt precedes mutable failed admission"
            );
            let mut fresh = request;
            fresh.key.push_str("-new");
            assert!(matches!(runtime.dispatch(fresh).await, Err(Error::Stopped)));
            assert_eq!(runtime.shutdown().await.failed, 1);
            f.sqlite.as_ref().unwrap().close().await.unwrap();
            eprintln!(
                "BOUND_NATIVE restart_observation original_identity_retained=true never_released=true definitely_reaped=true failed_once=true admission_stopped=true"
            );
            return;
        }
        if case == "restart_prior" {
            let outcome = job.wait().await.unwrap();
            assert!(matches!(
                outcome.as_ref(),
                Ok(Outcome::Blocked(Blocked::Recovery))
            ));
            let report = runtime.drain().await;
            assert_eq!(report.restart_remaining, 1);
            assert_eq!(report.blocked, 1);
            assert!(
                f.storage
                    .read(caller())
                    .await
                    .unwrap()
                    .get(EntityKind::Run, "run_0000001")
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(
                !root
                    .path()
                    .join(".orchestry/workspaces/tsk_review01/marker")
                    .exists()
            );
            assert_eq!(runtime.shutdown().await.failed, 0);
            f.sqlite.as_ref().unwrap().close().await.unwrap();
            eprintln!("BOUND_NATIVE restart_prior refused_before_prepare=true remaining=1");
            return;
        }
        let working = root.path().join(".orchestry/workspaces/tsk_review01");
        appeared(&working.join("marker")).await;
        let before = f
            .storage
            .read(caller())
            .await
            .unwrap()
            .read_lease("tsk_review01")
            .await
            .unwrap()
            .unwrap();
        let session = runtime.authority.as_ref().unwrap().session.clone();
        let expected = before.clone();
        f.storage.transaction(caller(), Lane::Entities, move |unit| {
            let binding = unit.get_restart_binding("tsk_review01")?.unwrap();
            assert_eq!(binding.session, session.sequence);
            assert_eq!(binding.lease, expected);
            let row = unit.get(EntityKind::Run, &expected.run)?.unwrap();
            let Entity::Run(run) = row.entity else { panic!() };
            assert_eq!(run.status, RunStatus::Running);
            assert!(matches!(binding.evidence, orch_core::store::leases::restart::ExecutionIdentity::Local { pid, .. } if Some(pid)==run.pid));
            Ok(())
        }).await.unwrap();
        let authority = runtime.authority.as_ref().unwrap();
        let binding = f
            .storage
            .transaction(caller(), Lane::Entities, |unit| {
                Ok(unit.get_restart_binding("tsk_review01")?.unwrap())
            })
            .await
            .unwrap();
        let mut wrong_caller = caller();
        wrong_caller.project = "other".into();
        assert!(matches!(
            authority.storage(&wrong_caller),
            Err(StoreError::StaleEpoch)
        ));
        let mut changed = before.clone();
        changed.epoch += 1;
        assert!(matches!(
            authority
                .renew(changed, binding.evidence.clone(), clock.now_ms())
                .await,
            Err(StoreError::StaleEpoch)
        ));
        let mut changed = before.clone();
        changed.run.push_str("-other");
        assert!(matches!(
            authority
                .renew(changed, binding.evidence.clone(), clock.now_ms())
                .await,
            Err(StoreError::StaleEpoch)
        ));
        let orch_core::store::leases::restart::ExecutionIdentity::Local {
            boot_id,
            pid,
            start_ticks,
        } = &binding.evidence
        else {
            panic!()
        };
        let wrong_identity = orch_core::process::ProcessIdentity {
            pid: *pid,
            start: orch_core::process::ProcessStart::from_recorded(&format!(
                "linux:{boot_id}:{}",
                start_ticks + 1
            ))
            .unwrap(),
        };
        assert!(matches!(
            authority.observe(runtime.deps.process.as_ref(), &wrong_identity),
            Err(StoreError::StaleEpoch)
        ));
        for evidence in [
            orch_core::store::leases::restart::ExecutionIdentity::Local {
                boot_id: boot_id.clone(),
                pid: *pid,
                start_ticks: start_ticks + 1,
            },
            orch_core::store::leases::restart::ExecutionIdentity::Local {
                boot_id: boot_id.clone(),
                pid: u32::MAX,
                start_ticks: *start_ticks,
            },
            orch_core::store::leases::restart::ExecutionIdentity::Peer {
                alias: "peer".into(),
                execution_key: "key".into(),
                session: "asserted".into(),
            },
        ] {
            assert!(matches!(
                authority
                    .renew(before.clone(), evidence, clock.now_ms())
                    .await,
                Err(StoreError::StaleEpoch)
            ));
        }
        assert_eq!(
            f.storage
                .read(caller())
                .await
                .unwrap()
                .read_lease("tsk_review01")
                .await
                .unwrap()
                .as_ref(),
            Some(&before)
        );
        if case == "restart_overflow" {
            clock.advance_ms(i64::MAX - clock.now_ms());
            let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), job.wait())
                .await
                .unwrap()
                .unwrap();
            assert!(
                matches!(
                    outcome.as_ref(),
                    Err(Error::Store(StoreError::CounterExhausted))
                ),
                "{outcome:?}"
            );
            assert_eq!(runtime.drain().await.failed, 1);
            assert!(work.is_idle());
            let view = f.storage.read(caller()).await.unwrap();
            assert_eq!(view.read_lease("tsk_review01").await.unwrap(), Some(before));
            let Entity::Run(run) = view
                .get(EntityKind::Run, "run_0000001")
                .await
                .unwrap()
                .unwrap()
                .entity
            else {
                panic!()
            };
            assert_eq!(run.status, RunStatus::Running);
            assert!(!root.path().join("after-gate").exists());
            drop(view);
            let mut fresh = request;
            fresh.key.push_str("-new");
            assert!(matches!(runtime.dispatch(fresh).await, Err(Error::Stopped)));
            assert_eq!(runtime.shutdown().await.failed, 1);
            f.sqlite.as_ref().unwrap().close().await.unwrap();
            eprintln!(
                "BOUND_NATIVE restart_overflow typed_primary=true original_reaped=true no_finish=true stopped=true"
            );
            return;
        }
        let replacement = if matches!(
            case,
            "restart_replaced" | "restart_lost" | "restart_replaced_exit"
        ) {
            let old = before.clone();
            Some(
                f.storage
                    .transaction(caller(), Lane::Entities, move |u| {
                        u.release_lease(&old.task, &old.lineage, old.epoch)?;
                        let ClaimOutcome::Granted(new) = u.claim_lease(
                            &NewLease {
                                task: old.task,
                                agent: old.agent,
                                run: "replacement-run".into(),
                            },
                            20,
                        )?
                        else {
                            panic!("replacement held")
                        };
                        Ok(new)
                    })
                    .await
                    .unwrap(),
            )
        } else {
            None
        };
        if let Some(replacement) = replacement {
            assert!(replacement.epoch > before.epoch);
            if case == "restart_replaced_exit" {
                std::fs::write(root.path().join("gate"), b"continue\n").unwrap();
                std::thread::sleep(std::time::Duration::from_millis(1500));
            }
            if case == "restart_lost" {
                drop(job);
            } else {
                let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), job.wait())
                    .await
                    .unwrap()
                    .unwrap();
                assert!(
                    matches!(outcome.as_ref(), Err(Error::Store(StoreError::StaleEpoch))),
                    "{outcome:?}"
                );
            }
            let report = tokio::time::timeout(std::time::Duration::from_secs(10), runtime.drain())
                .await
                .unwrap();
            assert_eq!(report.failed, 1, "{report:?}");
            assert!(work.is_idle());
            let view = f.storage.read(caller()).await.unwrap();
            assert_eq!(
                view.read_lease("tsk_review01").await.unwrap(),
                Some(replacement)
            );
            let Entity::Run(run) = view
                .get(EntityKind::Run, "run_0000001")
                .await
                .unwrap()
                .unwrap()
                .entity
            else {
                panic!()
            };
            assert_eq!(run.status, RunStatus::Running);
            drop(view);
            let mut fresh = request;
            fresh.key.push_str("-new");
            assert!(matches!(runtime.dispatch(fresh).await, Err(Error::Stopped)));
            assert_eq!(runtime.shutdown().await.failed, 1);
            f.sqlite.as_ref().unwrap().close().await.unwrap();
            eprintln!(
                "BOUND_NATIVE {case} original_reaped=true replacement_untouched=true no_finish=true stopped=true"
            );
            return;
        }
        // A wall-clock jump beyond the old expiry simulates elapsed wake ordering;
        // it is not a claim of physical suspend or restore qualification.
        let wake = clock.advance_ms(300_000);
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let current = f
                    .storage
                    .read(caller())
                    .await
                    .unwrap()
                    .read_lease("tsk_review01")
                    .await
                    .unwrap()
                    .unwrap();
                if current.expires_at == wake + orch_core::store::leases::LEASE_MS {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert!(before.expires_at < wake);
        if case == "restart_chatter" {
            std::fs::write(root.path().join("stop-output"), b"stop").unwrap();
        }
        if case == "restart_cancel" {
            drop(job);
            assert!(runtime.cancel("tsk_review01").await);
        } else {
            if case == "restart_chatter" {
                // Keep draining stdout while the child reaches the FIFO reader.
                let gate = root.path().join("gate");
                tokio::task::spawn_blocking(move || std::fs::write(gate, b"continue\n"))
                    .await
                    .expect("gate writer task")
                    .expect("gate write");
            } else {
                std::fs::write(root.path().join("gate"), b"continue\n").unwrap();
            }
            if case == "restart_exit_race" {
                // Withhold only this current-thread executor. The actual child
                // completes independently before both EOF and tick are serviced.
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                while orch_infra::clock::observe_local_process(*pid).is_ok() {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "original child did not exit"
                    );
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                assert!(root.path().join("after-gate").exists());
                std::thread::sleep(std::time::Duration::from_millis(1500));
            }
            let result = tokio::time::timeout(std::time::Duration::from_secs(10), job.wait())
                .await
                .unwrap()
                .unwrap();
            assert!(
                matches!(
                    result.as_ref(),
                    Ok(Outcome::Finished(Disposition::Committed))
                ),
                "{result:?}"
            );
        }
        let report = runtime.drain().await;
        assert_eq!(report.failed, 0, "{report:?}");
        assert_eq!(report.restart_remaining, 0);
        assert!(work.is_idle());
        let view = f.storage.read(caller()).await.unwrap();
        assert!(view.read_leases().await.unwrap().is_empty());
        let Entity::Run(run) = view
            .get(EntityKind::Run, "run_0000001")
            .await
            .unwrap()
            .unwrap()
            .entity
        else {
            panic!()
        };
        assert_eq!(
            run.status,
            if case == "restart_cancel" {
                RunStatus::Cancelled
            } else {
                RunStatus::Succeeded
            }
        );
        drop(view);
        if matches!(case, "restart_exit_race" | "restart_chatter") {
            let before_replay = f
                .storage
                .read(caller())
                .await
                .unwrap()
                .get(EntityKind::Run, "run_0000001")
                .await
                .unwrap();
            let replay = runtime
                .dispatch(request)
                .await
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert!(
                matches!(replay.as_ref(), Ok(Outcome::Replay(_))),
                "{replay:?}"
            );
            let view = f.storage.read(caller()).await.unwrap();
            assert_eq!(
                view.get(EntityKind::Run, "run_0000001").await.unwrap(),
                before_replay
            );
            assert!(view.read_leases().await.unwrap().is_empty());
            assert!(root.path().join("after-gate").exists());
        }
        assert_eq!(runtime.shutdown().await.failed, 0);
        f.sqlite.as_ref().unwrap().close().await.unwrap();
        eprintln!(
            "BOUND_NATIVE {case} original_binding=true renewed_after_old_utc_expiry=true same_child=true reaped=true"
        );
        return;
    }
    storage.entered.notified().await;
    let working = root.path().join(".orchestry/workspaces/tsk_review01");
    if matches!(
        case,
        "cancel_persist"
            | "cancel_before_merge"
            | "criteria_writer_race"
            | "criteria_finish_race"
            | "empty_finish_race"
    ) {
        let token = runtime
            .cancels
            .lock()
            .unwrap()
            .get("tsk_review01")
            .unwrap()
            .clone();
        *storage.metadata_fault.lock().unwrap() = Some(MetadataFault {
            at: if case == "criteria_finish_race" {
                2
            } else if case == "empty_finish_race" || case == "cancel_before_merge" {
                1
            } else {
                0
            },
            cancel: if case == "criteria_writer_race"
                || case == "criteria_finish_race"
                || case == "empty_finish_race"
            {
                None
            } else {
                Some(token)
            },
        });
    }
    storage.release.notify_one();
    if gated {
        appeared(&root.path().join("criteria-ready")).await;
    }
    if case == "cancel_between_criteria" {
        *storage.cancel_on_read.lock().unwrap() = Some(
            runtime
                .cancels
                .lock()
                .unwrap()
                .get("tsk_review01")
                .unwrap()
                .clone(),
        );
        std::fs::write(root.path().join("gate"), b"continue\n").unwrap();
    }
    if case == "stale_criteria" {
        f.storage
            .transaction(caller(), Lane::Entities, |u| {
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
            .await
            .unwrap();
        std::fs::write(root.path().join("gate"), b"continue\n").unwrap();
    }
    if case == "post_cancel" {
        appeared(&working.join("marker")).await;
    }
    if case == "cancel_criteria" || case == "post_cancel" {
        assert!(runtime.cancel("tsk_review01").await);
    }
    if case == "merge_admitted" {
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            merge_gate.entered.notified(),
        )
        .await
        .unwrap();
        assert!(
            !runtime.cancel("tsk_review01").await,
            "cancel cannot claim it undid an admitted irreversible merge"
        );
        merge_gate.release.notify_one();
    }
    let outcome = job.wait().await.unwrap();
    let report = runtime.drain().await;
    if case.starts_with("cancel_") || case == "post_cancel" {
        assert!(
            !root.path().join("marker").exists(),
            "cancellation acknowledged before completion still merged {case}/{kind}"
        );
    }
    assert_eq!(
        report.failed,
        usize::from(case == "criteria_writer_race"),
        "{case}/{kind}: {outcome:?} {report:?}"
    );
    let view = f.storage.read(caller()).await.unwrap();
    let row = view
        .get(EntityKind::Task, "tsk_review01")
        .await
        .unwrap()
        .unwrap();
    let Entity::Task(task) = row.entity else {
        panic!()
    };
    let Entity::Run(run) = view
        .get(EntityKind::Run, "run_0000001")
        .await
        .unwrap()
        .unwrap()
        .entity
    else {
        panic!()
    };
    let cancelled = case.starts_with("cancel_") || case == "post_cancel";
    let expected = if case == "failure_retry" {
        TaskStatus::Retrying
    } else if case == "failure_final" {
        TaskStatus::Failed
    } else if cancelled {
        TaskStatus::Cancelled
    } else if case == "criterion_output" || case == "criterion_stderr" || case == "merge_admitted" {
        TaskStatus::Done
    } else {
        TaskStatus::Review
    };
    assert_eq!(
        task.status, expected,
        "{case}/{kind}: task={task:?} run={run:?}"
    );
    assert_eq!(
        run.status,
        if case.starts_with("failure_") {
            RunStatus::Failed
        } else if case == "post_cancel" {
            RunStatus::Cancelled
        } else {
            RunStatus::Succeeded
        }
    );
    assert_eq!(
        view.read_retry("tsk_review01").await.unwrap().is_some(),
        case == "failure_retry"
    );
    assert!(view.read_leases().await.unwrap().is_empty());
    if case == "merge_admitted" {
        assert_eq!(std::fs::read(root.path().join("marker")).unwrap(), b"x");
    }
    if case == "criterion_output" {
        let output = &task.review_results.as_ref().unwrap()[0].output;
        assert!(
            output.contains("criterion-λ") && output.contains("stderr-雪"),
            "{output:?}"
        );
    }
    if case.ends_with("_limit") {
        let result = &task.review_results.as_ref().unwrap()[0];
        assert!(!result.passed);
        assert!(result.output.chars().count() <= crate::review_runner::MAX_RESULT_OUTPUT_CHARS);
    }
    if matches!(
        case,
        "stale_criteria" | "criteria_writer_race" | "criteria_finish_race" | "empty_finish_race"
    ) {
        assert!(task.review_results.is_none());
    }
    if case == "criterion_stderr" {
        assert!(
            task.review_results.as_ref().unwrap()[0]
                .output
                .contains("stderr-雪")
        );
    }
    if case == "cancel_between_criteria" {
        let results = task.review_results.as_ref().unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].criterion, orch_domain::ReviewCriterion::Lint);
        assert!(results[0].passed);
    }
    if cancelled {
        assert!(
            !root.path().join("marker").exists(),
            "cancelled completion merged {case}/{kind}"
        );
        assert!(!root.path().join("criteria-marker").exists());
    }
    drop(view);
    assert!(work.is_idle());
    if case == "replay" {
        for policy in ["dependency", "agent", "goal", "scope"] {
            f.storage
                .transaction(caller(), Lane::Entities, move |u| {
                    let row = u.get(EntityKind::Task, "tsk_review01")?.unwrap();
                    let Entity::Task(mut task) = row.entity else {
                        panic!()
                    };
                    if policy == "dependency" {
                        let mut other = orch_core::test_support::make_task();
                        other.id = "tsk_dep01".into();
                        other.status = TaskStatus::Todo;
                        u.create(Entity::Task(Box::new(other)))?;
                        task.depends_on = vec!["tsk_dep01".into()];
                    }
                    if policy == "agent" {
                        let a = u.get(EntityKind::Agent, "agent")?.unwrap();
                        let Entity::Agent(mut agent) = a.entity else {
                            panic!()
                        };
                        agent.status = orch_domain::AgentStatus::Running;
                        agent.current_task = Some("other".into());
                        u.update(Entity::Agent(agent), a.revision)?;
                    }
                    if policy == "goal" {
                        u.create(Entity::Goal(Box::new(orch_domain::Goal {
                            id: "goal".into(),
                            title: "synthetic".into(),
                            description: String::new(),
                            status: orch_domain::GoalStatus::Paused,
                            assignee: None,
                            created_at: "synthetic".into(),
                            updated_at: None,
                        })))?;
                        task.goal_id = Some("goal".into());
                    }
                    if policy == "scope" {
                        task.scope = Some(vec!["replay/**".into()]);
                        let mut other = orch_core::test_support::make_task();
                        other.id = "tsk_scope01".into();
                        other.status = TaskStatus::InProgress;
                        other.scope = task.scope.clone();
                        u.create(Entity::Task(Box::new(other)))?;
                    }
                    u.update(Entity::Task(task), row.revision)?;
                    Ok(())
                })
                .await
                .unwrap();
            let result = runtime
                .dispatch(request.clone())
                .await
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert!(
                matches!(result.as_ref(),Ok(Outcome::Replay(Some(run))) if run=="run_0000001"),
                "{policy}: {result:?}"
            );
            assert_eq!(runtime.drain().await.failed, 0);
        }
        let mut mismatch = request;
        mismatch.explicit = true;
        let result = runtime
            .dispatch(mismatch)
            .await
            .err()
            .expect("mismatched body must refuse before admission");
        assert!(
            matches!(&result,Error::Start(error) if matches!(error.as_ref(),StartError::RequestKeyConflict)),
            "{result:?}"
        );
        runtime.drain().await;
    }
    runtime.shutdown().await;
    if let Some(sql) = &f.sqlite {
        sql.close().await.unwrap();
    }
    eprintln!("REVIEW_REGRESSION case={case} kind={kind} native=true reaped=true");
}

#[test]
fn renewal_failure_keeps_typed_primary_and_cleanup() {
    for adapter in [None, Some("adapter diagnostic".to_owned())] {
        let error = reap_failure(
            Some(StoreError::StaleEpoch),
            adapter.clone(),
            orch_core::Error::other("cleanup unavailable"),
        );
        let diagnostic = format!("{error:?}");
        assert!(
            diagnostic.contains("StaleEpoch"),
            "typed primary lost: {diagnostic}"
        );
        assert!(
            diagnostic.contains("cleanup unavailable"),
            "cleanup lost: {diagnostic}"
        );
        if let Some(ref adapter) = adapter {
            assert!(diagnostic.contains(adapter));
        }
        let Error::RenewalReap {
            primary,
            adapter: retained,
            cleanup,
        } = error
        else {
            panic!("{diagnostic}")
        };
        assert!(matches!(*primary, StoreError::StaleEpoch));
        assert_eq!(retained, adapter);
        assert!(cleanup.to_string().contains("cleanup unavailable"));
    }
    let error = reap_failure(
        None,
        Some("adapter failure".into()),
        orch_core::Error::other("cleanup"),
    );
    assert!(matches!(
        error,
        Error::Reap {
            primary: Some(_),
            ..
        }
    ));
}

// Plain write injects only the new mail acknowledgment. All admitted lifecycle
// writes retain the existing owned settlement entry point without interception.
struct MailFault {
    inner: Arc<dyn Storage>,
    mode: &'static str,
    calls: AtomicUsize,
}
#[async_trait::async_trait]
impl Storage for MailFault {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }
    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        if lane != Lane::Entities {
            return self.inner.write(caller, lane, work).await;
        }
        let view = self.inner.read(caller.clone()).await?;
        let running = matches!(view.get(EntityKind::Run, "run_0000001").await?,
            Some(Record {entity: Entity::Run(run), ..}) if run.status == RunStatus::Running);
        drop(view);
        if !running
            || self
                .calls
                .compare_exchange(0, 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_err()
        {
            return self.inner.write(caller, lane, work).await;
        }
        if self.mode == "before" {
            return Err(StoreError::Backend(orch_core::Error::other(
                "mail before callback",
            )));
        }
        if self.mode == "replace" || self.mode == "stale" || self.mode == "late" {
            let mode = self.mode;
            self.inner
                .transaction(caller.clone(), lane, move |u| {
                    if mode == "stale" {
                        let row = u.get(EntityKind::Agent, "mail-agent")?.unwrap();
                        let Entity::Agent(mut agent) = row.entity else {
                            panic!()
                        };
                        agent.current_task = Some("another-task".into());
                        u.update(Entity::Agent(agent), row.revision)?;
                    } else {
                        let row = u.get(EntityKind::Message, "msg_mail_original")?.unwrap();
                        let Entity::Message(mut message) = row.entity else {
                            panic!()
                        };
                        message.body = "replacement not in original prompt".into();
                        if mode == "late" {
                            message.id = "msg_mail_later".into();
                            u.create(Entity::Message(message))?;
                        } else {
                            u.update(Entity::Message(message), row.revision)?;
                        }
                    }
                    Ok(())
                })
                .await?;
        }
        self.inner.write(caller, lane, work).await?;
        if self.mode == "after" {
            return Err(StoreError::Backend(orch_core::Error::other(
                "mail after callback",
            )));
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
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}
async fn mailbox_faults() {
    for kind in ["memory", "file", "sqlite"] {
        for mode in ["before", "after", "stale", "replace", "late"] {
            let f = Fixture::new(kind).await;
            let root = tempfile::tempdir().unwrap();
            std::fs::create_dir(root.path().join(".orchestry")).unwrap();
            let lineage = f
                .storage
                .transaction(caller(), Lane::Entities, |u| {
                    let mut task = orch_core::test_support::make_task();
                    task.id = "tsk_mail0001".into();
                    task.status = TaskStatus::Todo;
                    task.assignee = None;
                    task.attempts = 0;
                    task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
                    u.create(Entity::Task(Box::new(task)))?;
                    let mut agent = orch_core::test_support::make_agent();
                    agent.id = "mail-agent".into();
                    agent.adapter = "shell".into();
                    agent.status = orch_domain::AgentStatus::Idle;
                    agent.current_task = None;
                    agent.config.command = Some("printf mailbox-output".into());
                    u.create(Entity::Agent(Box::new(agent)))?;
                    u.create(Entity::Message(Box::new(orch_domain::Message {
                        id: "msg_mail_original".into(),
                        channel: orch_domain::MessageChannel::Direct,
                        from_agent_id: "sender".into(),
                        to_agent_id: Some("mail-agent".into()),
                        subject: "subject".into(),
                        body: "original prompt body".into(),
                        created_at: "2025-01-01T00:00:00.000Z".into(),
                        expires_at: None,
                        status: orch_domain::MessageStatus::Pending,
                        delivered_at: None,
                        team_id: None,
                        reply_to: None,
                    })))?;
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
            let storage = Arc::new(MailFault {
                inner: f.storage.clone(),
                mode,
                calls: AtomicUsize::new(0),
            });
            let (manager, work, _seal) = real(root.path());
            let ports =
                crate::container::diagnostic_fixture::native_runtime_ports(root.path()).await;
            let runtime = Runtime::new(
                Dependencies {
                    storage: storage.clone(),
                    caller: caller(),
                    scratch: f.scratch.clone(),
                    process: manager.clone(),
                    factory: Arc::new(factory_for(ports.process, manager, 2)),
                    admission: Arc::new(orch_core::process::NoopSpawnAdmission),
                    workspace: ports.workspace,
                    config: orch_domain::default_config(),
                    normal: Some(Arc::new(
                        crate::orchestrator::lifecycle_v2::assembly::TrustedNormalSource {
                            config: Arc::new(orch_infra::storage::FileConfigStore::new(
                                orch_infra::storage::Paths::new(root.path()),
                            )),
                        },
                    )),
                    inbound: None,
                    templates: ports.templates,
                    skills: Arc::new(FakeSkillLoader::new()),
                    clock: Arc::new(FixedClock::new()),
                    ids: Arc::new(SeqIdGenerator::new()),
                    events: Arc::new(crate::events::EventBus::new()),
                    drop_completion_workspace: false,
                },
                ports.spool,
                lineage,
            )
            .unwrap();
            let request = Dispatch {
                task: "tsk_mail0001".into(),
                agent: "mail-agent".into(),
                key: "native-mail-fault".into(),
                explicit: false,
            };
            let response = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                runtime.dispatch(request.clone()).await.unwrap().wait(),
            )
            .await
            .unwrap()
            .unwrap();
            let failed = matches!(mode, "before" | "after" | "stale");
            if failed {
                let Err(Error::Mail { primary, cleanup }) = response.as_ref() else {
                    panic!("{kind}/{mode}: {response:?}")
                };
                assert!(cleanup.is_none(), "{cleanup:?}");
                if mode == "stale" {
                    assert!(matches!(primary.as_ref(), StoreError::StaleEpoch));
                } else {
                    assert!(matches!(primary.as_ref(), StoreError::Backend(_)));
                }
            } else {
                assert!(
                    matches!(
                        response.as_ref(),
                        Ok(Outcome::Finished(Disposition::Committed))
                    ),
                    "{response:?}"
                );
            }
            assert!(work.is_idle(), "{kind}/{mode}: child definitely reaped");
            let view = f.storage.read(caller()).await.unwrap();
            let row = view
                .get(EntityKind::Run, "run_0000001")
                .await
                .unwrap()
                .unwrap();
            let Entity::Run(run) = &row.entity else {
                panic!()
            };
            assert!(run.prompt.contains("original prompt body"));
            assert!(!run.prompt.contains("replacement not in original prompt"));
            assert!(orch_infra::clock::observe_local_process(run.pid.unwrap()).is_err());
            assert_eq!(
                run.status,
                if failed {
                    RunStatus::Running
                } else {
                    RunStatus::Succeeded
                }
            );
            assert_eq!(view.read_leases().await.unwrap().len(), usize::from(failed));
            let mail = view
                .get(EntityKind::Message, "msg_mail_original")
                .await
                .unwrap()
                .unwrap();
            let Entity::Message(message) = &mail.entity else {
                panic!()
            };
            let delivered = mode == "after" || mode == "late";
            assert_eq!(
                message.status,
                if delivered {
                    orch_domain::MessageStatus::Delivered
                } else {
                    orch_domain::MessageStatus::Pending
                }
            );
            assert_eq!(message.delivered_at.is_some(), delivered);
            assert_eq!(
                mail.revision.get(),
                if delivered || mode == "replace" { 2 } else { 1 }
            );
            if mode == "late" {
                assert!(
                    matches!(view.get(EntityKind::Message,"msg_mail_later").await.unwrap().unwrap().entity,Entity::Message(m) if m.status==orch_domain::MessageStatus::Pending)
                );
            }
            drop(view);
            assert!(matches!(
                runtime
                    .dispatch(request.clone())
                    .await
                    .unwrap()
                    .wait()
                    .await
                    .unwrap()
                    .as_ref(),
                Ok(Outcome::Replay(_))
            ));
            let view = f.storage.read(caller()).await.unwrap();
            assert_eq!(
                view.get(EntityKind::Run, "run_0000001").await.unwrap(),
                Some(row)
            );
            assert_eq!(
                view.get(EntityKind::Message, "msg_mail_original")
                    .await
                    .unwrap(),
                Some(mail)
            );
            drop(view);
            assert_eq!(storage.calls.load(Ordering::SeqCst), 1);
            if failed {
                let mut fresh = request;
                fresh.key.push_str("-new");
                assert!(matches!(runtime.dispatch(fresh).await, Err(Error::Stopped)));
            }
            assert_eq!(runtime.shutdown().await.failed, usize::from(failed));
            if let Some(sqlite) = &f.sqlite {
                sqlite.close().await.unwrap();
            }
            eprintln!(
                "NATIVE_MAIL {kind}/{mode} original_snapshot=true reaped=true one_write=true replay_unchanged=true"
            );
        }
    }
}
