//! Actual v3 bridge and same-writer decision fences; all inputs are synthetic.
use super::owner::{Disposition, Failure, Owner};
use super::owner_tests::spool;
use super::tests::seed;
use super::*;
use crate::container::{
    diagnostic_fixture::Fixture,
    finish_spool::port::{
        CriteriaObservation, CriteriaState, CriterionOutcome, DecisionContext, StoredFinish,
    },
};
use orch_core::store::{CommitEvidence, ConfigEntry, ReadSnapshot, StorageExt, WriteWork};
use orch_domain::{
    ApprovalPolicy,
    ReviewCriterion::{self, *},
    ReviewResult,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
fn caller() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "daemon".into(),
        },
    }
}
fn observed(results: &[(ReviewCriterion, bool)]) -> CriteriaObservation {
    CriteriaObservation {
        state: CriteriaState::Observed,
        results: results
            .iter()
            .map(|&(criterion, passed)| CriterionOutcome { criterion, passed })
            .collect(),
    }
}
async fn configure(
    storage: &dyn Storage,
    criteria: Vec<ReviewCriterion>,
    preapproval: bool,
    terminal: bool,
) {
    storage
        .transaction(caller(), Lane::Entities, move |u| {
            let row = u.get(EntityKind::Task, "task")?.unwrap();
            let Entity::Task(mut task) = row.entity else {
                panic!()
            };
            task.review_criteria = Some(criteria);
            task.title = "unrelated title edit".into();
            task.workspace = Some("display-only".into());
            if terminal {
                task.status = TaskStatus::Failed;
            }
            u.update(Entity::Task(task), row.revision)?;
            let entity = Entity::Config(ConfigEntry {
                key: "preapproval".into(),
                value: preapproval.to_string(),
            });
            if let Some(row) = u.get(EntityKind::Config, "preapproval")? {
                u.update(entity, row.revision)?;
            } else {
                u.create(entity)?;
            }
            Ok(())
        })
        .await
        .unwrap();
}
struct RetryEdit {
    inner: Arc<dyn Storage>,
    calls: AtomicUsize,
}
#[async_trait::async_trait]
impl Storage for RetryEdit {
    async fn read(&self, c: Caller) -> Result<Box<dyn ReadSnapshot>> {
        self.inner.read(c).await
    }
    async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> Result<()> {
        panic!("ordinary finish write")
    }
    async fn write_daemon_owned(
        &self,
        c: Caller,
        l: Lane,
        w: WriteWork,
        e: Arc<dyn CommitEvidence>,
    ) -> Result<()> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            configure(self.inner.as_ref(), vec![Lint, TestPass], true, false).await;
            return Err(StoreError::Backend(orch_core::Error::other(
                "synthetic noncommit",
            )));
        }
        self.inner.write_daemon_owned(c, l, w, e).await
    }
}
#[tokio::test]
async fn v3_decisions_fence_direct_reopened_and_retry_submission_on_three_adapters() {
    for kind in ["memory", "file", "sqlite"] {
        for mode in ["live", "reopen", "committed", "retry"] {
            for case in [
                "passed",
                "added",
                "removed",
                "reordered",
                "auto_failed",
                "auto_failed_added",
                "auto_empty",
                "auto_empty_added",
                "revoked",
                "cancelled",
                "unexecuted",
                "incomplete",
                "terminal",
                "historical",
                "explicit",
            ] {
                if mode == "retry" && case != "added" {
                    continue;
                }
                let f = Fixture::new(kind).await;
                let mut r = seed(f.storage.as_ref()).await;
                r.outcome.status = RunStatus::Succeeded;
                r.outcome.error = None;
                r.outcome.error_kind = None;
                r.policy.retry = None;
                r.policy.completion_override = Some(TaskStatus::Done);
                r.policy.remove_workspace = true;
                let mut captured = vec![Lint];
                let mut current = vec![Lint];
                let mut observation = observed(&[(Lint, true)]);
                let mut expected = TaskStatus::Done;
                let auto = case.starts_with("auto_") || case == "revoked";
                match case {
                    "added" | "auto_failed_added" => {
                        current.push(TestPass);
                        expected = TaskStatus::Review;
                    }
                    "removed" => {
                        captured.push(TestPass);
                        observation = observed(&[(Lint, true), (TestPass, true)]);
                        expected = TaskStatus::Review;
                    }
                    "reordered" => {
                        captured = vec![TestPass, Lint];
                        current = vec![Lint, TestPass];
                        observation = observed(&[(Lint, true), (TestPass, true)]);
                        expected = TaskStatus::Review;
                    }
                    "auto_failed" => {
                        captured.push(TestPass);
                        current = captured.clone();
                        observation = observed(&[(Lint, false)]);
                    }
                    "auto_empty" => {
                        captured.clear();
                        current.clear();
                        observation = observed(&[]);
                    }
                    "auto_empty_added" => {
                        captured.clear();
                        observation = observed(&[]);
                        expected = TaskStatus::Review;
                    }
                    "revoked" => expected = TaskStatus::Review,
                    "cancelled" => {
                        captured.push(TestPass);
                        current = captured.clone();
                        observation.state = CriteriaState::Cancelled;
                        expected = TaskStatus::Cancelled;
                    }
                    "unexecuted" => {
                        observation = CriteriaObservation {
                            state: CriteriaState::Unexecuted,
                            results: vec![],
                        };
                        expected = TaskStatus::Review;
                    }
                    "incomplete" => {
                        captured.push(TestPass);
                        current = captured.clone();
                        expected = TaskStatus::Review;
                    }
                    "terminal" => expected = TaskStatus::Failed,
                    _ => {}
                }
                if case == "auto_failed_added" {
                    observation = observed(&[(Lint, false)]);
                }
                r.policy.decision = if case == "historical" {
                    None
                } else if case == "explicit" {
                    Some(DecisionContext::ExplicitOverride)
                } else if auto {
                    r.policy.approval_policy = Some(ApprovalPolicy::Auto);
                    r.policy.completion_override = None;
                    Some(DecisionContext::Auto {
                        configuration: captured.clone(),
                        observation,
                    })
                } else {
                    if expected == TaskStatus::Cancelled {
                        r.policy.completion_override = Some(TaskStatus::Cancelled);
                        r.policy.remove_workspace = false;
                    } else if matches!(case, "unexecuted" | "incomplete") {
                        r.policy.completion_override = Some(TaskStatus::Review);
                        r.policy.remove_workspace = false;
                    }
                    Some(DecisionContext::Criteria {
                        configuration: captured.clone(),
                        observation,
                    })
                };
                configure(f.storage.as_ref(), captured, true, false).await;
                f.storage
                    .transaction(caller(), Lane::Entities, |u| {
                        let row = u.get(EntityKind::Task, "task")?.unwrap();
                        let Entity::Task(mut task) = row.entity else {
                            panic!()
                        };
                        task.review_results = Some(vec![ReviewResult {
                            criterion: Lint,
                            passed: true,
                            output: "actual observation".into(),
                        }]);
                        u.update(Entity::Task(task), row.revision)?;
                        Ok(())
                    })
                    .await
                    .unwrap();
                let mut sp = spool(&f).await;
                sp.persist(r.clone()).await.unwrap();
                let selected = sp.select_exact(r.clone()).await.unwrap().unwrap();
                assert!(matches!(selected.record(),StoredFinish::V2(saved) if saved.as_ref()==&r));
                drop(selected);
                if mode == "committed" {
                    // Persisted record survives a committed write before unlink.
                    finish_attempt_guarded(f.storage.as_ref(), caller(), r.clone(), true)
                        .await
                        .unwrap();
                    let view = f.storage.read(caller()).await.unwrap();
                    let Entity::Task(t) = view
                        .get(EntityKind::Task, "task")
                        .await
                        .unwrap()
                        .unwrap()
                        .entity
                    else {
                        panic!()
                    };
                    expected = t.status;
                }
                if mode == "reopen" || mode == "committed" {
                    drop(sp);
                    sp = spool(&f).await;
                }
                if mode != "retry" {
                    configure(
                        f.storage.as_ref(),
                        current,
                        case != "revoked",
                        case == "terminal" && mode != "committed",
                    )
                    .await;
                }
                // Existing terminal rows must win even on replay.
                if mode == "committed" && case == "terminal" {
                    expected = TaskStatus::Done;
                }
                let retry = Arc::new(RetryEdit {
                    inner: f.storage.clone(),
                    calls: AtomicUsize::new(0),
                });
                let storage: Arc<dyn Storage> = if mode == "retry" {
                    retry.clone()
                } else {
                    f.storage.clone()
                };
                let owner = Owner::new_runtime(storage, sp.clone(), caller(), r.lineage.clone());
                // Absent provenance is only the retained earlier format, which
                // recovery reads; a live submission must name its origin.
                let historical = r.policy.decision.is_none();
                if mode == "reopen" || mode == "committed" || historical {
                    owner.recover().await.unwrap();
                    owner.recover().await.unwrap();
                } else {
                    assert_eq!(
                        owner.submit(r.clone()).await,
                        Ok(Disposition::Committed),
                        "{kind}/{mode}/{case}"
                    );
                }
                let view = f.storage.read(caller()).await.unwrap();
                let Entity::Task(t) = view
                    .get(EntityKind::Task, "task")
                    .await
                    .unwrap()
                    .unwrap()
                    .entity
                else {
                    panic!()
                };
                assert_eq!(t.status, expected, "{kind}/{mode}/{case}");
                let Entity::Run(run) = view
                    .get(EntityKind::Run, "run")
                    .await
                    .unwrap()
                    .unwrap()
                    .entity
                else {
                    panic!()
                };
                assert_eq!(run.status, RunStatus::Succeeded);
                assert_eq!(view.read_totals().await.unwrap().runs, 1);
                assert!(view.read_lease("task").await.unwrap().is_none());
                // Cleanup is persisted exactly when the task finished Done, and
                // the owner hands the coordinator that same row.
                let removals: Vec<_> = view
                    .read_pending_intents(0, 100)
                    .await
                    .unwrap()
                    .into_iter()
                    .filter(|i| {
                        matches!(
                            i.payload,
                            orch_core::store::intents::IntentPayload::WorkspaceRemove { .. }
                        )
                    })
                    .collect();
                assert_eq!(
                    removals.len(),
                    usize::from(expected == TaskStatus::Done),
                    "{kind}/{mode}/{case}"
                );
                if mode != "committed" {
                    assert_eq!(
                        owner.workspace_intent("run").await.as_ref(),
                        removals.first(),
                        "{kind}/{mode}/{case}"
                    );
                }
                let totals = view.read_totals().await.unwrap();
                drop(view);
                if historical {
                    assert_eq!(owner.submit(r).await, Err(Failure::Invalid));
                } else {
                    assert_eq!(owner.submit(r).await, Ok(Disposition::Committed));
                }
                assert_eq!(
                    f.storage
                        .read(caller())
                        .await
                        .unwrap()
                        .read_totals()
                        .await
                        .unwrap(),
                    totals
                );
                if mode == "retry" {
                    assert_eq!(retry.calls.load(Ordering::SeqCst), 3);
                }
                owner.shutdown().await.unwrap();
                drop(owner);
                drop(sp);
                if let Some(sql) = &f.sqlite {
                    sql.close().await.unwrap();
                }
                eprintln!("V3_FENCE kind={kind} mode={mode} case={case} expected={expected:?}");
            }
        }
    }
}

#[tokio::test]
async fn malformed_new_decision_cannot_use_historical_absence_or_finish_fallback() {
    for kind in ["memory", "file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let mut r = seed(f.storage.as_ref()).await;
        r.outcome.status = RunStatus::Succeeded;
        r.policy.approval_policy = Some(ApprovalPolicy::Auto);
        r.policy.completion_override = None;
        r.policy.decision = Some(DecisionContext::Auto {
            configuration: vec![Lint],
            observation: CriteriaObservation {
                state: CriteriaState::Unexecuted,
                results: vec![],
            },
        });
        assert!(!r.valid_decision());
        assert!(
            finish_attempt_guarded(f.storage.as_ref(), caller(), r, true)
                .await
                .is_err()
        );
        let view = f.storage.read(caller()).await.unwrap();
        assert_eq!(view.read_totals().await.unwrap().runs, 0);
        assert!(view.read_lease("task").await.unwrap().is_some());
        assert!(
            matches!(view.get(EntityKind::Run,"run").await.unwrap().unwrap().entity, Entity::Run(run) if run.status==RunStatus::Running)
        );
        drop(view);
        if let Some(sql) = &f.sqlite {
            sql.close().await.unwrap();
        }
    }
}

async fn preapproval_text(storage: &dyn Storage, value: &str) {
    let value = value.to_owned();
    storage
        .transaction(caller(), Lane::Entities, move |u| {
            let entity = Entity::Config(ConfigEntry {
                key: "preapproval".into(),
                value,
            });
            if let Some(row) = u.get(EntityKind::Config, "preapproval")? {
                u.update(entity, row.revision)?;
            } else {
                u.create(entity)?;
            }
            Ok(())
        })
        .await
        .unwrap();
}
/// A 1.0-era finish: a successful run under the Auto policy with no decision.
fn historical_auto(r: &mut FinishRecord) {
    r.outcome.status = RunStatus::Succeeded;
    r.outcome.error = None;
    r.outcome.error_kind = None;
    r.policy.retry = None;
    r.policy.approval_policy = Some(ApprovalPolicy::Auto);
    r.policy.completion_override = None;
    r.policy.remove_workspace = true;
    r.policy.decision = None;
}
#[derive(Debug, PartialEq)]
struct Settled {
    task: TaskStatus,
    run: RunStatus,
    lease: Option<String>,
    runs: u64,
    removals: usize,
}
async fn settled(storage: &dyn Storage, run: &str) -> Settled {
    let view = storage.read(caller()).await.unwrap();
    let Entity::Task(task) = view
        .get(EntityKind::Task, "task")
        .await
        .unwrap()
        .unwrap()
        .entity
    else {
        panic!()
    };
    let Entity::Run(row) = view
        .get(EntityKind::Run, run)
        .await
        .unwrap()
        .unwrap()
        .entity
    else {
        panic!()
    };
    Settled {
        task: task.status,
        run: row.status,
        lease: view.read_lease("task").await.unwrap().map(|l| l.run),
        runs: view.read_totals().await.unwrap().runs,
        removals: view
            .read_pending_intents(0, 100)
            .await
            .unwrap()
            .iter()
            .filter(|i| {
                matches!(
                    i.payload,
                    orch_core::store::intents::IntentPayload::WorkspaceRemove { .. }
                )
            })
            .count(),
    }
}
async fn reclaim(storage: &dyn Storage) {
    storage
        .transaction(caller(), Lane::Entities, |u| {
            let row = u.get(EntityKind::Task, "task")?.unwrap();
            let Entity::Task(mut task) = row.entity else {
                panic!()
            };
            task.status = TaskStatus::InProgress;
            task.assignee = Some("agent".into());
            task.attempts = 2;
            u.update(Entity::Task(task), row.revision)?;
            let row = u.get(EntityKind::Agent, "agent")?.unwrap();
            let Entity::Agent(mut agent) = row.entity else {
                panic!()
            };
            agent.status = orch_domain::AgentStatus::Running;
            agent.current_task = Some("task".into());
            u.update(Entity::Agent(agent), row.revision)?;
            let mut run = orch_core::test_support::make_run();
            run.id = "newer".into();
            run.task_id = "task".into();
            run.agent_id = "agent".into();
            run.attempt = 2;
            run.status = RunStatus::Running;
            let orch_core::store::leases::ClaimedRunOutcome::Granted { .. } =
                u.allocate_claimed_run(run, 0)?
            else {
                panic!()
            };
            Ok(())
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn historical_auto_reads_preapproval_only_inside_the_current_fenced_transition() {
    for kind in ["memory", "file", "sqlite"] {
        // Live: the current claim consults the stored setting, and a setting it
        // cannot read leaves the whole claim untouched for a retry.
        for (config, task, removals) in [
            (Some("true"), Some(TaskStatus::Done), 1),
            (Some("false"), Some(TaskStatus::Review), 0),
            (None, Some(TaskStatus::Review), 0),
            (Some("maybe"), None, 0),
        ] {
            let f = Fixture::new(kind).await;
            let mut r = seed(f.storage.as_ref()).await;
            historical_auto(&mut r);
            if let Some(text) = config {
                preapproval_text(f.storage.as_ref(), text).await;
            }
            let result = finish_attempt_guarded(f.storage.as_ref(), caller(), r, true).await;
            let seen = settled(f.storage.as_ref(), "run").await;
            if let Some(task) = task {
                result.unwrap();
                assert_eq!(
                    seen,
                    Settled {
                        task,
                        run: RunStatus::Succeeded,
                        lease: None,
                        runs: 1,
                        removals
                    },
                    "{kind}/{config:?}"
                );
            } else {
                assert!(
                    matches!(result, Err(StoreError::Backend(_))),
                    "{kind}/{config:?}"
                );
                assert_eq!(
                    seen,
                    Settled {
                        task: TaskStatus::InProgress,
                        run: RunStatus::Running,
                        lease: Some("run".into()),
                        runs: 0,
                        removals: 0
                    },
                    "{kind}/{config:?}"
                );
            }
            if let Some(sql) = &f.sqlite {
                sql.close().await.unwrap();
            }
        }

        // Settled: the run already ended and a newer claim owns the task. The
        // replay must settle without consulting a setting it cannot read.
        let f = Fixture::new(kind).await;
        let mut r = seed(f.storage.as_ref()).await;
        historical_auto(&mut r);
        preapproval_text(f.storage.as_ref(), "true").await;
        finish_attempt_guarded(f.storage.as_ref(), caller(), r.clone(), true)
            .await
            .unwrap();
        reclaim(f.storage.as_ref()).await;
        preapproval_text(f.storage.as_ref(), "maybe").await;
        let before = settled(f.storage.as_ref(), "run").await;
        assert_eq!(
            (before.task, before.lease.as_deref(), before.runs),
            (TaskStatus::InProgress, Some("newer"), 1)
        );
        finish_attempt_guarded(f.storage.as_ref(), caller(), r.clone(), true)
            .await
            .unwrap();
        assert_eq!(settled(f.storage.as_ref(), "run").await, before, "{kind}");

        // Stale: the run is unfinished, but this record is not its claim.
        let f2 = Fixture::new(kind).await;
        let mut stale = seed(f2.storage.as_ref()).await;
        historical_auto(&mut stale);
        stale.epoch += 1;
        preapproval_text(f2.storage.as_ref(), "maybe").await;
        let before = settled(f2.storage.as_ref(), "run").await;
        let answer = finish_attempt_guarded(f2.storage.as_ref(), caller(), stale, true)
            .await
            .unwrap_or_else(|error| panic!("{kind}: {error:?}"));
        assert!(!answer.restore_closed, "{kind}");
        assert_eq!(settled(f2.storage.as_ref(), "run").await, before, "{kind}");
        if let Some(sql) = &f.sqlite {
            sql.close().await.unwrap();
        }
        if let Some(sql) = &f2.sqlite {
            sql.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn an_eligible_finish_hands_exactly_one_persisted_workspace_intent_through_the_owner() {
    for kind in ["memory", "file", "sqlite"] {
        for criteria in [false, true] {
            let f = Fixture::new(kind).await;
            let mut r = seed(f.storage.as_ref()).await;
            r.outcome.status = RunStatus::Succeeded;
            r.outcome.error = None;
            r.outcome.error_kind = None;
            r.policy.retry = None;
            r.policy.completion_override = Some(TaskStatus::Done);
            r.policy.remove_workspace = true;
            r.policy.decision = Some(if criteria {
                configure(f.storage.as_ref(), vec![Lint], true, false).await;
                DecisionContext::Criteria {
                    configuration: vec![Lint],
                    observation: observed(&[(Lint, true)]),
                }
            } else {
                DecisionContext::ExplicitOverride
            });
            assert!(r.valid_decision());
            let owner = Owner::new_runtime(
                f.storage.clone(),
                spool(&f).await,
                caller(),
                r.lineage.clone(),
            );
            let pending = || async {
                f.storage
                    .read(caller())
                    .await
                    .unwrap()
                    .read_pending_intents(0, 100)
                    .await
                    .unwrap()
            };
            assert_eq!(owner.submit(r.clone()).await, Ok(Disposition::Committed));
            let stored = pending().await;
            assert_eq!(stored.len(), 1, "{kind}/{criteria}");
            assert!(matches!(
                &stored[0].payload,
                orch_core::store::intents::IntentPayload::WorkspaceRemove { task } if task == "task"
            ));
            assert_eq!(
                owner.workspace_intent("run").await.as_ref(),
                Some(&stored[0])
            );
            // A repeated submission adds no row and keeps the same ticket.
            assert_eq!(owner.submit(r.clone()).await, Ok(Disposition::Committed));
            assert_eq!(pending().await, stored);
            assert_eq!(
                owner.workspace_intent("run").await.as_ref(),
                Some(&stored[0])
            );
            // Retirement matches the ID it was given.
            owner.forget_workspace_intent("run", stored[0].id + 1).await;
            assert_eq!(
                owner.workspace_intent("run").await.as_ref(),
                Some(&stored[0])
            );
            owner.forget_workspace_intent("run", stored[0].id).await;
            assert_eq!(owner.workspace_intent("run").await, None);
            // A replay after retirement neither recreates the row nor the ticket.
            assert_eq!(owner.submit(r).await, Ok(Disposition::Committed));
            assert_eq!(pending().await, stored);
            assert_eq!(owner.workspace_intent("run").await, None);
            owner.shutdown().await.unwrap();
            if let Some(sql) = &f.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn a_new_finish_needs_decision_provenance_but_stored_historical_absence_still_recovers() {
    for kind in ["memory", "file", "sqlite"] {
        for runtime in [false, true] {
            let f = Fixture::new(kind).await;
            let mut r = seed(f.storage.as_ref()).await;
            r.outcome.status = RunStatus::Succeeded;
            r.outcome.error = None;
            r.outcome.error_kind = None;
            r.policy.retry = None;
            r.policy.completion_override = Some(TaskStatus::Done);
            r.policy.remove_workspace = true;
            r.policy.decision = None;
            assert!(r.valid_decision());
            let sp = spool(&f).await;
            let owner = if runtime {
                Owner::new_runtime(f.storage.clone(), sp.clone(), caller(), r.lineage.clone())
            } else {
                Owner::new(f.storage.clone(), sp.clone(), caller(), r.lineage.clone())
            };
            let untouched = Settled {
                task: TaskStatus::InProgress,
                run: RunStatus::Running,
                lease: Some("run".into()),
                runs: 0,
                removals: 0,
            };
            // The absence of provenance is refused before admission, whichever
            // way a live producer submits, and leaves no spool entry behind.
            assert_eq!(
                owner.submit(r.clone()).await,
                Err(Failure::Invalid),
                "{kind}/{runtime}"
            );
            assert_eq!(
                owner
                    .submit_collected(r.clone(), super::collector::Collector::default())
                    .await,
                Err(Failure::Invalid),
                "{kind}/{runtime}"
            );
            assert_eq!(settled(f.storage.as_ref(), "run").await, untouched);
            let report = owner.report().await;
            assert_eq!((report.active, report.unspooled, report.pending), (0, 0, 0));
            assert!(!report.recovery_required);
            owner.recover().await.unwrap();
            assert!(owner.recover().await.unwrap().claims_allowed());
            assert_eq!(owner.report().await.pending, 0);
            assert_eq!(settled(f.storage.as_ref(), "run").await, untouched);
            // The retained historical record is recovered by the verified route.
            sp.persist(r.clone()).await.unwrap();
            owner.recover().await.unwrap();
            assert!(owner.recover().await.unwrap().claims_allowed());
            assert_eq!(
                settled(f.storage.as_ref(), "run").await,
                Settled {
                    task: TaskStatus::Done,
                    run: RunStatus::Succeeded,
                    lease: None,
                    runs: 1,
                    removals: 1
                },
                "{kind}/{runtime}"
            );
            owner.shutdown().await.unwrap();
            if let Some(sql) = &f.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}
