//! Actual v3 bridge and same-writer decision fences; all inputs are synthetic.
use super::owner::{Disposition, Owner};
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
                if mode == "reopen" || mode == "committed" {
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
                if expected != TaskStatus::Done && mode != "committed" {
                    assert!(
                        !view
                            .read_pending_intents(0, 100)
                            .await
                            .unwrap()
                            .iter()
                            .any(|i| matches!(
                                i.payload,
                                orch_core::store::intents::IntentPayload::WorkspaceRemove { .. }
                            )),
                        "{kind}/{mode}/{case}"
                    );
                }
                let totals = view.read_totals().await.unwrap();
                drop(view);
                assert_eq!(owner.submit(r).await, Ok(Disposition::Committed));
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
