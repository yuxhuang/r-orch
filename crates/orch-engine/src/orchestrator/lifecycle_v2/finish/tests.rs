mod retention;

use super::*;
use crate::container::diagnostic_fixture::Fixture;
use crate::container::finish_spool::port::{DecisionContext, FinishPolicy, RetryObservation};
use orch_core::store::attention::{
    AttentionFacts, AttentionFilter, DeadlineGate, DiagnosticClass, RetryDeletionRoute,
    RetryOperation,
};
use orch_core::{
    RunUsage,
    store::{leases::ClaimedRunOutcome, *},
};
use orch_domain::{RunStatus, TaskStatus};
fn caller() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "daemon".into(),
        },
    }
}
pub(in crate::orchestrator::lifecycle_v2) async fn seed(storage: &dyn Storage) -> FinishRecord {
    seed_named(storage, "p", "run").await
}
pub(super) async fn seed_named(storage: &dyn Storage, project: &str, run_id: &str) -> FinishRecord {
    seed_for(storage, project, run_id, "task", "agent").await
}
pub(in crate::orchestrator::lifecycle_v2) async fn seed_for(
    storage: &dyn Storage,
    project: &str,
    run_id: &str,
    task_id: &str,
    agent_id: &str,
) -> FinishRecord {
    let mut c = caller();
    c.project = project.into();
    let project = project.to_owned();
    let run_id = run_id.to_owned();
    let task_id = task_id.to_owned();
    let agent_id = agent_id.to_owned();
    storage
        .transaction(c, Lane::Entities, move |u| {
            let mut task = orch_core::test_support::make_task();
            task.id = task_id.clone();
            task.status = TaskStatus::InProgress;
            task.assignee = Some(agent_id.clone());
            task.attempts = 1;
            task.max_attempts = 3;
            u.create(Entity::Task(Box::new(task)))?;
            let mut agent = orch_core::test_support::make_agent();
            agent.id = agent_id.clone();
            agent.status = orch_domain::AgentStatus::Running;
            agent.current_task = Some(task_id.clone());
            u.create(Entity::Agent(Box::new(agent)))?;
            let mut run = orch_core::test_support::make_run();
            run.id = run_id.clone();
            run.task_id = task_id.clone();
            run.agent_id = agent_id.clone();
            run.attempt = 1;
            run.status = RunStatus::Running;
            let ClaimedRunOutcome::Granted { lease, .. } = u.allocate_claimed_run(run, 0)? else {
                panic!()
            };
            Ok(FinishRecord {
                project: project.clone(),
                run: run_id.clone(),
                task: task_id.clone(),
                agent: agent_id.clone(),
                lineage: lease.lineage,
                epoch: lease.epoch,
                outcome: RunOutcome {
                    status: RunStatus::Failed,
                    finished_at: "2026-01-01T00:00:01.000Z".into(),
                    error: Some("é".repeat(70000)),
                    error_kind: Some(orch_domain::AdapterErrorKind::Unknown),
                    tokens: Some(orch_domain::create_token_usage(3, 2, None)),
                },
                result: Some("independent summary".into()),
                usage: RunUsage {
                    tokens_input: Some(0),
                    tokens_output: None,
                    tokens_reasoning: Some(7),
                    tokens_cache_read: None,
                    tokens_cache_write: Some(2),
                    model: Some(String::new()),
                    adapter_version: Some("synthetic1".into()),
                },
                last_event_number: None,
                event_gaps: vec![],
                policy: FinishPolicy {
                    decision: Some(DecisionContext::Ordinary),
                    attempt: 1,
                    max_attempts: 3,
                    task_autonomous: false,
                    remote_controlled: false,
                    approval_policy: None,
                    completion_override: None,
                    local_accounting: true,
                    runtime_ms: 13,
                    remove_workspace: false,
                    now_ms: 1000,
                    retry: Some(RetryObservation {
                        next_attempt: 2,
                        base_delay_ms: 20,
                        max_delay_ms: 100,
                        sampled_delay_ms: 20,
                        due_at_ms: 1020,
                    }),
                },
            })
        })
        .await
        .unwrap()
}
#[tokio::test]
async fn replayed_failed_criteria_under_auto_keep_only_the_mirror_in_review() {
    use crate::container::finish_spool::port::{
        CriteriaObservation, CriteriaState, CriterionOutcome,
    };
    use orch_domain::{ApprovalPolicy, ReviewCriterion};

    for mirrored in [false, true] {
        let fixture = Fixture::new("sqlite").await;
        let mut record = seed(fixture.storage.as_ref()).await;
        let configuration = vec![ReviewCriterion::Lint];
        fixture
            .storage
            .transaction(caller(), Lane::Entities, {
                let configuration = configuration.clone();
                move |unit| {
                    let row = unit.get(EntityKind::Task, "task")?.expect("claimed task");
                    let Entity::Task(mut task) = row.entity else {
                        panic!("expected task");
                    };
                    if mirrored {
                        task.labels.push("remote-ctl:synthetic-controller".into());
                    }
                    task.review_criteria = Some(configuration);
                    unit.update(Entity::Task(task), row.revision)?;
                    unit.create(Entity::Config(ConfigEntry {
                        key: "preapproval".into(),
                        value: "true".into(),
                    }))?;
                    Ok(())
                }
            })
            .await
            .expect("configure invented project");

        record.outcome.status = RunStatus::Succeeded;
        record.outcome.error = None;
        record.outcome.error_kind = None;
        record.policy.retry = None;
        record.policy.approval_policy = Some(ApprovalPolicy::Auto);
        record.policy.remove_workspace = true;
        record.policy.decision = Some(DecisionContext::Auto {
            configuration,
            observation: CriteriaObservation {
                state: CriteriaState::Observed,
                results: vec![CriterionOutcome {
                    criterion: ReviewCriterion::Lint,
                    passed: false,
                }],
            },
        });
        let spool = super::owner_tests::spool(&fixture).await;
        spool
            .persist(record.clone())
            .await
            .expect("publish old auto finish");
        let owner = super::owner::Owner::new_runtime(
            fixture.storage.clone(),
            spool.clone(),
            caller(),
            record.lineage.clone(),
        );
        owner.recover().await.expect("settle spooled auto finish");
        let view = fixture
            .storage
            .read(caller())
            .await
            .expect("read settlement");
        let row = view
            .get(EntityKind::Task, "task")
            .await
            .expect("read task")
            .expect("settled task");
        let Entity::Task(task) = row.entity else {
            panic!("expected task");
        };
        assert_eq!(
            task.status,
            if mirrored {
                TaskStatus::Review
            } else {
                TaskStatus::Done
            }
        );
        assert_eq!(
            task.proof.and_then(|proof| proof.agent_summary),
            record.result
        );
        assert_eq!(owner.workspace_intent("run").await.is_none(), mirrored);
        assert!(view.read_lease("task").await.expect("read lease").is_none());
        assert!(
            spool
                .select_exact(record)
                .await
                .expect("read acknowledged finish")
                .is_none()
        );
        drop(view);
        owner.shutdown().await.expect("shut down owner");
        drop(owner);
        drop(spool);
        fixture
            .sqlite
            .expect("SQLite fixture")
            .close()
            .await
            .expect("close SQLite");
    }
}

#[tokio::test]
async fn real_finish_preserves_whole_error_nullable_usage_and_first_retry_on_three_adapters() {
    for kind in ["memory", "file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let s = f.storage.as_ref();
        let r = seed(s).await;
        let out = finish_once(s, caller(), r.clone()).await.unwrap();
        assert!(matches!(out, FinishOutcome::Finished(_)));
        let view = s.read(caller()).await.unwrap();
        let Entity::Run(run) = view
            .get(EntityKind::Run, "run")
            .await
            .unwrap()
            .unwrap()
            .entity
        else {
            panic!()
        };
        assert_eq!(run.error, r.outcome.error);
        assert_eq!(run.tokens, r.outcome.tokens);
        assert_eq!(
            view.read_run_usage("run").await.unwrap(),
            Some(r.usage.clone())
        );
        assert!(view.read_lease("task").await.unwrap().is_none());
        let retry = view.read_retry("task").await.unwrap().unwrap();
        assert_eq!(retry.error, r.outcome.error.clone().unwrap());
        assert_eq!(retry.due_at, 1020);
        assert_eq!(retry.attempt, 2);
        let totals = view.read_totals().await.unwrap();
        assert_eq!(totals.runs, 1);
        assert_eq!(totals.tokens_input, Some(0));
        assert_eq!(totals.tokens_output, None);
        drop(view);
        assert!(matches!(
            finish_once(s, caller(), r).await.unwrap(),
            FinishOutcome::RunOnly {
                wrote: RunOnlyWrite::Nothing,
                ..
            }
        ));
        let view = s.read(caller()).await.unwrap();
        assert_eq!(view.read_totals().await.unwrap(), totals);
        assert_eq!(view.read_retry("task").await.unwrap(), Some(retry));
        if let Some(sql) = &f.sqlite {
            sql.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn shared_closure_cancels_owned_rows_without_inventing_usage_or_totals() {
    for kind in ["memory", "file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let s = f.storage.as_ref();
        let r = seed(s).await;
        close_ended(s, caller(), r.clone()).await.unwrap();
        let v = s.read(caller()).await.unwrap();
        let Entity::Run(run) = v.get(EntityKind::Run, "run").await.unwrap().unwrap().entity else {
            panic!()
        };
        assert_eq!(run.status, RunStatus::Cancelled);
        let Entity::Task(task) = v
            .get(EntityKind::Task, "task")
            .await
            .unwrap()
            .unwrap()
            .entity
        else {
            panic!()
        };
        assert_eq!(task.status, TaskStatus::Cancelled);
        let Entity::Agent(agent) = v
            .get(EntityKind::Agent, "agent")
            .await
            .unwrap()
            .unwrap()
            .entity
        else {
            panic!()
        };
        assert_eq!(agent.status, orch_domain::AgentStatus::Idle);
        assert_eq!(agent.current_task, None);
        assert!(v.read_lease("task").await.unwrap().is_none());
        assert!(v.read_retry("task").await.unwrap().is_none());
        assert_eq!(v.read_totals().await.unwrap(), ProjectTotals::default());
        assert_eq!(
            v.read_run_usage("run").await.unwrap(),
            Some(RunUsage::default())
        );
        drop(v);
        close_ended(s, caller(), r).await.unwrap();
        if let Some(sql) = &f.sqlite {
            sql.close().await.unwrap();
        }
    }
}
#[tokio::test]
async fn closure_preserves_reassigned_task_agent_and_newer_lease() {
    for current_task in [None, Some("other")] {
        let f = Fixture::new("memory").await;
        let s = f.storage.as_ref();
        let r = seed(s).await;
        let owned = current_task.map(str::to_owned);
        s.transaction(caller(), Lane::Entities, move |u| {
            let row = u.get(EntityKind::Agent, "agent")?.unwrap();
            let Entity::Agent(mut agent) = row.entity else {
                panic!()
            };
            agent.current_task = owned;
            u.update(Entity::Agent(agent), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();
        close_ended(s, caller(), r).await.unwrap();
        let v = s.read(caller()).await.unwrap();
        let Entity::Task(task) = v
            .get(EntityKind::Task, "task")
            .await
            .unwrap()
            .unwrap()
            .entity
        else {
            panic!()
        };
        assert_eq!(task.status, TaskStatus::InProgress);
        let Entity::Agent(agent) = v
            .get(EntityKind::Agent, "agent")
            .await
            .unwrap()
            .unwrap()
            .entity
        else {
            panic!()
        };
        assert_eq!(agent.current_task.as_deref(), current_task);
        assert_eq!(agent.status, orch_domain::AgentStatus::Running);
    }
}

#[tokio::test]
async fn stale_epoch_changes_only_original_run_and_nullable_usage_on_three_adapters() {
    for kind in ["memory", "file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let s = f.storage.as_ref();
        let r = seed(s).await;
        let old = r.clone();
        s.transaction(caller(), Lane::Claims, move |u| {
            u.release_lease(&old.task, &old.lineage, old.epoch)?;
            u.claim_lease(
                &leases::NewLease {
                    task: old.task,
                    agent: old.agent,
                    run: "newer".into(),
                },
                0,
            )?;
            Ok(())
        })
        .await
        .unwrap();
        let v = s.read(caller()).await.unwrap();
        let task = v.get(EntityKind::Task, "task").await.unwrap();
        let agent = v.get(EntityKind::Agent, "agent").await.unwrap();
        let lease = v.read_lease("task").await.unwrap();
        drop(v);
        assert!(matches!(
            finish_once(s, caller(), r.clone()).await.unwrap(),
            FinishOutcome::RunOnly {
                wrote: RunOnlyWrite::Outcome,
                ..
            }
        ));
        let v = s.read(caller()).await.unwrap();
        assert_eq!(v.get(EntityKind::Task, "task").await.unwrap(), task);
        assert_eq!(v.get(EntityKind::Agent, "agent").await.unwrap(), agent);
        assert_eq!(v.read_lease("task").await.unwrap(), lease);
        assert_eq!(v.read_totals().await.unwrap(), ProjectTotals::default());
        assert_eq!(v.read_retry("task").await.unwrap(), None);
        assert_eq!(v.read_run_result("run").await.unwrap(), None);
        assert_eq!(v.read_run_usage("run").await.unwrap(), Some(r.usage));
        if let Some(sql) = &f.sqlite {
            sql.close().await.unwrap();
        }
    }
}
#[tokio::test]
async fn earlier_lineage_refusal_changes_nothing_after_restore() {
    let s = orch_core::store::fake::FakeStorage::default();
    let r = seed(&s).await;
    s.restore_to_lineage("restored").await;
    let v = s.read(caller()).await.unwrap();
    let run = v.get(EntityKind::Run, "run").await.unwrap();
    let task = v.get(EntityKind::Task, "task").await.unwrap();
    let agent = v.get(EntityKind::Agent, "agent").await.unwrap();
    drop(v);
    assert!(matches!(
        finish_once(&s, caller(), r).await.unwrap(),
        FinishOutcome::Refused(FinishRefusal::EarlierLineage)
    ));
    let v = s.read(caller()).await.unwrap();
    assert_eq!(v.get(EntityKind::Run, "run").await.unwrap(), run);
    assert_eq!(v.get(EntityKind::Task, "task").await.unwrap(), task);
    assert_eq!(v.get(EntityKind::Agent, "agent").await.unwrap(), agent);
    assert_eq!(v.read_totals().await.unwrap(), ProjectTotals::default());
    assert_eq!(
        v.read_run_usage("run").await.unwrap(),
        Some(RunUsage::default())
    );
}
#[tokio::test]
async fn counter_exhaustion_preserves_the_entire_unfinished_claim() {
    for kind in ["memory", "file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let s = f.storage.as_ref();
        let mut r = seed(s).await;
        let v = s.read(caller()).await.unwrap();
        let run = v.get(EntityKind::Run, "run").await.unwrap();
        let task = v.get(EntityKind::Task, "task").await.unwrap();
        let agent = v.get(EntityKind::Agent, "agent").await.unwrap();
        let lease = v.read_lease("task").await.unwrap();
        drop(v);
        r.policy.runtime_ms = u64::MAX;
        assert!(matches!(
            finish_once(s, caller(), r).await,
            Err(StoreError::CounterExhausted)
        ));
        let v = s.read(caller()).await.unwrap();
        assert_eq!(v.get(EntityKind::Run, "run").await.unwrap(), run);
        assert_eq!(v.get(EntityKind::Task, "task").await.unwrap(), task);
        assert_eq!(v.get(EntityKind::Agent, "agent").await.unwrap(), agent);
        assert_eq!(v.read_lease("task").await.unwrap(), lease);
        assert_eq!(
            v.read_run_usage("run").await.unwrap(),
            Some(RunUsage::default())
        );
        assert_eq!(v.read_run_result("run").await.unwrap(), None);
        assert_eq!(v.read_totals().await.unwrap(), ProjectTotals::default());
        if let Some(sql) = &f.sqlite {
            sql.close().await.unwrap();
        }
    }
}
#[tokio::test]
async fn already_finished_claim_releases_only_its_lease() {
    for kind in ["memory", "file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let s = f.storage.as_ref();
        let mut r = seed(s).await;
        r.usage = RunUsage::default();
        s.transaction(caller(), Lane::Entities, |u| {
            let row = u.get(EntityKind::Run, "run")?.unwrap();
            let Entity::Run(mut run) = row.entity else {
                panic!()
            };
            run.status = RunStatus::Cancelled;
            run.finished_at = Some("earlier".into());
            u.update(Entity::Run(run), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();
        let v = s.read(caller()).await.unwrap();
        let run = v.get(EntityKind::Run, "run").await.unwrap();
        let task = v.get(EntityKind::Task, "task").await.unwrap();
        let agent = v.get(EntityKind::Agent, "agent").await.unwrap();
        drop(v);
        assert!(matches!(
            finish_once(s, caller(), r).await.unwrap(),
            FinishOutcome::ReleasedOnly {
                wrote: RunOnlyWrite::Nothing,
                ..
            }
        ));
        let v = s.read(caller()).await.unwrap();
        assert_eq!(v.get(EntityKind::Run, "run").await.unwrap(), run);
        assert_eq!(v.get(EntityKind::Task, "task").await.unwrap(), task);
        assert_eq!(v.get(EntityKind::Agent, "agent").await.unwrap(), agent);
        assert_eq!(v.read_lease("task").await.unwrap(), None);
        assert_eq!(v.read_totals().await.unwrap(), ProjectTotals::default());
        if let Some(sql) = &f.sqlite {
            sql.close().await.unwrap();
        }
    }
}

struct EntryOnly {
    inner: std::sync::Arc<dyn Storage>,
    submissions: std::sync::atomic::AtomicUsize,
}
#[async_trait::async_trait]
impl Storage for EntryOnly {
    async fn read(&self, c: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(c).await
    }
    async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> orch_core::store::Result<()> {
        panic!("ordinary write is not a finish/closure entry")
    }
    async fn write_daemon_owned(
        &self,
        c: Caller,
        l: Lane,
        w: WriteWork,
        e: std::sync::Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        assert_eq!(c, caller());
        assert_eq!(l, Lane::Entities);
        self.submissions
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner
            .write_daemon_owned(c.clone(), l, w, e.clone())
            .await?;
        assert!(e.committed(self.inner.read(c).await?.as_ref()).await?);
        Ok(())
    }
}
#[tokio::test]
async fn finish_and_shared_closure_use_entities_daemon_entry_with_same_caller_final_evidence() {
    for kind in ["memory", "file", "sqlite"] {
        for close in [false, true] {
            let f = Fixture::new(kind).await;
            let r = seed(f.storage.as_ref()).await;
            let wrapped = EntryOnly {
                inner: f.storage.clone(),
                submissions: Default::default(),
            };
            if close {
                close_ended(&wrapped, caller(), r).await.unwrap();
            } else {
                finish_once(&wrapped, caller(), r).await.unwrap();
            }
            assert_eq!(
                wrapped
                    .submissions
                    .load(std::sync::atomic::Ordering::SeqCst),
                1
            );
            if let Some(sql) = &f.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn earlier_lineage_precedes_mismatched_captured_observations() {
    let storage = orch_core::store::fake::FakeStorage::default();
    let mut record = seed(&storage).await;
    storage.restore_to_lineage("restored").await;
    record.task = "wrong captured task".into();
    record.policy.attempt += 1;
    let result = finish_once(&storage, caller(), record).await.unwrap();
    assert_eq!(
        result,
        FinishOutcome::Refused(FinishRefusal::EarlierLineage)
    );
    let row = storage
        .read(caller())
        .await
        .unwrap()
        .get(EntityKind::Run, "run")
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(row.entity, Entity::Run(r) if r.status == RunStatus::Running));
}

/// Storage/owner control: the real route has already committed the release.
/// The caller still holds the record made from the original claim.
pub(in crate::orchestrator::lifecycle_v2) async fn assert_original_claim_fills_only_missing_usage(
    storage: Arc<dyn Storage>,
    owner: Arc<super::owner::Owner>,
    caller: Caller,
    mut record: FinishRecord,
    first_usage: Option<RunUsage>,
) {
    use super::owner::{Disposition, FinishEvent};
    let history = Arc::new(std::sync::Mutex::new(Vec::new()));
    let capture = history.clone();
    *owner.finish_observer.lock().unwrap() = Some(Box::new(move |event| {
        capture.lock().unwrap().push(event);
    }));
    let run_id = record.run.clone();
    let task_id = record.task.clone();
    let agent_id = record.agent.clone();
    let snapshot = async || {
        let view = storage.read(caller.clone()).await.unwrap();
        let row = view.get(EntityKind::Run, &run_id).await.unwrap().unwrap();
        let usage = view.read_run_usage(&run_id).await.unwrap().unwrap();
        let rest = (
            view.get(EntityKind::Task, &task_id).await.unwrap(),
            view.get(EntityKind::Agent, &agent_id).await.unwrap(),
            view.read_lease(&task_id).await.unwrap(),
            view.read_retry(&task_id).await.unwrap(),
            view.read_run_result(&run_id).await.unwrap(),
            view.read_totals().await.unwrap(),
            view.read_pending_intents(0, 32).await.unwrap(),
        );
        (row, usage, rest)
    };
    let (terminal, initial, related) = snapshot().await;
    assert!(matches!(&terminal.entity, Entity::Run(run)
        if !matches!(run.status, RunStatus::Preparing | RunStatus::Running)));
    assert!(related.2.is_none());
    if let Some(first) = first_usage {
        assert_eq!(initial, first);
    } else {
        assert_eq!(initial, RunUsage::default());
        record.usage = RunUsage {
            tokens_input: Some(0),
            model: Some("synthetic-first".into()),
            ..Default::default()
        };
        assert_eq!(
            owner.submit(record.clone()).await,
            Ok(Disposition::Committed)
        );
    }
    let (first, old_usage, unchanged) = snapshot().await;
    assert_eq!(first.entity, terminal.entity);
    assert_eq!(unchanged, related);
    assert_eq!(old_usage.tokens_input, Some(0));
    assert_eq!(old_usage.tokens_output, None);
    record.usage.tokens_input = Some(99);
    record.usage.tokens_output = Some(8);
    record.usage.model = Some("synthetic-later".into());
    assert_eq!(
        owner.submit(record.clone()).await,
        Ok(Disposition::Committed)
    );
    let (filled, usage, unchanged) = snapshot().await;
    assert_eq!(filled.entity, terminal.entity);
    assert_eq!(filled.revision, first.revision.next().unwrap());
    assert_eq!(unchanged, related);
    assert_eq!(
        usage,
        RunUsage {
            tokens_output: Some(8),
            ..old_usage
        }
    );
    assert_eq!(
        owner.submit(record.clone()).await,
        Ok(Disposition::Committed)
    );
    assert_eq!(
        snapshot().await,
        (filled.clone(), usage.clone(), related.clone())
    );
    {
        let events = history.lock().unwrap();
        assert!(events.windows(3).any(|events| matches!(events,
            [FinishEvent::Published(a), FinishEvent::SettlementConsumed(b), FinishEvent::Ack(c, Ok(()))]
                if a == &record && b == a && c == a)));
    }
    history.lock().unwrap().clear();
    record.lineage = "synthetic-earlier-lineage".into();
    record.usage.tokens_output = Some(999);
    assert_eq!(
        owner.submit(record).await,
        Ok(Disposition::RecoveryRequired)
    );
    assert!(
        history.lock().unwrap().is_empty(),
        "earlier lineage entered the spool"
    );
    assert_eq!(snapshot().await, (filled, usage, related));
    let report = owner.report().await;
    assert_eq!((report.active, report.pending, report.unspooled), (0, 0, 0));
}

#[tokio::test]
async fn sqlite_live_root_closure_leaves_usage_unknown_for_owned_and_unowned_runs() {
    for owned in [true, false] {
        let fixture = Fixture::new("sqlite").await;
        let record = seed(fixture.storage.as_ref()).await;
        if !owned {
            fixture
                .storage
                .transaction(caller(), Lane::Entities, |unit| {
                    let row = unit.get(EntityKind::Agent, "agent")?.unwrap();
                    let Entity::Agent(mut agent) = row.entity else {
                        unreachable!()
                    };
                    agent.current_task = Some("synthetic-unrelated-task".into());
                    unit.update(Entity::Agent(agent), row.revision)?;
                    Ok(())
                })
                .await
                .unwrap();
        }
        use super::owner::{Disposition, Owner};
        let ports =
            crate::container::diagnostic_fixture::native_runtime_ports(fixture.root.path()).await;
        let owner = Owner::new_runtime(
            fixture.storage.clone(),
            ports.spool,
            caller(),
            record.lineage.clone(),
        );
        // A typed refusal from the real finish evaluator enters the R41
        // fallback. The original claim remains identical on both submissions.
        let mut refused = record.clone();
        refused.usage.tokens_input = Some(-1);
        assert_eq!(owner.submit(refused).await, Ok(Disposition::Closed));
        let view = fixture.storage.read(caller()).await.unwrap();
        let task = view.get(EntityKind::Task, "task").await.unwrap().unwrap();
        let run = view.get(EntityKind::Run, "run").await.unwrap().unwrap();
        assert!(
            matches!(run.entity, Entity::Run(run) if run.status == RunStatus::Cancelled && run.error.is_some())
        );
        let expected = if owned {
            TaskStatus::Cancelled
        } else {
            TaskStatus::InProgress
        };
        assert!(matches!(task.entity, Entity::Task(task) if task.status == expected));
        drop(view);
        assert_original_claim_fills_only_missing_usage(
            fixture.storage.clone(),
            owner.clone(),
            caller(),
            record,
            None,
        )
        .await;
        owner.shutdown().await.unwrap();
        fixture.sqlite.as_ref().unwrap().close().await.unwrap();
    }
}

#[tokio::test]
async fn sqlite_permanent_failure_finish_preserves_previously_observed_usage() {
    use super::owner::{Disposition, Owner};
    let fixture = Fixture::new("sqlite").await;
    let mut record = seed(fixture.storage.as_ref()).await;
    fixture
        .storage
        .transaction(caller(), Lane::Entities, |unit| {
            let row = unit.get(EntityKind::Task, "task")?.unwrap();
            let Entity::Task(mut task) = row.entity else {
                unreachable!()
            };
            task.max_attempts = 1;
            unit.update(Entity::Task(task), row.revision)?;
            for (id, dependencies) in [
                ("synthetic-dependent", vec!["task".into()]),
                ("synthetic-unrelated", vec![]),
            ] {
                let mut task = orch_core::test_support::make_task();
                task.id = id.into();
                task.status = TaskStatus::Todo;
                task.depends_on = dependencies;
                unit.create(Entity::Task(Box::new(task)))?;
            }
            Ok(())
        })
        .await
        .unwrap();
    record.policy.max_attempts = 1;
    record.policy.retry = None;
    let ports =
        crate::container::diagnostic_fixture::native_runtime_ports(fixture.root.path()).await;
    let owner = Owner::new_runtime(
        fixture.storage.clone(),
        ports.spool.clone(),
        caller(),
        record.lineage.clone(),
    );
    assert_eq!(
        owner.submit(record.clone()).await,
        Ok(Disposition::Committed)
    );
    let view = fixture.storage.read(caller()).await.unwrap();
    let dependent = view
        .get(EntityKind::Task, "synthetic-dependent")
        .await
        .unwrap()
        .unwrap();
    let unrelated = view
        .get(EntityKind::Task, "synthetic-unrelated")
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(&dependent.entity, Entity::Task(task) if task.status == TaskStatus::Failed));
    assert!(matches!(&unrelated.entity, Entity::Task(task) if task.status == TaskStatus::Todo));
    let row = view.get(EntityKind::Task, "task").await.unwrap().unwrap();
    assert!(matches!(row.entity, Entity::Task(task) if task.status == TaskStatus::Failed));
    drop(view);
    let first_usage = record.usage.clone();
    assert_original_claim_fills_only_missing_usage(
        fixture.storage.clone(),
        owner.clone(),
        caller(),
        record,
        Some(first_usage),
    )
    .await;
    let view = fixture.storage.read(caller()).await.unwrap();
    assert_eq!(
        view.get(EntityKind::Task, "synthetic-dependent")
            .await
            .unwrap(),
        Some(dependent)
    );
    assert_eq!(
        view.get(EntityKind::Task, "synthetic-unrelated")
            .await
            .unwrap(),
        Some(unrelated)
    );
    drop(view);
    owner.shutdown().await.unwrap();
    fixture.sqlite.as_ref().unwrap().close().await.unwrap();
}

// ── Retry deletion reports ──

/// The plain fake keeps every text inline, so length alone decides there.
const REPORT_STORES: [(&str, DiagnosticClass); 3] = [
    ("memory", DiagnosticClass::UnverifiedBudget),
    ("file", DiagnosticClass::UnverifiedExternal),
    ("sqlite", DiagnosticClass::UnverifiedExternal),
];

async fn put_long_retry(storage: &dyn Storage, task: &'static str) {
    storage
        .transaction(caller(), Lane::Entities, move |u| {
            u.put_retry(&orch_core::store::retries::Retry {
                task: task.into(),
                attempt: 2,
                due_at: 5000,
                error: "x".repeat(65_537),
            })
        })
        .await
        .unwrap();
}

async fn reports(storage: &dyn Storage) -> Vec<(i64, AttentionFacts)> {
    storage
        .read(caller())
        .await
        .unwrap()
        .read_attention_page(AttentionFilter::All, None, 1000)
        .await
        .unwrap()
        .items
        .into_iter()
        .map(|row| (row.opened_at, row.facts))
        .collect()
}

fn report(
    task: &str,
    route: RetryDeletionRoute,
    class: DiagnosticClass,
    record: &FinishRecord,
) -> AttentionFacts {
    AttentionFacts::RetryDiagnosticDeleted {
        task: task.into(),
        route,
        due_at: 5000,
        gate: DeadlineGate::NotApplicable,
        class,
        operation: RetryOperation::Finish {
            run: record.run.clone(),
            epoch: Some(record.epoch),
        },
    }
}

#[tokio::test]
async fn a_live_closure_reports_the_unproved_retry_it_deletes_once() {
    for (kind, class) in REPORT_STORES {
        let f = Fixture::new(kind).await;
        let s = f.storage.as_ref();
        let r = seed(s).await;
        put_long_retry(s, "task").await;
        close_ended(s, caller(), r.clone()).await.unwrap();
        let expected = vec![(
            r.policy.now_ms,
            report("task", RetryDeletionRoute::LiveFinish, class, &r),
        )];
        assert_eq!(reports(s).await, expected, "{kind}");
        close_ended(s, caller(), r).await.unwrap();
        assert_eq!(reports(s).await, expected, "{kind}: replay");
        if let Some(sql) = &f.sqlite {
            sql.close().await.unwrap();
        }
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_recovered_closure_reports_under_its_own_route_and_rolls_back_whole() {
    for (kind, class) in REPORT_STORES {
        let f = Fixture::new(kind).await;
        let s = f.storage.as_ref();
        let r = seed(s).await;
        put_long_retry(s, "task").await;
        let close = |fail: bool| {
            s.transaction(caller(), Lane::Entities, move |u| {
                let Some(Record {
                    entity: Entity::Run(run),
                    ..
                }) = u.get(EntityKind::Run, "run")?
                else {
                    panic!("run")
                };
                let lease = u.get_lease("task")?;
                close_recovered(u, &run, lease.as_ref(), "1970-01-01T00:00:02.000Z")?;
                if fail {
                    Err(StoreError::CounterExhausted)
                } else {
                    Ok(())
                }
            })
        };
        assert!(close(true).await.is_err());
        assert_eq!(reports(s).await, vec![], "{kind}");
        let view = s.read(caller()).await.unwrap();
        assert!(view.read_retry("task").await.unwrap().is_some(), "{kind}");
        drop(view);
        close(false).await.unwrap();
        assert_eq!(
            reports(s).await,
            vec![(
                2000,
                report("task", RetryDeletionRoute::RecoveredFinish, class, &r),
            )],
            "{kind}"
        );
        if let Some(sql) = &f.sqlite {
            sql.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn a_finish_that_fails_dependents_reports_their_unproved_retries() {
    for (kind, class) in REPORT_STORES {
        let f = Fixture::new(kind).await;
        let s = f.storage.as_ref();
        let mut r = seed(s).await;
        r.policy.max_attempts = 1;
        r.policy.retry = None;
        s.transaction(caller(), Lane::Entities, |u| {
            let row = u.get(EntityKind::Task, "task")?.expect("task");
            let Entity::Task(mut task) = row.entity else {
                panic!("task")
            };
            task.max_attempts = 1;
            u.update(Entity::Task(task), row.revision)?;
            let mut dependent = orch_core::test_support::make_task();
            dependent.id = "dependent".into();
            dependent.status = TaskStatus::Todo;
            dependent.depends_on = vec!["task".into()];
            u.create(Entity::Task(Box::new(dependent)))?;
            Ok(())
        })
        .await
        .unwrap();
        put_long_retry(s, "dependent").await;
        let out = finish_once(s, caller(), r.clone()).await.unwrap();
        assert!(matches!(out, FinishOutcome::Finished(_)), "{kind}");
        assert_eq!(
            reports(s).await,
            vec![(
                r.policy.now_ms,
                report("dependent", RetryDeletionRoute::LiveFinish, class, &r),
            )],
            "{kind}"
        );
        assert_eq!(
            s.read(caller())
                .await
                .unwrap()
                .read_retry("dependent")
                .await
                .unwrap(),
            None,
            "{kind}"
        );
        if let Some(sql) = &f.sqlite {
            sql.close().await.unwrap();
        }
    }
}

/// Store the merge warning on the seeded run, as the completion does before Git.
async fn mark_merge(storage: &dyn Storage) -> String {
    let warning = format!("{}branch synthetic", orch_domain::Run::MERGE_STARTED_PREFIX);
    let stored = warning.clone();
    storage
        .transaction(caller(), Lane::Entities, move |u| {
            let row = u.get(EntityKind::Run, "run")?.expect("the seeded run");
            let Entity::Run(mut run) = row.entity else {
                panic!("expected run");
            };
            run.error = Some(stored);
            u.update(Entity::Run(run), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();
    warning
}

async fn stored_run_and_task(storage: &dyn Storage) -> (orch_domain::Run, orch_domain::Task) {
    let view = storage.read(caller()).await.unwrap();
    let Entity::Run(run) = view
        .get(EntityKind::Run, "run")
        .await
        .unwrap()
        .unwrap()
        .entity
    else {
        panic!("expected run");
    };
    let Entity::Task(task) = view
        .get(EntityKind::Task, "task")
        .await
        .unwrap()
        .unwrap()
        .entity
    else {
        panic!("expected task");
    };
    (*run, *task)
}

#[tokio::test]
async fn a_closed_run_keeps_its_merge_warning_on_three_adapters() {
    for kind in ["memory", "file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let s = f.storage.as_ref();
        let r = seed(s).await;
        let warning = mark_merge(s).await;
        for _ in 0..2 {
            close_ended(s, caller(), r.clone()).await.unwrap();
            let (run, task) = stored_run_and_task(s).await;
            assert_eq!(run.status, RunStatus::Cancelled, "{kind}");
            assert_eq!(run.error.as_deref(), Some(warning.as_str()), "{kind}");
            assert_eq!(task.status, TaskStatus::Cancelled, "{kind}");
        }
        if let Some(sql) = &f.sqlite {
            sql.close().await.unwrap();
        }
    }
}

/// The finish replaces the warning only when its task becomes Done.
#[tokio::test]
async fn a_finish_keeps_the_merge_warning_unless_the_task_is_done() {
    for kind in ["memory", "file", "sqlite"] {
        for decided in [TaskStatus::Done, TaskStatus::Review] {
            let f = Fixture::new(kind).await;
            let s = f.storage.as_ref();
            let mut r = seed(s).await;
            let warning = mark_merge(s).await;
            r.outcome.status = RunStatus::Succeeded;
            r.outcome.error = None;
            r.outcome.error_kind = None;
            r.policy.retry = None;
            r.policy.decision = Some(DecisionContext::ExplicitOverride);
            r.policy.completion_override = Some(decided);
            let out = finish_once(s, caller(), r).await.unwrap();
            assert!(matches!(out, FinishOutcome::Finished(_)), "{out:?}");
            let (run, task) = stored_run_and_task(s).await;
            assert_eq!(task.status, decided, "{kind}");
            assert_eq!(
                run.error.as_deref(),
                (decided != TaskStatus::Done).then_some(warning.as_str()),
                "{kind}/{decided}"
            );
            if let Some(sql) = &f.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

/// A proven transfer would free the task for its new assignee to run at once.
/// With the merge warning it is cancelled instead, and keeps the assignee.
#[tokio::test]
async fn a_merge_warning_stops_a_proven_transfer_on_three_adapters() {
    for kind in ["memory", "file", "sqlite"] {
        for marked in [false, true] {
            let f = Fixture::new(kind).await;
            let s = f.storage.as_ref();
            let r = seed(s).await;
            if marked {
                mark_merge(s).await;
            }
            s.transaction(caller(), Lane::Entities, |u| {
                let mut other = orch_core::test_support::make_agent();
                other.id = "replacement".into();
                other.name = "Replacement".into();
                u.create(Entity::Agent(Box::new(other)))?;
                let row = u.get(EntityKind::Task, "task")?.expect("the task");
                let Entity::Task(mut task) = row.entity else {
                    panic!("expected task");
                };
                task.assignee = Some("replacement".into());
                u.update(Entity::Task(task), row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
            close_ended(s, caller(), r).await.unwrap();
            let (_, task) = stored_run_and_task(s).await;
            let expected = if marked {
                TaskStatus::Cancelled
            } else {
                TaskStatus::Todo
            };
            assert_eq!(task.status, expected, "{kind}/{marked}");
            assert_eq!(task.assignee.as_deref(), Some("replacement"), "{kind}");
            if let Some(sql) = &f.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}
