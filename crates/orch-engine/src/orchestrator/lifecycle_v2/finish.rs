//! Inactive supervisor finish; T12 acceptance and T24 activation remain held.
#![allow(dead_code, reason = "inactive finish awaits consumer acceptance")]
pub(super) mod collector;
mod evidence;
pub(super) mod owner;
mod replay;
use super::super::MAX_AGENT_SUMMARY_LEN;
use super::permanent_failure;
use crate::container::finish_spool::port::{DecisionContext, FinishRecord};
use crate::orchestrator::retry_deletion;
use crate::peer_facade::inbound::controller_of;
use evidence::{Evidence, Staged};
use orch_core::remote::RemoteOutcome;
use orch_core::store::{
    Caller, Entity, EntityKind, Filter, Lane, PageRequest, Principal, Storage, StoreError,
    UnitOfWork,
    attention::{DeadlineGate, RetryDeletionRoute, RetryOperation},
    finish::*,
    intents::{self, Intent, IntentPayload},
    retries::Retry,
};
use orch_domain::{
    AgentLastError, AgentStatus, OrchestratorEvent, RunStatus, TaskProof, TaskStatus,
};
use std::sync::{Arc, OnceLock};
type Result<T> = orch_core::store::Result<T>;

/// No timeout or cancellation race surrounds the admitted write. Its owned
/// caller must retain this future until the adapter settles its one submission.
#[cfg(test)]
async fn finish_once(
    storage: &dyn Storage,
    caller: Caller,
    record: FinishRecord,
) -> Result<FinishOutcome> {
    Ok(finish_attempt(storage, caller, record).await?.outcome)
}

struct Attempt {
    outcome: FinishOutcome,
    restore_closed: bool,
    /// What the R39 cascade changed, to publish now the write has settled.
    events: Vec<OrchestratorEvent>,
}

#[cfg(test)]
async fn finish_attempt(
    storage: &dyn Storage,
    caller: Caller,
    record: FinishRecord,
) -> Result<Attempt> {
    finish_attempt_guarded(storage, caller, record, false).await
}

#[cfg(test)]
async fn finish_attempt_guarded(
    storage: &dyn Storage,
    caller: Caller,
    record: FinishRecord,
    runtime_policy: bool,
) -> Result<Attempt> {
    match finish_unit(storage, caller, record, runtime_policy, None).await? {
        Submission::Settled(attempt) => Ok(*attempt),
        Submission::DependentRefused(error) => Err(error),
    }
}

/// What one submission of a finish came to.
enum Submission {
    Settled(Box<Attempt>),
    /// R39: the task would fail for good and a dependent's own write can never
    /// succeed. The unit is rolled back and this is that write's error (E386).
    DependentRefused(StoreError),
}

/// One submission of a finish with everything it implies.
async fn finish_unit(
    storage: &dyn Storage,
    caller: Caller,
    record: FinishRecord,
    runtime_policy: bool,
    start_intent: Option<Intent>,
) -> Result<Submission> {
    if caller.project != record.project || !record.valid_decision() {
        return Err(StoreError::Unrepresentable);
    }
    let evidence = Evidence::new(caller.clone());
    let staged = evidence.clone();
    let (send, receive) = tokio::sync::oneshot::channel();
    // The kind of a dependent's permanent refusal, noted by the write that met it.
    let refused = Arc::new(OnceLock::new());
    let note = refused.clone();
    let written = storage
        .write_daemon_owned(
            caller,
            Lane::Entities,
            Box::new(move |unit| {
                // Only a task that was running can fail by this finish.
                let mut running = false;
                let outcome = match evaluate(unit, &record) {
                    Ok(mut finish) => {
                        if runtime_policy {
                            historical_auto(unit, &record, &mut finish)?;
                        }
                        running = matches!(
                            unit.get(EntityKind::Task, &record.task)?,
                            Some(orch_core::store::Record { entity: Entity::Task(task), .. })
                                if task.status == TaskStatus::InProgress
                        );
                        unit.finish_run(&finish, record.policy.now_ms)?
                    }
                    Err(error) => {
                        // A policy failure cannot outrank the adapter's lineage
                        // classification. This probe has no related writes; if it
                        // could change anything, returning the original error
                        // rolls the entire callback back.
                        let answer = unit.finish_run(&base_finish(&record), record.policy.now_ms);
                        if let Ok(answer @ FinishOutcome::Refused(FinishRefusal::EarlierLineage)) =
                            answer
                        {
                            answer
                        } else {
                            return Err(error);
                        }
                    }
                };
                let restore_closed = if matches!(
                    outcome,
                    FinishOutcome::Refused(FinishRefusal::EarlierLineage)
                ) {
                    let ended = unit.get(EntityKind::Run, &record.run)?.is_some_and(
                        |row| matches!(row.entity, Entity::Run(run) if !unfinished(run.status)),
                    );
                    ended
                        && !unit
                            .list_leases()?
                            .iter()
                            .any(|lease| lease.run == record.run)
                } else {
                    false
                };
                if matches!(
                    outcome,
                    FinishOutcome::Finished(_) | FinishOutcome::ReleasedOnly { .. }
                ) {
                    for &(after, dropped) in &record.event_gaps {
                        unit.record_event_gap(&record.run, after, dropped)?;
                    }
                }
                let completed = if matches!(outcome, FinishOutcome::Refused(_)) {
                    None
                } else {
                    complete_start_intent(unit, &record, start_intent)?
                };
                // After the root's own writes, so its errors are answered first.
                let mut events = Vec::new();
                if running
                    && let FinishOutcome::Finished(finished) = &outcome
                    && let Some(root) = &finished.task
                    && matches!(&root.entity, Entity::Task(task) if task.status == TaskStatus::Failed)
                {
                    match permanent_failure::dependents(
                        unit,
                        root,
                        record.policy.now_ms,
                        &record.run,
                        record.epoch,
                    ) {
                        Ok(failed) => events = failed,
                        Err(permanent_failure::CascadeError::Failed(error)) => return Err(error),
                        Err(permanent_failure::CascadeError::Refused(error)) => {
                            let _ = note.set(std::mem::discriminant(&error));
                            return Err(error);
                        }
                    }
                }
                // Stage evidence LAST, including any writes composed after finish_run.
                let proof = match &outcome {
                    FinishOutcome::Finished(_) => run_evidence(unit, &record.run)?,
                    FinishOutcome::RunOnly {
                        wrote: RunOnlyWrite::Nothing,
                        ..
                    }
                    | FinishOutcome::Refused(_) => Staged::NoEffect,
                    FinishOutcome::ReleasedOnly {
                        wrote: RunOnlyWrite::Nothing,
                        released,
                        ..
                    } => Staged::Released(released.clone()),
                    _ => run_evidence(unit, &record.run)?,
                };
                let proof = proof.with_start_completion(completed);
                *staged
                    .staged
                    .lock()
                    .map_err(|_| StoreError::Unrepresentable)? = Some(proof);
                let _ = send.send(Attempt {
                    outcome,
                    restore_closed,
                    events,
                });
                Ok(())
            }),
            evidence,
        )
        .await;
    match written {
        // The write answers the refusal itself only once it has rolled the unit
        // back. A rollback or writer failure answers its own error instead.
        Err(error) if refused.get() == Some(&std::mem::discriminant(&error)) => {
            return Ok(Submission::DependentRefused(error));
        }
        written => written?,
    }
    let attempt = receive.await.map_err(|_| {
        StoreError::Backend(orch_core::Error::other(
            "finish writer returned without its callback",
        ))
    })?;
    Ok(Submission::Settled(Box::new(attempt)))
}
/// A finish recorded without a decision under the Auto policy takes its outcome
/// from the current project setting. Only the write that transitions this
/// claim's in-progress task may read it: a settled or superseded record, which
/// `evaluate` leaves without a task write, never depends on the setting.
fn historical_auto(unit: &dyn UnitOfWork, r: &FinishRecord, finish: &mut RunFinish) -> Result<()> {
    let Some(next) = finish.task.as_mut().map(|task| &mut task.next) else {
        return Ok(());
    };
    if r.policy.decision.is_some()
        || r.policy.approval_policy != Some(orch_domain::ApprovalPolicy::Auto)
        || r.outcome.status != RunStatus::Succeeded
        || r.policy.completion_override.is_some()
    {
        return Ok(());
    }
    let in_progress = matches!(
        unit.get(EntityKind::Task, &r.task)?,
        Some(orch_core::store::Record { entity: Entity::Task(task), .. })
            if task.status == TaskStatus::InProgress
    );
    if !in_progress {
        return Ok(());
    }
    let enabled = still_assigned(next, &r.agent)
        && match unit.get(EntityKind::Config, "preapproval")? {
            Some(orch_core::store::Record {
                entity: Entity::Config(entry),
                ..
            }) => serde_json::from_str::<bool>(&entry.value).map_err(|_| {
                StoreError::Backend(orch_core::Error::other(
                    "project preapproval is not a boolean",
                ))
            })?,
            _ => false,
        };
    next.status = if enabled {
        TaskStatus::Done
    } else {
        TaskStatus::Review
    };
    if !enabled {
        finish.remove_workspace = false;
    }
    Ok(())
}

/// A failed start hands over the intent it acquired with its claim. Finishes
/// without that live identity leave any pending start to startup recovery.
fn complete_start_intent(
    unit: &mut dyn UnitOfWork,
    record: &FinishRecord,
    claimed: Option<Intent>,
) -> Result<Option<Intent>> {
    let Some(mut expected) = claimed else {
        return Ok(None);
    };
    let Some(row) = unit.get(EntityKind::Run, &record.run)? else {
        return Ok(None);
    };
    let Entity::Run(run) = row.entity else {
        return Err(invalid());
    };
    if unfinished(run.status) {
        return Ok(None);
    }
    let mismatch =
        || StoreError::InvalidIntent("start intent disagrees with the owned claim".into());
    if run.task_id != record.task
        || run.agent_id != record.agent
        || run.attempt != record.policy.attempt
        || !matches!(&expected.payload, IntentPayload::ProcessStart { run } if run == &record.run)
        || expected.done_at.is_some()
    {
        return Err(mismatch());
    }
    let Some(actual) = unit.get_intent(expected.id)? else {
        return Ok(None);
    };
    expected.done_at = actual.done_at;
    if actual != expected {
        return Err(mismatch());
    }
    if actual.done_at.is_some() {
        return Ok(None);
    }
    let now_ms = record.policy.now_ms;
    if unit.finish_intent(expected.id, now_ms)? != intents::FinishOutcome::Finished {
        return Err(mismatch());
    }
    expected.done_at = Some(now_ms);
    Ok(Some(expected))
}

/// Only the assignee's own completion may be approved. After a reassignment the
/// finish holds no proof that the run's merge happened, so it neither marks the
/// task Done, whatever was recorded, nor removes the workspace.
fn still_assigned(task: &orch_domain::Task, agent: &str) -> bool {
    task.assignee.as_deref() == Some(agent)
}
fn run_evidence(unit: &dyn UnitOfWork, id: &str) -> Result<Staged> {
    let row = unit
        .get(EntityKind::Run, id)?
        .ok_or(StoreError::Unrepresentable)?;
    Ok(Staged::Run {
        id: id.into(),
        revision: row.revision,
    })
}
fn invalid() -> StoreError {
    StoreError::InvalidFinish("finish observations disagree with the supervised claim".into())
}
fn add(a: u64, b: u64) -> Result<u64> {
    a.checked_add(b)
        .filter(|n| *n <= i64::MAX as u64)
        .ok_or(StoreError::CounterExhausted)
}
fn unfinished(s: RunStatus) -> bool {
    matches!(s, RunStatus::Preparing | RunStatus::Running)
}

/// Mutable rows and revisions are read only here, on the writer. No staged
/// Task/Agent or expected revision is retained in the durable spool payload.
fn base_finish(r: &FinishRecord) -> RunFinish {
    RunFinish {
        run: r.run.clone(),
        lineage: r.lineage.clone(),
        epoch: r.epoch,
        outcome: r.outcome.clone(),
        usage: r.usage.clone(),
        result: r.result.as_ref().map(|summary| RunResult {
            summary: summary.clone(),
        }),
        task: None,
        agent: None,
        retry: None,
        totals: TotalsDelta::default(),
        remove_workspace: false,
    }
}
pub(crate) fn evaluate(unit: &dyn UnitOfWork, r: &FinishRecord) -> Result<RunFinish> {
    evaluate_with_peer(unit, r, None)
}

impl FinishRecord {
    /// The terminal challenge carries task evidence that is not in the spool
    /// record. Project it in the same fenced write as the run finish.
    pub(crate) fn evaluate_remote(
        &self,
        unit: &dyn UnitOfWork,
        alias: &str,
        outcome: &RemoteOutcome,
    ) -> Result<RunFinish> {
        evaluate_with_peer(unit, self, Some((alias, outcome)))
    }
}

fn evaluate_with_peer(
    unit: &dyn UnitOfWork,
    r: &FinishRecord,
    peer: Option<(&str, &RemoteOutcome)>,
) -> Result<RunFinish> {
    if !r.valid_decision() {
        return Err(invalid());
    }
    let mut finish = base_finish(r);
    let mut criteria_may_remove = false;
    let mut reassigned = false;
    // Preserve the port's NotSupervisor answer, without deriving related writes.
    if !matches!(unit.caller().principal, Principal::Owner { .. }) {
        return Ok(finish);
    }
    let Some(row) = unit.get(EntityKind::Run, &r.run)? else {
        return Ok(finish);
    };
    let Entity::Run(run) = row.entity else {
        return Err(invalid());
    };
    if run.task_id != r.task || run.agent_id != r.agent || run.attempt != r.policy.attempt {
        return Err(invalid());
    }
    let lease = unit.get_lease(&run.task_id)?;
    if !unfinished(run.status)
        || lease.as_ref().is_none_or(|l| {
            l.run != r.run || l.agent != r.agent || l.epoch != r.epoch || l.lineage != r.lineage
        })
    {
        return Ok(finish);
    }
    let merge_warning = run.pending_workspace_merge();
    let merge_summary = r.outcome.error.as_deref().filter(|error| {
        merge_warning.is_some()
            && r.outcome.status == RunStatus::Succeeded
            && (error.starts_with(super::completion::MERGE_CONFLICT)
                || error.starts_with(super::completion::MERGE_ERROR))
    });
    let merge_aborted =
        merge_summary.is_some_and(|summary| summary.starts_with(super::completion::MERGE_CONFLICT));
    let identity_refusal = r.outcome.error.as_deref().filter(|error| {
        merge_warning.is_some()
            && r.outcome.status == RunStatus::Succeeded
            && error.starts_with(orch_core::error::WORKSPACE_MERGE_IDENTITY_PREFIX)
    });
    if let Some(row) = unit.get(EntityKind::Task, &r.task)? {
        let Entity::Task(mut task) = row.entity else {
            return Err(invalid());
        };
        // An assignment edit changes the next claimant, not this run's lease.
        if task.status == TaskStatus::InProgress && task.attempts != r.policy.attempt {
            return Err(invalid());
        }
        if task.status == TaskStatus::InProgress {
            reassigned = !still_assigned(&task, &r.agent);
            task.status = if r.outcome.status == RunStatus::Succeeded {
                TaskStatus::Review
            } else if r.outcome.status == RunStatus::Cancelled {
                TaskStatus::Cancelled
            } else if r.policy.attempt < r.policy.max_attempts {
                TaskStatus::Retrying
            } else {
                TaskStatus::Failed
            };
            if let Some(status) = r.policy.completion_override {
                if !matches!(
                    status,
                    TaskStatus::Review
                        | TaskStatus::Done
                        | TaskStatus::Failed
                        | TaskStatus::Cancelled
                ) {
                    return Err(invalid());
                }
                // Ordered shutdown records a Cancelled run with an explicit
                // failure decision for its local task. Use the recorded retry
                // here as well as on restart, without resampling its timing.
                task.status = if status == TaskStatus::Failed
                    && r.outcome.status == RunStatus::Cancelled
                    && matches!(r.policy.decision, Some(DecisionContext::ExplicitOverride))
                    && r.policy.local_accounting
                    && !r.policy.remote_controlled
                    && r.policy.attempt < r.policy.max_attempts
                    && r.policy.retry.is_some()
                {
                    TaskStatus::Retrying
                } else {
                    status
                };
            }
            if let Some(decision) = &r.policy.decision
                && let Some((configuration, observation)) = decision.criteria()
                && r.outcome.status == RunStatus::Succeeded
            {
                use crate::container::finish_spool::port::CriteriaState;
                let same = task.review_criteria.as_deref().unwrap_or_default() == configuration;
                if !same {
                    task.review_results = None;
                    task.proof.get_or_insert_with(Default::default).test_results = Some(
                        "Current completion criteria not executed: criterion set changed after capture.".into());
                }
                if observation.state == CriteriaState::Cancelled {
                    task.status = TaskStatus::Cancelled;
                } else if !same {
                    task.status = TaskStatus::Review;
                } else if matches!(decision, DecisionContext::Auto { .. }) {
                    // A spooled auto decision can predate the live mirror check.
                    // Read preapproval only when the task is eligible.
                    let enabled = !reassigned
                        && (controller_of(&task).is_none()
                            || observation.fully_passed(configuration))
                        && match unit.get(EntityKind::Config, "preapproval")? {
                            Some(orch_core::store::Record {
                                entity: Entity::Config(entry),
                                ..
                            }) => serde_json::from_str::<bool>(&entry.value).map_err(|_| {
                                StoreError::Backend(orch_core::Error::other(
                                    "project preapproval is not a boolean",
                                ))
                            })?,
                            _ => false,
                        };
                    task.status = if enabled {
                        TaskStatus::Done
                    } else {
                        TaskStatus::Review
                    };
                }
            }
            if reassigned && task.status == TaskStatus::Done {
                task.status = TaskStatus::Review;
            }
            criteria_may_remove = task.status == TaskStatus::Done;
            task.updated_at = r.outcome.finished_at.clone();
            if r.outcome.status == RunStatus::Succeeded {
                if let Some((alias, outcome)) = peer {
                    project_remote_proof(&mut task, alias, outcome);
                } else {
                    let old = task.proof.take().unwrap_or_default();
                    let summary = merge_summary
                        .map(str::to_owned)
                        .or_else(|| r.result.clone())
                        .or_else(|| old.agent_summary.clone());
                    task.proof = Some(TaskProof {
                        agent_summary: identity_refusal
                            .map(|refusal| {
                                format!("{refusal}\n\n{}", summary.as_deref().unwrap_or_default())
                                    .chars()
                                    .take(MAX_AGENT_SUMMARY_LEN)
                                    .collect()
                            })
                            .or(summary),
                        ..old
                    });
                    task.feedback = None;
                }
            }
        }
        if task.status == TaskStatus::Retrying {
            let retry = r.policy.retry.as_ref().ok_or_else(invalid)?;
            if retry.next_attempt
                != r.policy
                    .attempt
                    .checked_add(1)
                    .ok_or(StoreError::CounterExhausted)?
            {
                return Err(invalid());
            }
            finish.retry = Some(Retry {
                task: r.task.clone(),
                attempt: retry.next_attempt,
                due_at: retry.due_at_ms,
                // Approved absent-observation mapping: this is scheduling text,
                // never an observed Run/error-blob value.
                error: r
                    .outcome
                    .error
                    .clone()
                    .unwrap_or_else(|| "Retry scheduled without an observed error.".into()),
            });
        }
        finish.task = Some(TaskFinish {
            next: *task,
            expected: row.revision,
        });
    }
    if let Some(row) = unit.get(EntityKind::Agent, &r.agent)? {
        let Entity::Agent(mut agent) = row.entity else {
            return Err(invalid());
        };
        if agent.current_task.as_deref() != Some(r.task.as_str()) {
            return Err(invalid());
        }
        agent.status = AgentStatus::Idle;
        agent.current_task = None;
        if r.policy.local_accounting {
            agent.stats.total_runs = add(agent.stats.total_runs, 1)?;
            agent.stats.total_runtime_ms = add(agent.stats.total_runtime_ms, r.policy.runtime_ms)?;
            if r.outcome.status == RunStatus::Succeeded {
                agent.stats.tasks_completed = add(agent.stats.tasks_completed, 1)?;
                if let Some(tokens) = r.outcome.tokens {
                    agent.stats.tokens_used =
                        Some(add(agent.stats.tokens_used.unwrap_or(0), tokens.total)?);
                }
            } else {
                agent.stats.tasks_failed = add(agent.stats.tasks_failed, 1)?;
            }
        }
        if r.outcome.status != RunStatus::Succeeded {
            agent.last_error = r.outcome.error.as_ref().map(|message| AgentLastError {
                message: message.chars().take(500).collect(),
                kind: r
                    .outcome
                    .error_kind
                    .unwrap_or(orch_domain::AdapterErrorKind::Unknown)
                    .as_str()
                    .into(),
                timestamp: r.outcome.finished_at.clone(),
            });
        }
        finish.agent = Some(AgentFinish {
            next: *agent,
            expected: row.revision,
        });
    }
    let count = |n: Option<i64>| {
        n.map(|v| u64::try_from(v).map_err(|_| invalid()))
            .transpose()
    };
    finish.totals = TotalsDelta {
        runs: 1,
        tasks_completed: u64::from(r.outcome.status == RunStatus::Succeeded),
        tasks_failed: u64::from(
            finish
                .task
                .as_ref()
                .is_some_and(|t| t.next.status == TaskStatus::Failed),
        ),
        runtime_ms: r.policy.runtime_ms,
        tokens_input: count(r.usage.tokens_input)?,
        tokens_output: count(r.usage.tokens_output)?,
        tokens_reasoning: count(r.usage.tokens_reasoning)?,
        tokens_cache_read: count(r.usage.tokens_cache_read)?,
        tokens_cache_write: count(r.usage.tokens_cache_write)?,
    };
    if let Some(warning) = merge_warning
        && !merge_aborted
        && identity_refusal.is_none()
        && !finish
            .task
            .as_ref()
            .is_some_and(|task| task.next.status == TaskStatus::Done)
    {
        finish.outcome.error = Some(match finish.outcome.error.take() {
            Some(error) => format!("{warning}\n{error}"),
            None => warning.to_owned(),
        });
    }
    finish.remove_workspace = r.policy.remove_workspace
        && !reassigned
        && r.policy
            .decision
            .as_ref()
            .is_none_or(|decision| decision.criteria().is_none() || criteria_may_remove);
    Ok(finish)
}

fn project_remote_proof(task: &mut orch_domain::Task, alias: &str, outcome: &RemoteOutcome) {
    let summary = match outcome {
        RemoteOutcome::Succeeded {
            summary,
            files_changed,
            branch,
            review_results,
            ..
        } => {
            let proof = task.proof.get_or_insert_with(TaskProof::default);
            proof.files_changed.clone_from(files_changed);
            proof.branch = branch.as_ref().map(|branch| format!("{alias}:{branch}"));
            task.review_results.clone_from(review_results);
            task.feedback = None;
            summary.clone()
        }
        RemoteOutcome::ReviewFailed {
            summary,
            review_results,
        } => {
            task.review_results = Some(review_results.clone());
            format!("REMOTE REVIEW FAILED on {alias}\n\n{summary}")
        }
        RemoteOutcome::IntegrationFailed { summary, .. }
            if summary.starts_with(orch_core::error::WORKSPACE_MERGE_IDENTITY_PREFIX) =>
        {
            format!("REMOTE WORKSPACE MERGE on {alias}\n\n{summary}")
        }
        RemoteOutcome::IntegrationFailed { summary, info } => {
            format!("REMOTE MERGE CONFLICT on {alias}: {info}\n\n{summary}")
        }
        RemoteOutcome::Failed { .. } | RemoteOutcome::Cancelled { .. } => return,
    };
    let proof = task.proof.get_or_insert_with(TaskProof::default);
    proof.agent_summary = Some(summary.chars().take(MAX_AGENT_SUMMARY_LEN).collect());
    proof.remote = Some(alias.to_owned());
}
#[cfg(test)]
pub(super) mod tests;

#[cfg(all(test, target_os = "linux"))]
mod remote_proof_tests {
    use super::*;
    use crate::container::finish_spool::port::{CriteriaObservation, CriteriaState};
    use orch_core::store::{ConfigEntry, StorageExt, fake::FakeStorage};
    use orch_domain::{ApprovalPolicy, ReviewCriterion, ReviewResult};

    async fn settle(outcome: RemoteOutcome, preapproval: bool) -> orch_domain::Task {
        let storage = FakeStorage::default();
        let caller = Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "daemon".into(),
            },
        };
        let mut record = tests::seed(&storage).await;
        record.outcome.status = RunStatus::Succeeded;
        record.usage = Default::default();
        record.policy.approval_policy = Some(ApprovalPolicy::Auto);
        record.policy.decision = Some(DecisionContext::Auto {
            configuration: vec![],
            observation: CriteriaObservation {
                state: CriteriaState::Observed,
                results: vec![],
            },
        });
        crate::peer_facade::runtime::test_support::apply_terminal_outcome(
            "worker",
            &mut record,
            &outcome,
            &orch_domain::default_config().scheduling,
        )
        .expect("project terminal run fields");
        storage
            .transaction(caller.clone(), Lane::Entities, move |unit| {
                unit.create(Entity::Config(ConfigEntry {
                    key: "preapproval".into(),
                    value: preapproval.to_string(),
                }))?;
                let finish = record.evaluate_remote(unit, "worker", &outcome)?;
                assert_eq!(
                    finish.result.as_ref().map(|r| &r.summary),
                    record.result.as_ref()
                );
                assert!(!finish.remove_workspace);
                assert!(matches!(
                    unit.finish_run(&finish, record.policy.now_ms)?,
                    FinishOutcome::Finished(_)
                ));
                Ok(())
            })
            .await
            .expect("settle the challenged terminal outcome");
        let view = storage.read(caller).await.expect("read the finished task");
        assert!(view.read_lease("task").await.expect("read lease").is_none());
        let Entity::Task(task) = view
            .get(EntityKind::Task, "task")
            .await
            .expect("read task")
            .expect("task remains")
            .entity
        else {
            panic!("expected task row");
        };
        *task
    }

    #[tokio::test]
    async fn remote_success_persists_proof_with_preapproval_on_or_off() {
        let results = vec![ReviewResult {
            criterion: ReviewCriterion::TestPass,
            passed: true,
            output: "passed".into(),
        }];
        for preapproval in [false, true] {
            let task = settle(
                RemoteOutcome::Succeeded {
                    summary: "é".repeat(MAX_AGENT_SUMMARY_LEN + 1),
                    files_changed: vec!["src/lib.rs".into()],
                    branch: Some("work".into()),
                    review_results: Some(results.clone()),
                    tokens: None,
                },
                preapproval,
            )
            .await;
            let proof = task.proof.expect("remote proof");
            assert_eq!(proof.remote.as_deref(), Some("worker"));
            assert_eq!(proof.branch.as_deref(), Some("worker:work"));
            assert_eq!(proof.files_changed, ["src/lib.rs"]);
            assert_eq!(
                proof
                    .agent_summary
                    .expect("bounded summary")
                    .chars()
                    .count(),
                MAX_AGENT_SUMMARY_LEN
            );
            assert_eq!(task.review_results.as_ref(), Some(&results));
            assert_eq!(
                task.status,
                if preapproval {
                    TaskStatus::Done
                } else {
                    TaskStatus::Review
                }
            );
        }
    }

    #[tokio::test]
    async fn remote_review_and_integration_failures_retain_evidence_and_require_review() {
        let results = vec![ReviewResult {
            criterion: ReviewCriterion::TestPass,
            passed: false,
            output: "failing test".into(),
        }];
        for (outcome, expected_summary, expected_results) in [
            (
                RemoteOutcome::ReviewFailed {
                    summary: "worker output".into(),
                    review_results: results.clone(),
                },
                "REMOTE REVIEW FAILED on worker\n\nworker output",
                Some(results.clone()),
            ),
            (
                RemoteOutcome::IntegrationFailed {
                    summary: "worker output".into(),
                    info: "CONFLICT in src/lib.rs".into(),
                },
                "REMOTE MERGE CONFLICT on worker: CONFLICT in src/lib.rs\n\nworker output",
                None,
            ),
            (
                RemoteOutcome::IntegrationFailed {
                    summary: "MERGE IDENTITY REQUIRED: configure the worker project".into(),
                    info: "MERGE IDENTITY REQUIRED: configure the worker project".into(),
                },
                "REMOTE WORKSPACE MERGE on worker\n\nMERGE IDENTITY REQUIRED: configure the worker project",
                None,
            ),
        ] {
            let task = settle(outcome, true).await;
            assert_eq!(task.status, TaskStatus::Review);
            assert_eq!(task.review_results, expected_results);
            let proof = task.proof.expect("remote proof");
            assert_eq!(proof.remote.as_deref(), Some("worker"));
            assert_eq!(proof.agent_summary.as_deref(), Some(expected_summary));
        }
    }
}

/// Shared R41 judgement for a process confirmed ended by its supervisor or
/// startup recovery. Never call for EarlierLineage or an unreaped process.
#[cfg(test)]
async fn close_ended(storage: &dyn Storage, caller: Caller, record: FinishRecord) -> Result<()> {
    close_ended_with_start(storage, caller, record, None).await
}

async fn close_ended_with_start(
    storage: &dyn Storage,
    caller: Caller,
    record: FinishRecord,
    start_intent: Option<Intent>,
) -> Result<()> {
    if caller.project != record.project || !matches!(caller.principal, Principal::Owner { .. }) {
        return Err(StoreError::Unrepresentable);
    }
    let evidence = Evidence::new(caller.clone());
    let staged = evidence.clone();
    storage
        .write_daemon_owned(
            caller,
            Lane::Entities,
            Box::new(move |u| {
                let proof = close_unit(
                    u,
                    CloseRun {
                        run: &record.run,
                        task: &record.task,
                        agent: &record.agent,
                        fence: Some((&record.lineage, record.epoch)),
                        finished_at: &record.outcome.finished_at,
                        event_gaps: &record.event_gaps,
                        route: RetryDeletionRoute::LiveFinish,
                        now_ms: record.policy.now_ms,
                    },
                )?;
                let completed = complete_start_intent(u, &record, start_intent)?;
                let proof = proof.with_start_completion(completed);
                *staged
                    .staged
                    .lock()
                    .map_err(|_| StoreError::Unrepresentable)? = Some(proof);
                Ok(())
            }),
            evidence,
        )
        .await
}
struct CloseRun<'a> {
    run: &'a str,
    task: &'a str,
    agent: &'a str,
    fence: Option<(&'a str, u64)>,
    finished_at: &'a str,
    event_gaps: &'a [(u64, u64)],
    /// How a deleted retry is reported, and when.
    route: RetryDeletionRoute,
    now_ms: i64,
}

/// Startup has already verified the generation, run revision and observed lease
/// in this unit. An absent exact lease confers no authority to release a lease.
#[cfg(target_os = "linux")]
pub(super) fn close_recovered(
    u: &mut dyn UnitOfWork,
    run: &orch_domain::Run,
    lease: Option<&orch_core::store::leases::Lease>,
    finished_at: &str,
) -> Result<()> {
    let now_ms = orch_core::clock::epoch_ms_from_iso(finished_at).ok_or_else(invalid)?;
    close_unit(
        u,
        CloseRun {
            run: &run.id,
            task: &run.task_id,
            agent: &run.agent_id,
            fence: lease.map(|l| (l.lineage.as_str(), l.epoch)),
            finished_at,
            event_gaps: &[],
            route: RetryDeletionRoute::RecoveredFinish,
            now_ms,
        },
    )?;
    Ok(())
}

/// Whether the stored assignee names exactly one agent, by ID or by name, and
/// that agent is not the run's own. An absent, unresolved or ambiguous
/// assignee, or an alias of the run's agent, proves no transfer.
fn proven_transfer(unit: &dyn UnitOfWork, task: &orch_domain::Task, agent: &str) -> Result<bool> {
    let Some(assignee) = task
        .assignee
        .as_deref()
        .filter(|assignee| !assignee.is_empty() && *assignee != agent)
    else {
        return Ok(false);
    };
    let mut named = Vec::new();
    let mut page = PageRequest::default();
    loop {
        let next = unit.list(&Filter::Agents, &page)?;
        for row in next.items {
            let Entity::Agent(candidate) = row.entity else {
                return Err(invalid());
            };
            if candidate.id == assignee || candidate.name == assignee {
                named.push(candidate.id);
            }
        }
        match next.next_cursor {
            Some(cursor) => page.cursor = Some(cursor),
            None => break,
        }
    }
    Ok(matches!(named.as_slice(), [only] if only != agent))
}

/// R41's judgement of one run, in one unit. A restore makes the same one on
/// stored metadata, in `orch-infra`'s `sqlite/restore/close.rs` (`close_run`,
/// `owned_agent` and `proven_transfer`). The worker collector diagnostic
/// belongs to runtime recovery. R100 also differs when a leased agent has no
/// row, as a peer's has none: restore keeps the cancellation.
fn close_unit(u: &mut dyn UnitOfWork, r: CloseRun<'_>) -> Result<Staged> {
    let row = u.get(EntityKind::Run, r.run)?;
    let task_id = match row.as_ref().map(|r| &r.entity) {
        Some(Entity::Run(run)) => run.task_id.as_str(),
        None => r.task,
        _ => return Err(invalid()),
    };
    let lease = u.get_lease(task_id)?;
    let mine = lease.as_ref().is_some_and(|l| {
        l.task == r.task
            && l.run == r.run
            && l.agent == r.agent
            && r.fence == Some((l.lineage.as_str(), l.epoch))
    });
    let Some(row) = row else {
        return if mine {
            let l = lease.expect("mine has lease");
            u.release_lease(&l.task, &l.lineage, l.epoch)?;
            Ok(Staged::Released(l))
        } else {
            Ok(Staged::NoEffect)
        };
    };
    let Entity::Run(mut run) = row.entity else {
        return Err(invalid());
    };
    // Collector loss facts are observed independently of the refused outcome.
    // Bind them to this exact stored run and lease before releasing its fence.
    if mine && run.task_id == r.task && run.agent_id == r.agent {
        for &(after, dropped) in r.event_gaps {
            u.record_event_gap(r.run, after, dropped)?;
        }
    }
    if !unfinished(run.status) {
        return if mine {
            let l = lease.expect("mine has lease");
            u.release_lease(&l.task, &l.lineage, l.epoch)?;
            Ok(Staged::Released(l))
        } else {
            Ok(Staged::NoEffect)
        };
    }
    let warning = run.pending_workspace_merge();
    let mut reason = warning.unwrap_or("supervised process ended; finish requires recovery");
    // Related writes need the stored local ownership pair, not a guessed task
    // from a missing/mismatched Run or the supervisor's historical snapshot.
    if (mine || lease.is_none()) && run.task_id == r.task && run.agent_id == r.agent {
        let task = u.get(EntityKind::Task, &run.task_id)?;
        let agent = u.get(EntityKind::Agent, &run.agent_id)?;
        if let (Some(tr), Some(ar)) = (task, agent) {
            let (Entity::Task(mut task), Entity::Agent(mut agent)) = (tr.entity, ar.entity) else {
                return Err(invalid());
            };
            // Any lease of this agent but the one closed here is a newer
            // claim, in whatever order the store lists them.
            let newer_agent = u
                .list_leases()?
                .iter()
                .any(|l| l.agent == r.agent && !(mine && l.task == r.task));
            // The lease authorizes closing a reassigned task. Keep the
            // original R41 ownership check for an unleased recovery residue.
            if task.status == TaskStatus::InProgress
                && (mine || task.assignee.as_deref() == Some(r.agent))
                && agent.current_task.as_deref() == Some(r.task)
                && !newer_agent
            {
                // R41's D1 exception: a proven transfer of this attempt, under
                // the exact lease, frees the task and writes no retry.
                let transferred = warning.is_none()
                    && mine
                    && task.attempts == run.attempt
                    && proven_transfer(u, &task, r.agent)?;
                task.status = if transferred {
                    TaskStatus::Todo
                } else {
                    TaskStatus::Cancelled
                };
                if r.route == RetryDeletionRoute::RecoveredFinish
                    && mine
                    && run.status == RunStatus::Running
                    && !transferred
                    && warning.is_none()
                    && controller_of(&task).is_some()
                {
                    // A surviving worker process keeps its lease until recovery
                    // can close it. Losing its collector leaves the result unknown.
                    reason = "Worker execution collector lost; outcome unknown";
                    task.feedback = Some(reason.into());
                }
                // A task row takes only the millisecond form of the end time.
                task.updated_at = orch_core::clock::epoch_ms_from_iso(r.finished_at)
                    .map(orch_core::clock::iso_from_epoch_ms)
                    .ok_or_else(invalid)?;
                agent.status = AgentStatus::Idle;
                agent.current_task = None;
                u.update(Entity::Task(task), tr.revision)?;
                if !transferred && let Some(lost) = retry_deletion::delete_retry(u, r.task)? {
                    let operation = RetryOperation::Finish {
                        run: r.run.into(),
                        epoch: r.fence.map(|(_, epoch)| epoch),
                    };
                    retry_deletion::record(
                        u,
                        r.task,
                        lost,
                        r.route,
                        DeadlineGate::NotApplicable,
                        operation,
                        r.now_ms,
                    )?;
                }
                u.update(Entity::Agent(agent), ar.revision)?;
            }
        }
    }
    if mine {
        let l = lease.expect("mine has lease");
        u.release_lease(&l.task, &l.lineage, l.epoch)?;
    }
    run.error = Some(reason.into());
    run.status = RunStatus::Cancelled;
    run.finished_at = Some(r.finished_at.to_owned());
    run.error_kind = None;
    // The witness is the final revision after every related write.
    u.update(Entity::Run(run), row.revision)?;
    run_evidence(u, r.run)
}

#[cfg(test)]
pub(super) async fn assert_b2_late_retry(
    storage: &dyn Storage,
    caller: Caller,
    record: FinishRecord,
) {
    use orch_core::store::finish::RunOnlyWrite;
    assert!(matches!(
        finish_once(storage, caller, record).await.unwrap(),
        FinishOutcome::RunOnly {
            wrote: RunOnlyWrite::Nothing,
            ..
        }
    ));
}

#[cfg(test)]
mod owner_tests;

#[cfg(test)]
mod decision_tests;

#[cfg(test)]
mod transactions;

#[cfg(test)]
pub(super) use {
    owner_tests::{
        CommitControl, CommitFault, assert_b2_writer_exclusions, assert_skipped_landing,
        check_joined_h2, spool as disposal_test_spool, synthetic_sqlite,
    },
    tests::{seed as disposal_test_record, seed_for as disposal_record_for},
};

#[cfg(test)]
mod reassignment_tests {
    use super::*;
    use crate::container::diagnostic_fixture::Fixture;
    use orch_core::store::StorageExt;

    fn caller() -> Caller {
        Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "daemon".into(),
            },
        }
    }

    async fn reassign(storage: &dyn Storage) -> orch_core::store::Record {
        storage
            .transaction(caller(), Lane::Entities, |unit| {
                let row = unit.get(EntityKind::Task, "task")?.expect("claimed task");
                let Entity::Task(mut task) = row.entity else {
                    panic!("expected task");
                };
                task.assignee = Some("replacement".into());
                unit.update(Entity::Task(task), row.revision)?;
                let mut replacement = orch_core::test_support::make_agent();
                replacement.id = "replacement".into();
                unit.create(Entity::Agent(Box::new(replacement)))
            })
            .await
            .expect("assign to invented replacement")
    }

    /// Every row a finish of the claimed task may write.
    async fn rows(storage: &dyn Storage) -> Vec<Option<orch_core::store::Record>> {
        let view = storage.read(caller()).await.expect("snapshot");
        let mut rows = Vec::new();
        for (kind, id) in [
            (EntityKind::Run, "run"),
            (EntityKind::Task, "task"),
            (EntityKind::Agent, "agent"),
            (EntityKind::Agent, "replacement"),
        ] {
            rows.push(view.get(kind, id).await.expect("read row"));
        }
        rows
    }

    async fn run_row(storage: &dyn Storage) -> orch_domain::Run {
        let view = storage.read(caller()).await.expect("snapshot");
        let Entity::Run(run) = view
            .get(EntityKind::Run, "run")
            .await
            .expect("read run")
            .expect("run")
            .entity
        else {
            panic!("expected run");
        };
        *run
    }

    /// K1: a reassigned run is never approved here, not by preapproval, not by a
    /// recorded Done judgement and not by a replayed record asking for removal.
    #[tokio::test]
    async fn k1_reassigned_run_is_never_done() {
        use super::owner::Owner;
        use crate::container::finish_spool::port::{
            CriteriaObservation, CriteriaState, CriterionOutcome, DecisionContext, StoredFinish,
        };
        use orch_core::store::{ConfigEntry, intents::IntentPayload};
        use orch_domain::{ApprovalPolicy, ReviewCriterion};

        for kind in ["memory", "file", "sqlite"] {
            for origin in ["auto", "v2", "v2_suggest", "recorded_done"] {
                for (reassigned, preapproval) in
                    [(false, "true"), (true, "true"), (true, "unreadable")]
                {
                    // Unchanged, a Suggest record keeps the base rule: not under test.
                    if origin == "v2_suggest" && !reassigned {
                        continue;
                    }
                    let case = format!("{kind}/{origin}/{reassigned}/{preapproval}");
                    let fixture = Fixture::new(kind).await;
                    let storage = fixture.storage.as_ref();
                    let mut record = tests::seed(storage).await;
                    record.outcome.status = RunStatus::Succeeded;
                    record.outcome.error = None;
                    record.outcome.error_kind = None;
                    record.policy.retry = None;
                    record.policy.approval_policy = Some(if origin == "v2_suggest" {
                        ApprovalPolicy::Suggest
                    } else {
                        ApprovalPolicy::Auto
                    });
                    record.policy.completion_override = None;
                    record.policy.remove_workspace = true;
                    let configuration = vec![ReviewCriterion::Lint];
                    let observation = CriteriaObservation {
                        state: CriteriaState::Observed,
                        results: vec![CriterionOutcome {
                            criterion: ReviewCriterion::Lint,
                            passed: true,
                        }],
                    };
                    record.policy.decision = match origin {
                        "v2" | "v2_suggest" => None,
                        "auto" => Some(DecisionContext::Auto {
                            configuration: configuration.clone(),
                            observation,
                        }),
                        _ => {
                            record.policy.completion_override = Some(TaskStatus::Done);
                            Some(DecisionContext::Criteria {
                                configuration: configuration.clone(),
                                observation,
                            })
                        }
                    };
                    storage
                        .transaction(caller(), Lane::Entities, move |unit| {
                            let row = unit.get(EntityKind::Task, "task")?.expect("claimed task");
                            let Entity::Task(mut task) = row.entity else {
                                panic!("expected task");
                            };
                            task.review_criteria = Some(configuration);
                            unit.update(Entity::Task(task), row.revision)?;
                            unit.create(Entity::Config(ConfigEntry {
                                key: "preapproval".into(),
                                value: preapproval.into(),
                            }))?;
                            Ok(())
                        })
                        .await
                        .expect("configure invented project");
                    let replacement = if reassigned {
                        Some(reassign(storage).await)
                    } else {
                        None
                    };

                    let spool = super::owner_tests::spool(&fixture).await;
                    spool.persist(record.clone()).await.expect("publish record");
                    let stored = spool
                        .select_exact(record.clone())
                        .await
                        .expect("read record")
                        .expect("published record");
                    assert_eq!(
                        stored.record(),
                        &StoredFinish::V2(Box::new(record.clone())),
                        "{case}"
                    );
                    drop(stored);
                    let owner = Owner::new_runtime(
                        fixture.storage.clone(),
                        spool.clone(),
                        caller(),
                        record.lineage.clone(),
                    );
                    owner.recover().await.expect("replay published finish");

                    let done = !reassigned;
                    let settled = rows(storage).await;
                    assert_eq!(
                        run_row(storage).await.status,
                        RunStatus::Succeeded,
                        "{case}"
                    );
                    let view = storage.read(caller()).await.expect("replayed snapshot");
                    let Some(Entity::Task(task)) = settled[1].as_ref().map(|row| &row.entity)
                    else {
                        panic!("expected task");
                    };
                    assert_eq!(
                        task.status,
                        if done {
                            TaskStatus::Done
                        } else {
                            TaskStatus::Review
                        },
                        "{case}"
                    );
                    assert_eq!(
                        task.assignee.as_deref(),
                        Some(if reassigned { "replacement" } else { "agent" }),
                        "{case}"
                    );
                    assert_eq!(settled[3], replacement, "{case}");
                    let Some(Entity::Agent(agent)) = settled[2].as_ref().map(|row| &row.entity)
                    else {
                        panic!("expected agent");
                    };
                    assert_eq!(agent.current_task, None, "{case}");
                    assert!(view.read_lease("task").await.expect("read lease").is_none());
                    assert_eq!(view.read_totals().await.expect("totals").runs, 1, "{case}");
                    let removals: Vec<_> = view
                        .read_pending_intents(0, 100)
                        .await
                        .expect("read intents")
                        .into_iter()
                        .filter(|intent| {
                            matches!(intent.payload, IntentPayload::WorkspaceRemove { .. })
                        })
                        .collect();
                    assert_eq!(removals.len(), usize::from(done), "{case}");
                    assert_eq!(
                        owner.workspace_intent("run").await.as_ref(),
                        removals.first(),
                        "{case}"
                    );
                    drop(view);
                    owner.recover().await.expect("repeated replay");
                    assert_eq!(rows(storage).await, settled, "{case}");

                    owner.shutdown().await.expect("shut down owner");
                    drop(owner);
                    drop(spool);
                    if let Some(sqlite) = &fixture.sqlite {
                        sqlite.close().await.expect("close SQLite");
                    }
                }
            }
        }
    }

    /// Close the claimed run as the live supervisor does, or as a start does
    /// with the exact lease that it observes under the record's fence.
    #[cfg(target_os = "linux")]
    async fn close_old_run(storage: &dyn Storage, record: FinishRecord, recovery: bool) {
        if !recovery {
            close_ended(storage, caller(), record)
                .await
                .expect("live closure");
            return;
        }
        storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let row = unit.get(EntityKind::Run, "run")?.expect("run");
                let Entity::Run(run) = row.entity else {
                    panic!("expected run");
                };
                let lease = unit
                    .get_lease("task")?
                    .filter(|lease| lease.run == record.run)
                    .map(|lease| orch_core::store::leases::Lease {
                        epoch: record.epoch,
                        ..lease
                    });
                close_recovered(unit, &run, lease.as_ref(), "2026-01-01T00:00:02.000Z")
            })
            .await
            .expect("recovery closure");
    }

    /// R41 D1: closing an old run frees a provably reassigned task for its new
    /// assignee. Everything short of that proof keeps its earlier outcome.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn d1_closure_frees_only_a_proven_transfer() {
        use orch_core::store::leases::NewLease;

        for kind in ["memory", "file", "sqlite"] {
            for recovery in [false, true] {
                for case in [
                    "by-id",
                    "by-name",
                    "alias",
                    "absent",
                    "unresolved",
                    "ambiguous",
                    "unleased",
                    "stale",
                    "newer-claim",
                    "terminal",
                ] {
                    let label = format!("{kind}/{recovery}/{case}");
                    let fixture = Fixture::new(kind).await;
                    let storage = fixture.storage.as_ref();
                    let mut record = tests::seed(storage).await;
                    reassign(storage).await;
                    let old = record.clone();
                    storage
                        .transaction(caller(), Lane::Claims, move |unit| {
                            let row = unit
                                .get(EntityKind::Agent, "replacement")?
                                .expect("replacement");
                            let Entity::Agent(mut replacement) = row.entity else {
                                panic!("expected agent");
                            };
                            replacement.name = "Replacement".into();
                            unit.update(Entity::Agent(replacement), row.revision)?;
                            if case == "ambiguous" {
                                let mut namesake = orch_core::test_support::make_agent();
                                namesake.id = "namesake".into();
                                namesake.name = "Replacement".into();
                                unit.create(Entity::Agent(Box::new(namesake)))?;
                            }
                            let row = unit.get(EntityKind::Task, "task")?.expect("claimed task");
                            let Entity::Task(mut task) = row.entity else {
                                panic!("expected task");
                            };
                            task.title = "edited while the run held it".into();
                            task.assignee = match case {
                                "by-name" | "ambiguous" => Some("Replacement".into()),
                                // The original agent's name.
                                "alias" => Some("TestAgent".into()),
                                "absent" => None,
                                "unresolved" => Some("nobody".into()),
                                _ => Some("replacement".into()),
                            };
                            if case == "terminal" {
                                task.status = TaskStatus::Done;
                            }
                            unit.update(Entity::Task(task), row.revision)?;
                            unit.create(Entity::Task(Box::new({
                                let mut canary = orch_core::test_support::make_task();
                                canary.id = "canary".into();
                                canary
                            })))?;
                            if matches!(case, "unleased" | "newer-claim") {
                                unit.release_lease(&old.task, &old.lineage, old.epoch)?;
                            }
                            if case == "newer-claim" {
                                unit.claim_lease(
                                    &NewLease {
                                        task: old.task,
                                        agent: "replacement".into(),
                                        run: "newer".into(),
                                    },
                                    2000,
                                )?;
                            }
                            Ok(())
                        })
                        .await
                        .expect("arrange invented rows");
                    if case == "stale" {
                        record.epoch += 1;
                    }

                    let view = storage.read(caller()).await.expect("before snapshot");
                    let canary = view
                        .get(EntityKind::Task, "canary")
                        .await
                        .expect("read canary");
                    let lease = view.read_lease("task").await.expect("read lease");
                    drop(view);
                    let before = rows(storage).await;
                    let finished_at = if recovery {
                        "2026-01-01T00:00:02.000Z"
                    } else {
                        record.outcome.finished_at.as_str()
                    }
                    .to_owned();

                    close_old_run(storage, record.clone(), recovery).await;

                    let after = rows(storage).await;
                    assert_eq!(
                        run_row(storage).await.status,
                        RunStatus::Cancelled,
                        "{label}"
                    );
                    assert_eq!(after[3], before[3], "{label}: the new agent");
                    let (Some(Entity::Task(old_task)), Some(Entity::Task(task))) = (
                        before[1].as_ref().map(|row| &row.entity),
                        after[1].as_ref().map(|row| &row.entity),
                    ) else {
                        panic!("expected task");
                    };
                    let (Some(Entity::Agent(old_agent)), Some(Entity::Agent(agent))) = (
                        before[2].as_ref().map(|row| &row.entity),
                        after[2].as_ref().map(|row| &row.entity),
                    ) else {
                        panic!("expected agent");
                    };
                    let status = match case {
                        "by-id" | "by-name" => Some(TaskStatus::Todo),
                        "alias" | "absent" | "unresolved" | "ambiguous" => {
                            Some(TaskStatus::Cancelled)
                        }
                        _ => None,
                    };
                    if let Some(status) = status {
                        let mut expected = old_task.clone();
                        expected.status = status;
                        expected.updated_at = finished_at;
                        assert_eq!(task, &expected, "{label}");
                        let mut expected = old_agent.clone();
                        expected.status = AgentStatus::Idle;
                        expected.current_task = None;
                        assert_eq!(agent, &expected, "{label}");
                    } else {
                        assert_eq!(after[1], before[1], "{label}: task");
                        assert_eq!(after[2], before[2], "{label}: agent");
                    }

                    let view = storage.read(caller()).await.expect("after snapshot");
                    assert_eq!(
                        view.read_lease("task").await.expect("read lease"),
                        lease.filter(|_| matches!(case, "stale" | "newer-claim")),
                        "{label}"
                    );
                    assert_eq!(
                        view.get(EntityKind::Task, "canary")
                            .await
                            .expect("read canary"),
                        canary,
                        "{label}"
                    );
                    assert_eq!(
                        view.read_retry("task").await.expect("read retry"),
                        None,
                        "{label}"
                    );
                    assert_eq!(
                        view.read_run_result("run").await.expect("read result"),
                        None,
                        "{label}"
                    );
                    assert_eq!(
                        view.read_totals().await.expect("totals"),
                        ProjectTotals::default(),
                        "{label}"
                    );
                    assert!(
                        view.read_pending_intents(0, 100)
                            .await
                            .expect("read intents")
                            .is_empty(),
                        "{label}"
                    );
                    drop(view);

                    close_old_run(storage, record, recovery).await;
                    assert_eq!(rows(storage).await, after, "{label}: repeated closure");
                    if let Some(sqlite) = &fixture.sqlite {
                        sqlite.close().await.expect("close SQLite");
                    }
                }
            }
        }
    }

    /// The store's own unit, listing one lease more than it holds.
    #[cfg(target_os = "linux")]
    mod forwarded_unit {
        use orch_core::RunUsage;
        use orch_core::store::{
            Caller, Entity, EntityKind, Filter, Page, PageRequest, Record, Revision, UnitOfWork,
            attention::{
                Attention, AttentionCursor, AttentionFacts, AttentionFilter, AttentionPage,
                AttentionWrite, DiagnosticClass, ResolutionReason,
            },
            events::{AppendResult, EventWrite, PruneResult, SequencedEvent},
            expiry::ExpiryWrite,
            finish::{FinishOutcome, FinishWrite, ProjectTotals, RunFinish, RunResult},
            intents::{self, Intent, IntentPayload, IntentWrite},
            leases::{ClaimOutcome, ClaimedRunOutcome, Lease, LeaseWrite, NewLease},
            request_keys::{KeyCheck, RequestKeyWrite, RequestScope},
            retries::{Retry, RetryCursor, RetryPage, RetryWrite},
        };

        type Result<T> = orch_core::store::Result<T>;

        pub(super) struct Unit<'a> {
            pub(super) unit: &'a mut dyn UnitOfWork,
            pub(super) second: Option<Lease>,
            pub(super) deny_pending_page: bool,
            pub(super) deny_run_read: bool,
        }

        impl UnitOfWork for Unit<'_> {
            fn caller(&self) -> &Caller {
                self.unit.caller()
            }
            fn get(&self, kind: EntityKind, id: &str) -> Result<Option<Record>> {
                if self.deny_run_read && kind == EntityKind::Run {
                    return Err(super::unrelated_page_error());
                }
                self.unit.get(kind, id)
            }
            fn list(&self, filter: &Filter, page: &PageRequest) -> Result<Page<Record>> {
                self.unit.list(filter, page)
            }
            fn create(&mut self, entity: Entity) -> Result<Record> {
                self.unit.create(entity)
            }
            fn update(&mut self, entity: Entity, expected: Revision) -> Result<Record> {
                self.unit.update(entity, expected)
            }
            fn delete(&mut self, kind: EntityKind, id: &str, expected: Revision) -> Result<()> {
                self.unit.delete(kind, id, expected)
            }
            fn move_to_end(
                &mut self,
                kind: EntityKind,
                id: &str,
                expected: Revision,
            ) -> Result<Record> {
                self.unit.move_to_end(kind, id, expected)
            }
        }
        impl FinishWrite for Unit<'_> {
            fn finish_run(&mut self, finish: &RunFinish, now_ms: i64) -> Result<FinishOutcome> {
                self.unit.finish_run(finish, now_ms)
            }
            fn get_run_usage(&self, run: &str) -> Result<Option<RunUsage>> {
                self.unit.get_run_usage(run)
            }
            fn get_run_result(&self, run: &str) -> Result<Option<RunResult>> {
                self.unit.get_run_result(run)
            }
            fn get_totals(&self) -> Result<ProjectTotals> {
                self.unit.get_totals()
            }
        }
        impl AttentionWrite for Unit<'_> {
            fn get_attention(&self, id: u64) -> Result<Option<Attention>> {
                self.unit.get_attention(id)
            }
            fn attention_page(
                &self,
                filter: AttentionFilter,
                after: Option<&AttentionCursor>,
                limit: usize,
            ) -> Result<AttentionPage> {
                self.unit.attention_page(filter, after, limit)
            }
            fn open_attention(&mut self, facts: &AttentionFacts, at: i64) -> Result<Attention> {
                self.unit.open_attention(facts, at)
            }
            fn ack_attention(&mut self, id: u64, expected: Revision, at: i64) -> Result<Attention> {
                self.unit.ack_attention(id, expected, at)
            }
            fn resolve_attention(
                &mut self,
                id: u64,
                expected: Revision,
                reason: ResolutionReason,
                at: i64,
            ) -> Result<Attention> {
                self.unit.resolve_attention(id, expected, reason, at)
            }
            fn expire_attention(&mut self, cutoff: i64, limit: usize) -> Result<usize> {
                self.unit.expire_attention(cutoff, limit)
            }
        }
        impl EventWrite for Unit<'_> {
            fn append_events(
                &mut self,
                run: &str,
                lineage: &str,
                epoch: u64,
                batch: &[SequencedEvent],
            ) -> Result<AppendResult> {
                self.unit.append_events(run, lineage, epoch, batch)
            }
            fn record_event_gap(&mut self, run: &str, after_seq: u64, dropped: u64) -> Result<()> {
                self.unit.record_event_gap(run, after_seq, dropped)
            }
            fn prune_events(&mut self, run: &str, max_rows: usize) -> Result<PruneResult> {
                self.unit.prune_events(run, max_rows)
            }
        }
        impl ExpiryWrite for Unit<'_> {}
        impl IntentWrite for Unit<'_> {
            fn add_intent(&mut self, payload: &IntentPayload, now_ms: i64) -> Result<Intent> {
                self.unit.add_intent(payload, now_ms)
            }
            fn finish_intent(&mut self, id: u64, now_ms: i64) -> Result<intents::FinishOutcome> {
                self.unit.finish_intent(id, now_ms)
            }
            fn delete_finished_intents(&mut self, now_ms: i64, max_rows: usize) -> Result<usize> {
                self.unit.delete_finished_intents(now_ms, max_rows)
            }
            fn get_intent(&self, id: u64) -> Result<Option<Intent>> {
                self.unit.get_intent(id)
            }
            fn list_pending_intents(&self, after: u64, limit: usize) -> Result<Vec<Intent>> {
                if self.deny_pending_page {
                    return Err(super::unrelated_page_error());
                }
                self.unit.list_pending_intents(after, limit)
            }
        }
        impl LeaseWrite for Unit<'_> {
            fn allocate_claimed_run(
                &mut self,
                run: orch_domain::Run,
                now_ms: i64,
            ) -> Result<ClaimedRunOutcome> {
                self.unit.allocate_claimed_run(run, now_ms)
            }
            fn claim_lease(&mut self, new: &NewLease, now_ms: i64) -> Result<ClaimOutcome> {
                self.unit.claim_lease(new, now_ms)
            }
            fn renew_lease(
                &mut self,
                task: &str,
                lineage: &str,
                epoch: u64,
                now_ms: i64,
            ) -> Result<Lease> {
                self.unit.renew_lease(task, lineage, epoch, now_ms)
            }
            fn release_lease(&mut self, task: &str, lineage: &str, epoch: u64) -> Result<Lease> {
                self.unit.release_lease(task, lineage, epoch)
            }
            fn get_lease(&self, task: &str) -> Result<Option<Lease>> {
                self.unit.get_lease(task)
            }
            /// The first in task order, as the stores answer.
            fn get_agent_lease(&self, agent: &str) -> Result<Option<Lease>> {
                Ok(self.list_leases()?.into_iter().find(|l| l.agent == agent))
            }
            fn list_leases(&self) -> Result<Vec<Lease>> {
                let mut leases = self.unit.list_leases()?;
                leases.extend(self.second.clone());
                leases.sort_by(|a, b| a.task.cmp(&b.task));
                Ok(leases)
            }
        }
        impl RequestKeyWrite for Unit<'_> {
            fn check_request_key(
                &self,
                scope: &RequestScope,
                op: &str,
                req_sha256: &str,
                now_ms: i64,
            ) -> Result<KeyCheck> {
                self.unit.check_request_key(scope, op, req_sha256, now_ms)
            }
            fn store_request_key(
                &mut self,
                scope: &RequestScope,
                op: &str,
                req_sha256: &str,
                result: &str,
                now_ms: i64,
            ) -> Result<()> {
                self.unit
                    .store_request_key(scope, op, req_sha256, result, now_ms)
            }
            fn delete_expired_request_keys(
                &mut self,
                now_ms: i64,
                max_rows: usize,
            ) -> Result<usize> {
                self.unit.delete_expired_request_keys(now_ms, max_rows)
            }
        }
        impl RetryWrite for Unit<'_> {
            fn put_retry(&mut self, retry: &Retry) -> Result<()> {
                self.unit.put_retry(retry)
            }
            fn delete_retry(&mut self, task: &str) -> Result<bool> {
                self.unit.delete_retry(task)
            }
            fn get_retry(&self, task: &str) -> Result<Option<Retry>> {
                self.unit.get_retry(task)
            }
            fn retry_point(&self, task: &str) -> Result<Option<(i64, Option<DiagnosticClass>)>> {
                self.unit.retry_point(task)
            }
            fn due_retries(&self, now_ms: i64, limit: usize) -> Result<Vec<Retry>> {
                self.unit.due_retries(now_ms, limit)
            }
            fn list_retries(&self, after: Option<&RetryCursor>, limit: usize) -> Result<RetryPage> {
                self.unit.list_retries(after, limit)
            }
        }
    }

    #[cfg(target_os = "linux")]
    fn unrelated_page_error() -> StoreError {
        StoreError::Backend(orch_core::Error::other(
            "unrelated pending row is unreadable",
        ))
    }

    /// #1591: a closure that cannot read the run leaves it open with its
    /// warning and its lease, so a later closure still sees both.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_failed_run_lookup_leaves_a_marked_run_open() {
        for kind in ["memory", "file", "sqlite"] {
            let f = Fixture::new(kind).await;
            let storage = f.storage.as_ref();
            let record = tests::seed(storage).await;
            storage
                .transaction(caller(), Lane::Entities, |unit| {
                    let row = unit.get(EntityKind::Run, "run")?.expect("the run");
                    let Entity::Run(mut run) = row.entity else {
                        panic!("expected run");
                    };
                    run.error = Some(format!(
                        "{}branch synthetic",
                        orch_domain::Run::MERGE_STARTED_PREFIX
                    ));
                    unit.update(Entity::Run(run), row.revision)?;
                    Ok(())
                })
                .await
                .expect("mark the run");
            let before = rows(storage).await;
            let closed = storage
                .transaction(caller(), Lane::Entities, move |unit| {
                    close_unit(
                        &mut forwarded_unit::Unit {
                            unit,
                            second: None,
                            deny_pending_page: false,
                            deny_run_read: true,
                        },
                        CloseRun {
                            run: &record.run,
                            task: &record.task,
                            agent: &record.agent,
                            fence: Some((&record.lineage, record.epoch)),
                            finished_at: &record.outcome.finished_at,
                            event_gaps: &record.event_gaps,
                            route: RetryDeletionRoute::LiveFinish,
                            now_ms: record.policy.now_ms,
                        },
                    )
                    .map(drop)
                })
                .await;
            assert!(closed.is_err(), "{kind}: {closed:?}");
            assert_eq!(rows(storage).await, before, "{kind}");
            let view = storage.read(caller()).await.expect("snapshot");
            assert!(
                view.read_lease("task").await.expect("lease").is_some(),
                "{kind}"
            );
            drop(view);
            if let Some(sqlite) = &f.sqlite {
                sqlite.close().await.expect("close SQLite");
            }
        }
    }

    #[cfg(target_os = "linux")]
    struct IsolatedIntentWriter {
        storage: Arc<dyn Storage>,
        intent: orch_core::store::intents::Intent,
        roll_back: bool,
        reached_end: Arc<std::sync::atomic::AtomicBool>,
    }

    #[cfg(target_os = "linux")]
    #[async_trait::async_trait]
    impl Storage for IsolatedIntentWriter {
        async fn read(&self, caller: Caller) -> Result<Box<dyn orch_core::store::ReadSnapshot>> {
            self.storage.read(caller).await
        }

        async fn write(&self, _: Caller, _: Lane, _: orch_core::store::WriteWork) -> Result<()> {
            panic!("settlement must use the owned writer")
        }

        async fn write_daemon_owned(
            &self,
            caller: Caller,
            lane: Lane,
            work: orch_core::store::WriteWork,
            evidence: Arc<dyn orch_core::store::CommitEvidence>,
        ) -> Result<()> {
            let intent = self.intent.clone();
            let roll_back = self.roll_back;
            let reached_end = self.reached_end.clone();
            self.storage
                .write_daemon_owned(
                    caller,
                    lane,
                    Box::new(move |unit| {
                        work(&mut forwarded_unit::Unit {
                            unit,
                            second: None,
                            deny_pending_page: true,
                            deny_run_read: false,
                        })?;
                        assert!(matches!(
                            unit.get(EntityKind::Run, "run")?.expect("settled run").entity,
                            Entity::Run(run) if !unfinished(run.status)
                        ));
                        let stored = unit.get_intent(intent.id)?.expect("owned start intent");
                        assert_eq!(stored.done_at, intent.done_at.or(Some(1000)));
                        reached_end.store(true, std::sync::atomic::Ordering::SeqCst);
                        if roll_back {
                            return Err(StoreError::Backend(orch_core::Error::other(
                                "injected after finish and intent completion",
                            )));
                        }
                        Ok(())
                    }),
                    evidence,
                )
                .await
        }
    }

    #[cfg(target_os = "linux")]
    async fn seed_intents(
        storage: &dyn Storage,
        confirmed: bool,
    ) -> (
        orch_core::store::intents::Intent,
        orch_core::store::intents::Intent,
    ) {
        storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let unrelated = unit.add_intent(
                    &IntentPayload::WorkspaceRemove {
                        task: "unrelated".into(),
                    },
                    1,
                )?;
                let mut start =
                    unit.add_intent(&IntentPayload::ProcessStart { run: "run".into() }, 2)?;
                if confirmed {
                    unit.finish_intent(start.id, 3)?;
                    start.done_at = Some(3);
                }
                Ok((start, unrelated))
            })
            .await
            .expect("seed separate intents")
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn finish_uses_only_its_own_start_intent() {
        for (confirmed, carry_start) in [(false, true), (true, false), (true, true)] {
            let f = Fixture::new("sqlite").await;
            let record = tests::seed(f.storage.as_ref()).await;
            let (intent, unrelated) = seed_intents(f.storage.as_ref(), confirmed).await;
            let writer = IsolatedIntentWriter {
                storage: f.storage.clone(),
                intent: intent.clone(),
                roll_back: false,
                reached_end: Default::default(),
            };
            let claimed = carry_start.then(|| Intent {
                done_at: None,
                ..intent.clone()
            });
            finish_unit(&writer, caller(), record, false, claimed)
                .await
                .expect("finish isolated from pending pages");
            let view = f.storage.read(caller()).await.expect("read settled state");
            assert_eq!(
                view.read_intent(unrelated.id)
                    .await
                    .expect("unrelated intent"),
                Some(unrelated)
            );
            let mut done = intent;
            done.done_at = done.done_at.or(Some(1000));
            assert_eq!(
                view.read_intent(done.id).await.expect("own intent"),
                Some(done)
            );
            drop(view);
            f.sqlite
                .expect("SQLite fixture")
                .close()
                .await
                .expect("close SQLite");
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn finish_settles_with_a_missing_start_intent() {
        let f = Fixture::new("sqlite").await;
        let record = tests::seed(f.storage.as_ref()).await;
        let (intent, unrelated) = seed_intents(f.storage.as_ref(), true).await;
        f.storage
            .transaction(caller(), Lane::Entities, |unit| {
                assert_eq!(unit.delete_finished_intents(i64::MAX, 1)?, 1);
                Ok(())
            })
            .await
            .expect("prune the completed start intent");
        let captured = Intent {
            done_at: None,
            ..intent
        };
        let intent_id = captured.id;
        let result = finish_unit(f.storage.as_ref(), caller(), record, false, Some(captured))
            .await
            .expect("settle with no start intent left to complete");
        assert!(matches!(result, Submission::Settled(attempt)
            if matches!(attempt.outcome, FinishOutcome::Finished(_))));
        assert_eq!(run_row(f.storage.as_ref()).await.status, RunStatus::Failed);
        let view = f.storage.read(caller()).await.expect("read settled state");
        assert_eq!(view.read_lease("task").await.expect("read lease"), None);
        assert_eq!(
            view.read_intent(intent_id).await.expect("read own intent"),
            None
        );
        assert_eq!(
            view.read_intent(unrelated.id)
                .await
                .expect("read unrelated intent"),
            Some(unrelated)
        );
        drop(view);
        f.sqlite
            .expect("SQLite fixture")
            .close()
            .await
            .expect("close SQLite");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn finish_and_start_intent_rollback_together_without_reading_pending_pages() {
        for closure in [false, true] {
            let f = Fixture::new("sqlite").await;
            let record = tests::seed(f.storage.as_ref()).await;
            let (intent, unrelated) = seed_intents(f.storage.as_ref(), false).await;
            let before = rows(f.storage.as_ref()).await;
            let mut writer = IsolatedIntentWriter {
                storage: f.storage.clone(),
                intent: intent.clone(),
                roll_back: true,
                reached_end: Default::default(),
            };
            for roll_back in [true, false] {
                writer.roll_back = roll_back;
                let result = if closure {
                    close_ended_with_start(&writer, caller(), record.clone(), Some(intent.clone()))
                        .await
                } else {
                    finish_unit(
                        &writer,
                        caller(),
                        record.clone(),
                        false,
                        Some(intent.clone()),
                    )
                    .await
                    .map(|_| ())
                };
                assert_eq!(result.is_err(), roll_back);
                assert!(
                    writer
                        .reached_end
                        .swap(false, std::sync::atomic::Ordering::SeqCst),
                    "the writer must stage both mutations before the injected rollback"
                );
                let view = f
                    .storage
                    .read(caller())
                    .await
                    .expect("read finish footprint");
                let mut expected = intent.clone();
                if roll_back {
                    assert_eq!(rows(f.storage.as_ref()).await, before);
                    assert!(
                        view.read_lease(&record.task)
                            .await
                            .expect("read lease")
                            .is_some()
                    );
                } else {
                    expected.done_at = Some(1000);
                    assert!(
                        view.read_lease(&record.task)
                            .await
                            .expect("read lease")
                            .is_none()
                    );
                }
                assert_eq!(
                    view.read_intent(expected.id).await.expect("own intent"),
                    Some(expected)
                );
                assert_eq!(
                    view.read_intent(unrelated.id)
                        .await
                        .expect("unrelated intent"),
                    Some(unrelated.clone())
                );
            }
            f.sqlite
                .expect("SQLite fixture")
                .close()
                .await
                .expect("close SQLite");
        }
    }

    /// A store grants one lease to an agent, so a second one can only be in a
    /// damaged snapshot. It is a newer claim whichever side of the closed
    /// lease the store lists it.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn d1_a_second_lease_of_the_original_agent_is_a_newer_claim_in_either_order() {
        use orch_core::store::leases::Lease;

        for kind in ["memory", "file", "sqlite"] {
            for other in ["aaa", "zzz"] {
                for reassigned in [false, true] {
                    let label = format!("{kind}/{other}/{reassigned}");
                    let fixture = Fixture::new(kind).await;
                    let storage = fixture.storage.as_ref();
                    let record = tests::seed(storage).await;
                    if reassigned {
                        reassign(storage).await;
                    }
                    let retry = Retry {
                        task: "task".into(),
                        attempt: 1,
                        due_at: 0,
                        error: "invented".into(),
                    };
                    let seeded = retry.clone();
                    storage
                        .transaction(caller(), Lane::Entities, move |unit| {
                            unit.put_retry(&seeded)
                        })
                        .await
                        .expect("seed a retry");
                    let before = rows(storage).await;
                    let second = Lease {
                        task: other.into(),
                        agent: "agent".into(),
                        run: "other-run".into(),
                        lineage: record.lineage.clone(),
                        epoch: 1,
                        expires_at: 0,
                    };

                    storage
                        .transaction(caller(), Lane::Entities, move |unit| {
                            let row = unit.get(EntityKind::Run, "run")?.expect("run");
                            let Entity::Run(run) = row.entity else {
                                panic!("expected run");
                            };
                            let lease = unit.get_lease("task")?;
                            close_recovered(
                                &mut forwarded_unit::Unit {
                                    unit,
                                    second: Some(second),
                                    deny_pending_page: false,
                                    deny_run_read: false,
                                },
                                &run,
                                lease.as_ref(),
                                "2026-01-01T00:00:02.000Z",
                            )
                        })
                        .await
                        .expect("closure");

                    let after = rows(storage).await;
                    assert_eq!(
                        run_row(storage).await.status,
                        RunStatus::Cancelled,
                        "{label}"
                    );
                    assert_eq!(after[1], before[1], "{label}: task");
                    assert_eq!(after[2], before[2], "{label}: agent");
                    assert_eq!(after[3], before[3], "{label}: the new agent");
                    let view = storage.read(caller()).await.expect("after snapshot");
                    assert_eq!(
                        view.read_lease("task").await.expect("read lease"),
                        None,
                        "{label}"
                    );
                    assert_eq!(
                        view.read_retry("task").await.expect("read retry"),
                        Some(retry),
                        "{label}"
                    );
                    drop(view);
                    if let Some(sqlite) = &fixture.sqlite {
                        sqlite.close().await.expect("close SQLite");
                    }
                }
            }
        }
    }

    /// I1: a closure that consumes the exact lease also frees its pair, whatever
    /// the attempt counter says. Without a lease, R41 still needs the assignee.
    /// A proven transfer (D1) needs the matching attempt, so another attempt
    /// keeps the ordinary cancellation.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn i1_closure_never_consumes_a_lease_and_leaves_its_pair_busy() {
        for recovery in [false, true] {
            for leased in [true, false] {
                for reassigned in [false, true] {
                    for attempts in [1, 2] {
                        let case = format!("{recovery}/{leased}/{reassigned}/{attempts}");
                        let fixture = Fixture::new("memory").await;
                        let storage = fixture.storage.as_ref();
                        let record = tests::seed(storage).await;
                        if reassigned {
                            reassign(storage).await;
                        }
                        let old = record.clone();
                        storage
                            .transaction(caller(), Lane::Claims, move |unit| {
                                let row =
                                    unit.get(EntityKind::Task, "task")?.expect("claimed task");
                                let Entity::Task(mut task) = row.entity else {
                                    panic!("expected task");
                                };
                                task.attempts = attempts;
                                unit.update(Entity::Task(task), row.revision)?;
                                if !leased {
                                    unit.release_lease(&old.task, &old.lineage, old.epoch)?;
                                }
                                Ok(())
                            })
                            .await
                            .expect("set up the stored claim");

                        if recovery {
                            storage
                                .transaction(caller(), Lane::Entities, |unit| {
                                    let row = unit.get(EntityKind::Run, "run")?.expect("run");
                                    let Entity::Run(run) = row.entity else {
                                        panic!("expected run");
                                    };
                                    let lease = unit.get_lease("task")?;
                                    close_recovered(
                                        unit,
                                        &run,
                                        lease.as_ref(),
                                        "2026-01-01T00:00:02.000Z",
                                    )
                                })
                                .await
                                .expect("recovery closure");
                        } else {
                            close_ended(storage, caller(), record)
                                .await
                                .expect("live closure");
                        }

                        let freed = leased || !reassigned;
                        let closed_as = if leased && reassigned && attempts == 1 {
                            TaskStatus::Todo
                        } else {
                            TaskStatus::Cancelled
                        };
                        let settled = rows(storage).await;
                        let (Some(Entity::Task(task)), Some(Entity::Agent(agent))) = (
                            settled[1].as_ref().map(|row| &row.entity),
                            settled[2].as_ref().map(|row| &row.entity),
                        ) else {
                            panic!("expected task and agent");
                        };
                        assert_eq!(
                            (task.status, agent.status, agent.current_task.as_deref()),
                            if freed {
                                (closed_as, AgentStatus::Idle, None)
                            } else {
                                (TaskStatus::InProgress, AgentStatus::Running, Some("task"))
                            },
                            "{case}"
                        );
                        assert_eq!(
                            run_row(storage).await.status,
                            RunStatus::Cancelled,
                            "{case}"
                        );
                        let view = storage.read(caller()).await.expect("snapshot");
                        assert!(view.read_lease("task").await.expect("read lease").is_none());
                    }
                }
            }
        }
    }

    /// V27: restore plus reassignment still refuses an earlier lineage whole.
    #[tokio::test]
    async fn v27_epoch_lineage_earlier_lineage_changes_nothing_after_reassignment() {
        let storage = orch_core::store::fake::FakeStorage::default();
        let record = tests::seed(&storage).await;
        reassign(&storage).await;
        storage.restore_to_lineage("restored").await;
        let before = rows(&storage).await;

        assert!(matches!(
            finish_once(&storage, caller(), record)
                .await
                .expect("answer the earlier lineage"),
            FinishOutcome::Refused(FinishRefusal::EarlierLineage)
        ));
        assert_eq!(rows(&storage).await, before);
    }

    #[tokio::test]
    async fn v25_reassigned_finish_closes_exact_lease_and_leaves_replacement_untouched() {
        for ended in [false, true] {
            let fixture = Fixture::new("sqlite").await;
            let storage = fixture.storage.as_ref();
            let mut record = tests::seed(storage).await;
            record.outcome.status = RunStatus::Succeeded;
            record.outcome.error = None;
            record.outcome.error_kind = None;
            let replacement = reassign(storage).await;
            if ended {
                close_ended(storage, caller(), record.clone())
                    .await
                    .expect("close exact ended run");
                let first = rows(storage).await;
                close_ended(storage, caller(), record.clone())
                    .await
                    .expect("duplicate closure");
                assert_eq!(rows(storage).await, first);
            } else {
                assert!(matches!(
                    finish_once(storage, caller(), record.clone())
                        .await
                        .expect("settle original run"),
                    FinishOutcome::Finished(_)
                ));
                let first = rows(storage).await;
                assert!(matches!(
                    finish_once(storage, caller(), record.clone())
                        .await
                        .expect("duplicate finish"),
                    FinishOutcome::RunOnly {
                        wrote: RunOnlyWrite::Nothing,
                        ..
                    }
                ));
                assert_eq!(rows(storage).await, first);
            }

            let run = run_row(storage).await;
            let view = storage.read(caller()).await.expect("settled snapshot");
            let row = view
                .get(EntityKind::Task, "task")
                .await
                .expect("read task")
                .expect("task");
            let Entity::Task(task) = row.entity else {
                panic!("expected task");
            };
            assert_eq!(task.assignee.as_deref(), Some("replacement"));
            assert_eq!(
                task.status,
                if ended {
                    TaskStatus::Todo
                } else {
                    TaskStatus::Review
                }
            );
            assert_eq!(
                run.status,
                if ended {
                    RunStatus::Cancelled
                } else {
                    RunStatus::Succeeded
                }
            );
            assert_eq!(
                view.read_run_result("run").await.expect("read result"),
                (!ended).then(|| RunResult {
                    summary: "independent summary".into()
                })
            );
            // The shared closure has no observed usage to add.
            assert_eq!(
                view.read_run_usage("run").await.expect("read usage"),
                Some(if ended {
                    orch_core::RunUsage::default()
                } else {
                    record.usage.clone()
                })
            );
            assert!(view.read_lease("task").await.expect("read lease").is_none());
            let row = view
                .get(EntityKind::Agent, "agent")
                .await
                .expect("read agent")
                .expect("original agent");
            let Entity::Agent(agent) = row.entity else {
                panic!("expected agent");
            };
            assert_eq!(agent.current_task, None);
            assert_eq!(agent.status, AgentStatus::Idle);
            assert_eq!(
                view.get(EntityKind::Agent, "replacement")
                    .await
                    .expect("read replacement"),
                Some(replacement)
            );
            drop(view);
            fixture
                .sqlite
                .as_ref()
                .expect("SQLite fixture")
                .close()
                .await
                .expect("close SQLite");
        }
    }

    #[tokio::test]
    async fn v26_retry_mail_remote_failed_local_run_keeps_retry_on_reassigned_task() {
        let fixture = Fixture::new("sqlite").await;
        let storage = fixture.storage.as_ref();
        let record = tests::seed(storage).await;
        let replacement = reassign(storage).await;
        let scheduled = record.policy.retry.clone().expect("seeded retry");

        assert!(matches!(
            finish_once(storage, caller(), record.clone())
                .await
                .expect("settle failed run"),
            FinishOutcome::Finished(_)
        ));
        let run = run_row(storage).await;
        assert_eq!(run.status, RunStatus::Failed);
        assert_eq!(run.error, record.outcome.error);
        let view = storage.read(caller()).await.expect("settled snapshot");
        let retry = view
            .read_retry("task")
            .await
            .expect("read retry")
            .expect("scheduled retry");
        assert_eq!(
            (retry.attempt, retry.due_at, Some(retry.error)),
            (2, scheduled.due_at_ms, record.outcome.error)
        );
        let Entity::Agent(original) = view
            .get(EntityKind::Agent, "agent")
            .await
            .expect("read original agent")
            .expect("original agent")
            .entity
        else {
            panic!("expected agent");
        };
        assert_eq!(
            (original.status, original.current_task),
            (AgentStatus::Idle, None)
        );
        let row = view
            .get(EntityKind::Task, "task")
            .await
            .expect("read task")
            .expect("task");
        let Entity::Task(task) = row.entity else {
            panic!("expected task");
        };
        assert_eq!(task.status, TaskStatus::Retrying);
        assert_eq!(task.assignee.as_deref(), Some("replacement"));
        assert_eq!(
            view.get(EntityKind::Agent, "replacement")
                .await
                .expect("read replacement"),
            Some(replacement)
        );
        drop(view);
        fixture
            .sqlite
            .as_ref()
            .expect("SQLite fixture")
            .close()
            .await
            .expect("close SQLite");
    }
    #[tokio::test]
    async fn v27_epoch_lineage_old_epoch_writes_only_old_run_after_reassignment() {
        use orch_core::store::leases::NewLease;
        let fixture = Fixture::new("memory").await;
        let storage = fixture.storage.as_ref();
        let record = tests::seed(storage).await;
        let replacement = reassign(storage).await;
        let old = record.clone();
        storage
            .transaction(caller(), Lane::Claims, move |unit| {
                unit.release_lease(&old.task, &old.lineage, old.epoch)?;
                unit.claim_lease(
                    &NewLease {
                        task: old.task,
                        agent: "replacement".into(),
                        run: "newer".into(),
                    },
                    2000,
                )?;
                Ok(())
            })
            .await
            .expect("install newer lease through storage");
        let view = storage.read(caller()).await.expect("before snapshot");
        let task = view.get(EntityKind::Task, "task").await.expect("read task");
        let agent = view
            .get(EntityKind::Agent, "agent")
            .await
            .expect("read original agent");
        let lease = view
            .read_lease("task")
            .await
            .expect("read newer lease")
            .expect("new lease");
        assert_ne!(lease.epoch, record.epoch);
        let run = view
            .get(EntityKind::Run, "run")
            .await
            .expect("read original run");
        drop(view);

        assert!(matches!(
            finish_once(storage, caller(), record.clone())
                .await
                .expect("record stale run outcome"),
            FinishOutcome::RunOnly {
                wrote: RunOnlyWrite::Outcome,
                ..
            }
        ));
        let stale = run_row(storage).await;
        assert_eq!(
            (
                stale.status,
                stale.finished_at,
                stale.error,
                stale.error_kind,
                stale.tokens
            ),
            (
                record.outcome.status,
                Some(record.outcome.finished_at),
                record.outcome.error,
                record.outcome.error_kind,
                record.outcome.tokens
            )
        );
        let view = storage.read(caller()).await.expect("after snapshot");
        assert_eq!(
            view.get(EntityKind::Task, "task").await.expect("read task"),
            task
        );
        assert_eq!(
            view.get(EntityKind::Agent, "agent")
                .await
                .expect("read original agent"),
            agent
        );
        assert_eq!(
            view.get(EntityKind::Agent, "replacement")
                .await
                .expect("read replacement"),
            Some(replacement)
        );
        assert_eq!(
            view.read_lease("task").await.expect("read newer lease"),
            Some(lease)
        );
        assert!(view.read_retry("task").await.expect("read retry").is_none());
        assert_eq!(
            view.read_run_usage("run").await.expect("read usage"),
            Some(record.usage)
        );
        assert_eq!(
            view.read_run_result("run").await.expect("read result"),
            None
        );
        assert_ne!(
            view.get(EntityKind::Run, "run")
                .await
                .expect("read original run"),
            run
        );
    }
}
