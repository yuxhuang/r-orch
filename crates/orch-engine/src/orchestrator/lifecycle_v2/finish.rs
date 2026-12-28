//! Inactive supervisor finish; T12 acceptance and T24 activation remain held.
#![allow(dead_code, reason = "inactive finish awaits consumer acceptance")]
pub(super) mod collector;
mod evidence;
pub(super) mod owner;
mod replay;
use super::permanent_failure;
use crate::container::finish_spool::port::FinishRecord;
use crate::orchestrator::retry_deletion;
use evidence::{Evidence, Staged};
use orch_core::store::{
    Caller, Entity, EntityKind, Filter, Lane, PageRequest, Principal, Storage, StoreError,
    UnitOfWork,
    attention::{DeadlineGate, RetryDeletionRoute, RetryOperation},
    finish::*,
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
    match finish_unit(storage, caller, record, runtime_policy).await? {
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
                task.status = status;
            }
            if let Some(decision) = &r.policy.decision
                && let Some((configuration, observation)) = decision.criteria()
                && r.outcome.status == RunStatus::Succeeded
            {
                use crate::container::finish_spool::port::{CriteriaState, DecisionContext};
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
                    // Not read after a reassignment, so a bad setting cannot
                    // keep that finish from settling.
                    let enabled = !reassigned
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
                let old = task.proof.take().unwrap_or_default();
                task.proof = Some(TaskProof {
                    agent_summary: r.result.clone().or(old.agent_summary.clone()),
                    ..old
                });
                task.feedback = None;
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
    finish.remove_workspace = r.policy.remove_workspace
        && !reassigned
        && r.policy
            .decision
            .as_ref()
            .is_none_or(|decision| decision.criteria().is_none() || criteria_may_remove);
    Ok(finish)
}
#[cfg(test)]
pub(super) mod tests;

/// Shared R41 judgement for a process confirmed ended by its supervisor or
/// startup recovery. Never call for EarlierLineage or an unreaped process.
async fn close_ended(storage: &dyn Storage, caller: Caller, record: FinishRecord) -> Result<()> {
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
    // Related writes need the stored local ownership pair, not a guessed task
    // from a missing/mismatched Run or the supervisor's historical snapshot.
    if (mine || lease.is_none()) && run.task_id == r.task && run.agent_id == r.agent {
        let task = u.get(EntityKind::Task, &run.task_id)?;
        let agent = u.get(EntityKind::Agent, &run.agent_id)?;
        if let (Some(tr), Some(ar)) = (task, agent) {
            let (Entity::Task(mut task), Entity::Agent(mut agent)) = (tr.entity, ar.entity) else {
                return Err(invalid());
            };
            let agent_lease = u.get_agent_lease(r.agent)?;
            let newer_agent = agent_lease
                .as_ref()
                .is_some_and(|l| l.run != r.run || r.fence != Some((l.lineage.as_str(), l.epoch)));
            // The lease authorizes closing a reassigned task. Keep the
            // original R41 ownership check for an unleased recovery residue.
            if task.status == TaskStatus::InProgress
                && (mine || task.assignee.as_deref() == Some(r.agent))
                && agent.current_task.as_deref() == Some(r.task)
                && !newer_agent
            {
                // R41's D1 exception: a proven transfer of this attempt, under
                // the exact lease, frees the task and writes no retry.
                let transferred =
                    mine && task.attempts == run.attempt && proven_transfer(u, &task, r.agent)?;
                task.status = if transferred {
                    TaskStatus::Todo
                } else {
                    TaskStatus::Cancelled
                };
                task.updated_at = r.finished_at.to_owned();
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
    run.status = RunStatus::Cancelled;
    run.finished_at = Some(r.finished_at.to_owned());
    run.error = Some("supervised process ended; finish requires recovery".into());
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
