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
    Caller, Entity, EntityKind, Lane, Principal, Storage, StoreError, UnitOfWork,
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
    let enabled = match unit.get(EntityKind::Config, "preapproval")? {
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
                    let enabled = match unit.get(EntityKind::Config, "preapproval")? {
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
                        attempt: record.policy.attempt,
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
    attempt: u32,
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
            attempt: run.attempt,
            fence: lease.map(|l| (l.lineage.as_str(), l.epoch)),
            finished_at,
            event_gaps: &[],
            route: RetryDeletionRoute::RecoveredFinish,
            now_ms,
        },
    )?;
    Ok(())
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
    if (mine || lease.is_none())
        && run.task_id == r.task
        && run.agent_id == r.agent
        && run.attempt == r.attempt
    {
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
                && task.attempts == run.attempt
                && (mine || task.assignee.as_deref() == Some(r.agent))
                && agent.current_task.as_deref() == Some(r.task)
                && !newer_agent
            {
                task.status = TaskStatus::Cancelled;
                task.updated_at = r.finished_at.to_owned();
                agent.status = AgentStatus::Idle;
                agent.current_task = None;
                u.update(Entity::Task(task), tr.revision)?;
                if let Some(lost) = retry_deletion::delete_retry(u, r.task)? {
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

    #[tokio::test]
    async fn v25_reassigned_finish_closes_exact_lease_and_leaves_replacement_untouched() {
        for recover in [false, true] {
            let fixture = Fixture::new("sqlite").await;
            let storage = fixture.storage.as_ref();
            let mut record = tests::seed(storage).await;
            record.outcome.status = RunStatus::Succeeded;
            record.outcome.error = None;
            record.outcome.error_kind = None;
            let replacement = reassign(storage).await;
            if recover {
                close_ended(storage, caller(), record.clone())
                    .await
                    .expect("recover exact ended run");
                close_ended(storage, caller(), record)
                    .await
                    .expect("duplicate recovery");
            } else {
                assert!(matches!(
                    finish_once(storage, caller(), record.clone())
                        .await
                        .expect("settle original run"),
                    FinishOutcome::Finished(_)
                ));
                assert!(matches!(
                    finish_once(storage, caller(), record)
                        .await
                        .expect("duplicate finish"),
                    FinishOutcome::RunOnly {
                        wrote: RunOnlyWrite::Nothing,
                        ..
                    }
                ));
            }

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
                if recover {
                    TaskStatus::Cancelled
                } else {
                    TaskStatus::Review
                }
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

        assert!(matches!(
            finish_once(storage, caller(), record)
                .await
                .expect("settle failed run"),
            FinishOutcome::Finished(_)
        ));
        let view = storage.read(caller()).await.expect("settled snapshot");
        let retry = view
            .read_retry("task")
            .await
            .expect("read retry")
            .expect("scheduled retry");
        assert_eq!(retry.attempt, 2);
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
            finish_once(storage, caller(), record)
                .await
                .expect("record stale run outcome"),
            FinishOutcome::RunOnly { .. }
        ));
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
        assert_ne!(
            view.get(EntityKind::Run, "run")
                .await
                .expect("read original run"),
            run
        );
    }
}
