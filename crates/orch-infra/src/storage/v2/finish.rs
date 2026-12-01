//! File-reference finish state. Project replacement makes a caught error atomic.
use super::*;
use orch_core::RunUsage;
use orch_core::store::Principal;
use orch_core::store::finish::FinishOutcome as RunFinishOutcome;
use orch_core::store::finish::{
    FinishRead, FinishRefusal, FinishWrite, FinishedRun, ProjectTotals, RetryDisposition,
    RunFinish, RunOnlyWrite, RunResult, TotalsDelta,
};
use orch_core::store::intents::IntentPayload;
use orch_domain::{RunStatus, TaskStatus};

#[derive(Serialize, Deserialize)]
#[serde(remote = "RunUsage")]
struct UsageFields {
    tokens_input: Option<i64>,
    tokens_output: Option<i64>,
    tokens_reasoning: Option<i64>,
    tokens_cache_read: Option<i64>,
    tokens_cache_write: Option<i64>,
    model: Option<String>,
    adapter_version: Option<String>,
}
#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Usage(#[serde(with = "UsageFields")] RunUsage);
#[derive(Serialize, Deserialize)]
#[serde(remote = "ProjectTotals")]
struct TotalsFields {
    runs: u64,
    tasks_completed: u64,
    tasks_failed: u64,
    runtime_ms: u64,
    tokens_input: Option<u64>,
    tokens_output: Option<u64>,
    tokens_reasoning: Option<u64>,
    tokens_cache_read: Option<u64>,
    tokens_cache_write: Option<u64>,
}
#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Totals(#[serde(with = "TotalsFields")] ProjectTotals);

fn validate(f: &RunFinish) -> Result<()> {
    if matches!(f.outcome.status, RunStatus::Preparing | RunStatus::Running) {
        return Err(invalid("outcome is unfinished"));
    }
    let retrying = f
        .task
        .as_ref()
        .is_some_and(|task| task.next.status == TaskStatus::Retrying);
    if retrying != f.retry.is_some()
        || f.retry
            .as_ref()
            .is_some_and(|r| f.task.as_ref().is_none_or(|t| r.task != t.next.id))
    {
        return Err(invalid("retry does not match task status and identity"));
    }
    if [
        f.usage.tokens_input,
        f.usage.tokens_output,
        f.usage.tokens_reasoning,
        f.usage.tokens_cache_read,
        f.usage.tokens_cache_write,
    ]
    .into_iter()
    .flatten()
    .any(|n| n < 0)
    {
        return Err(invalid("negative usage"));
    }
    if [
        f.usage.model.as_deref(),
        f.usage.adapter_version.as_deref(),
        f.result.as_ref().map(|r| r.summary.as_str()),
    ]
    .into_iter()
    .flatten()
    .any(|s| s.len() > 65_536)
    {
        return Err(StoreError::Unrepresentable);
    }
    Ok(())
}
fn invalid(message: &str) -> StoreError {
    StoreError::InvalidFinish(message.into())
}
fn check_entity(
    row: Option<Record>,
    submitted: Option<(&str, Revision)>,
    kind: EntityKind,
    id: &str,
) -> Result<()> {
    match (row, submitted) {
        (None, None) => Ok(()),
        (Some(row), Some((next, expected))) if next == id => {
            if expected == row.revision {
                Ok(())
            } else {
                Err(StoreError::StaleRevision {
                    kind,
                    id: id.into(),
                    expected,
                    actual: Some(row.revision),
                })
            }
        }
        _ => Err(invalid("entity presence or identity differs from claim")),
    }
}
fn fill(mut held: RunUsage, next: &RunUsage) -> RunUsage {
    held.tokens_input = held.tokens_input.or(next.tokens_input);
    held.tokens_output = held.tokens_output.or(next.tokens_output);
    held.tokens_reasoning = held.tokens_reasoning.or(next.tokens_reasoning);
    held.tokens_cache_read = held.tokens_cache_read.or(next.tokens_cache_read);
    held.tokens_cache_write = held.tokens_cache_write.or(next.tokens_cache_write);
    if held.model.is_none() {
        held.model.clone_from(&next.model);
    }
    if held.adapter_version.is_none() {
        held.adapter_version.clone_from(&next.adapter_version);
    }
    held
}
impl Totals {
    fn add(&self, delta: &TotalsDelta) -> Result<Self> {
        let add = |a: u64, b: u64| {
            a.checked_add(b)
                .filter(|n| *n <= i64::MAX as u64)
                .ok_or(StoreError::CounterExhausted)
        };
        let optional = |a: Option<u64>, b: Option<u64>| -> Result<Option<u64>> {
            match b {
                None => Ok(a),
                Some(b) => Ok(Some(add(a.unwrap_or(0), b)?)),
            }
        };
        let held = &self.0;
        Ok(Self(ProjectTotals {
            runs: add(held.runs, delta.runs)?,
            tasks_completed: add(held.tasks_completed, delta.tasks_completed)?,
            tasks_failed: add(held.tasks_failed, delta.tasks_failed)?,
            runtime_ms: add(held.runtime_ms, delta.runtime_ms)?,
            tokens_input: optional(held.tokens_input, delta.tokens_input)?,
            tokens_output: optional(held.tokens_output, delta.tokens_output)?,
            tokens_reasoning: optional(held.tokens_reasoning, delta.tokens_reasoning)?,
            tokens_cache_read: optional(held.tokens_cache_read, delta.tokens_cache_read)?,
            tokens_cache_write: optional(held.tokens_cache_write, delta.tokens_cache_write)?,
        }))
    }
}
impl Session {
    fn stage_finish(&mut self, finish: &RunFinish, now: i64) -> Result<RunFinishOutcome> {
        if !matches!(self.caller.principal, Principal::Owner { .. }) {
            return Ok(RunFinishOutcome::Refused(FinishRefusal::NotSupervisor));
        }
        validate(finish)?;
        let Some(record) = self.row(EntityKind::Run, &finish.run) else {
            return Ok(RunFinishOutcome::Refused(FinishRefusal::UnknownRun));
        };
        if self.lineage != finish.lineage {
            return Ok(RunFinishOutcome::Refused(FinishRefusal::EarlierLineage));
        }
        let Some((task_id, agent_id, claim_epoch)) =
            self.project.allocations.finish_claim(&finish.run)
        else {
            return Ok(RunFinishOutcome::Refused(FinishRefusal::NotTheClaim));
        };
        if finish.remove_workspace {
            IntentPayload::WorkspaceRemove {
                task: task_id.clone(),
            }
            .validate()?;
        }
        let lease = self
            .project
            .leases
            .by_task(&task_id)
            .filter(|l| l.run == finish.run);
        if lease.as_ref().is_some_and(|l| l.lineage != self.lineage) {
            return Ok(RunFinishOutcome::Refused(FinishRefusal::EarlierLineage));
        }
        let own_lease = lease.filter(|l| l.agent == agent_id);
        let live = own_lease.as_ref().is_some_and(|l| l.epoch == finish.epoch);
        if !live && claim_epoch != finish.epoch {
            return Ok(RunFinishOutcome::Refused(FinishRefusal::NotTheClaim));
        }
        let Entity::Run(mut run) = record.entity.clone() else {
            unreachable!()
        };
        let unfinished = matches!(run.status, RunStatus::Preparing | RunStatus::Running);
        let whole = live && unfinished;
        if whole {
            let task = self.row(EntityKind::Task, &task_id);
            if finish.result.is_some()
                && [
                    Some(finish.run.as_str()),
                    Some(task_id.as_str()),
                    task.as_ref().and_then(|t| match &t.entity {
                        Entity::Task(t) => t.goal_id.as_deref(),
                        _ => None,
                    }),
                ]
                .into_iter()
                .flatten()
                .any(|id| id.len() > 65_536)
            {
                return Err(StoreError::Unrepresentable);
            }
            check_entity(
                task,
                finish
                    .task
                    .as_ref()
                    .map(|t| (t.next.id.as_str(), t.expected)),
                EntityKind::Task,
                &task_id,
            )?;
            check_entity(
                self.row(EntityKind::Agent, &agent_id),
                finish
                    .agent
                    .as_ref()
                    .map(|a| (a.next.id.as_str(), a.expected)),
                EntityKind::Agent,
                &agent_id,
            )?;
        }
        let write_outcome = unfinished && (whole || own_lease.is_none());
        let old = self.get_run_usage(&finish.run)?.unwrap_or_default();
        let usage = fill(old.clone(), &finish.usage);
        let wrote = if write_outcome {
            RunOnlyWrite::Outcome
        } else if old != usage {
            RunOnlyWrite::Usage
        } else {
            RunOnlyWrite::Nothing
        };
        let record = if wrote != RunOnlyWrite::Nothing {
            if write_outcome {
                run.status = finish.outcome.status;
                run.finished_at = Some(finish.outcome.finished_at.clone());
                run.error = finish.outcome.error.clone();
                run.error_kind = finish.outcome.error_kind;
                run.tokens = finish.outcome.tokens;
            }
            let updated = self.update(Entity::Run(run), record.revision)?;
            self.project
                .finish_usage
                .insert(finish.run.clone(), Usage(usage));
            updated
        } else {
            record
        };
        if !whole {
            return if let Some(lease) = own_lease.filter(|_| live) {
                let released = self.release_lease(&task_id, &lease.lineage, lease.epoch)?;
                self.dirty = true;
                Ok(RunFinishOutcome::ReleasedOnly {
                    run: record,
                    wrote,
                    released,
                })
            } else {
                Ok(RunFinishOutcome::RunOnly { run: record, wrote })
            };
        }
        if let Some(result) = &finish.result {
            self.project
                .finish_results
                .entry(finish.run.clone())
                .or_insert_with(|| result.summary.clone());
        }
        let task = finish
            .task
            .as_ref()
            .map(|t| self.update(Entity::Task(Box::new(t.next.clone())), t.expected))
            .transpose()?;
        let retry = if let Some(retry) = &finish.retry {
            if let Some(held) = self.get_retry(&retry.task)? {
                RetryDisposition::Kept(held)
            } else {
                self.put_retry(retry)?;
                RetryDisposition::Stored
            }
        } else {
            RetryDisposition::None
        };
        let agent = if let Some(agent) = &finish.agent {
            let updated =
                self.update(Entity::Agent(Box::new(agent.next.clone())), agent.expected)?;
            Some(self.move_to_end(EntityKind::Agent, &agent.next.id, updated.revision)?)
        } else {
            None
        };
        let lease = own_lease.expect("live finish has a lease");
        let released = self.release_lease(&task_id, &lease.lineage, lease.epoch)?;
        self.project.finish_totals = self.project.finish_totals.add(&finish.totals)?;
        let workspace_intent = if finish.remove_workspace {
            Some(self.add_intent(&IntentPayload::WorkspaceRemove { task: task_id }, now)?)
        } else {
            None
        };
        self.dirty = true;
        Ok(RunFinishOutcome::Finished(Box::new(FinishedRun {
            run: record,
            task,
            agent,
            released,
            retry,
            workspace_intent,
        })))
    }
}
impl FinishWrite for Session {
    fn finish_run(&mut self, finish: &RunFinish, now: i64) -> Result<RunFinishOutcome> {
        let saved = self.project.clone();
        let dirty = self.dirty;
        let result = self.stage_finish(finish, now);
        if result.is_err() {
            self.project = saved;
            self.dirty = dirty;
        }
        result
    }
    fn get_run_usage(&self, run: &str) -> Result<Option<RunUsage>> {
        Ok(self.row(EntityKind::Run, run).map(|_| {
            self.project
                .finish_usage
                .get(run)
                .map(|u| u.0.clone())
                .unwrap_or_default()
        }))
    }
    fn get_run_result(&self, run: &str) -> Result<Option<RunResult>> {
        Ok(self
            .project
            .finish_results
            .get(run)
            .map(|s| RunResult { summary: s.clone() }))
    }
    fn get_totals(&self) -> Result<ProjectTotals> {
        Ok(self.project.finish_totals.0.clone())
    }
}
#[async_trait]
impl FinishRead for Session {
    async fn read_run_usage(&self, run: &str) -> Result<Option<RunUsage>> {
        self.get_run_usage(run)
    }
    async fn read_run_result(&self, run: &str) -> Result<Option<RunResult>> {
        self.get_run_result(run)
    }
    async fn read_totals(&self) -> Result<ProjectTotals> {
        self.get_totals()
    }
}
