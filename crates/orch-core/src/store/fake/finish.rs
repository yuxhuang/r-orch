//! Memory implementation of the finish transaction; failed operations restore the project copy.
use super::*;
use crate::RunUsage;
use crate::store::finish::*;
use crate::store::intents::{IntentPayload, IntentWrite};
use crate::store::leases::LeaseWrite;
use crate::store::retries::RetryWrite;
use orch_domain::{RunStatus, TaskStatus};

impl View {
    fn finish_inner(&mut self, finish: &RunFinish, now: i64) -> Result<finish::FinishOutcome> {
        use finish::FinishOutcome;
        if !matches!(self.caller.principal, Principal::Owner { .. }) {
            return Ok(FinishOutcome::Refused(FinishRefusal::NotSupervisor));
        }
        validate(finish)?;
        let Some(record) = self.get_row(EntityKind::Run, &finish.run) else {
            return Ok(FinishOutcome::Refused(FinishRefusal::UnknownRun));
        };
        if finish.lineage != self.lineage {
            return Ok(FinishOutcome::Refused(FinishRefusal::EarlierLineage));
        }
        let Some(binding) = self.project.bindings.get(&finish.run).cloned() else {
            return Ok(FinishOutcome::Refused(FinishRefusal::NotTheClaim));
        };
        if finish.remove_workspace {
            IntentPayload::WorkspaceRemove {
                task: binding.task.clone(),
            }
            .validate()?;
        }
        let lease = self
            .get_lease(&binding.task)?
            .filter(|l| l.run == finish.run);
        if lease.as_ref().is_some_and(|l| l.lineage != self.lineage) {
            return Ok(FinishOutcome::Refused(FinishRefusal::EarlierLineage));
        }
        let own_lease = lease.filter(|l| l.agent == binding.agent);
        let current = own_lease.as_ref().is_some_and(|l| l.epoch == finish.epoch);
        if !current && binding.epoch != finish.epoch {
            return Ok(FinishOutcome::Refused(FinishRefusal::NotTheClaim));
        }
        let Entity::Run(mut run) = record.entity.clone() else {
            unreachable!()
        };
        let unfinished = matches!(run.status, RunStatus::Preparing | RunStatus::Running);
        let whole = current && unfinished;
        if whole {
            let task = self.get_row(EntityKind::Task, &binding.task);
            if finish.result.is_some()
                && [
                    Some(finish.run.as_str()),
                    Some(binding.task.as_str()),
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
            check_next(
                task,
                finish.task.as_ref().map(|t| (&t.next.id, t.expected)),
                EntityKind::Task,
                &binding.task,
            )?;
            check_next(
                self.get_row(EntityKind::Agent, &binding.agent),
                finish.agent.as_ref().map(|a| (&a.next.id, a.expected)),
                EntityKind::Agent,
                &binding.agent,
            )?;
        }
        let outcome = unfinished && (whole || own_lease.is_none());
        let old_usage = self.get_run_usage(&finish.run)?.unwrap_or_default();
        let usage = fill(old_usage.clone(), &finish.usage);
        let usage_changed = old_usage != usage;
        let wrote = if outcome {
            RunOnlyWrite::Outcome
        } else if usage_changed {
            RunOnlyWrite::Usage
        } else {
            RunOnlyWrite::Nothing
        };
        let record = if outcome || usage_changed {
            if outcome {
                run.status = finish.outcome.status;
                run.finished_at = Some(finish.outcome.finished_at.clone());
                run.error = finish.outcome.error.clone();
                run.error_kind = finish.outcome.error_kind;
                run.tokens = finish.outcome.tokens;
            }
            let record = self.update(Entity::Run(run), record.revision)?;
            self.project.finish_usage.insert(finish.run.clone(), usage);
            record
        } else {
            record
        };
        if !whole {
            return if let Some(lease) = own_lease.filter(|_| current) {
                let released = self.release_lease(&binding.task, &lease.lineage, lease.epoch)?;
                Ok(FinishOutcome::ReleasedOnly {
                    run: record,
                    wrote,
                    released,
                })
            } else {
                Ok(FinishOutcome::RunOnly { run: record, wrote })
            };
        }
        if let Some(result) = &finish.result {
            self.project
                .finish_results
                .entry(finish.run.clone())
                .or_insert_with(|| result.clone());
        }
        let task = finish
            .task
            .as_ref()
            .map(|t| self.update(Entity::Task(Box::new(t.next.clone())), t.expected))
            .transpose()?;
        let retry = if let Some(retry) = &finish.retry {
            if let Some(old) = self.get_retry(&retry.task)? {
                RetryDisposition::Kept(old)
            } else {
                self.put_retry(retry)?;
                RetryDisposition::Stored
            }
        } else {
            RetryDisposition::None
        };
        let agent = if let Some(agent) = &finish.agent {
            let record =
                self.update(Entity::Agent(Box::new(agent.next.clone())), agent.expected)?;
            Some(self.move_to_end(EntityKind::Agent, &agent.next.id, record.revision)?)
        } else {
            None
        };
        let lease = own_lease.expect("current finish has a lease");
        let released = self.release_lease(&binding.task, &lease.lineage, lease.epoch)?;
        self.project.finish_totals = add_totals(&self.project.finish_totals, &finish.totals)?;
        let workspace_intent = if finish.remove_workspace {
            Some(self.add_intent(&IntentPayload::WorkspaceRemove { task: binding.task }, now)?)
        } else {
            None
        };
        Ok(FinishOutcome::Finished(Box::new(FinishedRun {
            run: record,
            task,
            agent,
            released,
            retry,
            workspace_intent,
        })))
    }
}

fn validate(f: &RunFinish) -> Result<()> {
    let invalid = |message: &str| StoreError::InvalidFinish(message.into());
    if matches!(f.outcome.status, RunStatus::Preparing | RunStatus::Running) {
        return Err(invalid("outcome is unfinished"));
    }
    let retrying = f
        .task
        .as_ref()
        .is_some_and(|t| t.next.status == TaskStatus::Retrying);
    if retrying != f.retry.is_some()
        || f.retry
            .as_ref()
            .is_some_and(|r| f.task.as_ref().is_none_or(|t| t.next.id != r.task))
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
fn check_next(
    old: Option<Record>,
    next: Option<(&String, Revision)>,
    kind: EntityKind,
    id: &str,
) -> Result<()> {
    match (old, next) {
        (None, None) => Ok(()),
        (Some(old), Some((next_id, expected))) if next_id == id => {
            if old.revision == expected {
                Ok(())
            } else {
                Err(StoreError::StaleRevision {
                    kind,
                    id: id.into(),
                    expected,
                    actual: Some(old.revision),
                })
            }
        }
        _ => Err(StoreError::InvalidFinish(
            "entity presence or identity differs from claim".into(),
        )),
    }
}
fn fill(mut old: RunUsage, new: &RunUsage) -> RunUsage {
    macro_rules! fill { ($($field:ident),*) => { $(if old.$field.is_none() { old.$field = new.$field.clone(); })* }; }
    fill!(
        tokens_input,
        tokens_output,
        tokens_reasoning,
        tokens_cache_read,
        tokens_cache_write,
        model,
        adapter_version
    );
    old
}
fn add_totals(old: &ProjectTotals, delta: &TotalsDelta) -> Result<ProjectTotals> {
    let add = |old: u64, delta: u64| {
        old.checked_add(delta)
            .filter(|n| *n <= i64::MAX as u64)
            .ok_or(StoreError::CounterExhausted)
    };
    let opt = |old: Option<u64>, delta: Option<u64>| -> Result<Option<u64>> {
        match delta {
            Some(delta) => Ok(Some(add(old.unwrap_or(0), delta)?)),
            None => Ok(old),
        }
    };
    Ok(ProjectTotals {
        runs: add(old.runs, delta.runs)?,
        tasks_completed: add(old.tasks_completed, delta.tasks_completed)?,
        tasks_failed: add(old.tasks_failed, delta.tasks_failed)?,
        runtime_ms: add(old.runtime_ms, delta.runtime_ms)?,
        tokens_input: opt(old.tokens_input, delta.tokens_input)?,
        tokens_output: opt(old.tokens_output, delta.tokens_output)?,
        tokens_reasoning: opt(old.tokens_reasoning, delta.tokens_reasoning)?,
        tokens_cache_read: opt(old.tokens_cache_read, delta.tokens_cache_read)?,
        tokens_cache_write: opt(old.tokens_cache_write, delta.tokens_cache_write)?,
    })
}

impl FinishWrite for View {
    fn finish_run(&mut self, finish: &RunFinish, now_ms: i64) -> Result<finish::FinishOutcome> {
        let before = self.project.clone();
        let result = self.finish_inner(finish, now_ms);
        if result.is_err() {
            self.project = before;
        }
        result
    }
    fn get_run_usage(&self, run: &str) -> Result<Option<RunUsage>> {
        Ok(self.get_row(EntityKind::Run, run).map(|_| {
            self.project
                .finish_usage
                .get(run)
                .cloned()
                .unwrap_or_default()
        }))
    }
    fn get_run_result(&self, run: &str) -> Result<Option<RunResult>> {
        Ok(self.project.finish_results.get(run).cloned())
    }
    fn get_totals(&self) -> Result<ProjectTotals> {
        Ok(self.project.finish_totals.clone())
    }
}
#[async_trait]
impl FinishRead for View {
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
