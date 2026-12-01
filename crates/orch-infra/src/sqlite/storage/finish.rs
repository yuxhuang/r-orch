//! The whole supervisor finish shares one savepoint, including ordinary entity operations.
use super::super::finish::FinishSql;
use super::*;
use orch_core::RunUsage;
use orch_core::store::finish::*;
use orch_core::store::intents::{IntentPayload, IntentWrite};
use orch_core::store::leases::LeaseWrite;
use orch_core::store::retries::RetryWrite;
use orch_core::store::{Principal, UnitOfWork};
use orch_domain::{RunStatus, TaskStatus};

fn invalid(message: &str) -> StoreError {
    StoreError::InvalidFinish(message.into())
}
fn validate(f: &RunFinish) -> store::Result<()> {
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
) -> store::Result<()> {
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
        _ => Err(invalid("entity presence or identity differs from claim")),
    }
}
fn fill(mut old: RunUsage, new: &RunUsage) -> RunUsage {
    old.tokens_input = old.tokens_input.or(new.tokens_input);
    old.tokens_output = old.tokens_output.or(new.tokens_output);
    old.tokens_reasoning = old.tokens_reasoning.or(new.tokens_reasoning);
    old.tokens_cache_read = old.tokens_cache_read.or(new.tokens_cache_read);
    old.tokens_cache_write = old.tokens_cache_write.or(new.tokens_cache_write);
    if old.model.is_none() {
        old.model.clone_from(&new.model);
    }
    if old.adapter_version.is_none() {
        old.adapter_version.clone_from(&new.adapter_version);
    }
    old
}
impl Unit<'_, '_> {
    fn finish_inner(&mut self, finish: &RunFinish, now: i64) -> Result<FinishOutcome> {
        if !matches!(self.caller().principal, Principal::Owner { .. }) {
            return Ok(FinishOutcome::Refused(FinishRefusal::NotSupervisor));
        }
        validate(finish)?;
        let Some(record) = self.get(EntityKind::Run, &finish.run)? else {
            return Ok(FinishOutcome::Refused(FinishRefusal::UnknownRun));
        };
        if finish.lineage != super::super::leases::lineage(self.tx).map_err(SqliteError::from)? {
            return Ok(FinishOutcome::Refused(FinishRefusal::EarlierLineage));
        }
        let Some(epoch) =
            FinishSql::new(self.tx, &self.caller().project).claim_epoch(&finish.run)?
        else {
            return Ok(FinishOutcome::Refused(FinishRefusal::NotTheClaim));
        };
        let Entity::Run(mut run) = record.entity.clone() else {
            unreachable!()
        };
        if finish.remove_workspace {
            IntentPayload::WorkspaceRemove {
                task: run.task_id.clone(),
            }
            .validate()?;
        }
        let lease = self
            .get_lease(&run.task_id)?
            .filter(|l| l.run == finish.run);
        if lease.as_ref().is_some_and(|l| l.lineage != finish.lineage) {
            return Ok(FinishOutcome::Refused(FinishRefusal::EarlierLineage));
        }
        let own_lease = lease.filter(|l| l.agent == run.agent_id);
        let current = own_lease.as_ref().is_some_and(|l| l.epoch == finish.epoch);
        if !current && epoch != finish.epoch {
            return Ok(FinishOutcome::Refused(FinishRefusal::NotTheClaim));
        }
        let unfinished = matches!(run.status, RunStatus::Preparing | RunStatus::Running);
        let whole = current && unfinished;
        let task = if whole {
            self.get(EntityKind::Task, &run.task_id)?
        } else {
            None
        };
        if whole {
            if finish.result.is_some()
                && [
                    Some(finish.run.as_str()),
                    Some(run.task_id.as_str()),
                    task.as_ref().and_then(|t| match &t.entity {
                        Entity::Task(t) => t.goal_id.as_deref(),
                        _ => None,
                    }),
                ]
                .into_iter()
                .flatten()
                .any(|id| id.len() > 65_536)
            {
                return Err(StoreError::Unrepresentable.into());
            }
            check_next(
                task.clone(),
                finish.task.as_ref().map(|t| (&t.next.id, t.expected)),
                EntityKind::Task,
                &run.task_id,
            )?;
            check_next(
                self.get(EntityKind::Agent, &run.agent_id)?,
                finish.agent.as_ref().map(|a| (&a.next.id, a.expected)),
                EntityKind::Agent,
                &run.agent_id,
            )?;
        }
        let outcome = unfinished && (whole || own_lease.is_none());
        let old_usage = FinishSql::new(self.tx, &self.caller().project)
            .usage(&finish.run)?
            .unwrap_or_default();
        let new_usage = fill(old_usage.clone(), &finish.usage);
        let usage_changed = old_usage != new_usage;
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
            let record = self.update(Entity::Run(run.clone()), record.revision)?;
            FinishSql::new(self.tx, &self.caller().project).fill_usage(&finish.run, &new_usage)?;
            record
        } else {
            record
        };
        if !whole {
            return if let Some(lease) = own_lease.filter(|_| current) {
                let released = self.release_lease(&run.task_id, &lease.lineage, lease.epoch)?;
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
            let goal = task.as_ref().and_then(|t| match &t.entity {
                Entity::Task(t) => t.goal_id.as_deref(),
                _ => None,
            });
            FinishSql::new(self.tx, &self.caller().project).put_result(
                &finish.run,
                &run.task_id,
                goal,
                result,
                now,
            )?;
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
        let released = self.release_lease(&run.task_id, &lease.lineage, lease.epoch)?;
        FinishSql::new(self.tx, &self.caller().project).add_totals(&finish.totals)?;
        let workspace_intent = if finish.remove_workspace {
            Some(self.add_intent(&IntentPayload::WorkspaceRemove { task: run.task_id }, now)?)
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
    fn atomic_finish(&mut self, finish: &RunFinish, now: i64) -> Result<FinishOutcome> {
        self.ensure_committable()?;
        self.tx.execute_batch("SAVEPOINT orch_finish")?;
        let result = self.finish_inner(finish, now).and_then(|value| {
            self.tx.execute_batch("RELEASE orch_finish")?;
            Ok(value)
        });
        match result {
            Ok(value) => Ok(value),
            Err(error) => {
                if let Err(cleanup) = self
                    .tx
                    .execute_batch("ROLLBACK TO orch_finish; RELEASE orch_finish")
                {
                    super::super::writer::contain::cleanup_failed(error, cleanup);
                }
                Err(error)
            }
        }
    }
}
impl FinishWrite for Unit<'_, '_> {
    fn finish_run(&mut self, finish: &RunFinish, now: i64) -> store::Result<FinishOutcome> {
        let result = self.atomic_finish(finish, now);
        self.observed(result)
    }
    fn get_run_usage(&self, run: &str) -> store::Result<Option<RunUsage>> {
        let result = (|| {
            self.ensure_committable()?;
            if self.get(EntityKind::Run, run)?.is_none() {
                return Ok(None);
            }
            FinishSql::new(self.tx, &self.caller().project).usage(run)
        })();
        self.observed(result)
    }
    fn get_run_result(&self, run: &str) -> store::Result<Option<RunResult>> {
        let result = (|| {
            self.ensure_committable()?;
            FinishSql::new(self.tx, &self.caller().project).result(run)
        })();
        self.observed(result)
    }
    fn get_totals(&self) -> store::Result<ProjectTotals> {
        let result = self
            .ensure_committable()
            .and_then(|()| FinishSql::new(self.tx, &self.caller().project).totals());
        self.observed(result)
    }
}
#[async_trait]
impl FinishRead for Snapshot {
    async fn read_run_usage(&self, run: &str) -> store::Result<Option<RunUsage>> {
        let run = run.to_owned();
        self.call(move |view| {
            if view.get(EntityKind::Run, &run)?.is_none() {
                return Ok(None);
            }
            FinishSql::new(view.tx, &view.caller.project).usage(&run)
        })
        .await
    }
    async fn read_run_result(&self, run: &str) -> store::Result<Option<RunResult>> {
        let run = run.to_owned();
        self.call(move |view| FinishSql::new(view.tx, &view.caller.project).result(&run))
            .await
    }
    async fn read_totals(&self) -> store::Result<ProjectTotals> {
        self.call(move |view| FinishSql::new(view.tx, &view.caller.project).totals())
            .await
    }
}

#[cfg(test)]
#[path = "finish_tests.rs"]
mod tests;
