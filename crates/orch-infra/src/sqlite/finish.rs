//! Native metadata of the R36 finish, always on the caller's existing transaction.
use super::{Result, SqliteError};
use crate::blob::{BlobHash, INLINE_TEXT_MAX_BYTES};
use orch_core::RunUsage;
use orch_core::store::StoreError;
use orch_core::store::finish::{ProjectTotals, RunResult, TotalsDelta};
use rusqlite::{OptionalExtension, Transaction, params};

/// Run-column keys have the same two forms as the entity codec. Those reads
/// follow a full entity read, which checks the identity and its blob reference.
/// Results instead keep the complete logical id and may outlive the Run row.
fn key(id: &str) -> (i64, String) {
    if id.len() <= INLINE_TEXT_MAX_BYTES {
        (0, id.into())
    } else {
        (1, BlobHash::of(id.as_bytes()).to_string())
    }
}
fn corrupt(run: &str, locator: &str) -> SqliteError {
    SqliteError::EntityCorrupt {
        family: "run",
        form: key(run).0,
        check: "finish metadata",
        locator: locator.into(),
    }
}
pub(super) struct FinishSql<'a, 'conn> {
    tx: &'a Transaction<'conn>,
    project: &'a str,
}
impl<'a, 'conn> FinishSql<'a, 'conn> {
    pub(super) fn new(tx: &'a Transaction<'conn>, project: &'a str) -> Self {
        Self { tx, project }
    }
    pub(super) fn claim_epoch(&self, run: &str) -> Result<Option<u64>> {
        let (form, id) = key(run);
        let epoch: Option<i64> = self.tx.query_row(
            "SELECT epoch FROM runs WHERE project_id=?1 AND id_form=?2 AND id=?3",
            params![self.project, form, id],
            |row| row.get(0),
        )?;
        epoch
            .map(|epoch| u64::try_from(epoch).map_err(|_| corrupt(run, "epoch")))
            .transpose()
    }
    pub(super) fn usage(&self, run: &str) -> Result<Option<RunUsage>> {
        let (form, id) = key(run);
        let usage = self.tx.query_row("SELECT tokens_input,tokens_output,tokens_reasoning,tokens_cache_read,tokens_cache_write,model,adapter_version FROM runs WHERE project_id=?1 AND id_form=?2 AND id=?3", params![self.project, form, id], |row| Ok(RunUsage {
            tokens_input: row.get(0)?, tokens_output: row.get(1)?, tokens_reasoning: row.get(2)?, tokens_cache_read: row.get(3)?, tokens_cache_write: row.get(4)?, model: row.get(5)?, adapter_version: row.get(6)?,
        })).optional()?;
        if usage.as_ref().is_some_and(|u| {
            [
                u.tokens_input,
                u.tokens_output,
                u.tokens_reasoning,
                u.tokens_cache_read,
                u.tokens_cache_write,
            ]
            .into_iter()
            .flatten()
            .any(|n| n < 0)
                || [u.model.as_deref(), u.adapter_version.as_deref()]
                    .into_iter()
                    .flatten()
                    .any(|s| s.len() > INLINE_TEXT_MAX_BYTES)
        }) {
            return Err(corrupt(run, "usage"));
        }
        Ok(usage)
    }
    pub(super) fn fill_usage(&self, run: &str, usage: &RunUsage) -> Result<()> {
        let (form, id) = key(run);
        self.tx.execute("UPDATE runs SET tokens_input=coalesce(tokens_input,?4), tokens_output=coalesce(tokens_output,?5), tokens_reasoning=coalesce(tokens_reasoning,?6), tokens_cache_read=coalesce(tokens_cache_read,?7), tokens_cache_write=coalesce(tokens_cache_write,?8), model=coalesce(model,?9), adapter_version=coalesce(adapter_version,?10) WHERE project_id=?1 AND id_form=?2 AND id=?3", params![self.project, form, id, usage.tokens_input, usage.tokens_output, usage.tokens_reasoning, usage.tokens_cache_read, usage.tokens_cache_write, usage.model, usage.adapter_version])?;
        Ok(())
    }
    pub(super) fn result(&self, run: &str) -> Result<Option<RunResult>> {
        let result = self
            .tx
            .query_row(
                "SELECT summary FROM results WHERE project_id=?1 AND run_id=?2",
                params![self.project, run],
                |row| {
                    Ok(RunResult {
                        summary: row.get(0)?,
                    })
                },
            )
            .optional()?;
        if result
            .as_ref()
            .is_some_and(|r| r.summary.len() > INLINE_TEXT_MAX_BYTES)
        {
            return Err(corrupt(run, "result"));
        }
        Ok(result)
    }
    pub(super) fn put_result(
        &self,
        run: &str,
        task: &str,
        goal: Option<&str>,
        result: &RunResult,
        now: i64,
    ) -> Result<()> {
        self.tx.execute("INSERT INTO results(project_id,run_id,task_id,goal_id,summary,created_at) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(project_id,run_id) DO NOTHING", params![self.project,run,task,goal,result.summary,now])?;
        Ok(())
    }
    fn total(&self, name: &'static str) -> Result<Option<u64>> {
        let value: Option<i64> = self
            .tx
            .query_row(
                "SELECT value FROM counters WHERE project_id=?1 AND name=?2",
                params![self.project, name],
                |row| row.get(0),
            )
            .optional()?;
        value
            .map(|value| {
                u64::try_from(value).map_err(|_| SqliteError::CounterNegative {
                    project: self.project.into(),
                    name,
                    value,
                })
            })
            .transpose()
    }
    pub(super) fn totals(&self) -> Result<ProjectTotals> {
        Ok(ProjectTotals {
            runs: self.total("total:runs")?.unwrap_or(0),
            tasks_completed: self.total("total:tasks_completed")?.unwrap_or(0),
            tasks_failed: self.total("total:tasks_failed")?.unwrap_or(0),
            runtime_ms: self.total("total:runtime_ms")?.unwrap_or(0),
            tokens_input: self.total("total:tokens_input")?,
            tokens_output: self.total("total:tokens_output")?,
            tokens_reasoning: self.total("total:tokens_reasoning")?,
            tokens_cache_read: self.total("total:tokens_cache_read")?,
            tokens_cache_write: self.total("total:tokens_cache_write")?,
        })
    }
    pub(super) fn add_totals(&self, delta: &TotalsDelta) -> Result<()> {
        for (name, delta) in [
            ("total:runs", Some(delta.runs)),
            ("total:tasks_completed", Some(delta.tasks_completed)),
            ("total:tasks_failed", Some(delta.tasks_failed)),
            ("total:runtime_ms", Some(delta.runtime_ms)),
            ("total:tokens_input", delta.tokens_input),
            ("total:tokens_output", delta.tokens_output),
            ("total:tokens_reasoning", delta.tokens_reasoning),
            ("total:tokens_cache_read", delta.tokens_cache_read),
            ("total:tokens_cache_write", delta.tokens_cache_write),
        ] {
            if let Some(delta) = delta {
                let next = self
                    .total(name)?
                    .unwrap_or(0)
                    .checked_add(delta)
                    .filter(|n| *n <= i64::MAX as u64)
                    .ok_or(StoreError::CounterExhausted)?;
                self.tx.execute("INSERT INTO counters(project_id,name,value) VALUES(?1,?2,?3) ON CONFLICT(project_id,name) DO UPDATE SET value=excluded.value", params![self.project,name,next as i64])?;
            }
        }
        Ok(())
    }
}
