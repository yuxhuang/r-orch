//! Atomic supervisor finish (R36; ADR 0020 decision 12).
//! Adapters classify against trusted claim and lease state before writing.
use super::intents::Intent;
use super::leases::Lease;
use super::retries::Retry;
use super::{Record, Result, Revision};
use crate::RunUsage;
use async_trait::async_trait;
use orch_domain::{AdapterErrorKind, Agent, RunStatus, Task, TokenUsage};

pub trait FinishWrite {
    /// Stages the finish of one run in this unit of work. Classification and identity
    /// checks precede writes; a later error rolls back every step of this operation.
    /// Every returned error and `Refused` leave the unit exactly as it was.
    fn finish_run(&mut self, finish: &RunFinish, now_ms: i64) -> Result<FinishOutcome>;
    /// `None` when the project has no such run.
    fn get_run_usage(&self, run: &str) -> Result<Option<RunUsage>>;
    /// A retained result remains readable after deletion of its Run row.
    fn get_run_result(&self, run: &str) -> Result<Option<RunResult>>;
    fn get_totals(&self) -> Result<ProjectTotals>;
}

#[async_trait]
pub trait FinishRead: Send + Sync {
    async fn read_run_usage(&self, run: &str) -> Result<Option<RunUsage>>;
    /// A retained result remains readable after deletion of its Run row.
    async fn read_run_result(&self, run: &str) -> Result<Option<RunResult>>;
    async fn read_totals(&self) -> Result<ProjectTotals>;
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunFinish {
    pub run: String,
    /// The token of the run's lease, as the supervisor was granted it (R132).
    pub lineage: String,
    pub epoch: u64,
    pub outcome: RunOutcome,
    /// `orch_core::RunUsage`: `None` is unknown and is never stored as zero.
    pub usage: RunUsage,
    pub result: Option<RunResult>,
    pub task: Option<TaskFinish>,
    pub agent: Option<AgentFinish>,
    /// Present exactly when `task.next.status` is `Retrying`.
    pub retry: Option<Retry>,
    pub totals: TotalsDelta,
    /// Adds `workspace.remove { task }` for the run's task.
    pub remove_workspace: bool,
}
#[derive(Debug, Clone, PartialEq)]
pub struct RunOutcome {
    /// `Succeeded`, `Failed`, `TimedOut` or `Cancelled`.
    pub status: RunStatus,
    pub finished_at: String,
    pub error: Option<String>,
    pub error_kind: Option<AdapterErrorKind>,
    /// The 1.0 field of `Run`, with its 1.0 meaning. It is not the usage of R86.
    pub tokens: Option<TokenUsage>,
}
#[derive(Debug, Clone, PartialEq)]
pub struct TaskFinish {
    pub next: Task,
    pub expected: Revision,
}
#[derive(Debug, Clone, PartialEq)]
pub struct AgentFinish {
    pub next: Agent,
    pub expected: Revision,
}
#[derive(Debug, Clone, PartialEq)]
pub struct RunResult {
    pub summary: String,
}
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TotalsDelta {
    pub runs: u64,
    pub tasks_completed: u64,
    pub tasks_failed: u64,
    pub runtime_ms: u64,
    pub tokens_input: Option<u64>,
    pub tokens_output: Option<u64>,
    pub tokens_reasoning: Option<u64>,
    pub tokens_cache_read: Option<u64>,
    pub tokens_cache_write: Option<u64>,
}
/// A token total is `None` until a finish reports that count.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ProjectTotals {
    pub runs: u64,
    pub tasks_completed: u64,
    pub tasks_failed: u64,
    pub runtime_ms: u64,
    pub tokens_input: Option<u64>,
    pub tokens_output: Option<u64>,
    pub tokens_reasoning: Option<u64>,
    pub tokens_cache_read: Option<u64>,
    pub tokens_cache_write: Option<u64>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum FinishOutcome {
    /// The live lease matched. Everything below is staged together.
    Finished(Box<FinishedRun>),
    /// Current lineage and this run's own claim, but its lease is not live. Only this run's record may have changed.
    RunOnly { run: Record, wrote: RunOnlyWrite },
    /// The live lease matched a run that was already finished: the lease is released and nothing else is applied.
    /// `wrote` says what changed in the run's record, which may be nothing.
    ReleasedOnly {
        run: Record,
        wrote: RunOnlyWrite,
        released: Lease,
    },
    /// Nothing was written.
    Refused(FinishRefusal),
}
#[derive(Debug, Clone, PartialEq)]
pub struct FinishedRun {
    pub run: Record,
    pub task: Option<Record>,
    pub agent: Option<Record>,
    pub released: Lease,
    pub retry: RetryDisposition,
    pub workspace_intent: Option<Intent>,
}
#[derive(Debug, Clone, PartialEq)]
pub enum RunOnlyWrite {
    Outcome,
    Usage,
    Nothing,
}
#[derive(Debug, Clone, PartialEq)]
pub enum RetryDisposition {
    None,
    Stored,
    Kept(Retry),
}
#[derive(Debug, Clone, PartialEq)]
pub enum FinishRefusal {
    NotSupervisor,
    UnknownRun,
    EarlierLineage,
    NotTheClaim,
}
