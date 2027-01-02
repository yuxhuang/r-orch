//! The maintenance driver's jobs over the steps that are built: event pruning,
//! the removal of finished intents, request-key, context, message, attention
//! and lease expiry, attention evaluation, the write-ahead-log checkpoint,
//! database optimization and the blob sweep. Inactive: nothing in the daemon
//! builds one.

use std::num::NonZeroU64;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use orch_core::clock::Clock;
use orch_core::store::{self, Caller, Storage, intents, request_keys as keys};

use super::driver::{CheckpointTrigger, JobError, Jobs, Ran, WalSample};
use super::jobs::wal::{Trigger, WalCheckpoint};
use super::optimize::{self, Optimizer};
use super::prune::{self, EventPruner, Retention};
use super::timer::{Job, next_due_at};
use super::{attention_expiry, finished_intents, request_keys};
use crate::attention::persist::Evaluator;

/// From a completed removal of finished intents to the next (spec,
/// "Maintenance jobs").
const INTENTS_PERIOD_MS: NonZeroU64 =
    NonZeroU64::new(30 * 1_000).expect("thirty seconds is not zero");

/// The checked lease-expiry pass. It owns its due time and commits it with the
/// pass, by the writer's clock. The coordinator's inactive expiry binding
/// implements it, and the daemon does not build that binding.
#[async_trait]
pub trait LeaseExpiry: Send + Sync {
    /// Run the pass if it is due, and return the due time that is now
    /// committed. An incomplete or unsettled pass is an error and leaves the
    /// stored time. The driver drops this future at a stop: dropping it must
    /// start no further write.
    async fn pass(&self) -> Result<i64, JobError>;
}

/// Where the due times of the other jobs are kept. The daemon supplies no
/// implementation.
#[async_trait]
pub trait DueTimes: Send + Sync {
    /// Durably replace the due time of `job`.
    async fn save(&self, job: Job, due_at: i64) -> store::Result<()>;
}

/// The jobs of one project. A job that has nothing here answers
/// [`Ran::NotWired`].
pub struct Handlers {
    pub storage: Arc<dyn Storage>,
    pub caller: Caller,
    pub clock: Arc<dyn Clock>,
    pub pruner: Arc<dyn EventPruner>,
    pub retention: Retention,
    pub expiry: Arc<dyn LeaseExpiry>,
    /// Built with the stop that the driver is run with, which is what keeps a
    /// call from starting after it (R139).
    pub wal: WalCheckpoint,
    pub due: Arc<dyn DueTimes>,
}

impl Handlers {
    /// Include expiry for the caller's queue (daemon-wide for an empty project).
    /// Use the shared evaluator and bind `due` to that same queue. Deletion
    /// commits before the driver saves the next time, so a refused save leaves
    /// the old deadline eligible for another bounded pass.
    pub fn with_attention_expiry<'a>(
        &'a self,
        evaluator: &'a Evaluator,
        retention: Duration,
    ) -> impl Jobs + 'a {
        AttentionExpiry {
            handlers: self,
            evaluator,
            retention,
        }
    }

    /// The due time after a delete of at most `limit` rows that took `deleted`.
    /// A full batch may have left some, so the job is due again at once: the
    /// driver paces it and starts older due work first.
    fn after_batch(
        &self,
        deleted: usize,
        limit: usize,
        period: NonZeroU64,
    ) -> Result<Ran, JobError> {
        let now = self.clock.now_ms();
        let next_due_at = if deleted < limit {
            next_due_at(now, period).ok_or("the next pass is past the largest timestamp")?
        } else {
            now
        };
        Ok(Ran::Completed { next_due_at })
    }

    async fn delete_finished_intents(&self) -> store::Result<usize> {
        finished_intents::delete(
            self.storage.as_ref(),
            self.caller.clone(),
            self.clock.now_ms(),
        )
        .await
    }
}

#[async_trait]
pub(crate) trait PendingStopPages: Send + Sync {
    async fn highest_pending(&self) -> store::Result<Option<u64>>;
    async fn retry_page(&self, after: u64, through: u64) -> store::Result<Option<u64>>;
}

/// A due round walks one bounded page per driver turn, then prunes finished
/// rows. Retained stops and rows beyond the sample wait for the next round.
pub(crate) struct WithPendingStops<'a> {
    jobs: &'a dyn Jobs,
    handlers: &'a Handlers,
    pages: &'a dyn PendingStopPages,
    step: Mutex<StopStep>,
}

#[derive(Clone, Copy)]
enum StopStep {
    Start,
    Scan { after: u64, through: u64 },
    Prune,
}

impl<'a> WithPendingStops<'a> {
    pub(crate) fn new(
        jobs: &'a dyn Jobs,
        handlers: &'a Handlers,
        pages: &'a dyn PendingStopPages,
    ) -> Self {
        Self {
            jobs,
            handlers,
            pages,
            step: Mutex::new(StopStep::Start),
        }
    }

    fn advance(&self, step: StopStep) {
        *self.step.lock().expect("replace the stop walk step") = step;
    }
}

#[async_trait]
impl Jobs for WithPendingStops<'_> {
    async fn run(&self, job: Job) -> Result<Ran, JobError> {
        if job != Job::PerformIntents {
            return self.jobs.run(job).await;
        }
        let step = *self.step.lock().expect("read the stop walk step");
        let step = match step {
            StopStep::Start => {
                let step = match self.pages.highest_pending().await? {
                    Some(through) => StopStep::Scan { after: 0, through },
                    None => StopStep::Prune,
                };
                self.advance(step);
                step
            }
            step => step,
        };
        if let StopStep::Scan { after, through } = step {
            if let Some(after) = self.pages.retry_page(after, through).await? {
                self.advance(StopStep::Scan { after, through });
                return Ok(Ran::Continue);
            }
            self.advance(StopStep::Prune);
        }
        let deleted = self.handlers.delete_finished_intents().await?;
        if deleted == intents::MAX_ROWS {
            return Ok(Ran::Continue);
        }
        let ran = self
            .handlers
            .after_batch(deleted, intents::MAX_ROWS, INTENTS_PERIOD_MS)?;
        self.advance(StopStep::Start);
        Ok(ran)
    }

    async fn look(&self) -> Result<WalSample, JobError> {
        self.jobs.look().await
    }

    async fn checkpoint(&self, trigger: CheckpointTrigger) -> Result<i64, JobError> {
        self.jobs.checkpoint(trigger).await
    }

    async fn save_due(&self, job: Job, due_at: i64) -> store::Result<()> {
        self.jobs.save_due(job, due_at).await
    }
}

struct AttentionExpiry<'a> {
    handlers: &'a Handlers,
    evaluator: &'a Evaluator,
    retention: Duration,
}

#[async_trait]
impl Jobs for AttentionExpiry<'_> {
    async fn run(&self, job: Job) -> Result<Ran, JobError> {
        if job != Job::ExpireAttention {
            return self.handlers.run(job).await;
        }

        let done = attention_expiry::step(
            self.evaluator,
            &self.handlers.caller.project,
            self.handlers.clock.as_ref(),
            self.retention,
        )
        .await?;
        tracing::debug!(deleted = done.deleted, "attention.expire");
        Ok(Ran::Completed {
            next_due_at: done.next_due_at,
        })
    }

    async fn look(&self) -> Result<WalSample, JobError> {
        self.handlers.look().await
    }

    async fn checkpoint(&self, trigger: CheckpointTrigger) -> Result<i64, JobError> {
        self.handlers.checkpoint(trigger).await
    }

    async fn save_due(&self, job: Job, due_at: i64) -> store::Result<()> {
        self.handlers.save_due(job, due_at).await
    }
}

/// `jobs` with the `db.optimize` step. The pass covers the whole database and
/// has one stored due time, so a daemon adds it to exactly one set of jobs.
/// Every other job and every due-time save stay with `jobs`, which may itself
/// include attention expiry.
pub struct WithOptimize<'a> {
    pub jobs: &'a dyn Jobs,
    pub optimizer: &'a dyn Optimizer,
    pub clock: &'a dyn Clock,
    /// The owner that the pass is made as.
    pub caller: Caller,
}

#[async_trait]
impl Jobs for WithOptimize<'_> {
    async fn run(&self, job: Job) -> Result<Ran, JobError> {
        if job != Job::OptimizeDb {
            return self.jobs.run(job).await;
        }

        let done = optimize::run(self.optimizer, self.clock, self.caller.clone()).await?;
        tracing::debug!("db.optimize");
        Ok(Ran::Completed {
            next_due_at: done.next_due_at,
        })
    }

    async fn look(&self) -> Result<WalSample, JobError> {
        self.jobs.look().await
    }

    async fn checkpoint(&self, trigger: CheckpointTrigger) -> Result<i64, JobError> {
        self.jobs.checkpoint(trigger).await
    }

    async fn save_due(&self, job: Job, due_at: i64) -> store::Result<()> {
        self.jobs.save_due(job, due_at).await
    }
}

#[async_trait]
impl Jobs for Handlers {
    async fn run(&self, job: Job) -> Result<Ran, JobError> {
        match job {
            Job::LeaseExpiry => Ok(Ran::Saved {
                next_due_at: self.expiry.pass().await?,
            }),
            // A binding without a live stop owner can do retention only.
            Job::PerformIntents => {
                let deleted = self.delete_finished_intents().await?;
                self.after_batch(deleted, intents::MAX_ROWS, INTENTS_PERIOD_MS)
            }
            Job::ExpireRequestKeys => {
                let deleted = request_keys::expire(
                    self.storage.as_ref(),
                    self.caller.clone(),
                    self.clock.now_ms(),
                )
                .await?;
                self.after_batch(deleted, keys::MAX_ROWS, request_keys::PERIOD_MS)
            }
            Job::PruneEvents => {
                let done = prune::run(
                    self.pruner.as_ref(),
                    self.clock.as_ref(),
                    self.caller.clone(),
                    self.retention,
                )
                .await?;
                tracing::debug!(pruned = ?done.pruned, "events.prune");
                Ok(Ran::Completed {
                    next_due_at: done.next_due_at,
                })
            }
            // The checkpoint has its own two calls below.
            Job::CheckpointWal
            | Job::EvaluateAttention
            | Job::ExpireContext
            | Job::ExpireMessages
            | Job::SweepBlobs
            | Job::ExpireAttention
            | Job::OptimizeDb => Ok(Ran::NotWired),
        }
    }

    async fn look(&self) -> Result<WalSample, JobError> {
        // The driver asks only whether the backlog has reached the size
        // trigger. One that cannot be told has not, which leaves the timer to
        // decide; the job's own report keeps it unknown.
        let backlog = self.wal.sample()?;
        Ok(WalSample::BacklogBytes(backlog.bytes.unwrap_or(0)))
    }

    async fn checkpoint(&self, trigger: CheckpointTrigger) -> Result<i64, JobError> {
        let trigger = match trigger {
            CheckpointTrigger::Size => Trigger::Size,
            CheckpointTrigger::Timer => Trigger::Timer,
        };
        let called = self
            .wal
            .call(trigger)
            .await?
            .ok_or("stopped before the checkpoint call")?;
        called.next_due_at.ok_or_else(|| {
            let outcome = called.record.outcome.as_str();
            format!("the checkpoint call ended {outcome} and gives no due time").into()
        })
    }

    async fn save_due(&self, job: Job, due_at: i64) -> store::Result<()> {
        self.due.save(job, due_at).await
    }
}

mod attention_evaluation;
pub use attention_evaluation::{AttentionEvaluation, AttentionSubjects, WithAttentionEvaluation};

mod row_expiry;
pub use row_expiry::WithRowExpiry;

mod sweep;
pub(super) use sweep::DEFERRED_MS as SWEEP_RETRY_MS;
pub use sweep::{BlobSweeper, Retirement, Temporaries, WithSweep};

#[cfg(test)]
pub(super) mod tests;
