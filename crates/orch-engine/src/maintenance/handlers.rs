//! The maintenance driver's jobs over the steps that are built: event pruning,
//! the removal of finished intents, request-key expiry, lease expiry and the
//! write-ahead-log checkpoint. Inactive: nothing in the daemon builds one.

use std::num::NonZeroU64;
use std::sync::Arc;

use async_trait::async_trait;
use orch_core::clock::Clock;
use orch_core::store::{self, Caller, Storage, intents, request_keys as keys};

use super::driver::{CheckpointTrigger, JobError, Jobs, Ran, WalSample};
use super::jobs::wal::{Trigger, WalCheckpoint};
use super::prune::{self, EventPruner, Retention};
use super::timer::{Job, next_due_at};
use super::{finished_intents, request_keys};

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

/// Where the due times of the other jobs are kept. Nothing implements it yet.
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
}

#[async_trait]
impl Jobs for Handlers {
    async fn run(&self, job: Job) -> Result<Ran, JobError> {
        match job {
            Job::LeaseExpiry => Ok(Ran::Saved {
                next_due_at: self.expiry.pass().await?,
            }),
            // The retention step only: nothing replays a pending intent yet.
            Job::PerformIntents => {
                let deleted = finished_intents::delete(
                    self.storage.as_ref(),
                    self.caller.clone(),
                    self.clock.now_ms(),
                )
                .await?;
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

#[cfg(test)]
mod tests;
