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
use tokio_util::sync::CancellationToken;

use super::driver::{CheckpointTrigger, JobError, Jobs, Ran, WalSample};
use super::jobs::wal::{Trigger, WalCheckpoint};
use super::optimize::{self, Optimizer};
use super::prune::{self, EventPruner, Retention};
use super::timer::{Job, next_due_at};
use super::{attention_expiry, finished_intents, request_keys};
use crate::{
    attention::persist::Evaluator,
    orchestrator::lifecycle_v2::process_stop::{StopKey, StopPage},
};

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
    async fn read_page(&self, after: u64, through: u64) -> store::Result<StopPage>;
    async fn retry_stop(&self, key: StopKey) -> store::Result<()>;
}

/// A due round walks a bounded sample, with at most one stop attempt per
/// turn, then prunes finished rows. A failed read ends the walk at that page.
/// Retention still runs, and the next round starts at zero after the delay.
pub(crate) struct WithPendingStops<'a> {
    jobs: &'a dyn Jobs,
    handlers: &'a Handlers,
    pages: &'a dyn PendingStopPages,
    step: Mutex<StopStep>,
    stop: CancellationToken,
}

enum StopStep {
    Start,
    Scan { after: u64, through: u64 },
    Attempt { page: StopPage, through: u64 },
    Prune { scan_failed: bool },
    RetryScanAt(i64),
}

impl<'a> WithPendingStops<'a> {
    pub(crate) fn new(
        jobs: &'a dyn Jobs,
        handlers: &'a Handlers,
        pages: &'a dyn PendingStopPages,
        stop: CancellationToken,
    ) -> Self {
        Self {
            jobs,
            handlers,
            pages,
            step: Mutex::new(StopStep::Start),
            stop,
        }
    }

    fn advance(&self, step: StopStep) -> Result<(), JobError> {
        *self
            .step
            .lock()
            .map_err(|_| "pending stop cursor is poisoned")? = step;
        Ok(())
    }

    async fn prune(&self, scan_failed: bool) -> Result<Ran, JobError> {
        self.advance(StopStep::Prune { scan_failed })?;
        let deleted = self.handlers.delete_finished_intents().await?;
        let ran = self
            .handlers
            .after_batch(deleted, intents::MAX_ROWS, INTENTS_PERIOD_MS)?;
        if deleted < intents::MAX_ROWS {
            // Keep the scan delay even if the driver's deadline save fails.
            let next = match ran {
                Ran::Completed { next_due_at } if scan_failed => StopStep::RetryScanAt(next_due_at),
                _ => StopStep::Start,
            };
            self.advance(next)?;
        }
        Ok(ran)
    }

    fn report_failure(&self, error: store::StoreError, after: u64, through: Option<u64>) {
        // Only the store's checked row locator belongs in the diagnostic.
        let intent_id = match error {
            store::StoreError::InvalidIntent(reason) => reason
                .strip_prefix("unreadable_pending_intent ")
                .and_then(|id| id.parse::<u64>().ok())
                .filter(|&id| id > 0),
            _ => None,
        };
        tracing::warn!(
            project = %self.handlers.caller.project,
            after,
            through,
            intent_id,
            "pending stop walk incomplete; retrying on the next round"
        );
    }
}

#[async_trait]
impl Jobs for WithPendingStops<'_> {
    async fn run(&self, job: Job) -> Result<Ran, JobError> {
        if job != Job::PerformIntents {
            return self.jobs.run(job).await;
        }
        // The driver admits one ordinary turn at a time. If a read fails,
        // the cursor defaults to Prune so it cannot be polled every tick.
        let step = std::mem::replace(
            &mut *self
                .step
                .lock()
                .map_err(|_| "pending stop cursor is poisoned")?,
            StopStep::Prune { scan_failed: false },
        );
        let step = match step {
            StopStep::RetryScanAt(next_due_at) if self.handlers.clock.now_ms() < next_due_at => {
                self.advance(StopStep::RetryScanAt(next_due_at))?;
                return Ok(Ran::Completed { next_due_at });
            }
            StopStep::Start | StopStep::RetryScanAt(_) => {
                match self.pages.highest_pending().await {
                    Ok(Some(through)) => StopStep::Scan { after: 0, through },
                    Ok(None) => StopStep::Prune { scan_failed: false },
                    Err(error) if self.stop.is_cancelled() => return Err(error.into()),
                    Err(error) => {
                        self.report_failure(error, 0, None);
                        StopStep::Prune { scan_failed: true }
                    }
                }
            }
            step => step,
        };
        let step = match step {
            StopStep::Scan { after, through } => match self.pages.read_page(after, through).await {
                Ok(page) => StopStep::Attempt { page, through },
                Err(error) if self.stop.is_cancelled() => return Err(error.into()),
                Err(error) => {
                    self.report_failure(error, after, Some(through));
                    StopStep::Prune { scan_failed: true }
                }
            },
            step => step,
        };
        let scan_failed = match step {
            StopStep::Attempt { mut page, through } => {
                let attempted = if let Some(key) = page.stops.pop_front() {
                    let id = key.0;
                    match self.pages.retry_stop(key).await {
                        Ok(()) => true,
                        Err(error) if self.stop.is_cancelled() => return Err(error.into()),
                        Err(error) => {
                            self.report_failure(error, id, Some(through));
                            return self.prune(true).await;
                        }
                    }
                } else {
                    false
                };
                let next = if !page.stops.is_empty() {
                    StopStep::Attempt { page, through }
                } else if let Some(after) = page.next {
                    StopStep::Scan { after, through }
                } else {
                    StopStep::Prune { scan_failed: false }
                };
                if attempted || !matches!(next, StopStep::Prune { .. }) {
                    self.advance(next)?;
                    return Ok(Ran::Continue);
                }
                false
            }
            StopStep::Prune { scan_failed } => scan_failed,
            _ => return Err("invalid pending stop walk step".into()),
        };
        self.prune(scan_failed).await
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
