//! The `context.expire` and `messages.expire` jobs over their built steps.
//! Inactive: nothing in the daemon builds one.

use std::num::NonZeroU64;

use async_trait::async_trait;
use orch_core::store::{self, expiry::RowExpiryStore};
use tokio::sync::Mutex;

use super::Handlers;
use crate::maintenance::context_expiry::{self, Round};
use crate::maintenance::driver::{CheckpointTrigger, JobError, Jobs, Ran, WalSample};
use crate::maintenance::message_expiry;
use crate::maintenance::timer::{Job, next_due_at};

/// `jobs` with the `context.expire` and `messages.expire` steps, over the
/// storage, project and clock of `handlers`. Every other job and every due-time
/// save stay with `jobs`, which may itself include attention expiry.
///
/// The spec gives both periods "as in 1.0" and names no number, so whoever
/// builds this supplies them, in milliseconds. The driver knows neither, so it
/// does not pull a stored time that is further ahead than one period back in.
///
/// As built here, a pass that removes a full batch is due again at once. One
/// that finds fewer to remove, or loses some of its candidates to a concurrent
/// write, leaves the rest to the next period. [`Self::scanning`] runs whole
/// rounds instead.
pub struct WithRowExpiry<'a> {
    pub jobs: &'a dyn Jobs,
    pub handlers: &'a Handlers,
    pub context_period: NonZeroU64,
    pub message_period: NonZeroU64,
}

impl<'a> WithRowExpiry<'a> {
    /// These jobs with each row expiry job running whole rounds over `pages`,
    /// the physical scan of the storage that `handlers` writes, for a storage
    /// that has one. A round ends at the row that was last when it began, so
    /// rows added behind it wait for the next one. Each pass reads and writes at
    /// most a batch and asks to go on at once, behind what else is due. The
    /// next round is due one period after this one ended. A row that a
    /// concurrent write kept from a pass is met again in the next round.
    ///
    /// The two rounds are held here and nowhere else: build this once for a
    /// timer, as a new one starts again from the first row.
    pub(crate) fn scanning(self, pages: &'a dyn RowExpiryStore) -> impl Jobs + 'a {
        ScannedRowExpiry {
            rows: self,
            pages,
            context: Mutex::default(),
            messages: Mutex::default(),
        }
    }

    fn finished(&self, job: Job, deleted: usize, period: NonZeroU64) -> Result<Ran, JobError> {
        tracing::debug!(?job, deleted, "rows expired");
        // Both steps share one scan and one batch limit.
        self.handlers
            .after_batch(deleted, context_expiry::BATCH_SIZE, period)
    }
}

struct ScannedRowExpiry<'a> {
    rows: WithRowExpiry<'a>,
    pages: &'a dyn RowExpiryStore,
    /// The context round under way, if any.
    context: Mutex<Option<Round>>,
    /// The same for messages.
    messages: Mutex<Option<Round>>,
}

#[async_trait]
impl Jobs for ScannedRowExpiry<'_> {
    async fn run(&self, job: Job) -> Result<Ran, JobError> {
        let Handlers {
            storage,
            caller,
            clock,
            ..
        } = self.rows.handlers;
        let (deleted, more, period) = match job {
            Job::ExpireContext => {
                let mut round = self.context.lock().await;
                let now = clock.now_iso();
                let deleted = context_expiry::expire_scanned(
                    storage.as_ref(),
                    self.pages,
                    caller.clone(),
                    &now,
                    &mut round,
                )
                .await?;
                (deleted, round.is_some(), self.rows.context_period)
            }
            Job::ExpireMessages => {
                let mut round = self.messages.lock().await;
                let now = clock.now_ms();
                let deleted = message_expiry::expire_scanned(
                    storage.as_ref(),
                    self.pages,
                    caller.clone(),
                    now,
                    &mut round,
                )
                .await?;
                (deleted, round.is_some(), self.rows.message_period)
            }
            _ => return self.rows.jobs.run(job).await,
        };
        tracing::debug!(?job, deleted, "rows expired");
        if more {
            return Ok(Ran::Continue);
        }
        let next_due_at = next_due_at(clock.now_ms(), period)
            .ok_or("the next round is past the largest timestamp")?;
        Ok(Ran::Completed { next_due_at })
    }

    async fn look(&self) -> Result<WalSample, JobError> {
        self.rows.look().await
    }

    async fn checkpoint(&self, trigger: CheckpointTrigger) -> Result<i64, JobError> {
        self.rows.checkpoint(trigger).await
    }

    async fn save_due(&self, job: Job, due_at: i64) -> store::Result<()> {
        self.rows.save_due(job, due_at).await
    }
}

#[async_trait]
impl Jobs for WithRowExpiry<'_> {
    async fn run(&self, job: Job) -> Result<Ran, JobError> {
        let Handlers {
            storage,
            caller,
            clock,
            ..
        } = self.handlers;
        let (deleted, period) = match job {
            Job::ExpireContext => {
                let now = clock.now_iso();
                let deleted =
                    context_expiry::expire(storage.as_ref(), caller.clone(), &now).await?;
                (deleted, self.context_period)
            }
            Job::ExpireMessages => {
                let now = clock.now_ms();
                let deleted = message_expiry::expire(storage.as_ref(), caller.clone(), now).await?;
                (deleted, self.message_period)
            }
            _ => return self.jobs.run(job).await,
        };
        self.finished(job, deleted, period)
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
