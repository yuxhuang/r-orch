//! The `context.expire` and `messages.expire` jobs over their built steps.
//! Inactive: nothing in the daemon builds one.

use std::num::NonZeroU64;

use async_trait::async_trait;
use orch_core::store::{
    self,
    expiry::{RowExpiryCursor, RowExpiryStore},
};
use tokio::sync::Mutex;

use super::Handlers;
use crate::maintenance::driver::{CheckpointTrigger, JobError, Jobs, Ran, WalSample};
use crate::maintenance::timer::Job;
use crate::maintenance::{context_expiry, message_expiry};

/// `jobs` with the `context.expire` and `messages.expire` steps, over the
/// storage, project and clock of `handlers`. Every other job and every due-time
/// save stay with `jobs`, which may itself include attention expiry.
///
/// The spec gives both periods "as in 1.0" and names no number, so whoever
/// builds this supplies them, in milliseconds. The driver knows neither, so it
/// does not pull a stored time that is further ahead than one period back in.
///
/// A pass that removes a full batch is due again at once. One that finds fewer
/// to remove, or loses some of its candidates to a concurrent write, leaves the
/// rest to the next period.
pub struct WithRowExpiry<'a> {
    pub jobs: &'a dyn Jobs,
    pub handlers: &'a Handlers,
    pub context_period: NonZeroU64,
    pub message_period: NonZeroU64,
}

impl<'a> WithRowExpiry<'a> {
    /// These jobs with each row expiry pass over one page of `pages`, the
    /// physical scan of the storage that `handlers` writes, for a storage that
    /// has one. A pass reads at most a batch of rows, expired or not, and the
    /// next one goes on from there, so
    /// a round over `n` rows of a family takes `n / 100 + 1` passes. A row that
    /// a concurrent write kept from a pass is met again in the next round.
    ///
    /// The two places are held here and nowhere else: build this once for a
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
    /// Where the next context pass starts; `None` is the first row.
    context: Mutex<Option<RowExpiryCursor>>,
    /// The same for messages.
    messages: Mutex<Option<RowExpiryCursor>>,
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
        let (deleted, period) = match job {
            Job::ExpireContext => {
                let mut cursor = self.context.lock().await;
                let now = clock.now_iso();
                let deleted = context_expiry::expire_scanned(
                    storage.as_ref(),
                    self.pages,
                    caller.clone(),
                    &now,
                    &mut cursor,
                )
                .await?;
                (deleted, self.rows.context_period)
            }
            Job::ExpireMessages => {
                let mut cursor = self.messages.lock().await;
                let now = clock.now_ms();
                let deleted = message_expiry::expire_scanned(
                    storage.as_ref(),
                    self.pages,
                    caller.clone(),
                    now,
                    &mut cursor,
                )
                .await?;
                (deleted, self.rows.message_period)
            }
            _ => return self.rows.jobs.run(job).await,
        };
        self.rows.finished(job, deleted, period)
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
