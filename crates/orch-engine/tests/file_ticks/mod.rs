//! The file reference's side of the engine's tick seam. The product ticks on
//! SQLite alone; this lets the same scenarios run on both stores.

use std::sync::Arc;

use async_trait::async_trait;
use orch_core::store::retries::RetryCursor;
use orch_core::store::{Caller, CommitEvidence, Lane, ReadSnapshot, Result, Storage, WriteWork};
use orch_engine::scheduler::stored::{RetryDeadline, RetryDeadlinePage, TickSnapshot, TickStore};
use orch_infra::storage::v2::{FileStorage, FileTickSnapshot};

/// A [`FileStorage`] that can be ticked.
pub struct FileTicks(FileStorage);

impl FileTicks {
    pub fn new(root: impl Into<std::path::PathBuf>) -> Self {
        Self(FileStorage::new(root))
    }
}

struct Snapshot(FileTickSnapshot);

#[async_trait]
impl TickSnapshot for Snapshot {
    fn rows(&self) -> &dyn ReadSnapshot {
        self.0.rows()
    }

    async fn retry_deadlines(
        &self,
        after: Option<&RetryCursor>,
        limit: usize,
    ) -> Result<RetryDeadlinePage> {
        let page = self.0.retry_deadlines(after, limit).await?;
        Ok(RetryDeadlinePage {
            rows: page
                .rows
                .into_iter()
                .map(|row| RetryDeadline {
                    task: row.task,
                    due_at: row.due_at,
                })
                .collect(),
            next: page.next,
        })
    }
}

#[async_trait]
impl TickStore for FileTicks {
    async fn tick_snapshot(&self, caller: Caller) -> Result<Box<dyn TickSnapshot>> {
        Ok(Box::new(Snapshot(self.0.read_tick(caller).await?)))
    }
}

#[async_trait]
impl Storage for FileTicks {
    async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>> {
        self.0.read(caller).await
    }

    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> Result<()> {
        self.0.write(caller, lane, work).await
    }

    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> Result<()> {
        self.0
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}
