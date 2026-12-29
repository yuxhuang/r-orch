//! SQLite binding for the inactive `blobs.sweep` job (R60). Nothing builds it.

use std::sync::Arc;

use async_trait::async_trait;
use orch_core::store::{self, Caller};
use orch_infra::{
    blob::TemporarySweep,
    sqlite::{BlobRetirement, DeletionExclusion, SqliteStorage},
};

use crate::maintenance::handlers::{BlobSweeper, Retirement, Temporaries};

/// The job's storage side over one daemon's SQLite storage. It can retire a
/// registration and leave the pending `blob.delete` intent, but it performs no
/// intent and unlinks no registered object.
///
/// [`WithSweep`] expects one driver to run its passes one at a time, and keeps
/// its cursor only in memory. A pass that is stopped, or whose commit is not
/// acknowledged, is run again from the old cursor or, after a restart, from the
/// head. Both steps are safe to repeat over what did commit.
///
/// [`WithSweep`]: crate::maintenance::handlers::WithSweep
pub(super) struct SqliteBlobSweeper {
    pub(super) storage: Arc<SqliteStorage>,
    /// The daemon's own, the one a backup holds. Both steps take it.
    pub(super) exclusion: DeletionExclusion,
}

#[async_trait]
impl BlobSweeper for SqliteBlobSweeper {
    async fn retire_page(
        &self,
        caller: Caller,
        after: Option<String>,
        now_ms: i64,
    ) -> store::Result<Retirement> {
        let done = self
            .storage
            .retire_blob_page(caller, self.exclusion.clone(), after, now_ms)
            .await?;
        Ok(match done {
            BlobRetirement::Checking => Retirement::Checking,
            BlobRetirement::Restart => Retirement::Restart,
            BlobRetirement::Deferred => Retirement::Deferred,
            BlobRetirement::Page { retired, next } => Retirement::Page { retired, next },
        })
    }

    async fn clear_temporaries(&self, now_ms: i64) -> store::Result<Temporaries> {
        let done = self
            .storage
            .clear_blob_temporaries(self.exclusion.clone(), now_ms)
            .await?;
        Ok(match done {
            TemporarySweep::Deferred => Temporaries::Deferred,
            TemporarySweep::Cleared(cleared) => Temporaries::Cleared(cleared),
        })
    }
}

#[cfg(test)]
#[path = "sweep_tests.rs"]
mod tests;
