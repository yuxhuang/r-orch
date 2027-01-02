//! The write-ahead-log port over this storage (`orch_core::store::wal`). It schedules
//! nothing: the calls are made by whoever holds the port.
use super::*;
use crate::sqlite::writer::figures::file_length;
use orch_core::store::wal::{CheckpointCall, CheckpointFacts, WalBacklog, WalFrames, WalStore};

fn busy(error: &SqliteError) -> bool {
    matches!(
        error,
        SqliteError::Sql(rusqlite::Error::SqliteFailure(failure, _))
            if matches!(
                failure.code,
                rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
            )
    )
}

/// The writer's and the log's figures behind `metrics.get` (R126). They are not
/// one instant.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WalFigures {
    /// COMMIT time of the latest transaction known to have committed. `None`:
    /// none has since open.
    pub writer_commit: Option<Duration>,
    /// [`WalBacklog::bytes`].
    pub wal_bytes: Option<u64>,
    /// The log file's length now. `None`: there is no such file, or its length
    /// cannot be read.
    pub wal_file_bytes: Option<u64>,
}

impl SqliteStorage {
    /// Read from memory and the log file's metadata: no snapshot is opened, and
    /// it answers after storage has failed, as [`WalStore::wal_backlog`] does.
    pub fn wal_figures(&self, caller: Caller) -> store::Result<WalFigures> {
        let backlog = self.wal_backlog(caller)?;
        let data = self
            .owner
            .data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let data = port(data.ok_or(SqliteError::WriterClosed))?;
        let figures = WalFigures {
            writer_commit: self.owner.writer.committed_time(),
            wal_bytes: backlog.bytes,
            wal_file_bytes: file_length(data.root()),
        };
        port(self.owner.shared.readable())?;
        Ok(figures)
    }
}

#[async_trait]
impl WalStore for SqliteStorage {
    fn wal_backlog(&self, caller: Caller) -> store::Result<WalBacklog> {
        outbound::owner(&caller)?;
        // Readable after a latch: R140 reports the backlog from memory.
        port(self.owner.shared.readable())?;
        Ok(WalBacklog {
            bytes: self.owner.shared.wal.backlog_bytes(),
            oldest_read: self.owner.shared.active_reads.oldest(),
        })
    }

    async fn checkpoint_wal(&self, caller: Caller) -> store::Result<CheckpointCall> {
        outbound::owner(&caller)?;
        port(self.owner.shared.available())?;
        match self.checkpoint_counted().await {
            Ok((observation, counted)) => Ok(
                match (
                    u64::try_from(observation.log_frames),
                    u64::try_from(observation.checkpointed_frames),
                    counted,
                ) {
                    (Ok(log), Ok(copied), Some(counted)) => {
                        CheckpointCall::Succeeded(CheckpointFacts {
                            before: counted.before,
                            extent: counted.extent,
                            after: WalFrames { log, copied },
                            oldest_read: observation.oldest_read,
                            interrupted_reads: observation.interrupted,
                        })
                    }
                    // SQLite answers -1 where it has no counts to give.
                    _ => CheckpointCall::Failed,
                },
            ),
            // A late admission refusal stays an error. SQLite BUSY/LOCKED below
            // can come from connection setup or from PASSIVE itself.
            Err(
                error @ (SqliteError::WriterClosed
                | SqliteError::StorageUnavailable(_)
                | SqliteError::Memory(_)),
            ) => port(Err(error)),
            Err(error) if busy(&error) => Ok(CheckpointCall::Busy),
            Err(_) => Ok(CheckpointCall::Failed),
        }
    }
}
