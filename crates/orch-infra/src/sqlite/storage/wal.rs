//! The write-ahead-log port over this storage (`orch_core::store::wal`). It schedules
//! nothing: the calls are made by whoever holds the port.
use super::*;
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
