//! The **inactive** execution of `db.backup` behind [`DbBackupBinding`] (T23,
//! R75): nothing registers the operation and no connection reaches this. It has
//! no wire frame: the catalogue names `db.backup` and gives it no arguments or
//! result yet.

use orch_infra::sqlite::{BackupRefusal, BackupRefused, DeletionExclusion, SqliteStorage};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};

use super::DbBackupBinding;
use crate::ops::OpContext;
use crate::ops::authorization::refusal;

#[cfg(all(test, target_os = "linux"))]
mod tests;

impl DbBackupBinding {
    /// Makes one backup of the served `project` and answers with the name of
    /// the new directory below `backups/`. A refused call reaches no storage.
    ///
    /// `exclusion` is the one that blob deletion takes, and `generation` the
    /// stored id of the locked data directory. The copy blocks, so it runs on a
    /// blocking thread: dropping this future does not end it, and closing the
    /// storage waits until it has settled.
    pub(crate) async fn run(
        &self,
        project: &str,
        connection: &OpContext,
        storage: &SqliteStorage,
        exclusion: &DeletionExclusion,
        generation: &str,
    ) -> Result<String, ErrorBody> {
        let copy = self.admit(project, connection, |authority| {
            let (storage, caller) = (storage.clone(), authority.caller.clone());
            let (exclusion, generation) = (exclusion.clone(), generation.to_owned());
            tokio::task::spawn_blocking(move || storage.backup(caller, &exclusion, &generation))
        })?;
        copy.await
            .map_err(|_| {
                ErrorBody::new(
                    ErrorCode::General,
                    "db.backup ended without a result",
                    Execution::Unknown,
                )
            })?
            .map_err(backup_error)
    }
}

/// `not_executed` only where nothing of the attempt remains.
fn backup_error(refused: BackupRefused) -> ErrorBody {
    let BackupRefused { why, left } = refused;
    let code = match why {
        BackupRefusal::NotOwner => return refusal(),
        BackupRefusal::Space { .. } => ErrorCode::QuotaExceeded,
        BackupRefusal::Unavailable => ErrorCode::StorageUnavailable,
        BackupRefusal::Generation
        | BackupRefusal::Project
        | BackupRefusal::Naming { .. }
        | BackupRefusal::Measurement
        | BackupRefusal::Calculation
        | BackupRefusal::Parent(_)
        | BackupRefusal::Failed => ErrorCode::General,
    };
    match left {
        None => ErrorBody::new(code, &why.to_string(), Execution::NotExecuted),
        Some(directory) => ErrorBody::new(
            code,
            &format!("{why}; removal of backups/{directory} is unconfirmed"),
            Execution::Unknown,
        ),
    }
}
