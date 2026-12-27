//! The **inactive** execution of `db.backup` behind [`DbBackupBinding`] (T23,
//! R75).

use std::future::Future;

use orch_core::store::Caller;
use orch_engine::NativeReadError;
use orch_infra::sqlite::{BackupRefusal, BackupRefused};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::v3::db_export::BackupName;

use super::DbBackupBinding;
use crate::ops::OpContext;
use crate::ops::authorization::refusal;

#[cfg(all(test, target_os = "linux"))]
mod tests;

impl DbBackupBinding {
    /// Makes one backup of the served `project` and answers with the name of
    /// the new directory below `backups/`. A refused call reaches no storage.
    ///
    /// The supplied owner takes custody of the admitted work and its inputs.
    pub(crate) async fn run<F>(
        &self,
        project: &str,
        connection: &OpContext,
        back_up: impl FnOnce(Caller) -> F,
    ) -> Result<BackupName, ErrorBody>
    where
        F: Future<Output = Result<Result<String, BackupRefused>, NativeReadError>>,
    {
        let copy = self.admit(project, connection, |authority| {
            back_up(authority.caller.clone())
        })?;
        let name = copy
            .await
            .map_err(|error| match error {
                NativeReadError::NotPermitted => refusal(),
                NativeReadError::Stopping => backup_error(BackupRefused {
                    why: BackupRefusal::Sealed,
                    left: None,
                }),
                NativeReadError::Store(_) => lost_result(),
            })?
            .map_err(backup_error)?;
        BackupName::try_from(name).map_err(|_| lost_result())
    }
}

fn lost_result() -> ErrorBody {
    ErrorBody::new(
        ErrorCode::General,
        "db.backup ended without a result",
        Execution::Unknown,
    )
}

/// `not_executed` only where nothing of the attempt remains.
fn backup_error(refused: BackupRefused) -> ErrorBody {
    let BackupRefused { why, left } = refused;
    let code = match why {
        BackupRefusal::NotOwner => return refusal(),
        BackupRefusal::Space { .. } => ErrorCode::QuotaExceeded,
        BackupRefusal::Busy => ErrorCode::Overloaded,
        BackupRefusal::Sealed | BackupRefusal::Stopped => ErrorCode::ShuttingDown,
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
