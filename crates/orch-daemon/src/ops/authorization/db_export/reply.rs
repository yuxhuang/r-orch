//! The **inactive** execution of `db.export` behind [`DbExportBinding`] (T23,
//! R80).

use std::future::Future;
use std::path::PathBuf;

use orch_core::store::Caller;
use orch_engine::NativeReadError;
use orch_infra::sqlite::{ExportBackup, ExportRefusal, ExportRefused, ExportReport};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::v3::db_export::{
    BackupName, BackupState, DbExportArgs, DbExportResult, Publication, Sha256Hex,
};

use super::DbExportBinding;
use crate::ops::OpContext;
use crate::ops::authorization::refusal;

#[cfg(all(test, target_os = "linux"))]
mod tests;

impl DbExportBinding {
    /// Writes the served `project`'s archive to the destination of `args` and
    /// answers with its settlement. A refused call reaches no path or storage.
    ///
    /// The supplied owner takes custody of the admitted work and its inputs.
    pub(crate) async fn run<F>(
        &self,
        project: &str,
        connection: &OpContext,
        args: &DbExportArgs,
        export: impl FnOnce(Caller, PathBuf) -> F,
    ) -> Result<DbExportResult, ErrorBody>
    where
        F: Future<Output = Result<Result<ExportReport, ExportRefused>, NativeReadError>>,
    {
        let archive = self.admit(project, connection, |authority| {
            export(authority.caller.clone(), args.to.as_path().to_owned())
        })?;
        let report = archive
            .await
            .map_err(|error| match error {
                NativeReadError::NotPermitted => refusal(),
                NativeReadError::Stopping => export_error(ExportRefused {
                    why: ExportRefusal::Sealed,
                    backup_removed: true,
                    backup_name: None,
                }),
                NativeReadError::Store(_) => lost_result(),
            })?
            .map_err(export_error)?;
        export_result(report).ok_or_else(lost_result)
    }
}

/// `None` for a report that the wire cannot carry. The archive may stand, so
/// the caller is told that the outcome is unknown.
fn export_result(report: ExportReport) -> Option<DbExportResult> {
    let ExportReport {
        bytes,
        manifest_sha256,
        backup,
    } = report;
    let name = |name| BackupName::try_from(name).ok();
    let (publication, backup) = match backup {
        ExportBackup::Removed => (Publication::Durable, BackupState::Removed { name: () }),
        ExportBackup::CleanupFailed { name: left } => (
            Publication::Durable,
            BackupState::CleanupFailed { name: name(left)? },
        ),
        ExportBackup::Retained { name: kept }
        | ExportBackup::PublicationUnconfirmed { name: kept } => (
            Publication::Unconfirmed,
            BackupState::Retained { name: name(kept)? },
        ),
    };
    Some(DbExportResult {
        publication,
        bytes,
        manifest_sha256: Sha256Hex::try_from(manifest_sha256.to_string()).ok()?,
        backup,
    })
}

fn lost_result() -> ErrorBody {
    ErrorBody::new(
        ErrorCode::General,
        "db.export ended without a result",
        Execution::Unknown,
    )
}

/// `not_executed` only where nothing of the attempt remains.
fn export_error(refused: ExportRefused) -> ErrorBody {
    let ExportRefused {
        why,
        backup_removed,
        backup_name,
    } = refused;
    let code = match why {
        ExportRefusal::NotOwner => return refusal(),
        ExportRefusal::Space { .. } => ErrorCode::QuotaExceeded,
        ExportRefusal::Destination(_) => ErrorCode::InvalidArguments,
        ExportRefusal::Busy => ErrorCode::Overloaded,
        ExportRefusal::Sealed | ExportRefusal::Stopped => ErrorCode::ShuttingDown,
        ExportRefusal::Unavailable => ErrorCode::StorageUnavailable,
        ExportRefusal::Generation
        | ExportRefusal::Project
        | ExportRefusal::Naming { .. }
        | ExportRefusal::Record { .. }
        | ExportRefusal::Unmeasured { .. }
        | ExportRefusal::TooLarge(_)
        | ExportRefusal::Failed => ErrorCode::General,
    };
    if backup_removed {
        return ErrorBody::new(code, &why.to_string(), Execution::NotExecuted);
    }
    let left = match backup_name {
        Some(directory) => format!("backups/{directory}"),
        None => "the temporary backup".into(),
    };
    ErrorBody::new(
        code,
        &format!("{why}; removal of {left} is unconfirmed"),
        Execution::Unknown,
    )
}
