//! The disk floor's part of admission (R85, second part), **inactive**: no
//! session reaches it before activation (T24).
//!
//! The operations that add work (spec "Disk floor") are `task.create`,
//! `goal.create`, attachment staging, `db.backup`, `db.export` and
//! `orch import`. The first three are requests and are decided here: task and
//! goal creation by [`crate::ops::protocol3::dispatch_admitted_change`],
//! staging by [`super::session::enter_staging`]. The backup and the export
//! measure inside their own copy, and the import in [`crate::import`].
//!
//! Each entry asks the authorization matrix first, so a refused caller causes no
//! measurement. A measurement reserves no space.

use orch_core::store::StoreError;
use orch_core::store::attention::DiskSubject;
use orch_engine::disk_floor::{FilesystemSpace, below_disk_floor};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::Request;

/// Whether `request` is one of the operations of R85 that add work.
pub(crate) fn adds_work(request: &Request) -> bool {
    matches!(
        request,
        Request::TaskCreate(_) | Request::GoalCreate(_) | Request::AttachmentStageImage(_)
    )
}

/// Why new work is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Shortage {
    /// A filesystem is under its floor.
    BelowFloor,
    /// A filesystem could not be measured, so nothing is known to be free.
    Unmeasured,
}

impl Shortage {
    /// The public refusal, with no path, size or measurement error in it.
    /// `execution` is what the caller can prove.
    pub(crate) fn error(self, execution: Execution) -> ErrorBody {
        let (code, message) = match self {
            Self::BelowFloor => (
                ErrorCode::QuotaExceeded,
                "free disk space is below the floor",
            ),
            Self::Unmeasured => (ErrorCode::General, "free disk space cannot be measured"),
        };
        ErrorBody::new(code, message, execution)
    }
}

/// One new observation of the data directory's filesystem, then of the served
/// project's workspaces, each through the daemon's trusted `sample`.
pub(crate) async fn measure(
    project: &str,
    mut sample: impl AsyncFnMut(DiskSubject) -> Result<FilesystemSpace, StoreError>,
) -> Result<(), Shortage> {
    let data = sample(DiskSubject::DataDirectory)
        .await
        .map_err(|_| Shortage::Unmeasured)?;
    let workspaces = sample(DiskSubject::ProjectWorkspaces {
        project: project.to_owned(),
    })
    .await
    .map_err(|_| Shortage::Unmeasured)?;
    if below_disk_floor(data, workspaces) {
        return Err(Shortage::BelowFloor);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
