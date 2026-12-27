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
use orch_engine::disk_floor::{FilesystemSpace, floor_bytes};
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum Shortage {
    /// A filesystem is under its floor.
    #[error("free disk space is below the floor")]
    BelowFloor,
    /// A filesystem could not be measured, so nothing is known to be free.
    #[error("free disk space cannot be measured")]
    Unmeasured,
}

impl Shortage {
    /// The public refusal after absence of effects or rollback is proven.
    pub(crate) fn error(self) -> ErrorBody {
        let code = match self {
            Self::BelowFloor => ErrorCode::QuotaExceeded,
            Self::Unmeasured => ErrorCode::General,
        };
        ErrorBody::new(code, &self.to_string(), Execution::NotExecuted)
    }

    /// Carry the typed refusal through the storage port's error channel.
    pub(crate) fn into_store_error(self) -> StoreError {
        StoreError::Backend(orch_core::Error::Io {
            context: self.to_string(),
            path: None,
            source: std::io::Error::other(self),
        })
    }

    pub(crate) fn from_store_error(error: &StoreError) -> Option<Self> {
        let StoreError::Backend(orch_core::Error::Io { source, .. }) = error else {
            return None;
        };
        source.get_ref()?.downcast_ref::<Self>().copied()
    }
}

/// One new observation of the data directory's filesystem, then of the served
/// project's workspaces, each through the daemon's trusted `sample`.
pub(crate) async fn measure(
    project: &str,
    mut sample: impl AsyncFnMut(DiskSubject) -> Result<FilesystemSpace, StoreError>,
) -> Result<(), Shortage> {
    let data = sample(DiskSubject::DataDirectory).await;
    let workspaces = sample(DiskSubject::ProjectWorkspaces {
        project: project.to_owned(),
    })
    .await;
    let classifications = [data, workspaces].map(|observation| match observation {
        Ok(space) if space.available_bytes < floor_bytes(space.total_bytes) => {
            Err(Shortage::BelowFloor)
        }
        Ok(_) => Ok(()),
        Err(_) => Err(Shortage::Unmeasured),
    });
    if classifications.contains(&Err(Shortage::BelowFloor)) {
        return Err(Shortage::BelowFloor);
    }
    classifications.into_iter().collect()
}

#[cfg(test)]
mod tests;
