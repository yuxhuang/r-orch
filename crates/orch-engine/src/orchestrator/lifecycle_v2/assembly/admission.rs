//! R85 at a local start: one paired observation under the claim gate, before
//! the start takes its final seat. **Inactive**: no composition installs it.

use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;

use crate::attention::inputs::DiskProbe;
use crate::disk_floor::admission::{Floor, observe};

#[cfg(test)]
mod tests;

/// Why the floor refuses a start. No start has failed: nothing was written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refusal {
    Low,
    Unavailable,
}

/// What holds one start back.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Held<T> {
    /// What the route's own fences said once the sample had ended.
    Fence(T),
    Floor(Refusal),
    /// A stop cut the sample short and no fence named it.
    Stopped,
}

/// The trusted directories one runtime measures for its local starts, and the
/// probe that measures them.
pub(crate) struct DiskAdmission {
    probe: Arc<dyn DiskProbe>,
    data: PathBuf,
    workspaces: PathBuf,
}

impl DiskAdmission {
    #[allow(
        dead_code,
        reason = "inactive until a composition owns the paths and the probe"
    )]
    pub(crate) fn new(probe: Arc<dyn DiskProbe>, data: PathBuf, workspaces: PathBuf) -> Self {
        Self {
            probe,
            data,
            workspaces,
        }
    }

    /// Measure both anew and say what holds this start; `None` lets it go on.
    /// The answer reserves no space and is not kept.
    ///
    /// `stopped` cuts the wait short. `fences` is first polled once the sample
    /// has ended either way, and what it says outranks the sample.
    pub(crate) async fn hold<T>(
        &self,
        stopped: impl Future<Output = ()>,
        fences: impl Future<Output = Option<T>>,
    ) -> Option<Held<T>> {
        let sampled = tokio::select! {
            biased;
            () = stopped => None,
            floor = observe(self.probe.as_ref(), &self.data, &self.workspaces) => Some(floor),
        };
        if let Some(fenced) = fences.await {
            return Some(Held::Fence(fenced));
        }
        match sampled {
            None => Some(Held::Stopped),
            Some(Ok(Floor::Clear)) => None,
            Some(Ok(Floor::Below)) => Some(Held::Floor(Refusal::Low)),
            Some(Err(_)) => Some(Held::Floor(Refusal::Unavailable)),
        }
    }
}
