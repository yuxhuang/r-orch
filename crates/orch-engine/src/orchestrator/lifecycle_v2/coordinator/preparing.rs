//! #935: after the committed claim, the start's two pre-launch snapshot opens
//! go again when the port refuses them as `overloaded`, on #981's pacing and
//! window. Every other answer ends the start as before.
use super::{Authority, CancellationToken, StartError, start};
use crate::orchestrator::lifecycle_v2::read_open::{self, OpenError, Window};
use orch_core::store::{Caller, ReadSnapshot, Storage, StoreError, leases::Lease};
use std::future::Future;
use tokio::{
    sync::watch,
    time::{Instant, timeout_at},
};

impl From<OpenError> for StartError {
    fn from(error: OpenError) -> Self {
        match error {
            OpenError::Cancelled(_) => Self::Cancelled,
            OpenError::Stopped(_) => Self::ReleaseRefused,
            OpenError::Failed(error) => error.into(),
        }
    }
}

/// The claim of a start that has no child yet: what a snapshot open needs to
/// wait out a refusal.
pub(in crate::orchestrator::lifecycle_v2) struct Claimed<'a> {
    pub(super) storage: &'a dyn Storage,
    pub(super) caller: &'a Caller,
    pub(super) lease: &'a Lease,
    pub(super) cancellation: &'a CancellationToken,
    pub(super) authority: Option<&'a Authority>,
    /// Completions waiting for the gate this start holds.
    pub(super) waiting: &'a watch::Sender<usize>,
}

impl Claimed<'_> {
    /// Open one snapshot, again after each refused open. A snapshot that was
    /// waited for is used only while it still holds the claim's exact lease,
    /// inside the window, and with no cancellation or stop.
    pub(in crate::orchestrator::lifecycle_v2) async fn snapshot(
        &self,
        site: &'static str,
    ) -> Result<Box<dyn ReadSnapshot>, StartError> {
        let opened = read_open::open(
            self.storage,
            self.caller,
            site,
            &mut Window::yielding(self.waiting.subscribe()),
            self.cancellation,
            self.authority,
        )
        .await?;
        let Some(until) = opened.until else {
            return Ok(opened.view);
        };
        let held = within(until, opened.view.read_lease(&self.lease.task)).await?;
        if !held.is_some_and(|current| start::same_lease(&current, self.lease)) {
            return Err(StoreError::StaleEpoch.into());
        }
        if self.cancellation.is_cancelled() {
            return Err(StartError::Cancelled);
        }
        if self
            .authority
            .is_some_and(|authority| authority.sample().is_err())
        {
            return Err(StartError::ReleaseRefused);
        }
        Ok(opened.view)
    }
}

/// Check a view that was waited for, inside its window. A check that answers
/// late is as refused as one that never answers.
pub(in crate::orchestrator::lifecycle_v2) async fn within<T>(
    until: Instant,
    check: impl Future<Output = orch_core::store::Result<T>>,
) -> Result<T, StartError> {
    match timeout_at(until, check).await {
        Ok(answer) if Instant::now() < until => Ok(answer?),
        _ => Err(StartError::Store(StoreError::Backend(
            orch_core::Error::other("overloaded"),
        ))),
    }
}
