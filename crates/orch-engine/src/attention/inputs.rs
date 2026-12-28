//! Disk-floor observations (R82). The evaluator calls the sampler after
//! sighting its subject, inside the serialization through settlement.
//!
//! The Linux sampler is available for later composition.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use orch_core::clock::Clock;
use orch_core::store::{Result, StoreError, attention::DiskSubject};
use tokio::sync::{Mutex, oneshot};
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout_at};
use tokio_util::sync::CancellationToken;

use crate::disk_floor::FilesystemSpace;

/// Maximum time to wait for one observation.
pub const SAMPLE_LIMIT: Duration = Duration::from_secs(5);

/// Measure the filesystem containing `path` as in R85. Probes yield while
/// waiting and give each request a fresh answer. A probe that performs
/// blocking work must own and bound it: a dropped future discards its
/// answer and the probe refuses overlapping calls on that role until the
/// underlying work has returned and closed its sample handle.
#[async_trait]
pub trait DiskProbe: Send + Sync {
    async fn space(&self, path: &Path) -> io::Result<FilesystemSpace>;
}

/// Owns one probe flight for one subject and evaluator generation. The
/// caller must keep this input alive through retirement, and retire both this
/// input and its evaluator before replacing them.
pub struct DiskInput {
    probe: Arc<dyn DiskProbe>,
    path: PathBuf,
    /// Held by a probe task for as long as its probe runs.
    measuring: Arc<Mutex<()>>,
    /// Probe tasks not yet joined. A sample never holds this while it waits.
    flight: Mutex<JoinSet<()>>,
    retired: CancellationToken,
}

impl DiskInput {
    pub fn new(probe: Arc<dyn DiskProbe>, path: impl Into<PathBuf>) -> Self {
        Self {
            probe,
            path: path.into(),
            measuring: Arc::default(),
            flight: Mutex::new(JoinSet::new()),
            retired: CancellationToken::new(),
        }
    }

    /// Permanently stop sampling and join the last probe, if any. If this
    /// waiter is cancelled, another retirement can still join the probe.
    /// A sample still waiting for its answer need not be polled first.
    /// An owned blocking probe keeps custody of any pending filesystem call.
    pub async fn retire(&self) {
        self.retired.cancel();
        self.flight.lock().await.shutdown().await;
    }

    /// The sample of [`Evaluator::disk_floor`](super::persist::Evaluator::disk_floor).
    /// A timed-out or cancelled waiter leaves the task here. Its answer is
    /// discarded and a fresh call cannot start until the probe has finished.
    pub async fn sample(
        &self,
        clock: &dyn Clock,
        subject: &DiskSubject,
    ) -> Result<(FilesystemSpace, i64)> {
        let (answered, deadline) = {
            let mut flight = self.flight.try_lock().map_err(|_| outstanding())?;
            if self.retired.is_cancelled() {
                return Err(retired());
            }
            // Reap the tasks of earlier flights.
            while flight.try_join_next().is_some() {}
            let measuring = self
                .measuring
                .clone()
                .try_lock_owned()
                .map_err(|_| outstanding())?;

            let deadline = Instant::now() + SAMPLE_LIMIT;
            let probe = self.probe.clone();
            let path = self.path.clone();
            let (answer, answered) = oneshot::channel();
            flight.spawn(async move {
                // Release the input's flight before notifying its waiter.
                // A blocking probe additionally holds its role until the
                // filesystem call has returned, including on cancellation.
                let measured = {
                    let _measuring = measuring;
                    probe.space(&path).await
                };
                // The waiter may be gone. Its answer is then dropped.
                let _ = answer.send(measured);
            });
            (answered, deadline)
        };
        // This future may now be left unpolled for good, so from here on it
        // holds nothing that retirement needs.
        let measured = tokio::select! {
            biased;
            _ = self.retired.cancelled() => return Err(retired()),
            result = timeout_at(deadline, answered) => result,
        };
        let measured = measured.map_err(|_| timed_out())?;
        if Instant::now() >= deadline {
            // The timer may observe a ready probe and deadline in the same poll.
            return Err(timed_out());
        }

        let space = measured
            .ok()
            .and_then(std::result::Result::ok)
            .ok_or_else(|| unavailable(subject))?;
        Ok((space, clock.now_ms()))
    }
}

fn unavailable(subject: &DiskSubject) -> StoreError {
    unsampled(match subject {
        DiskSubject::DataDirectory => "disk measurement unavailable for the data directory",
        DiskSubject::ProjectWorkspaces { .. } => {
            "disk measurement unavailable for project workspaces"
        }
    })
}

fn outstanding() -> StoreError {
    unsampled("the previous disk measurement has not returned")
}

fn retired() -> StoreError {
    unsampled("disk input retired")
}

fn timed_out() -> StoreError {
    unsampled("disk measurement timed out")
}

fn unsampled(why: impl Into<String>) -> StoreError {
    orch_core::Error::other(why).into()
}
