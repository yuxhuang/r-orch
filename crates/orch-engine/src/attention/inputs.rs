//! Disk-floor observations (R82). The evaluator calls the sampler after
//! sighting its subject, inside the serialization through settlement.
//!
//! Inactive. Only invented probes use this seam.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use orch_core::clock::Clock;
use orch_core::store::{Result, StoreError};
use tokio::sync::Mutex;
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout_at};
use tokio_util::sync::CancellationToken;

use crate::disk_floor::FilesystemSpace;

/// Maximum time to wait for one observation.
pub const SAMPLE_LIMIT: Duration = Duration::from_secs(5);

/// Measure the filesystem containing `path` as in R85. A probe must yield
/// while waiting and stop its work when its future is dropped. In particular
/// it cannot leave a detached blocking filesystem call behind.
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
    flight: Mutex<JoinSet<io::Result<FilesystemSpace>>>,
    retired: CancellationToken,
}

impl DiskInput {
    pub fn new(probe: Arc<dyn DiskProbe>, path: impl Into<PathBuf>) -> Self {
        Self {
            probe,
            path: path.into(),
            flight: Mutex::new(JoinSet::new()),
            retired: CancellationToken::new(),
        }
    }

    /// Permanently stop sampling and join the last probe, if any. If this
    /// waiter is cancelled, another retirement can still join the probe.
    pub async fn retire(&self) {
        self.retired.cancel();
        self.flight.lock().await.shutdown().await;
    }

    /// The sample of [`Evaluator::disk_floor`](super::persist::Evaluator::disk_floor).
    /// A timed-out or cancelled waiter leaves the task here. Its answer is
    /// discarded and a fresh call cannot start until it has finished.
    pub async fn sample(&self, clock: &dyn Clock) -> Result<(FilesystemSpace, i64)> {
        let mut flight = self.flight.try_lock().map_err(|_| outstanding())?;
        if self.retired.is_cancelled() {
            return Err(retired());
        }
        // Reap a previous flight if it finished after its waiter left.
        let _ = flight.try_join_next();
        if !flight.is_empty() {
            return Err(outstanding());
        }

        let deadline = Instant::now() + SAMPLE_LIMIT;
        let probe = self.probe.clone();
        let path = self.path.clone();
        flight.spawn(async move { probe.space(&path).await });
        let measured = tokio::select! {
            biased;
            _ = self.retired.cancelled() => return Err(retired()),
            result = timeout_at(deadline, flight.join_next()) => result,
        };
        let measured = measured
            .map_err(|_| timed_out())?
            .expect("one probe was spawned");
        if Instant::now() >= deadline {
            // The timer may observe a ready probe and deadline in the same poll.
            return Err(timed_out());
        }

        let space = measured
            .map_err(io::Error::other)
            .and_then(|result| result)
            .map_err(|error| {
                unsampled(format!(
                    "disk measurement of {} failed: {error}",
                    self.path.display()
                ))
            })?;
        Ok((space, clock.now_ms()))
    }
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
