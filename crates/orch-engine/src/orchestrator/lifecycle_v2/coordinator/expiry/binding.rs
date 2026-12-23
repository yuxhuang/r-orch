//! Inactive binding of the maintenance driver's lease expiry port to the
//! checked pass of one runtime. The daemon builds none.

use super::Runtime;
use crate::container::restart_authority::ExpiryWriter;
use crate::maintenance::{driver::JobError, handlers::LeaseExpiry};
use async_trait::async_trait;
use futures::FutureExt;
use std::{
    future::Future,
    sync::{Arc, Mutex, PoisonError, atomic::Ordering},
};
use tokio::sync::Mutex as AsyncMutex;
use tokio_util::sync::CancellationToken;

/// What keeps the pass from handing the writer a member read, an expiry row or a
/// completion after a stop. It reads the shared stop itself, so it closes no
/// later than that stop does. Supervised renewals are not behind it. Their
/// traversal reads the same stop before it hands over each member; that is a
/// check, so a stop raised after it does not recall that renewal. The default
/// one observes a stop that nothing raises.
#[derive(Default)]
pub(super) struct Fence {
    stop: CancellationToken,
    hand_off: Mutex<()>,
}

impl Fence {
    pub(super) fn new(stop: CancellationToken) -> Self {
        Self {
            stop,
            hand_off: Mutex::new(()),
        }
    }

    pub(super) fn closed(&self) -> bool {
        self.stop.is_cancelled()
    }

    /// Run `submission` unless the fence is closed. Its first poll is where
    /// storage takes the unit over: an ordinary write is queued then, and a
    /// daemon-owned one goes to an operation that queues and settles it by
    /// itself. `close` takes the lock held over that poll, so nothing is taken
    /// over once it has returned. `None` submitted nothing.
    pub(super) async fn admit<F: Future>(&self, submission: F) -> Option<F::Output> {
        let mut submission = std::pin::pin!(submission);
        let first = {
            let _hand_off = self.hand_off.lock().unwrap_or_else(PoisonError::into_inner);
            if self.closed() {
                return None;
            }
            submission.as_mut().now_or_never()
        };
        Some(match first {
            Some(output) => output,
            None => submission.await,
        })
    }

    pub(super) fn close(&self) {
        let _hand_off = self.hand_off.lock().unwrap_or_else(PoisonError::into_inner);
        self.stop.cancel();
    }
}

/// The single schedule owner's port to this runtime's expiry pass.
pub(super) struct Binding {
    runtime: Arc<Runtime>,
    writer: Arc<AsyncMutex<ExpiryWriter>>,
    fence: Arc<Fence>,
}

impl Binding {
    /// `stop` is the one the driver is run with.
    pub(super) fn new(
        runtime: Arc<Runtime>,
        writer: Arc<AsyncMutex<ExpiryWriter>>,
        stop: CancellationToken,
    ) -> Self {
        Self {
            runtime,
            writer,
            fence: Arc::new(Fence::new(stop)),
        }
    }

    /// Close the runtime's admission and only then raise the shared stop.
    pub(super) fn close(&self) {
        self.runtime.closed.store(true, Ordering::Release);
        self.fence.close();
    }

    /// Wait out the pass already admitted, if there is one. That includes one
    /// whose waiter is gone.
    pub(super) async fn settled(&self) {
        drop(self.runtime.expiry_pass.lock().await);
    }
}

#[async_trait]
impl LeaseExpiry for Binding {
    async fn pass(&self) -> Result<i64, JobError> {
        let pass = self
            .runtime
            .expire_fenced(self.writer.clone(), self.fence.clone())
            .await?;
        Ok(pass.due_at)
    }
}
