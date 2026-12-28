//! The seal of an admitted stop as a handle that keeps no runtime alive, for
//! the composer to hold from the end of its build until Stop.

use std::sync::Arc;

use tokio::time::Instant;

impl super::NativeRuntime {
    /// [`Self::seal`] for a caller that holds no reference to the runtime when
    /// its stop is admitted. The handle reaches the runtime weakly: it does
    /// nothing once the runtime is gone. While it runs it does keep the runtime
    /// alive, so it has to have returned before [`Self::stop_admitted`], which
    /// proves the data directory free.
    pub fn stop_seal(&self) -> impl FnOnce(Instant) + Send + 'static {
        let inner = Arc::downgrade(&self.inner);
        move |admitted| {
            if let Some(inner) = inner.upgrade() {
                Self {
                    inner,
                    retained_drain: Default::default(),
                }
                .seal(admitted);
            }
        }
    }
}
