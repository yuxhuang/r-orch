//! The outbound path's drain (#782). Inactive: nothing in production calls it.
//!
//! The lifecycle claim gate already serializes claims, and a retained
//! settlement keeps it after its caller is lost, but `Lifecycle::shutdown`
//! takes no wait of its own on that gate. This is the outbound path's wait, in
//! the shape the coordinator uses for its mail writes and releases: each
//! admitted dispatch read-holds a place, and a drain closes admission, then
//! takes the write side. It cancels nothing.
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use tokio::sync::{OwnedRwLockReadGuard, RwLock};

#[derive(Default)]
pub(super) struct Drain {
    closed: AtomicBool,
    /// The runtime's seal (T24 6.5), which the local route reads too. Unlike
    /// `closed` alone, it also refuses a claim whose place was already given.
    sealed: Arc<AtomicBool>,
    admitted: Arc<RwLock<()>>,
}

/// One admitted dispatch's place, held until its settlement has published.
pub(super) type Place = OwnedRwLockReadGuard<()>;

impl Drain {
    /// A drain that shares the runtime's seal.
    pub(super) fn sharing(sealed: Arc<AtomicBool>) -> Self {
        Self {
            sealed,
            ..Self::default()
        }
    }

    /// A place for a dispatch that holds the claim gate; `None` once a drain
    /// or the seal has closed admission. A dispatch still queued for the gate has no place, so a
    /// drain does not wait for it.
    pub(super) fn admit(&self) -> Option<Place> {
        // Refused only while a drain holds or awaits the write side.
        let place = self.admitted.clone().try_read_owned().ok()?;
        // Read under the place: `drain` closes before it waits for it.
        (!self.closed.load(Ordering::Acquire)).then_some(place)
    }

    /// Closes admission for new places for good. Waits for nothing.
    pub(super) fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }

    /// Sets the seal, then closes. Synchronous, repeatable and final.
    pub(super) fn seal(&self) {
        // In this order: whoever finds admission closed by a seal sees it.
        self.sealed.store(true, Ordering::Release);
        self.close();
    }

    /// The seal, for the final admission of a write this path has yet to make.
    /// The caller holds its place, so a later drain waits for that write.
    pub(super) fn latch(&self) -> Arc<AtomicBool> {
        self.sealed.clone()
    }

    pub(super) fn is_sealed(&self) -> bool {
        self.sealed.load(Ordering::Acquire)
    }

    /// Closes admission for good, then waits for every place already given.
    /// Repeatable; losing this future leaves admission closed.
    pub(super) async fn drain(&self) {
        self.close();
        drop(self.admitted.write().await);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn drain_waits_for_every_place_and_stays_closed_when_its_caller_is_lost() {
        let barrier = Drain::default();
        let first = barrier.admit().unwrap();
        let second = barrier.admit().unwrap();

        let mut lost = Box::pin(barrier.drain());
        assert!(futures::poll!(lost.as_mut()).is_pending());
        assert!(barrier.admit().is_none());
        drop(lost);
        assert!(barrier.admit().is_none(), "a lost drain reopened admission");

        let mut one = Box::pin(barrier.drain());
        let mut two = Box::pin(barrier.drain());
        assert!(futures::poll!(one.as_mut()).is_pending());
        assert!(futures::poll!(two.as_mut()).is_pending());
        drop(first);
        assert!(futures::poll!(one.as_mut()).is_pending());
        assert!(futures::poll!(two.as_mut()).is_pending());
        drop(second);
        one.await;
        two.await;
        assert!(barrier.admit().is_none());
    }

    #[tokio::test]
    async fn seal_is_final_at_once_and_a_drain_still_waits_for_the_places_given_before_it() {
        let shared = Arc::new(AtomicBool::new(false));
        let barrier = Drain::sharing(shared.clone());
        let place = barrier.admit().expect("admission is open");
        let latch = barrier.latch();
        assert!(!barrier.is_sealed() && !latch.load(Ordering::Acquire));

        barrier.seal();
        barrier.seal();
        assert!(barrier.is_sealed() && latch.load(Ordering::Acquire));
        assert!(
            shared.load(Ordering::Acquire),
            "the other route is not sealed"
        );
        assert!(barrier.admit().is_none());

        let mut wait = Box::pin(barrier.drain());
        assert!(futures::poll!(wait.as_mut()).is_pending());
        drop(place);
        wait.await;
        assert!(barrier.admit().is_none());
    }

    #[tokio::test]
    async fn a_drain_alone_is_not_a_seal() {
        let barrier = Drain::default();
        barrier.drain().await;
        assert!(barrier.admit().is_none());
        assert!(!barrier.is_sealed());
    }
}
