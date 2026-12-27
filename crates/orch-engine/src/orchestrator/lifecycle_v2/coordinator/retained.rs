//! The output of runs whose lease still stands. A registered run keeps its
//! collector in its control. A worker that ended in an error before any finish,
//! with lines that have neither a row nor a gap, leaves its run here, so that
//! expiry and R37 still find them. In memory only: a later daemon holds nothing
//! and writes no gap.
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, atomic::Ordering},
};

use orch_core::store::{StoreError, leases::Lease};

use super::Runtime;
use crate::orchestrator::lifecycle_v2::{
    cancel,
    finish::collector::{Collector, joined},
    start::same_lease,
};

/// By run. Only one run of a task can hold its lease, but the stale entry of an
/// earlier one may remain beside it. Shared with a release that outlives its
/// caller.
pub(super) type LeftRuns = Arc<Mutex<BTreeMap<String, (Lease, Collector)>>>;

// Run by the next join on this thread once it has decided to keep a run, and
// before it does.
#[cfg(test)]
thread_local! {
    pub(super) static JOIN_DECIDED: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        Default::default();
}

/// Remove the entry of exactly `lease`.
fn retire(left: &LeftRuns, lease: &Lease) {
    let mut left = left.lock().unwrap_or_else(|e| e.into_inner());
    if left
        .get(&lease.run)
        .is_some_and(|(held, _)| same_lease(held, lease))
    {
        left.remove(&lease.run);
    }
}

impl Runtime {
    /// Take the control of `task`'s joined worker out of the registry, and keep
    /// its run if it `failed` with output of its own. The move is made under
    /// the registry's lock: no reader finds the run in neither place.
    pub(super) fn unregister(&self, task: &str, failed: bool) {
        let mut cancels = self.cancels.lock().unwrap_or_else(|e| e.into_inner());
        let Some(control) = cancels.remove(task) else {
            return;
        };
        // A finish that took the collector also took the duty to say what
        // became of its lines: a row written here could fall inside its gap.
        if !failed || control.finish_submitted.load(Ordering::Acquire) {
            return;
        }
        let Some((lease, collector)) = control.retained() else {
            return;
        };
        // One decision under one lock: a release marks its run before it takes
        // this lock to retire the entry, so a run it ends is refused here or
        // retired there.
        let mut left = self.left.lock().unwrap_or_else(|e| e.into_inner());
        // A released run has no lease left to store its lines under.
        if !collector.unsettled() || collector.released() {
            return;
        }
        #[cfg(test)]
        if let Some(decided) = JOIN_DECIDED.take() {
            decided();
        }
        // An entry of an earlier lease of this task is dead.
        left.retain(|_, (held, _)| held.task != lease.task);
        left.insert(lease.run.clone(), (lease, collector));
    }

    /// The output left behind under exactly `lease`.
    pub(super) fn left_run(&self, lease: &Lease) -> Option<Collector> {
        self.left
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&lease.run)
            .filter(|(held, _)| same_lease(held, lease))
            .map(|(_, collector)| collector.share())
    }

    /// Find output for this exact lease without scanning other executions.
    pub(in crate::orchestrator::lifecycle_v2) fn agent_stop_collector(
        &self,
        lease: &Lease,
    ) -> Option<Collector> {
        let cancels = self.cancels.lock().unwrap_or_else(|e| e.into_inner());
        cancels
            .get(&lease.task)
            .and_then(|control| control.retained())
            .filter(|(held, _)| same_lease(held, lease))
            .map(|(_, collector)| collector)
            .or_else(|| self.left_run(lease))
    }

    /// Registered and left runs, the registered ones first, read under the
    /// registry's lock.
    pub(in crate::orchestrator::lifecycle_v2) fn retained_runs(&self) -> Vec<(Lease, Collector)> {
        let cancels = self.cancels.lock().unwrap_or_else(|e| e.into_inner());
        let left = self.left.lock().unwrap_or_else(|e| e.into_inner());
        cancels
            .values()
            .filter_map(|control| control.retained())
            .chain(
                left.values()
                    .map(|(lease, collector)| (lease.clone(), collector.share())),
            )
            .collect()
    }

    /// The hold that `shutdown` waits for, refused once it has begun. A release
    /// keeps it until its cut has its end.
    pub(in crate::orchestrator::lifecycle_v2) async fn hold_release(
        &self,
    ) -> orch_core::store::Result<impl Send + 'static> {
        let releasing = self.continuations.releases.clone().read_owned().await;
        // Read under that hold: `shutdown` closes before it waits for it.
        if self.closed.load(Ordering::Acquire) {
            return Err(StoreError::Backend(orch_core::Error::other(
                "the coordinator is stopping".to_owned(),
            )));
        }
        Ok(releasing)
    }

    /// Forget a left run whose lease is known to be gone.
    pub(in crate::orchestrator::lifecycle_v2) fn forget_left(&self, lease: &Lease) {
        retire(&self.left, lease);
    }

    /// Retire only the exact lease the pause task confirmed ended. This
    /// shares the lock used by a worker joining across the release.
    pub(in crate::orchestrator::lifecycle_v2) fn pause_retirement(
        &self,
    ) -> impl Fn(&Lease) + Send + 'static + use<> {
        let left = self.left.clone();
        move |lease| retire(&left, lease)
    }

    /// R37 over `retained` as one owned operation: the release, then the entry
    /// of the lease it ended, and only then `hold`. A caller that stops waiting
    /// withdraws none of the three.
    pub(super) async fn release_retained(
        &self,
        hold: impl Send + 'static,
        cancellation: Arc<cancel::Transaction>,
        request: impl Into<cancel::Order>,
        retained: Option<(Lease, Collector)>,
    ) -> orch_core::store::Result<cancel::Outcome> {
        let order = request.into();
        let left = self.left.clone();
        let nominated = retained
            .as_ref()
            .map(|(lease, collector)| (lease.clone(), collector.share()));
        joined(tokio::spawn(async move {
            let hold = hold;
            let outcome = cancellation.apply_retained(order, retained).await;
            // A cancelled task holds no lease. Behind any other answer the cut
            // ends only on a lease confirmed or read as gone.
            if let Some((lease, collector)) = nominated
                && (matches!(outcome, Ok(cancel::Outcome::Cancelled)) || collector.released())
            {
                retire(&left, &lease);
            }
            drop(hold);
            outcome
        }))
        .await
    }
}
