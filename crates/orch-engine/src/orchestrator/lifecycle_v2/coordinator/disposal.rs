//! Live custody of an already-settled finish's workspace removal.
use super::{Dependencies, Error, Owner, Result, StoreError};
use crate::orchestrator::lifecycle_v2::{
    completion::{Effects, cleanup},
    read_open::{self, Window},
};
use orch_core::store::{intents::Intent, leases::Lease};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, atomic::AtomicBool},
    time::Duration,
};
use tokio::sync::{Mutex as AsyncMutex, Notify, OwnedMutexGuard};
use tokio_util::sync::CancellationToken;

const ATTEMPTS: usize = 3;
const RETRY_DELAY: Duration = Duration::from_millis(100);

pub(super) struct PendingDisposal {
    lease: Lease,
    effects: Effects,
    intent: Intent,
    ack_pending: bool,
    removed: AtomicBool,
    wake: Notify,
    attempt_owner: Arc<AsyncMutex<()>>,
}

impl PendingDisposal {
    pub(super) fn new(lease: Lease, effects: Effects, intent: Intent, ack_pending: bool) -> Self {
        Self {
            lease,
            effects,
            intent,
            ack_pending,
            removed: AtomicBool::new(false),
            wake: Notify::new(),
            attempt_owner: Arc::new(AsyncMutex::new(())),
        }
    }

    async fn attempt(
        &self,
        deps: &Dependencies,
        finish: &Owner,
        window: &mut Window,
        stopping: &CancellationToken,
    ) -> Result<()> {
        if self.ack_pending {
            finish
                .acknowledge_workspace_finish(&self.lease.run, self.intent.id)
                .await
                .map_err(|failure| Error::Finish {
                    failure,
                    primary: None,
                })?;
        }
        let view = read_open::open(
            deps.storage.as_ref(),
            &deps.caller,
            "intent",
            window,
            stopping,
            None,
        )
        .await
        .map_err(StoreError::from)?
        .view;
        let actual = view
            .read_intent(self.intent.id)
            .await?
            .ok_or(StoreError::StaleEpoch)?;
        drop(view);
        if actual == self.intent {
            cleanup(
                deps,
                &self.lease,
                &self.effects,
                self.intent.clone(),
                (window, stopping),
                &self.removed,
                || {
                    let cutoff = finish.shutdown_cutoff();
                    if stopping.is_cancelled()
                        || cutoff.is_some_and(|end| tokio::time::Instant::now() >= end)
                    {
                        Err(Error::Stopped)
                    } else {
                        Ok(cutoff.is_some())
                    }
                },
            )
            .await?;
        } else if actual.done_at.is_none()
            || actual.created_at != self.intent.created_at
            || actual.payload != self.intent.payload
            || actual.id != self.intent.id
        {
            return Err(StoreError::StaleEpoch.into());
        }
        finish
            .forget_workspace_intent(&self.lease.run, self.intent.id)
            .await;
        Ok(())
    }
}

pub(super) struct Resolution {
    pending: Arc<PendingDisposal>,
    _owner: OwnedMutexGuard<()>,
}

#[derive(Default)]
pub(super) struct Disposals {
    pending: Mutex<BTreeMap<String, Arc<PendingDisposal>>>,
    stopping: CancellationToken,
}

impl Disposals {
    pub(super) fn pending(&self) -> bool {
        self.len() != 0
    }

    pub(super) fn len(&self) -> usize {
        self.pending.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    pub(super) fn contains_task(&self, task: &str) -> bool {
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .any(|pending| pending.lease.task == task)
    }

    #[cfg(test)]
    pub(in crate::orchestrator::lifecycle_v2::coordinator) fn holds(
        &self,
        lease: &Lease,
        intent: &Intent,
    ) -> bool {
        self.pending
            .lock()
            .unwrap()
            .get(&lease.run)
            .is_some_and(|pending| pending.lease == *lease && pending.intent == *intent)
    }

    pub(super) fn reserve(&self, run: &str, intent: u64) -> Result<Resolution> {
        let registry = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        let pending = registry
            .get(run)
            .filter(|pending| pending.intent.id == intent)
            .ok_or(StoreError::StaleEpoch)?;
        let owner = pending
            .attempt_owner
            .clone()
            .try_lock_owned()
            .map_err(|_| Error::Stopped)?;
        Ok(Resolution {
            pending: pending.clone(),
            _owner: owner,
        })
    }

    pub(super) async fn resolve(
        &self,
        deps: &Dependencies,
        finish: &Owner,
        resolution: Resolution,
    ) -> Result<()> {
        let window = &mut Window::default();
        self.attempt(deps, finish, &resolution.pending, window)
            .await
    }

    async fn attempt(
        &self,
        deps: &Dependencies,
        finish: &Owner,
        pending: &PendingDisposal,
        window: &mut Window,
    ) -> Result<()> {
        if self.stopping.is_cancelled() || finish.writer_closed() {
            return Err(Error::Stopped);
        }
        pending
            .attempt(deps, finish, window, &self.stopping)
            .await?;
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&pending.lease.run);
        Ok(())
    }

    pub(super) fn offer(&self, run: &str) {
        if let Some(pending) = self
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(run)
        {
            pending.wake.notify_one();
        }
    }

    pub(super) fn stop(&self) {
        self.stopping.cancel();
    }

    /// The coordinator's serial permit spans this call. No other coordinator
    /// admission can consume the ticket or reallocate the task while it retries.
    pub(super) async fn run(
        &self,
        deps: &Dependencies,
        finish: &Owner,
        pending: PendingDisposal,
    ) -> Result<()> {
        let pending = Arc::new(pending);
        let run = pending.lease.run.clone();
        let _owner = pending.attempt_owner.lock().await;
        {
            use std::collections::btree_map::Entry;
            let mut registry = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            match registry.entry(run.clone()) {
                Entry::Occupied(_) => return Err(StoreError::StaleEpoch.into()),
                Entry::Vacant(entry) => {
                    entry.insert(pending.clone());
                }
            }
        }
        // One retry window for this disposal's opens, not one per attempt.
        let mut window = Window::default();
        for attempt in 1..=ATTEMPTS {
            match self.attempt(deps, finish, &pending, &mut window).await {
                Ok(()) => return Ok(()),
                Err(error)
                    if attempt == ATTEMPTS
                        || matches!(
                            error,
                            Error::Stopped | Error::Store(StoreError::StaleEpoch)
                        ) =>
                {
                    return Err(error);
                }
                Err(_) => {}
            }
            tokio::select! {
                biased;
                _ = self.stopping.cancelled() => return Err(Error::Stopped),
                _ = pending.wake.notified() => {},
                _ = tokio::time::sleep(RETRY_DELAY) => {},
            }
        }
        unreachable!("the final attempt returns")
    }
}
