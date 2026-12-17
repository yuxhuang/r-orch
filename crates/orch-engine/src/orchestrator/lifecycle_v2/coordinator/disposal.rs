//! Live custody of an already-settled finish's workspace removal.
use super::super::finish::owner::WorkspaceDisposal;
use super::{Dependencies, Error, Owner, Result, StoreError};
use crate::orchestrator::lifecycle_v2::completion::{Effects, cleanup};
use orch_core::store::{Entity, Record, intents::Intent, leases::Lease};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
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
    attempt: Option<(Record, Record)>,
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
            attempt: None,
            wake: Notify::new(),
            attempt_owner: Arc::new(AsyncMutex::new(())),
        }
    }

    pub(super) fn replay(ticket: WorkspaceDisposal) -> Result<Self> {
        let finished_task = ticket.task.ok_or(StoreError::StaleEpoch)?;
        let (Entity::Run(run), Entity::Task(task)) = (&ticket.run.entity, &finished_task.entity)
        else {
            return Err(StoreError::StaleEpoch.into());
        };
        if run.id != ticket.lease.run
            || run.task_id != ticket.lease.task
            || run.agent_id != ticket.lease.agent
            || task.id != ticket.lease.task
            || task.attempts != run.attempt
        {
            return Err(StoreError::StaleEpoch.into());
        }
        let effects = Effects {
            branch: task.proof.as_ref().and_then(|proof| proof.branch.clone()),
            approved: true,
            remove: true,
        };
        Ok(Self {
            attempt: Some((ticket.run, finished_task)),
            ..Self::new(ticket.lease, effects, ticket.intent, false)
        })
    }

    async fn attempt(&self, deps: &Dependencies, finish: &Owner) -> Result<()> {
        if self.ack_pending {
            finish
                .acknowledge_workspace_finish(&self.lease.run, self.intent.id)
                .await
                .map_err(|failure| Error::Finish {
                    failure,
                    primary: None,
                })?;
        }
        let view = deps.storage.read(deps.caller.clone()).await?;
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
                Some(self.intent.clone()),
                self.attempt.as_ref(),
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
        self.attempt(deps, finish, &resolution.pending).await
    }

    async fn attempt(
        &self,
        deps: &Dependencies,
        finish: &Owner,
        pending: &PendingDisposal,
    ) -> Result<()> {
        if self.stopping.is_cancelled() {
            return Err(Error::Stopped);
        }
        pending.attempt(deps, finish).await?;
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
        for attempt in 1..=ATTEMPTS {
            match self.attempt(deps, finish, &pending).await {
                Ok(()) => return Ok(()),
                Err(error)
                    if attempt == ATTEMPTS
                        || matches!(error, Error::Store(StoreError::StaleEpoch)) =>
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
