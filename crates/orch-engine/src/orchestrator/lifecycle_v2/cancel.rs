//! Inactive R37 cancellation of a task, with or without a run lease. It signals
//! nothing: a recorded process is stopped by the `process.stop` intent that the
//! same transaction writes, which R28 replays after the commit.
use std::sync::Arc;

use orch_core::{
    clock::{Clock, iso_from_epoch_ms},
    store::{
        Caller, Entity, EntityKind, Lane, Record, Revision, Storage, StorageExt, StoreError,
        UnitOfWork,
        intents::IntentPayload,
        leases::Lease,
        request_keys::{KeyCheck, RequestScope},
    },
};
use orch_domain::{AgentStatus, RunStatus, TaskStatus, can_transition};

use super::super::claim_v2;
use super::{
    finish::collector::{Collector, Cut, joined, standing_leases},
    start::same_lease,
};
use crate::container::{held_launch::request_hash, restart_authority::Authority};

const OP: &str = "task.cancel";

#[derive(Debug, Clone)]
pub(crate) struct Request {
    pub(crate) task: String,
    pub(crate) revision: Revision,
    pub(crate) key: String,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Cancelled,
    Replay,
    KeyConflict,
    ActiveExecution,
    NotCancellable,
    RecoveryPending,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error(transparent)]
    Admission(super::assembly::Error),
    #[error(transparent)]
    Store(#[from] StoreError),
}

pub(super) struct Transaction {
    authority: Arc<Authority>,
    caller: Caller,
    clock: Arc<dyn Clock>,
    /// Ends the next retained cancel after its settlement and before its
    /// release, where a crash would.
    #[cfg(test)]
    pub(super) interrupt: std::sync::atomic::AtomicBool,
    /// Holds the next release inside its admitted write.
    #[cfg(test)]
    pub(super) admitted: std::sync::Mutex<Option<Admitted>>,
    /// Signals when the original answer has reached survivor readback.
    #[cfg(test)]
    pub(super) readback_started: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
}

/// Told when the release is running, and waited for before it goes on.
#[cfg(test)]
type Admitted = (
    tokio::sync::oneshot::Sender<()>,
    std::sync::mpsc::Receiver<()>,
);

impl Transaction {
    pub(super) fn new(authority: Arc<Authority>, caller: Caller, clock: Arc<dyn Clock>) -> Self {
        Self {
            authority,
            caller,
            clock,
            #[cfg(test)]
            interrupt: Default::default(),
            #[cfg(test)]
            admitted: Default::default(),
            #[cfg(test)]
            readback_started: Default::default(),
        }
    }

    pub(super) async fn apply(&self, request: Request) -> Result<Outcome, StoreError> {
        self.authority.sample()?;
        let storage = self.authority.storage(&self.caller)?;
        self.commit_retained(storage.as_ref(), request, None).await
    }

    /// [`Self::apply_retained`] in a task of its own, which keeps `hold` until
    /// the cut has its end: a caller that stops waiting withdraws nothing and
    /// opens no intake.
    pub(super) async fn apply_owned(
        self: Arc<Self>,
        hold: impl Send + 'static,
        request: Request,
        retained: Option<(Lease, Collector)>,
    ) -> Result<Outcome, StoreError> {
        joined(tokio::spawn(async move {
            let _hold = hold;
            self.apply_retained(request, retained).await
        }))
        .await
    }

    /// R37 over a run whose output is still in memory, in the order of E534:
    /// seal, confirmed settlement, release. A settlement that storage does not
    /// confirm fails the cancel and releases nothing.
    pub(super) async fn apply_retained(
        &self,
        request: Request,
        retained: Option<(Lease, Collector)>,
    ) -> Result<Outcome, StoreError> {
        let Some((lease, collector)) = retained else {
            return self.apply(request).await;
        };
        self.authority.sample()?;
        let storage = self.authority.storage(&self.caller)?;
        // Only a request that would end exactly this run may cut it.
        if !self
            .would_end(storage.as_ref(), &request, lease.clone())
            .await?
        {
            let outcome = self
                .commit_retained(storage.as_ref(), request, Some((lease.clone(), None)))
                .await;
            if let Some(cut) = collector.pending_cut() {
                self.end_cut(storage.as_ref(), lease, cut, &outcome).await;
            }
            return outcome;
        }
        let cut = collector.cut();
        let outcome = async {
            collector
                .settle(storage.clone(), &self.caller, &lease)
                .await?;
            #[cfg(test)]
            if self
                .interrupt
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                return Err(StoreError::Backend(orch_core::Error::other(
                    "interrupted before release".to_owned(),
                )));
            }
            self.commit_retained(
                storage.as_ref(),
                request,
                Some((lease.clone(), Some(collector.share()))),
            )
            .await
        }
        .await;
        self.end_cut(storage.as_ref(), lease, cut, &outcome).await;
        outcome
    }

    async fn end_cut(
        &self,
        storage: &dyn Storage,
        lease: Lease,
        cut: Cut,
        outcome: &Result<Outcome, StoreError>,
    ) {
        if matches!(outcome, Ok(Outcome::Cancelled)) {
            cut.release();
        } else {
            // The cut follows what storage holds, not what this call heard: a
            // release whose reply was lost has still ended the lease.
            #[cfg(test)]
            if let Some(started) = self.readback_started.lock().unwrap().take() {
                let _ = started.send(());
            }
            match standing_leases(storage, self.caller.clone(), vec![lease]).await {
                Ok(standing) if standing[0] => cut.give_up(),
                Ok(_) => cut.release(),
                // Unavailable readback leaves both counts behind the cut.
                Err(_) => {}
            }
        }
    }

    /// Whether `request` would release `lease` now. It reads in a unit of its
    /// own, because only a unit answers for a request key, and writes nothing.
    async fn would_end(
        &self,
        storage: &dyn Storage,
        request: &Request,
        lease: Lease,
    ) -> Result<bool, StoreError> {
        let scope = RequestScope::of(&self.caller, &request.key)?;
        let hash = hash_of(request)?;
        let now = self.clock.now_ms();
        let session = self.authority.session.clone();
        let request = request.clone();
        storage
            .transaction(self.caller.clone(), Lane::Entities, move |unit| {
                if unit.get_restart_session()?.as_ref() != Some(&session)
                    || !matches!(
                        unit.check_request_key(&scope, OP, &hash, now)?,
                        KeyCheck::New
                    )
                {
                    return Ok(false);
                }
                let row =
                    claim_v2::selected(unit, EntityKind::Task, &request.task, request.revision)?;
                let Entity::Task(task) = row.entity else {
                    return Err(StoreError::Unrepresentable);
                };
                if task.status != TaskStatus::InProgress
                    || !can_transition(task.status, TaskStatus::Cancelled)
                {
                    return Ok(false);
                }
                let Some(current) = unit.get_lease(&request.task)? else {
                    return Ok(false);
                };
                Ok(same_lease(&current, &lease) && Execution::of(unit, current)?.is_some())
            })
            .await
    }

    #[cfg(test)]
    async fn commit(&self, storage: &dyn Storage, request: Request) -> Result<Outcome, StoreError> {
        self.commit_retained(storage, request, None).await
    }

    async fn commit_retained(
        &self,
        storage: &dyn Storage,
        request: Request,
        retained: Option<(Lease, Option<Collector>)>,
    ) -> Result<Outcome, StoreError> {
        let scope = RequestScope::of(&self.caller, &request.key)?;
        let hash = hash_of(&request)?;
        let now = self.clock.now_ms();
        let session = self.authority.session.clone();
        #[cfg(test)]
        let admitted = self.admitted.lock().unwrap().take();
        storage
            .transaction(self.caller.clone(), Lane::Entities, move |unit| {
                #[cfg(test)]
                if let Some((reached, proceed)) = admitted {
                    let _ = reached.send(());
                    let _ = proceed.recv_timeout(std::time::Duration::from_secs(10));
                }
                if unit.get_restart_session()?.as_ref() != Some(&session) {
                    return Err(StoreError::StaleEpoch);
                }
                match unit.check_request_key(&scope, OP, &hash, now)? {
                    KeyCheck::Replay(_) | KeyCheck::ReplayWithoutResult => {
                        return Ok(Outcome::Replay);
                    }
                    KeyCheck::Mismatch => return Ok(Outcome::KeyConflict),
                    KeyCheck::New => {}
                }

                let row =
                    claim_v2::selected(unit, EntityKind::Task, &request.task, request.revision)?;
                let Entity::Task(mut task) = row.entity else {
                    return Err(StoreError::Unrepresentable);
                };
                // Expiry does not end a lease, so an expired one still names
                // the run to end. A running task without a lease, a lease
                // without a running task, and rows that disagree are custody
                // that recovery or the run's supervisor settles.
                let running = task.status == TaskStatus::InProgress;
                let current = unit.get_lease(&request.task)?;
                if let Some((expected, collector)) = &retained
                    && (current
                        .as_ref()
                        .is_some_and(|lease| !same_lease(lease, expected))
                        || (collector.is_some() && current.is_none()))
                {
                    return Err(StoreError::StaleEpoch);
                }
                let execution = match current {
                    Some(lease) if running => match Execution::of(unit, lease)? {
                        Some(execution) => Some(execution),
                        None => return Ok(Outcome::ActiveExecution),
                    },
                    None if !running => None,
                    _ => return Ok(Outcome::ActiveExecution),
                };
                if !can_transition(task.status, TaskStatus::Cancelled) {
                    return Ok(Outcome::NotCancellable);
                }

                if let (Some(execution), Some((_, collector))) = (&execution, retained) {
                    let collector = collector.ok_or(StoreError::StaleEpoch)?;
                    collector.sample_release(unit, &execution.lease.run)?;
                }
                task.status = TaskStatus::Cancelled;
                task.updated_at = iso_from_epoch_ms(now);
                unit.update(Entity::Task(task), row.revision)?;
                unit.delete_retry(&request.task)?;
                if let Some(execution) = execution {
                    execution.end(unit, now)?;
                }
                unit.store_request_key(&scope, OP, &hash, "cancelled", now)?;
                Ok(Outcome::Cancelled)
            })
            .await
    }
}

fn hash_of(request: &Request) -> Result<String, StoreError> {
    let body = serde_json::to_vec(&(&request.task, request.revision))
        .map_err(|_| StoreError::Unrepresentable)?;
    Ok(request_hash(&body))
}

/// The one execution a task's lease stands for, as its run and its agent agree.
/// R38's pause settles the tasks it cancels the same way.
pub(super) struct Execution {
    lease: Lease,
    run: Record,
    agent: Record,
}

impl Execution {
    pub(super) fn of(unit: &dyn UnitOfWork, lease: Lease) -> Result<Option<Self>, StoreError> {
        let (Some(run), Some(agent)) = (
            unit.get(EntityKind::Run, &lease.run)?,
            unit.get(EntityKind::Agent, &lease.agent)?,
        ) else {
            return Ok(None);
        };
        let (Entity::Run(stored), Entity::Agent(bound)) = (&run.entity, &agent.entity) else {
            return Err(StoreError::Unrepresentable);
        };
        // A running process without a recorded PID could never be stopped.
        let live = match stored.status {
            RunStatus::Preparing => true,
            RunStatus::Running => stored.pid.is_some(),
            _ => false,
        };
        let agreed = stored.task_id == lease.task
            && stored.agent_id == lease.agent
            && bound.current_task.as_deref() == Some(lease.task.as_str());
        Ok((live && agreed).then_some(Self { lease, run, agent }))
    }

    pub(super) fn lease(&self) -> &Lease {
        &self.lease
    }

    /// End the run, free the agent and release the lease. No workspace removal
    /// is asked for: the directory stays.
    pub(super) fn end(self, unit: &mut dyn UnitOfWork, now: i64) -> Result<(), StoreError> {
        let (Entity::Run(mut run), Entity::Agent(mut agent)) = (self.run.entity, self.agent.entity)
        else {
            return Err(StoreError::Unrepresentable);
        };
        run.status = RunStatus::Cancelled;
        run.finished_at = Some(iso_from_epoch_ms(now));
        // A start that recorded no PID aborts its own held child once the
        // lease is gone, and replay could never complete a stop for it.
        let recorded = run.pid.is_some();
        let id = run.id.clone();
        unit.update(Entity::Run(run), self.run.revision)?;
        agent.status = AgentStatus::Idle;
        agent.current_task = None;
        unit.update(Entity::Agent(agent), self.agent.revision)?;
        if recorded {
            // The port takes the intent only while the lease still names it.
            unit.add_intent(&IntentPayload::ProcessStop { run: id }, now)?;
        }
        unit.release_lease(&self.lease.task, &self.lease.lineage, self.lease.epoch)?;
        Ok(())
    }
}

#[cfg(test)]
mod assembled;
#[cfg(test)]
mod tests;
