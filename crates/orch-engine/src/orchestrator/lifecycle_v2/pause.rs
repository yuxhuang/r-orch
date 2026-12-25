//! Inactive R38 goal pause. One writer transaction pauses the goal and cancels
//! the tasks 1.0's pause cancels, ending the execution each one's lease stands
//! for as R37 does. It signals nothing: a recorded process is stopped by the
//! `process.stop` intent that the same transaction writes, which R28 replays
//! after the commit. A historical run of a cancelled task is left as it is.
use std::{collections::BTreeMap, sync::Arc};

use orch_core::{
    clock::{Clock, iso_from_epoch_ms},
    store::{
        Caller, Entity, EntityKind, Filter, Lane, PageRequest, Revision, Storage, StorageExt,
        StoreError, UnitOfWork,
        leases::Lease,
        request_keys::{KeyCheck, RequestScope},
    },
};
use orch_domain::{GoalStatus, Task, TaskStatus};

use super::{
    super::claim_v2,
    cancel::Execution,
    finish::collector::{Collector, Cut, joined, standing_leases},
    start::same_lease,
};
use crate::container::{held_launch::request_hash, restart_authority::Authority};

/// The public operation that pauses a goal; it also activates and achieves one,
/// so the target status is part of the hashed body.
const OP: &str = "goal.status";

#[derive(Debug, Clone)]
pub(crate) struct Request {
    pub(crate) goal: String,
    pub(crate) revision: Revision,
    pub(crate) key: String,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Paused,
    Replay,
    KeyConflict,
    ActiveExecution,
    NotPausable,
    RecoveryPending,
}

pub(super) struct Transaction {
    authority: Arc<Authority>,
    caller: Caller,
    clock: Arc<dyn Clock>,
}

// Each roster entry is found by run and fenced by the whole lease identity.
type Retained = BTreeMap<String, (Lease, Collector)>;

enum Phase {
    Preflight,
    Release {
        retained: Arc<Retained>,
        settled: Vec<Lease>,
    },
}

enum Attempt {
    Settle(Vec<Lease>),
    Done(Outcome, Vec<Lease>),
}

impl Attempt {
    fn declined(outcome: Outcome) -> Self {
        Self::Done(outcome, Vec::new())
    }
}

impl Transaction {
    pub(super) fn new(authority: Arc<Authority>, caller: Caller, clock: Arc<dyn Clock>) -> Self {
        Self {
            authority,
            caller,
            clock,
        }
    }

    #[cfg(test)]
    pub(super) async fn apply(&self, request: Request) -> Result<Outcome, StoreError> {
        self.authority.sample()?;
        let storage = self.authority.storage(&self.caller)?;
        self.commit(storage.as_ref(), request).await
    }

    #[cfg(test)]
    async fn commit(&self, storage: &dyn Storage, request: Request) -> Result<Outcome, StoreError> {
        let phase = Phase::Release {
            retained: Arc::default(),
            settled: Vec::new(),
        };
        match self.round(storage, &request, phase).await? {
            Attempt::Done(outcome, _) => Ok(outcome),
            Attempt::Settle(_) => Err(StoreError::Unrepresentable),
        }
    }

    pub(super) async fn apply_owned(
        &self,
        hold: impl Send + 'static,
        request: Request,
        retained: Vec<(Lease, Collector)>,
        retire: impl Fn(&Lease) + Send + 'static,
    ) -> Result<Outcome, StoreError> {
        let pause = Self::new(
            self.authority.clone(),
            self.caller.clone(),
            self.clock.clone(),
        );
        #[cfg(test)]
        let hooks = retention::PAUSE_HOOKS
            .try_with(|hooks| hooks.take())
            .unwrap_or_default();
        let operation = async move {
            let _hold = hold;
            pause.apply_retained(request, retained, retire).await
        };
        #[cfg(test)]
        let operation = retention::PAUSE_HOOKS.scope(std::cell::RefCell::new(hooks), operation);
        joined(tokio::spawn(operation)).await
    }

    async fn apply_retained(
        &self,
        request: Request,
        retained: Vec<(Lease, Collector)>,
        retire: impl Fn(&Lease),
    ) -> Result<Outcome, StoreError> {
        self.authority.sample()?;
        let storage = self.authority.storage(&self.caller)?;
        let mut by_run = Retained::new();
        for (lease, collector) in retained {
            // The registration is authoritative when also found in left runs.
            by_run
                .entry(lease.run.clone())
                .or_insert((lease, collector));
        }
        let retained = Arc::new(by_run);
        let mut cuts = Vec::<(Lease, Cut)>::new();
        let result = async {
            let mut needed = if retained.is_empty() {
                Vec::new()
            } else {
                match self
                    .round(storage.as_ref(), &request, Phase::Preflight)
                    .await?
                {
                    Attempt::Settle(leases) => leases,
                    Attempt::Done(..) => Vec::new(),
                }
            };
            #[cfg(test)]
            retention::run_hook(|hooks| hooks.after_preflight.take()).await;

            loop {
                for lease in needed {
                    if let Some((held, collector)) = retained.get(&lease.run)
                        && same_lease(held, &lease)
                    {
                        cuts.push((lease.clone(), collector.cut()));
                        #[cfg(test)]
                        retention::before_settlement(&lease)?;
                        collector
                            .settle(storage.clone(), &self.caller, &lease)
                            .await?;
                    }
                }
                // The gate prevents the roster from growing. A deferred unit
                // requires at least one cut it has never requested before.
                #[cfg(test)]
                {
                    retention::run_hook(|hooks| hooks.after_settlement.take()).await;
                    retention::before_release()?;
                }
                let phase = Phase::Release {
                    retained: retained.clone(),
                    settled: cuts.iter().map(|(lease, _)| lease.clone()).collect(),
                };
                match self.round(storage.as_ref(), &request, phase).await? {
                    Attempt::Done(outcome, released) => return Ok((outcome, released)),
                    Attempt::Settle(leases) => {
                        #[cfg(test)]
                        retention::run_hook(|hooks| hooks.release_deferred.take()).await;
                        needed = leases;
                    }
                }
            }
        }
        .await;

        if let Ok((Outcome::Paused, released)) = &result {
            cuts.retain_mut(|(lease, cut)| {
                if released.iter().any(|ended| same_lease(ended, lease)) {
                    cut.mark_released();
                    retire(lease);
                    false
                } else {
                    true
                }
            });
        }
        for (lease, collector) in retained.values() {
            if !cuts.iter().any(|(held, _)| same_lease(held, lease))
                && let Some(cut) = collector.pending_cut()
            {
                cuts.push((lease.clone(), cut));
            }
        }
        if !cuts.is_empty() {
            let leases = cuts.iter().map(|(lease, _)| lease.clone()).collect();
            let readback = async {
                #[cfg(test)]
                retention::before_readback()?;
                standing_leases(storage.as_ref(), self.caller.clone(), leases).await
            }
            .await;
            if let Ok(standing) = readback {
                for ((lease, cut), stands) in cuts.into_iter().zip(standing) {
                    if stands {
                        cut.give_up();
                    } else {
                        cut.release();
                        retire(&lease);
                    }
                }
            }
            // An unavailable answer leaves the cuts, and any release samples,
            // in the collectors for the next owner.
        }
        result.map(|(outcome, _)| outcome)
    }

    async fn round(
        &self,
        storage: &dyn Storage,
        request: &Request,
        phase: Phase,
    ) -> Result<Attempt, StoreError> {
        let request = request.clone();
        let scope = RequestScope::of(&self.caller, &request.key)?;
        let body = serde_json::to_vec(&(&request.goal, GoalStatus::Paused, request.revision))
            .map_err(|_| StoreError::Unrepresentable)?;
        let hash = request_hash(&body);
        let now = self.clock.now_ms();
        let session = self.authority.session.clone();
        #[cfg(test)]
        let session = {
            let mut session = session;
            if retention::stale_session() {
                session.sequence += 1;
            }
            session
        };
        storage
            .transaction(self.caller.clone(), Lane::Entities, move |unit| {
                if unit.get_restart_session()?.as_ref() != Some(&session) {
                    return Err(StoreError::StaleEpoch);
                }
                match unit.check_request_key(&scope, OP, &hash, now)? {
                    KeyCheck::Replay(_) | KeyCheck::ReplayWithoutResult => {
                        return Ok(Attempt::declined(Outcome::Replay));
                    }
                    KeyCheck::Mismatch => return Ok(Attempt::declined(Outcome::KeyConflict)),
                    KeyCheck::New => {}
                }

                let row =
                    claim_v2::selected(unit, EntityKind::Goal, &request.goal, request.revision)?;
                let Entity::Goal(mut goal) = row.entity else {
                    return Err(StoreError::Unrepresentable);
                };
                if !goal.status.can_transition_to(GoalStatus::Paused) {
                    return Ok(Attempt::declined(Outcome::NotPausable));
                }
                // 1.0 reads an empty assignee as unassigned.
                let assignee = goal.assignee.clone().filter(|id| !id.is_empty());
                let pending = match &assignee {
                    Some(assignee) => pending_tasks(unit, &request.goal, assignee)?,
                    None => Vec::new(),
                };
                // Expiry does not end a lease, so an expired one still names
                // the run to end. Rows that do not describe one execution are
                // custody that recovery or the run's supervisor settles. Judge
                // every lease before the first write: this callback commits
                // whatever it has staged.
                let mut executions = Vec::new();
                for (task, _) in &pending {
                    if let Some(lease) = unit.get_lease(&task.id)? {
                        match Execution::of(unit, lease)? {
                            Some(execution) => executions.push(execution),
                            None => return Ok(Attempt::declined(Outcome::ActiveExecution)),
                        }
                    }
                }

                let released: Vec<_> = executions.iter().map(|run| run.lease().clone()).collect();
                let Phase::Release { retained, settled } = phase else {
                    return Ok(Attempt::Settle(released));
                };
                let needs_settlement = |lease: &&Lease| {
                    retained
                        .get(&lease.run)
                        .is_some_and(|(held, _)| same_lease(held, lease))
                        && !settled.iter().any(|held| same_lease(held, lease))
                };
                let missing = released
                    .iter()
                    .filter(needs_settlement)
                    .cloned()
                    .collect::<Vec<_>>();
                if !missing.is_empty() {
                    return Ok(Attempt::Settle(missing));
                }
                for lease in &released {
                    if let Some((held, collector)) = retained.get(&lease.run)
                        && same_lease(held, lease)
                    {
                        collector.sample_release(unit, &lease.run)?;
                    }
                }

                let at = iso_from_epoch_ms(now);
                goal.status = GoalStatus::Paused;
                goal.updated_at = Some(at.clone());
                unit.update(Entity::Goal(goal), row.revision)?;
                for (mut task, revision) in pending {
                    let id = task.id.clone();
                    task.status = TaskStatus::Cancelled;
                    task.updated_at = at.clone();
                    unit.update(Entity::Task(task), revision)?;
                    unit.delete_retry(&id)?;
                }
                // Before the autonomy write: an execution updates its agent at
                // the revision read above.
                for execution in executions {
                    execution.end(unit, now)?;
                }
                if let Some(assignee) = &assignee {
                    end_autonomy_after_last_goal(unit, assignee)?;
                }
                unit.store_request_key(&scope, OP, &hash, "paused", now)?;
                Ok(Attempt::Done(Outcome::Paused, released))
            })
            .await
    }
}

/// The tasks 1.0's pause cancels: this goal's `todo` and `retrying` autonomous
/// tasks of its assignee. Every page is read before the first write, so no
/// write moves a row under a cursor.
fn pending_tasks(
    unit: &dyn UnitOfWork,
    goal: &str,
    assignee: &str,
) -> Result<Vec<(Box<Task>, Revision)>, StoreError> {
    let mut pending = Vec::new();
    for status in [TaskStatus::Todo, TaskStatus::Retrying] {
        let filter = Filter::Tasks {
            status: Some(status),
            goal: Some(goal.into()),
        };
        let mut page = PageRequest::default();
        loop {
            let next = unit.list(&filter, &page)?;
            for row in next.items {
                let Entity::Task(task) = row.entity else {
                    return Err(StoreError::Unrepresentable);
                };
                if task.assignee.as_deref() == Some(assignee) && task.is_autonomous() {
                    pending.push((task, row.revision));
                }
            }
            match next.next_cursor {
                Some(cursor) => page.cursor = Some(cursor),
                None => break,
            }
        }
    }
    Ok(pending)
}

/// As 1.0: the assignee stays autonomous while another of its goals is active.
/// A deleted agent, or a peer's, has no row here.
fn end_autonomy_after_last_goal(
    unit: &mut dyn UnitOfWork,
    assignee: &str,
) -> Result<(), StoreError> {
    let filter = Filter::Goals {
        status: Some(GoalStatus::Active),
    };
    let mut page = PageRequest::default();
    loop {
        let next = unit.list(&filter, &page)?;
        if next.items.iter().any(|row| {
            matches!(&row.entity, Entity::Goal(goal) if goal.assignee.as_deref() == Some(assignee))
        }) {
            return Ok(());
        }
        match next.next_cursor {
            Some(cursor) => page.cursor = Some(cursor),
            None => break,
        }
    }
    if let Some(row) = unit.get(EntityKind::Agent, assignee)?
        && let Entity::Agent(mut agent) = row.entity
        && agent.autonomous != Some(false)
    {
        agent.autonomous = Some(false);
        unit.update(Entity::Agent(agent), row.revision)?;
    }
    Ok(())
}

#[cfg(test)]
mod assembled;
#[cfg(test)]
mod retention;
#[cfg(test)]
mod transactions;
