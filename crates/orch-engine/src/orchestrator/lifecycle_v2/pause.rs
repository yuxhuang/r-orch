//! Inactive R38 goal pause. One writer transaction pauses the goal and cancels
//! the tasks 1.0's pause cancels, ending the execution each one's lease stands
//! for as R37 does. It signals nothing: a recorded process is stopped by the
//! `process.stop` intent that the same transaction writes, which R28 replays
//! after the commit. A historical run of a cancelled task is left as it is.
use std::sync::Arc;

use orch_core::{
    clock::{Clock, iso_from_epoch_ms},
    store::{
        Caller, Entity, EntityKind, Filter, Lane, PageRequest, Revision, Storage, StorageExt,
        StoreError, UnitOfWork,
        request_keys::{KeyCheck, RequestScope},
    },
};
use orch_domain::{GoalStatus, Task, TaskStatus};

use super::{super::claim_v2, cancel::Execution};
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

impl Transaction {
    pub(super) fn new(authority: Arc<Authority>, caller: Caller, clock: Arc<dyn Clock>) -> Self {
        Self {
            authority,
            caller,
            clock,
        }
    }

    pub(super) async fn apply(&self, request: Request) -> Result<Outcome, StoreError> {
        self.authority.sample()?;
        let storage = self.authority.storage(&self.caller)?;
        self.commit(storage.as_ref(), request).await
    }

    async fn commit(&self, storage: &dyn Storage, request: Request) -> Result<Outcome, StoreError> {
        let scope = RequestScope::of(&self.caller, &request.key)?;
        let body = serde_json::to_vec(&(&request.goal, GoalStatus::Paused, request.revision))
            .map_err(|_| StoreError::Unrepresentable)?;
        let hash = request_hash(&body);
        let now = self.clock.now_ms();
        let session = self.authority.session.clone();
        storage
            .transaction(self.caller.clone(), Lane::Entities, move |unit| {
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
                    claim_v2::selected(unit, EntityKind::Goal, &request.goal, request.revision)?;
                let Entity::Goal(mut goal) = row.entity else {
                    return Err(StoreError::Unrepresentable);
                };
                if !goal.status.can_transition_to(GoalStatus::Paused) {
                    return Ok(Outcome::NotPausable);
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
                            None => return Ok(Outcome::ActiveExecution),
                        }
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
                Ok(Outcome::Paused)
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
mod transactions;
