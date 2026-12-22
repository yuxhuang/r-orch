//! Inactive R37 settlement for tasks without a run lease.
use std::sync::Arc;

use orch_core::{
    clock::{Clock, iso_from_epoch_ms},
    store::{
        Caller, Entity, EntityKind, Lane, Revision, StorageExt, StoreError,
        request_keys::{KeyCheck, RequestScope},
    },
};
use orch_domain::{TaskStatus, can_transition};

use super::super::claim_v2;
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
        let scope = RequestScope::of(&self.caller, &request.key)?;
        let body = serde_json::to_vec(&(&request.task, request.revision))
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
                    claim_v2::selected(unit, EntityKind::Task, &request.task, request.revision)?;
                let Entity::Task(mut task) = row.entity else {
                    return Err(StoreError::Unrepresentable);
                };
                // Even an expired lease still belongs to its run. Its finish,
                // recovery and stop authority must be settled by the run owner.
                if task.status == TaskStatus::InProgress || unit.get_lease(&request.task)?.is_some()
                {
                    return Ok(Outcome::ActiveExecution);
                }
                if !can_transition(task.status, TaskStatus::Cancelled) {
                    return Ok(Outcome::NotCancellable);
                }

                task.status = TaskStatus::Cancelled;
                task.updated_at = iso_from_epoch_ms(now);
                unit.update(Entity::Task(task), row.revision)?;
                unit.delete_retry(&request.task)?;
                unit.store_request_key(&scope, OP, &hash, "cancelled", now)?;
                Ok(Outcome::Cancelled)
            })
            .await
    }
}

#[cfg(test)]
mod tests;
