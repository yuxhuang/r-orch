//! Pending starts belong to startup judgment. Reading one grants no launch or
//! release authority, even if the row remains pending across a restart.
use super::{Error, FinishReport, Owner, Result, replay};
use crate::container::restart_authority::{Authority, RenewError};
use orch_core::{
    clock::{Clock, iso_from_epoch_ms},
    process::HeldProcessManager,
    store::{
        Caller, Entity, EntityKind, Revision, Storage, StoreError, UnitOfWork,
        intents::{Intent, IntentPayload, MAX_ROWS},
        leases::{
            Lease,
            restart::{ExecutionIdentity, RestartSession},
        },
    },
};
use orch_domain::{Run, RunStatus};
use std::sync::Arc;

pub(super) struct PendingStarts<'a> {
    authority: &'a Authority,
    storage: Arc<dyn Storage>,
    caller: &'a Caller,
    process: &'a dyn HeldProcessManager,
    clock: &'a dyn Clock,
}

impl<'a> PendingStarts<'a> {
    pub(super) fn new(
        authority: &'a Authority,
        caller: &'a Caller,
        process: &'a dyn HeldProcessManager,
        clock: &'a dyn Clock,
    ) -> Result<Self> {
        Ok(Self {
            authority,
            storage: authority.storage(caller)?,
            caller,
            process,
            clock,
        })
    }

    /// Any parked finish remains ahead of startup judgment.
    pub(super) async fn recover(&self, owner: &Arc<Owner>) -> Result<FinishReport> {
        let finish = replay(owner).await?;
        if finish.claims_allowed() && finish.pending == 0 {
            self.settle().await?;
        }
        Ok(finish)
    }

    async fn settle(&self) -> Result<()> {
        let mut after = 0;
        loop {
            let page = self
                .storage
                .read(self.caller.clone())
                .await?
                .read_pending_intents(after, MAX_ROWS)
                .await?;
            if page.is_empty() {
                return Ok(());
            }
            for intent in page {
                after = intent.id;
                if matches!(intent.payload, IntentPayload::ProcessStart { .. }) {
                    self.settle_start(intent).await?;
                }
            }
        }
    }

    async fn settle_start(&self, intent: Intent) -> Result<()> {
        let session = self.authority.session.clone();
        let scanned = intent.clone();
        let Some(candidate) = self
            .step(move |unit| select(unit, &session, &scanned))
            .await?
        else {
            // A prior settlement can leave an arbitrarily old pending scan.
            return Ok(());
        };
        let retained = match candidate.process() {
            Some((pid, start)) => self
                .process
                .observe(pid)?
                .as_ref()
                .is_some_and(|seen| seen.as_str() == start),
            None => false,
        };
        self.commit(intent, candidate, retained).await
    }

    async fn commit(&self, intent: Intent, candidate: Candidate, retained: bool) -> Result<()> {
        let now_ms = self.clock.now_ms();
        let session = self.authority.session.clone();
        self.step(move |unit| {
            let Some(current) = select(unit, &session, &intent)? else {
                return Ok(());
            };
            if current.revision != candidate.revision || current.task_lease != candidate.task_lease
            {
                return Err(StoreError::StaleEpoch);
            }
            if retained {
                // The original intent locates this run on the next pass, even
                // after another restart. It carries no launch authority.
                return Ok(());
            }
            if current.unfinished() {
                let end = iso_from_epoch_ms(now_ms);
                super::super::finish::close_recovered(
                    unit,
                    &current.run,
                    current.exact_lease(),
                    &end,
                )?;
            }
            // Publish the closure and the completed intent together.
            unit.finish_intent(intent.id, now_ms)?;
            Ok(())
        })
        .await
    }

    async fn step<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<T> + Send + 'static,
    ) -> Result<T> {
        self.authority
            .fenced(self.storage.as_ref(), self.caller.clone(), work)
            .await
            .map_err(|error| match error {
                RenewError::Stopped => Error::elapsed_stopped(None, None),
                RenewError::Store(error) => error.into(),
            })
    }
}

struct Candidate {
    run: Box<Run>,
    revision: Revision,
    task_lease: Option<Lease>,
}
impl Candidate {
    fn exact_lease(&self) -> Option<&Lease> {
        self.task_lease
            .as_ref()
            .filter(|lease| lease.run == self.run.id)
    }

    fn unfinished(&self) -> bool {
        matches!(self.run.status, RunStatus::Preparing | RunStatus::Running)
    }

    fn process(&self) -> Option<(u32, &str)> {
        // Check the lease and state first. In particular, an unleased import
        // may retain arbitrary historical pid and start fields.
        if self.exact_lease().is_none() || self.run.status != RunStatus::Running {
            return None;
        }
        let pid = self.run.pid.filter(|pid| *pid != 0)?;
        Some((pid, self.run.process_start.as_deref()?))
    }
}

fn select(
    unit: &mut dyn UnitOfWork,
    session: &RestartSession,
    scanned: &Intent,
) -> orch_core::store::Result<Option<Candidate>> {
    if unit.get_restart_session()?.as_ref() != Some(session) {
        return Err(StoreError::StaleEpoch);
    }
    let Some(intent) = unit.get_intent(scanned.id)? else {
        return Ok(None);
    };
    if intent.done_at.is_some() {
        return Ok(None);
    }
    if &intent != scanned {
        return Err(StoreError::StaleEpoch);
    }
    let IntentPayload::ProcessStart { run: id } = &intent.payload else {
        return Err(StoreError::Unrepresentable);
    };
    let row = unit
        .get(EntityKind::Run, id)?
        .ok_or(StoreError::Unrepresentable)?;
    let Entity::Run(run) = row.entity else {
        return Err(StoreError::Unrepresentable);
    };
    let candidate = Candidate {
        task_lease: unit.get_lease(&run.task_id)?,
        revision: row.revision,
        run,
    };
    if let Some(lease) = candidate.exact_lease() {
        if lease.agent != candidate.run.agent_id
            || lease.lineage != session.lineage
            || !candidate.unfinished()
        {
            return Err(StoreError::StaleEpoch);
        }
        if let Some(binding) = unit.get_restart_binding(&lease.task)?
            && (binding.lease != *lease
                || binding.session >= session.sequence
                || !matches!(binding.evidence, ExecutionIdentity::Local { .. }))
        {
            return Err(StoreError::StaleEpoch);
        }
    } else if unit.list_leases()?.iter().any(|lease| lease.run == *id) {
        return Err(StoreError::StaleEpoch);
    }
    Ok(Some(candidate))
}

#[cfg(test)]
mod tests;
