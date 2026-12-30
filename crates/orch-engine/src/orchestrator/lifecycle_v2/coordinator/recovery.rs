//! Pending starts and unfinished runs belong to startup judgment. Reading either
//! grants no launch or release authority, even if it remains across a restart.
use super::{Error, FinishGate, FinishReport, Owner, Result, replay};
use crate::container::restart_authority::{Authority, RenewError};
use crate::orchestrator::lifecycle_v2::process_stop;
use orch_core::{
    clock::{Clock, iso_from_epoch_ms},
    process::HeldProcessManager,
    store::{
        Caller, Entity, EntityKind, Filter, PageRequest, Revision, Storage, StoreError, UnitOfWork,
        intents::{Intent, IntentKind, IntentPayload, MAX_ROWS},
        leases::{
            Lease,
            restart::{ExecutionIdentity, PeerReservationState, RestartBinding, RestartSession},
        },
    },
};
use orch_domain::{Run, RunStatus};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};

pub(super) struct PendingStarts<'a> {
    authority: &'a Authority,
    storage: Arc<dyn Storage>,
    caller: &'a Caller,
    process: &'a dyn HeldProcessManager,
    clock: &'a dyn Clock,
    /// Leased runs left in place because their recorded process is alive.
    matched: Mutex<BTreeSet<String>>,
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
            matched: Mutex::new(BTreeSet::new()),
        })
    }

    pub(super) fn with_matches(mut self, matched: BTreeSet<String>) -> Self {
        self.matched = Mutex::new(matched);
        self
    }

    pub(super) fn matched(self) -> BTreeSet<String> {
        self.matched.into_inner().unwrap_or_else(|e| e.into_inner())
    }

    fn keep(&self, run: String) {
        self.matched
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(run);
    }

    /// Any parked finish remains ahead of judging pending starts, except one
    /// parked for a spent budget, which holds its own run only (E456). Runs that no
    /// pending start names are judged one by one, and only by the first use of
    /// `owner`: this process has then claimed, launched and registered nothing,
    /// so every lease it reads is an earlier generation's (R41, E445).
    #[cfg(test)]
    pub(super) async fn recover(&self, owner: &Arc<Owner>) -> Result<FinishReport> {
        self.recover_gated(owner, FinishGate::for_test().await)
            .await
            .map(|(report, _)| report)
    }

    pub(super) async fn recover_gated(
        &self,
        owner: &Arc<Owner>,
        gate: FinishGate,
    ) -> Result<(FinishReport, FinishGate)> {
        let startup = owner.first_use().await;
        let (mut finish, mut gate) = replay(owner, gate).await?;
        // A retained finish ends a replay call at its bound. A start goes on,
        // so that every finish it can apply is applied before R41 judges a run
        // (R129). A call that examines nothing further ends it.
        let mut left = usize::MAX;
        while startup && !owner.examined().await && finish.unexamined < left {
            left = finish.unexamined;
            (finish, gate) = replay(owner, gate).await?;
        }
        if startup {
            owner.note_parked().await;
            for (task, path) in owner.retained_workspace_paths().await {
                tracing::warn!(
                    %task,
                    workspace = %path.display(),
                    "pending workspace removal retained (path relative to project root)"
                );
            }
            self.replay_stops().await?;
        }
        if finish.claims_allowed() && owner.only_parked_pending().await {
            self.settle(owner).await?;
        }
        // A replay that stopped short cannot vouch for any run's custody.
        if startup && owner.examined().await {
            finish.kept_runs = self.sweep(owner).await?;
            owner.report_kept(finish.kept_runs).await;
        }
        Ok((finish, gate))
    }

    /// Carry out committed stops before R41 changes any lease. Visit each page
    /// once; a stop left pending, as unconfirmed or for a run that still holds
    /// its lease, waits for a later restart.
    async fn replay_stops(&self) -> Result<()> {
        if !IntentKind::ProcessStop.repeats_after_restart() {
            return Ok(());
        }
        let mut after = 0;
        loop {
            let page = process_stop::replay_page(
                self.storage.as_ref(),
                self.caller,
                self.process,
                self.clock,
                after,
                MAX_ROWS,
            )
            .await?;
            let Some(next) = page.next else {
                return Ok(());
            };
            after = next;
        }
    }

    /// Returns how many runs stayed because they could not be cleared.
    async fn sweep(&self, owner: &Owner) -> Result<usize> {
        let mut kept = 0;
        for run in self.unnominated().await? {
            // Held through the fenced write, so no finish lands in between.
            let Some(_serial) = owner.custody_free(&run).await else {
                kept += 1;
                continue;
            };
            if !self.judge(run).await? {
                kept += 1;
            }
        }
        if kept != 0 {
            tracing::warn!(kept_runs = kept, "startup recovery kept unfinished runs");
        }
        Ok(kept)
    }

    /// Unfinished runs that no pending start names; `settle` owns those.
    async fn unnominated(&self) -> Result<Vec<String>> {
        let view = self.storage.read(self.caller.clone()).await?;
        let mut nominated = BTreeSet::new();
        let mut after = 0;
        loop {
            let page = view.read_pending_intents(after, MAX_ROWS).await?;
            let Some(last) = page.last() else {
                break;
            };
            after = last.id;
            nominated.extend(page.into_iter().filter_map(|intent| match intent.payload {
                IntentPayload::ProcessStart { run } => Some(run),
                _ => None,
            }));
        }
        let filter = Filter::Runs {
            task: None,
            agent: None,
            finished_since: None,
        };
        let mut request = PageRequest::default();
        let mut runs = Vec::new();
        loop {
            let page = view.list(&filter, &request).await?;
            runs.extend(page.items.into_iter().filter_map(|row| match row.entity {
                Entity::Run(run) if unfinished(run.status) && !nominated.contains(&run.id) => {
                    Some(run.id)
                }
                _ => None,
            }));
            let Some(next) = page.next_cursor else {
                return Ok(runs);
            };
            request.cursor = Some(next);
        }
    }

    /// False keeps a run for peer discovery or because its stored facts,
    /// binding or process could not establish local custody.
    async fn judge(&self, id: String) -> Result<bool> {
        let session = self.authority.session.clone();
        let run = id.clone();
        let Some(candidate) = self
            .step(move |unit| {
                same_session(unit, &session)?;
                Ok(inspect(unit, &session, &run).ok())
            })
            .await?
        else {
            return Ok(false);
        };
        if candidate.uncertain_peer || candidate.contradicted() {
            return Ok(false);
        }
        match self.retained(&candidate) {
            Ok(true) => {
                self.keep(candidate.run.id.clone());
                return Ok(true);
            }
            Ok(false) => {}
            Err(_) => return Ok(false),
        }
        let now_ms = self.clock.now_ms();
        let session = self.authority.session.clone();
        self.step(move |unit| {
            same_session(unit, &session)?;
            let current = inspect(unit, &session, &id)?;
            current.recheck(&candidate)?;
            // The binding can change without moving the run or its lease.
            if current.contradicted() {
                return Ok(false);
            }
            current.close(unit, now_ms)?;
            Ok(true)
        })
        .await
    }

    async fn settle(&self, owner: &Owner) -> Result<()> {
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
                if let IntentPayload::ProcessStart { run } = &intent.payload
                    && let Some(_serial) = owner.custody_free(run).await
                {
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
        // This intent is still pending, so the earlier judgment for its run
        // is obsolete. Commit restores the match only if it still holds.
        self.matched
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&candidate.run.id);
        if candidate.uncertain_peer {
            return Ok(());
        }
        let retained = self.retained(&candidate)?;
        self.commit(intent, candidate, retained).await
    }

    /// The recorded process is alive with its recorded start identity.
    fn retained(&self, candidate: &Candidate) -> orch_core::Result<bool> {
        Ok(match candidate.process() {
            Some((pid, start)) => self
                .process
                .observe(pid)?
                .as_ref()
                .is_some_and(|seen| seen.as_str() == start),
            None => false,
        })
    }

    async fn commit(&self, intent: Intent, candidate: Candidate, retained: bool) -> Result<()> {
        let now_ms = self.clock.now_ms();
        let session = self.authority.session.clone();
        let run = candidate.run.id.clone();
        let survivor = self
            .step(move |unit| {
                let Some(current) = select(unit, &session, &intent)? else {
                    return Ok(false);
                };
                current.recheck(&candidate)?;
                if retained {
                    // The original intent locates this run on the next pass, even
                    // after another restart. It carries no launch authority.
                    // A contradicted run stays, but matches no live process.
                    return Ok(!current.contradicted());
                }
                current.close(unit, now_ms)?;
                // Publish the closure and the completed intent together.
                unit.finish_intent(intent.id, now_ms)?;
                Ok(false)
            })
            .await?;
        if survivor {
            self.keep(run);
        }
        Ok(())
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

/// The stored facts R41 judges, read by [`inspect`]. The shutdown's survivor
/// settlement (`coordinator::shutdown`) judges the same facts and keeps a copy
/// to recheck before its write.
#[derive(Clone)]
pub(super) struct Candidate {
    pub(super) run: Box<Run>,
    pub(super) revision: Revision,
    pub(super) task_lease: Option<Lease>,
    pub(super) binding: Option<RestartBinding>,
    pub(super) uncertain_peer: bool,
}
impl Candidate {
    pub(super) fn exact_lease(&self) -> Option<&Lease> {
        self.task_lease
            .as_ref()
            .filter(|lease| lease.run == self.run.id)
    }

    fn unfinished(&self) -> bool {
        unfinished(self.run.status)
    }

    /// The local binding of a running run names another pid or start identity
    /// than the run records. A field the run never recorded contradicts nothing.
    pub(super) fn contradicted(&self) -> bool {
        let Some(ExecutionIdentity::Local {
            boot_id,
            pid,
            start_ticks,
        }) = self.binding.as_ref().map(|binding| &binding.evidence)
        else {
            return false;
        };
        let other_pid = self
            .run
            .pid
            .is_some_and(|stored| stored != 0 && stored != *pid);
        let other_start = self
            .run
            .process_start
            .as_deref()
            .is_some_and(|stored| stored != format!("linux:{boot_id}:{start_ticks}"));
        self.run.status == RunStatus::Running && (other_pid || other_start)
    }

    /// Before a write: the same run revision, task lease and peer disposition.
    pub(super) fn recheck(&self, seen: &Self) -> orch_core::store::Result<()> {
        if self.revision != seen.revision
            || self.task_lease != seen.task_lease
            || self.uncertain_peer != seen.uncertain_peer
        {
            return Err(StoreError::StaleEpoch);
        }
        Ok(())
    }

    fn close(&self, unit: &mut dyn UnitOfWork, now_ms: i64) -> orch_core::store::Result<()> {
        if self.unfinished() {
            let end = iso_from_epoch_ms(now_ms);
            super::super::finish::close_recovered(unit, &self.run, self.exact_lease(), &end)?;
        }
        Ok(())
    }

    /// The recorded pid and start identity, where the exact lease stands and the
    /// run is `running`: the only pair a signal may rest on.
    pub(super) fn process(&self) -> Option<(u32, &str)> {
        // Check the lease and state first. In particular, an unleased import
        // may retain arbitrary historical pid and start fields.
        if self.exact_lease().is_none() || self.run.status != RunStatus::Running {
            return None;
        }
        let pid = self.run.pid.filter(|pid| *pid != 0)?;
        Some((pid, self.run.process_start.as_deref()?))
    }
}

fn unfinished(status: RunStatus) -> bool {
    matches!(status, RunStatus::Preparing | RunStatus::Running)
}

pub(super) fn same_session(
    unit: &mut dyn UnitOfWork,
    session: &RestartSession,
) -> orch_core::store::Result<()> {
    if unit.get_restart_session()?.as_ref() != Some(session) {
        return Err(StoreError::StaleEpoch);
    }
    Ok(())
}

fn select(
    unit: &mut dyn UnitOfWork,
    session: &RestartSession,
    scanned: &Intent,
) -> orch_core::store::Result<Option<Candidate>> {
    same_session(unit, session)?;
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
    inspect(unit, session, id).map(Some)
}

/// The stored facts R41 judges. A lease or restart binding that contradicts
/// this generation or this run is refused; an absent binding is not.
pub(super) fn inspect(
    unit: &mut dyn UnitOfWork,
    session: &RestartSession,
    id: &str,
) -> orch_core::store::Result<Candidate> {
    let row = unit
        .get(EntityKind::Run, id)?
        .ok_or(StoreError::Unrepresentable)?;
    let Entity::Run(run) = row.entity else {
        return Err(StoreError::Unrepresentable);
    };
    let mut candidate = Candidate {
        task_lease: unit.get_lease(&run.task_id)?,
        revision: row.revision,
        binding: None,
        uncertain_peer: false,
        run,
    };
    if let Some(lease) = candidate.exact_lease() {
        if lease.agent != candidate.run.agent_id
            || lease.lineage != session.lineage
            || !candidate.unfinished()
        {
            return Err(StoreError::StaleEpoch);
        }
        let binding = unit.get_restart_binding(&lease.task)?;
        if let Some(binding) = &binding
            && (binding.lease != *lease
                || binding.session >= session.sequence
                || !matches!(binding.evidence, ExecutionIdentity::Local { .. }))
        {
            return Err(StoreError::StaleEpoch);
        }
        if binding.is_none() {
            candidate.uncertain_peer = reserved_for_peer(unit, session, lease)?;
        }
        candidate.binding = binding;
    } else if unit.list_leases()?.iter().any(|lease| lease.run == id) {
        return Err(StoreError::StaleEpoch);
    }
    Ok(candidate)
}

/// R120 discovers an uncertain reservation only with its original lease
/// intact. The outbound route locates the row; only that exact prior attempt
/// keeps R41 from observing a process or settling the run.
fn reserved_for_peer(
    unit: &dyn UnitOfWork,
    session: &RestartSession,
    lease: &Lease,
) -> orch_core::store::Result<bool> {
    let Some((alias, key)) = crate::run_cap::peer_key(lease) else {
        return Ok(false);
    };
    match unit.get_peer_reservation(alias, key) {
        Ok(record) => Ok(record.is_some_and(|record| {
            record.state == PeerReservationState::Uncertain
                && record.reservation.lease == *lease
                && record.reservation.session < session.sequence
        })),
        // The file reference has no peer reservations. The same refusal is
        // used for a suffix or run ID outside the reservation key grammar.
        Err(StoreError::StaleEpoch) => Ok(false),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
pub(super) mod tests;
