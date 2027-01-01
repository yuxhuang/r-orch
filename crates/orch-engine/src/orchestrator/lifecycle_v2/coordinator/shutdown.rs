//! What a stop does with the leases that the start kept (R41, E761, E773, E777). A
//! run whose recorded process was alive at the start keeps its lease until the
//! process exits; the stop of the daemon that owns this data directory is what
//! makes it exit. Claims are closed and every own worker is joined before this
//! runs. Only a local run of an earlier generation in this directory's current
//! lineage is a candidate, and only the identity-checked stop signals it: the
//! run's detail records the pid and the identity, `local` agrees with the
//! detail, and the kernel returns that identity for the pid now. Restart
//! authority is revalidated before any queued stop is admitted so no process is
//! signalled after authority loss is known. Each survivor is settled
//! immediately once its own original process is confirmed gone, never waiting
//! behind a slower sibling: one fenced transaction applies R41's own judgement
//! of a run whose process is gone, closes its pending start intents, and
//! applies 1.0's shutdown result where R41 confirms ownership (the task is
//! retried or fails and is never cancelled). Under E773 option 1 and E777, a
//! survivor whose exit is not confirmed before the native stop's T0 + 11 s
//! writer cutoff (whether used up by its own grace or by own workers before it)
//! is not settled in this stop: its lease stays, the stop names run, task and
//! pid once before its 19 s bound and before returning (independently of
//! pending reads, a late writer or a pending process manager, excluding settled
//! siblings) with an entered write of unknown outcome reported as uncertain
//! (neither open nor settled), and exits 1. Restart applies unchanged R41,
//! rechecking identity: a matching live survivor remains leased; when the
//! process is gone, R41 closes the run and cancels the still-owned task for
//! operator retry only. Nothing here writes an intent (R28 does not change): a
//! crash before the settlement leaves the lease for the next start.
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use futures::future::join_all;
use orch_core::{
    clock::iso_from_epoch_ms,
    process::{HeldProcessManager, IdentifiedStop, ProcessIdentity, ProcessStart},
    store::{
        Entity, EntityKind, ReadSnapshot, Record, StoreError, UnitOfWork,
        intents::{IntentPayload, MAX_ROWS},
        leases::Lease,
        retries::Retry,
    },
};
use orch_domain::{
    OrchestratorConfig, Run, Task, TaskStatus, calculate_retry_delay, resolve_failure_status,
};

use super::{
    Runtime,
    recovery::{Candidate, inspect, same_session},
};
#[cfg(test)]
use crate::container::assembly::SettlementWritePhase;
use crate::{
    container::{
        assembly::{EarlierCase, EarlierPid, EarlierSurvivors},
        restart_authority::{Authority, RenewError},
    },
    orchestrator::lifecycle_v2::finish::close_recovered,
};

/// The grace of the identified stop of a survivor: the 10 seconds of R14 and
/// of `orch daemon stop`, one for every survivor of a stop (E761, clarification 1).
pub(super) const SURVIVOR_GRACE: Duration = Duration::from_secs(10);
/// The scheduling text of the retry a stop sends a task back to.
const RETRY_ERROR: &str = "Daemon shutdown stopped the recorded process; the attempt is retried.";

/// Why a survivor's lease was left in place. `Inventory`, `Inspection`,
/// `PeerReservation`, `NoIdentity` and `Observation` never signal a process;
/// `ExitUnconfirmed`, `Authority`, `Settlement`, `RecordsDisagree` and
/// `ProtectedCustody` may occur before or after a signal (for instance when
/// settlement runs after `stop_identified` or hits the writer cutoff). Nothing
/// was written to storage in any case.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::orchestrator::lifecycle_v2) enum Reason {
    /// The earlier-lease inventory could not be read.
    Inventory,
    /// The stored facts could not be read before observing or signalling.
    Inspection,
    /// The stored facts refuse the lease, the run or its binding for this
    /// generation, or the detail and `local` disagree on the identity.
    RecordsDisagree,
    /// A peer reservation holds the lease (R120).
    PeerReservation,
    /// A finish or a parked judgement has custody of the run (R41, R129).
    ProtectedCustody,
    /// The run records no pid with a start identity that could be confirmed gone.
    NoIdentity,
    /// The kernel's observation of the pid failed.
    Observation,
    /// The stop was asked and the exit was not confirmed.
    ExitUnconfirmed,
    /// The settlement did not commit, or the facts changed before it.
    Settlement,
    /// The restart authority was lost: the session changed or its sample stopped.
    Authority,
}

impl Reason {
    fn as_str(self) -> &'static str {
        match self {
            Self::Inventory => "the earlier-lease inventory could not be read",
            Self::Inspection => "the stored facts could not be read before signalling",
            Self::RecordsDisagree => {
                "the stored facts refuse the lease, the run or its binding, or the detail and local disagree"
            }
            Self::PeerReservation => "a peer reservation holds the lease",
            Self::ProtectedCustody => "a finish or a parked judgement holds the run",
            Self::NoIdentity => "the run records no pid with a start identity",
            Self::Observation => "the process could not be observed",
            Self::ExitUnconfirmed => "the stop was asked and the exit was not confirmed",
            Self::Settlement => "the settlement did not commit",
            Self::Authority => "the restart authority was lost",
        }
    }
}

/// The pid a run records for reporting, distinguishing a run with no recorded
/// pid from one whose detail could not be read (E761, clarification 2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::orchestrator::lifecycle_v2) enum RecordedPid {
    /// The run detail was read and records this non-zero pid.
    Recorded(u32),
    /// The run detail was read and records no pid.
    Missing,
    /// The run detail was absent or could not be read to determine its pid.
    Unavailable,
}

impl RecordedPid {
    pub(super) fn as_text(self) -> String {
        match self {
            Self::Recorded(pid) => pid.to_string(),
            Self::Missing => "none".to_owned(),
            Self::Unavailable => "unavailable".to_owned(),
        }
    }
}

/// Extract the reporting pid from a decoded run detail.
fn recorded_pid_from_run(run: &Run) -> RecordedPid {
    match run.pid.filter(|pid| *pid != 0) {
        Some(pid) => RecordedPid::Recorded(pid),
        None => RecordedPid::Missing,
    }
}

/// Read the reporting identity of `lease` from `view`, independent of signal
/// eligibility. On a storage read error, retain `prior` if a verified value was
/// cached earlier; an absent or non-run record is explicitly `Unavailable`.
pub(super) async fn read_case(
    view: &dyn ReadSnapshot,
    lease: &Lease,
    prior: Option<RecordedPid>,
) -> Case {
    let pid = match view.get(EntityKind::Run, &lease.run).await {
        Ok(Some(Record {
            entity: Entity::Run(run),
            ..
        })) => recorded_pid_from_run(&run),
        Ok(_) => RecordedPid::Unavailable,
        Err(_) => prior.unwrap_or(RecordedPid::Unavailable),
    };
    Case {
        run: lease.run.clone(),
        task: lease.task.clone(),
        pid,
    }
}

/// One survivor, named for the report: its run, its task and the pid its run
/// records. Never a command line, never an environment (clarification 2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::orchestrator::lifecycle_v2) struct Case {
    pub run: String,
    pub task: String,
    pub pid: RecordedPid,
}

/// A case the stop left exactly as it found it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::orchestrator::lifecycle_v2) struct Open {
    pub case: Case,
    pub reason: Reason,
}

/// What a stop did with the leases of earlier generations.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(in crate::orchestrator::lifecycle_v2) struct Survivors {
    /// Runs whose recorded process was stopped or found gone, and that were
    /// settled: cancelled, their lease released, their task handled.
    pub settled: Vec<Case>,
    /// Every lease still in place, each with why.
    pub open: Vec<Open>,
    /// True if reading the earlier-lease inventory failed at the start or end
    /// of reconciliation, keeping the stop on the incomplete-stop path.
    pub inventory_failed: bool,
}

pub(super) fn earlier_pid(pid: RecordedPid) -> EarlierPid {
    match pid {
        RecordedPid::Recorded(pid) => EarlierPid::Recorded(pid),
        RecordedPid::Missing => EarlierPid::Missing,
        RecordedPid::Unavailable => EarlierPid::Unavailable,
    }
}

pub(super) fn earlier_case(case: &Case) -> EarlierCase {
    EarlierCase {
        run: case.run.clone(),
        task: case.task.clone(),
        pid: earlier_pid(case.pid),
    }
}

/// Log one settled survivor immediately on commit (M1: covers both stopped
/// processes and those already gone or replaced without a signal).
fn log_settled(case: &Case) {
    tracing::info!(
        run = %case.run,
        task = %case.task,
        pid = %case.pid.as_text(),
        "daemon stop ended or found gone a recorded local survivor of an earlier generation; its run is cancelled"
    );
}

impl Survivors {
    /// Name every open or uncertain case once and any inventory read failure
    /// in the daemon's log, deduplicated against native cutoff/bound reporting
    /// (W1, W2, E777). Settled survivors are logged immediately as each
    /// settlement commits.
    fn tell(&self, tracker: &EarlierSurvivors) {
        if self.inventory_failed {
            tracing::warn!(
                open_cases = self.open.len(),
                "daemon stop could not read the earlier-lease inventory; leaving the stop incomplete"
            );
        }
        for open in &self.open {
            let case = earlier_case(&open.case);
            tracker.report_reconciled(&case, open.reason.as_str());
        }
    }
}

/// One standing earlier lease paired with its reporting identity read
/// independently of signal eligibility.
struct Standing {
    lease: Lease,
    case: Case,
}

/// A lease that passed R41's stored facts, with the identity a signal may rest on.
struct Judged {
    case: Case,
    candidate: Candidate,
    identity: ProcessIdentity,
}

/// The two delays a retry is scheduled with.
#[derive(Clone, Copy)]
struct RetryPolicy {
    base_delay_ms: u64,
    max_delay_ms: u64,
}

impl From<&OrchestratorConfig> for RetryPolicy {
    fn from(config: &OrchestratorConfig) -> Self {
        Self {
            base_delay_ms: config.scheduling.retry_base_delay_ms,
            max_delay_ms: config.scheduling.retry_max_delay_ms,
        }
    }
}

impl RetryPolicy {
    /// The retry row of `task`'s next attempt, due as an ordinary failed run's is.
    fn retry(&self, task: &Task, now_ms: i64) -> orch_core::store::Result<Retry> {
        let attempt = task
            .attempts
            .checked_add(1)
            .ok_or(StoreError::CounterExhausted)?;
        let delay = calculate_retry_delay(
            task.attempts.saturating_sub(1),
            self.base_delay_ms,
            self.max_delay_ms,
        );
        let due_at = now_ms
            .checked_add(i64::try_from(delay).map_err(|_| StoreError::CounterExhausted)?)
            .ok_or(StoreError::CounterExhausted)?;
        let retry = Retry {
            task: task.id.clone(),
            attempt,
            due_at,
            error: RETRY_ERROR.into(),
        };
        retry.validate()?;
        Ok(retry)
    }
}

impl Runtime {
    /// Stop and settle the identified local survivors of earlier generations,
    /// and name every lease that stays. Claims are closed and every own worker
    /// is joined before this is called.
    pub(super) async fn reconcile_survivors(&self) -> Survivors {
        let mut survivors = Survivors::default();
        let Some(authority) = self.authority.as_deref() else {
            // An unbound runtime has no restart authority to stop or settle
            // earlier leases; still report any standing ones explicitly.
            match self.earlier_standing().await {
                Ok(standing) => {
                    survivors.open = standing
                        .into_iter()
                        .map(|entry| Open {
                            case: entry.case,
                            reason: Reason::Authority,
                        })
                        .collect();
                }
                Err(_) => {
                    survivors.inventory_failed = true;
                    survivors.open = self
                        .cached_earlier_cases()
                        .into_iter()
                        .map(|case| Open {
                            case,
                            reason: Reason::Inventory,
                        })
                        .collect();
                }
            }
            if !survivors.open.is_empty() || survivors.inventory_failed {
                survivors.tell(&self.continuations.earlier_survivors);
            }
            return survivors;
        };
        let standing = match self.earlier_standing().await {
            Ok(standing) => standing,
            Err(_) => {
                survivors.inventory_failed = true;
                survivors.open = self
                    .cached_earlier_cases()
                    .into_iter()
                    .map(|case| Open {
                        case,
                        reason: Reason::Inventory,
                    })
                    .collect();
                survivors.tell(&self.continuations.earlier_survivors);
                return survivors;
            }
        };
        if standing.is_empty() {
            return survivors;
        }
        let mut eligible = Vec::new();
        let mut reasons: BTreeMap<String, Open> = BTreeMap::new();
        for entry in &standing {
            let open = if authority.sample_stop().is_err() {
                Err(Open {
                    case: entry.case.clone(),
                    reason: Reason::Authority,
                })
            } else {
                self.eligible(authority, entry).await
            };
            match open {
                Ok(judged) => eligible.push(judged),
                Err(open) => {
                    reasons.insert(open.case.run.clone(), open);
                }
            }
        }
        // Revalidate authority before admitting any queued stops: if a later
        // eligibility check (or anything before the wave) saw authority lost,
        // refuse every queued candidate without observing or signalling it.
        if authority.sample_stop().is_err() {
            for judged in eligible {
                reasons.insert(
                    judged.case.run.clone(),
                    Open {
                        case: judged.case,
                        reason: Reason::Authority,
                    },
                );
            }
        } else {
            // One grace for all: the stops run side by side, and each survivor
            // settles immediately once its own exit is confirmed without
            // waiting behind a slower sibling (E773). Each candidate also
            // revalidates authority at its own signal admission boundary inside
            // `gone`.
            let outcomes = join_all(eligible.iter().map(|judged| async move {
                let gone = judged.gone(authority, &self.deps.process).await;
                let settled = match gone {
                    Err(reason) => Err(reason),
                    Ok(()) => self.settle(authority, judged).await,
                };
                if settled.is_ok() {
                    self.record_earlier_settled(&judged.case.run);
                    log_settled(&judged.case);
                }
                settled
            }))
            .await;
            for (judged, settled) in eligible.iter().zip(outcomes) {
                match settled {
                    Ok(()) => survivors.settled.push(judged.case.clone()),
                    Err(reason) => {
                        reasons.insert(
                            judged.case.run.clone(),
                            Open {
                                case: judged.case.clone(),
                                reason,
                            },
                        );
                    }
                }
            }
        }
        // Re-read standing earlier leases in one consistent snapshot so the
        // count and open-case list agree. A failed read leaves the last count
        // standing and records an explicit inventory failure.
        match self.earlier_standing().await {
            Ok(remaining) => {
                survivors.open = remaining
                    .into_iter()
                    .map(|entry| match reasons.remove(&entry.lease.run) {
                        Some(mut open) => {
                            if open.case.pid == RecordedPid::Unavailable
                                && entry.case.pid != RecordedPid::Unavailable
                            {
                                open.case.pid = entry.case.pid;
                            }
                            open
                        }
                        None => Open {
                            case: entry.case,
                            reason: Reason::Settlement,
                        },
                    })
                    .collect();
            }
            Err(_) => {
                survivors.inventory_failed = true;
                survivors.open = reasons.into_values().collect();
            }
        }
        survivors.tell(&self.continuations.earlier_survivors);
        survivors
    }

    /// Remove a settled survivor from the cached earlier-lease inventory
    /// immediately so concurrent cutoff reporting and counts reflect the
    /// committed settlement even while slower siblings are still stopping.
    fn record_earlier_settled(&self, run: &str) {
        let remaining = {
            let mut earlier = self
                .continuations
                .earlier
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            earlier.matched.remove(run);
            earlier.uncleared.remove(run);
            earlier.cases.remove(run);
            earlier.matched.len() + earlier.uncleared.len()
        };
        self.continuations.earlier_survivors.mark_settled(run);
        self.continuations
            .restart_remaining
            .store(remaining, Ordering::Release);
    }

    /// Last verified case inventory retained across failed inventory reads.
    fn cached_earlier_cases(&self) -> Vec<Case> {
        self.continuations
            .earlier
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .cases
            .values()
            .cloned()
            .collect()
    }

    /// The leases of earlier generations that still stand, read now alongside
    /// each run's reporting identity, updating the verified cache and count
    /// from the same snapshot. Returns `Ok(vec![])` without reading storage
    /// when startup left no earlier leases standing.
    async fn earlier_standing(&self) -> orch_core::store::Result<Vec<Standing>> {
        let (matched, uncleared, cached) = {
            let earlier = self
                .continuations
                .earlier
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if earlier.matched.is_empty() && earlier.uncleared.is_empty() {
                return Ok(Vec::new());
            }
            (
                earlier.matched.clone(),
                earlier.uncleared.clone(),
                earlier.cases.clone(),
            )
        };
        let view = self.deps.storage.read(self.deps.caller.clone()).await?;
        let leases = view.read_leases().await?;
        let mut standing = Vec::new();
        for lease in leases {
            if matched.contains(&lease.run) || uncleared.contains(&lease.run) {
                let prior = cached.get(&lease.run).map(|case| case.pid);
                let case = read_case(view.as_ref(), &lease, prior).await;
                standing.push(Standing { lease, case });
            }
        }
        let still: BTreeSet<&str> = standing
            .iter()
            .map(|entry| entry.lease.run.as_str())
            .collect();
        let remaining = standing.len();
        {
            let mut earlier = self
                .continuations
                .earlier
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            earlier.matched.retain(|run| still.contains(run.as_str()));
            earlier.uncleared.retain(|run| still.contains(run.as_str()));
            earlier.cases = standing
                .iter()
                .map(|entry| (entry.lease.run.clone(), entry.case.clone()))
                .collect();
        }
        self.continuations
            .earlier_survivors
            .sync_standing(standing.iter().map(|entry| earlier_case(&entry.case)));
        self.continuations
            .restart_remaining
            .store(remaining, Ordering::Release);
        Ok(standing)
    }

    /// R41's stored facts of one earlier lease: the same ones the start judged
    /// it by, read in a fenced unit. A run in protected custody is refused here
    /// too, so that nothing signals it; the custody is taken again for the write.
    /// Reporting identifiers are preserved on every refusal path.
    async fn eligible(&self, authority: &Authority, entry: &Standing) -> Result<Judged, Open> {
        let mut case = entry.case.clone();
        let open = |case: &Case, reason| Open {
            case: case.clone(),
            reason,
        };
        let session = authority.session.clone();
        let run = entry.lease.run.clone();
        let storage = authority
            .storage(&self.deps.caller)
            .map_err(|_| open(&case, Reason::Authority))?;
        let facts = authority
            .fenced(storage.as_ref(), self.deps.caller.clone(), move |unit| {
                same_session(unit, &session)?;
                inspect(unit, &session, &run)
            })
            .await;
        let candidate = match facts {
            Ok(candidate) => candidate,
            Err(RenewError::Stopped) => return Err(open(&case, Reason::Authority)),
            Err(RenewError::Store(StoreError::StaleEpoch | StoreError::Unrepresentable)) => {
                return Err(open(&case, Reason::RecordsDisagree));
            }
            Err(RenewError::Store(_)) => return Err(open(&case, Reason::Inspection)),
        };
        // Record the pid from the fenced run detail before any refusal branch
        // so every open case reports its recorded pid independently of signal
        // eligibility.
        case.pid = recorded_pid_from_run(&candidate.run);
        self.continuations
            .earlier_survivors
            .update_pid(&case.run, earlier_pid(case.pid));
        if candidate.uncertain_peer {
            return Err(open(&case, Reason::PeerReservation));
        }
        if candidate.contradicted() {
            return Err(open(&case, Reason::RecordsDisagree));
        }
        let Some((pid, start)) = candidate.process() else {
            return Err(open(&case, Reason::NoIdentity));
        };
        let Ok(start) = ProcessStart::from_recorded(start) else {
            return Err(open(&case, Reason::RecordsDisagree));
        };
        if self.finish.custody_free(&candidate.run.id).await.is_none() {
            return Err(open(&case, Reason::ProtectedCustody));
        }
        Ok(Judged {
            case,
            candidate,
            identity: ProcessIdentity { pid, start },
        })
    }

    /// One fenced transaction under the same session, run revision, lease and
    /// identity as were judged and stopped, then R41's judgement of a run whose
    /// process is gone, with the task result a stop gives (C) and atomic
    /// completion of its pending start intents.
    async fn settle(&self, authority: &Authority, judged: &Judged) -> Result<(), Reason> {
        if authority.sample_stop().is_err() {
            return Err(Reason::Authority);
        }
        let run = judged.case.run.clone();
        let caller = self.deps.caller.clone();
        let storage = authority.storage(&caller).map_err(|_| Reason::Authority)?;
        // Taken again for the write and held through it.
        let Some(_custody) = self.finish.custody_free(&run).await else {
            return Err(Reason::ProtectedCustody);
        };
        let seen = judged.candidate.clone();
        let identity = judged.identity.clone();
        let now_ms = self.deps.clock.now_ms();
        let policy = RetryPolicy::from(&self.deps.config);
        let session = authority.session.clone();
        let tracker = self.continuations.earlier_survivors.clone();
        authority
            .fenced(storage.as_ref(), caller, move |unit| {
                tracker.mark_write_entered(&run);
                #[cfg(test)]
                tracker.pause_settlement_write(&run, SettlementWritePhase::BeforeChecks);
                same_session(unit, &session)?;
                let current = inspect(unit, &session, &run)?;
                current.recheck(&seen)?;
                // The detail and `local` still agree, on the identity that was stopped.
                if current.contradicted() {
                    return Err(StoreError::StaleEpoch);
                }
                match current.process() {
                    Some((pid, start))
                        if pid == identity.pid && start == identity.start.as_str() => {}
                    _ => return Err(StoreError::StaleEpoch),
                }
                let result = settle(unit, &current, now_ms, policy);
                #[cfg(test)]
                if result.is_ok() {
                    tracker.pause_settlement_write(&run, SettlementWritePhase::AfterChanges);
                }
                result
            })
            .await
            .map_err(|error| match error {
                RenewError::Stopped => Reason::Authority,
                RenewError::Store(StoreError::StaleEpoch | StoreError::Unrepresentable) => {
                    Reason::RecordsDisagree
                }
                RenewError::Store(_) => Reason::Settlement,
            })
    }
}

impl Judged {
    /// Confirm the original process gone. Restart authority is revalidated
    /// before observing and again at the signal admission boundary, so no
    /// process is signalled after authority loss is known (SR-1). A pid that is
    /// nobody's, or another process's, is gone without a signal; one that is
    /// still the recorded process is stopped under the shared grace, and only
    /// an answer that confirms it gone will do.
    async fn gone(
        &self,
        authority: &Authority,
        process: &Arc<dyn HeldProcessManager>,
    ) -> Result<(), Reason> {
        if authority.sample_stop().is_err() {
            return Err(Reason::Authority);
        }
        match process.observe(self.identity.pid) {
            Err(_) => return Err(Reason::Observation),
            Ok(observed) => {
                // A pid that is nobody's, or another process's: the original
                // is gone and nothing is signalled.
                if observed.as_ref() != Some(&self.identity.start) {
                    return Ok(());
                }
            }
        }
        if authority.sample_stop().is_err() {
            return Err(Reason::Authority);
        }
        match process
            .stop_identified(&self.identity, SURVIVOR_GRACE)
            .await
        {
            Ok(IdentifiedStop::Stopped | IdentifiedStop::NotRunning | IdentifiedStop::Replaced) => {
                Ok(())
            }
            Err(_) => Err(Reason::ExitUnconfirmed),
        }
    }
}

/// R41's judgement of a run whose process is gone, in the caller's unit, then
/// the one difference of a stop (E761 C). R41 writes the task and the agent
/// only under its ownership test, frees a proven transfer and writes nothing
/// otherwise; where it cancelled an owned task, 1.0's shutdown result takes the
/// cancellation's place: `retrying` with a retry row, or `failed`. Every
/// pending start intent for the run is completed inside this same unit (SR-3).
fn settle(
    unit: &mut dyn UnitOfWork,
    current: &Candidate,
    now_ms: i64,
    policy: RetryPolicy,
) -> orch_core::store::Result<()> {
    let run = current.run.id.clone();
    let lease = current.exact_lease().ok_or(StoreError::StaleEpoch)?;
    let before = unit.get(EntityKind::Task, &current.run.task_id)?;
    let in_progress = matches!(
        before.as_ref().map(|row| &row.entity),
        Some(Entity::Task(task)) if task.status == TaskStatus::InProgress
    );
    close_recovered(unit, &current.run, Some(lease), &iso_from_epoch_ms(now_ms))?;
    if in_progress && current.run.pending_workspace_merge().is_none() {
        let after = unit.get(EntityKind::Task, &current.run.task_id)?;
        if let Some(after) = after
            && let Entity::Task(mut task) = after.entity
            && task.status == TaskStatus::Cancelled
        {
            task.status = resolve_failure_status(&task);
            if task.status == TaskStatus::Retrying {
                unit.put_retry(&policy.retry(&task, now_ms)?)?;
            }
            unit.update(Entity::Task(task), after.revision)?;
        }
    }
    // Every pending start intent for this run has located it for the last time:
    // close them inside this unit so settlement never commits with one pending.
    let mut after = 0;
    loop {
        let page = unit.list_pending_intents(after, MAX_ROWS)?;
        let Some(last) = page.last() else {
            break;
        };
        let done = page.len() < MAX_ROWS;
        after = last.id;
        for intent in page {
            if intent.done_at.is_none()
                && matches!(&intent.payload, IntentPayload::ProcessStart { run: named } if named == &run)
            {
                unit.finish_intent(intent.id, now_ms)?;
            }
        }
        if done {
            break;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
