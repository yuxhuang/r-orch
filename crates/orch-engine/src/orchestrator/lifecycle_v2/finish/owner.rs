//! Owned lifecycle operations, inactive until the executable acceptance gate.
use super::*;
use crate::orchestrator::lifecycle_v2::coordinator::FinishGate;
use crate::{
    container::finish_spool::port::{
        FinishSpool, FinishTraversal, SelectedFinish, SpoolError, StoredFinish,
    },
    events::EventBus,
};
use orch_core::store::leases::Lease;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::{Arc, OnceLock, Weak},
    time::Duration,
};
use tokio::sync::{Mutex, Semaphore, oneshot};
use tokio::task::JoinSet;
use tokio::time::Instant;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::orchestrator::lifecycle_v2) enum Disposition {
    Committed,
    Closed,
    RestoreClosed,
    CounterExhausted,
    RecoveryRequired,
    NotSupervisor,
}
/// The disposition governs spool retirement. A failed start also needs the
/// writer's proof that the ordinary Failed outcome was applied in full.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Settlement {
    disposition: Disposition,
    full_failed: bool,
}

impl From<Disposition> for Settlement {
    fn from(disposition: Disposition) -> Self {
        Self {
            disposition,
            full_failed: false,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::orchestrator::lifecycle_v2) enum Failure {
    Storage,
    Invalid,
    Spool(SpoolError),
    Stopped,
    Full,
    /// The finish's retry budget is spent: it stays parked (E456).
    RetrySpent,
}
type OwnedResult<T> = std::result::Result<T, Failure>;

/// Why expiry may not take a run's finish custody now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::orchestrator::lifecycle_v2) enum Withheld {
    /// A ticket, a spool file or a failed lookup holds the run's finish.
    Owned,
    /// Publication holds `serial` and the checked view still stands.
    Contended,
    /// The traversal or removal inventory is incomplete or being refreshed, or
    /// a finish worker failed: no run can be ruled out.
    Unknown,
}

/// How long one finish is submitted again after it starts (R128).
const RETRY_BUDGET: Duration = Duration::from_secs(60);

type BudgetKey = (String, String, u64);

/// Diagnostics contain counts/classes only, never error text, identities or paths.
#[derive(Clone, Default, Debug)]
pub(in crate::orchestrator::lifecycle_v2) struct Report {
    pub recovered: bool,
    pub active: usize,
    pub unspooled: usize,
    pub pending: usize,
    pub unexamined: usize,
    pub recovery_required: bool,
    pub counter_exhausted: bool,
    pub last_error: Option<Failure>,
    pub failed: bool,
    pub removed: usize,
    pub terminal_removed: usize,
    pub unknown_names: usize,
    /// Settled replays whose spool entry is not yet durably retired.
    pub held_acknowledgements: usize,
    /// Replay tickets the last completed handoff refused. A pass that fails
    /// before its handoff leaves this count as it was.
    pub refused_replays: usize,
    /// Acknowledged replay tickets no completed handoff has judged yet.
    pub awaiting_handoff: usize,
    /// Pending workspace removals in the project that no ticket of this Owner
    /// accounts for, whatever their age, as of the last completed inventory
    /// (#834 resolves them). Rows left by an earlier process and any other row
    /// committed without handing back custody count alike. Neither a finish's
    /// cascade nor prelaunch exhaustion writes one (E464). A failed inventory
    /// never lowers it.
    /// They leave claims open: each holds back only a claim of its own task
    /// (E451, `Owner::removal_pending`).
    pub unowned_removals: usize,
    /// The last inventory of those removals did not finish, so none can be ruled out.
    pub inventory_incomplete: bool,
    /// Unfinished runs that startup judgment left in place because their finish
    /// custody, stored facts or process could not be cleared (R41).
    pub kept_runs: usize,
    /// Expiry members left to a later pass because publication held the finish
    /// `serial`. Cumulative, and no part of claim admission.
    pub contended_expiries: usize,
    /// Finishes parked because their retry budget is spent. Each holds only its
    /// own task and agent, so none of them closes admission (E456).
    pub retry_spent: usize,
}
impl Report {
    pub(in crate::orchestrator::lifecycle_v2) fn claims_allowed(&self) -> bool {
        self.recovered
            && self.active == 0
            && self.unspooled == 0
            && self.held_acknowledgements == 0
            && self.awaiting_handoff == 0
            && self.refused_replays == 0
            && !self.inventory_incomplete
            && !self.recovery_required
            && !self.failed
    }
}

/// What a recovery handoff left unresolved. Counts only: never identities, paths
/// or error text.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(in crate::orchestrator::lifecycle_v2) struct Handoff {
    /// Acknowledged replay tickets refused, with the removal intent left pending.
    pub refused: usize,
}
struct Volatile {
    record: FinishRecord,
    // Retain live custody through retries and waiter loss. After a restart
    // the durable pending intent itself belongs to the recovery owner.
    start_intent: Option<Intent>,
    disposition: Option<Disposition>,
    publication: Option<std::result::Result<(), SpoolError>>,
    // The admitted worker owns the only strong reference, including while it
    // waits for serial. Its exit makes retained records eligible for recovery.
    submitter: Weak<()>,
}
impl Volatile {
    fn published(&self) -> bool {
        self.publication == Some(Ok(()))
    }
}
struct Parked {
    kind: Disposition,
    next: Instant,
    // A counter-exhausted finish may resume in this owner after publication.
    // Keep its start identity with the exact record, apart from volatile custody.
    start: Option<(FinishRecord, Intent)>,
}
struct Spent {
    record: FinishRecord,
    /// A refused finish can enter a separate fenced closure. A spent closure
    /// keeps its recovery hold even if the finish file still matches.
    closing: bool,
}
/// A replayed finish the writer has settled, kept with the exact selected spool
/// entry until its acknowledgement is durable. It is never submitted again.
struct Settled {
    selected: Arc<dyn SelectedFinish>,
    answer: Disposition,
}
/// The pending removals one inventory found no ticket for: how many rows, and
/// which tasks they name.
#[derive(Default)]
struct Unowned {
    rows: usize,
    tasks: BTreeSet<String>,
}
#[derive(Default)]
struct State {
    report: Report,
    /// The tasks behind `report.unowned_removals`, kept out of the report
    /// because it carries no identities.
    unowned_tasks: BTreeSet<String>,
    workspace_intents: BTreeMap<String, WorkspaceDisposal>,
    settled: BTreeMap<String, Settled>,
    volatile: BTreeMap<String, Volatile>,
    /// The submitters of finishes that still owe a retained claim's settlement.
    /// Holding one keeps its record from every retry of this owner, which would
    /// publish it and release the run without its events.
    unsettled: Vec<Arc<()>>,
    parked: BTreeMap<BudgetKey, Parked>,
    /// E386 protected refusals by run, lineage and epoch, with the refusing
    /// write's error. This process neither submits nor retires these records
    /// again, and claims stay closed while any stands.
    refused: BTreeMap<BudgetKey, StoreError>,
    cursor: FinishTraversal,
    pass_blocked: bool,
    // Suppression lasts for the life of the owner, even if custody is lost.
    exhausted: BTreeMap<BudgetKey, Spent>,
    /// Runs whose finish a pass read and left in place. Startup judgment keeps
    /// them for the life of the owner, even if the file goes afterwards.
    left_parked: BTreeSet<String>,
    pass_spent: BTreeSet<BudgetKey>,
    pass_counter: bool,
    durable_spent: BTreeSet<BudgetKey>,
    parked_leases: Vec<Lease>,
    only_parked_pending: bool,
    /// A completed pass reached the end of the spool with nothing unexamined, so
    /// every committed finish in it has its ticket. This process's own finishes
    /// register theirs when they commit, so it stays true until a later
    /// completed pass finds something unexamined.
    examined: bool,
    /// The latest recovery pass reached the end of the spool without failing.
    /// Unlike `report.recovered` this holds when the pass changed the spool.
    traversed: bool,
    /// A traversal or removal inventory has started and has not reported its
    /// result, so the last one no longer vouches for any run. Set and cleared
    /// under `serial`; an abandoned refresh leaves it set until one completes.
    refreshing: bool,
    /// A recovery pass or a finish submission has used this Owner.
    used: bool,
}
impl State {
    fn ticketed(&self, run: &str) -> bool {
        self.volatile.contains_key(run)
            || self.settled.contains_key(run)
            || self.workspace_intents.contains_key(run)
            || self.left_parked.contains(run)
            || self
                .parked
                .keys()
                .chain(self.refused.keys())
                .chain(self.exhausted.keys())
                .any(|key| key.0 == run)
    }

    /// The latest traversal reached the end of the spool with every entry
    /// examined, the removal inventory finished, no refresh is under way and no
    /// finish worker failed, so custody can be answered run by run. Parked
    /// tickets do not count against it. This is not permission to claim: the
    /// claim gates use `Report::claims_allowed`.
    fn expiry_inventory_known(&self) -> bool {
        self.examined
            && self.traversed
            && !self.refreshing
            && !self.report.inventory_incomplete
            && !self.report.failed
    }

    fn unspooled(&self, v: &Volatile) -> bool {
        let key = budget_key(&v.record);
        if let Some(spent) = self.exhausted.get(&key) {
            !v.published() || spent.record != v.record || !self.durable_spent.contains(&key)
        } else {
            !v.published()
        }
    }

    /// Counts derived from the tickets themselves, never carried across passes.
    fn tally(&mut self) {
        self.report.unspooled = self.volatile.values().filter(|v| self.unspooled(v)).count();
        self.report.held_acknowledgements = self.settled.len();
        self.report.retry_spent = self.exhausted.len();
        self.report.awaiting_handoff = self
            .workspace_intents
            .values()
            .filter(|ticket| ticket.acknowledged_replay && !ticket.handed_off)
            .count();
    }
    /// Take one inventory result into the report. A completed one is exact; a
    /// failed one is a lower bound that never lowers an earlier count or drops
    /// a named task, and leaves the inventory incomplete. Only the failure
    /// comes back.
    fn absorb_inventory(
        &mut self,
        inventory: std::result::Result<Unowned, (Unowned, Failure)>,
    ) -> Option<Failure> {
        match inventory {
            Ok(found) => {
                self.report.unowned_removals = found.rows;
                self.unowned_tasks = found.tasks;
                self.report.inventory_incomplete = false;
                None
            }
            Err((found, failure)) => {
                self.report.unowned_removals = self.report.unowned_removals.max(found.rows);
                self.unowned_tasks.extend(found.tasks);
                self.report.inventory_incomplete = true;
                Some(failure)
            }
        }
    }
}
/// The exact rows committed by the finish that issued the removal intent.
#[derive(Clone)]
pub(in crate::orchestrator::lifecycle_v2) struct WorkspaceDisposal {
    pub lease: orch_core::store::leases::Lease,
    pub run: orch_core::store::Record,
    pub task: Option<orch_core::store::Record>,
    acknowledged_replay: bool,
    /// A completed recovery handoff has judged this acknowledged ticket.
    handed_off: bool,
    pub intent: orch_core::store::intents::Intent,
}

/// Most intents one inventory page asks the store for.
pub(in crate::orchestrator::lifecycle_v2) const INVENTORY_PAGE: usize = 256;

struct Workers {
    closed: bool,
    tasks: JoinSet<()>,
}

#[cfg(test)]
#[derive(Debug, Clone, PartialEq)]
pub(in crate::orchestrator::lifecycle_v2) enum FinishEvent {
    Published(FinishRecord),
    SettlementConsumed(FinishRecord),
    Ack(FinishRecord, OwnedResult<()>),
    AckRetry(FinishRecord, u64),
    AckRetryReturned(FinishRecord, u64),
    CoordinatorReturn(FinishRecord, OwnedResult<Disposition>),
    Forgot(String, u64),
}

#[cfg(test)]
type FinishObserver = Box<dyn Fn(FinishEvent) + Send>;

/// One owner per supervisor generation. The caller keeps it through shutdown.
/// Dropping a request wait never drops publication or an admitted writer future.
pub(in crate::orchestrator::lifecycle_v2) struct Owner {
    storage: Arc<dyn Storage>,
    spool: Arc<dyn FinishSpool>,
    caller: Caller,
    current_lineage: String,
    runtime_policy: bool,
    events: OnceLock<Arc<EventBus>>,
    #[cfg(test)]
    pub(in crate::orchestrator::lifecycle_v2) finish_observer:
        std::sync::Mutex<Option<FinishObserver>>,
    /// A test's shorter `RETRY_BUDGET`: advancing the tokio clock past the real
    /// one would expire every SQLite read deadline after it.
    #[cfg(test)]
    pub(in crate::orchestrator::lifecycle_v2) retry_budget: std::sync::Mutex<Option<Duration>>,
    state: Mutex<State>,
    serial: Mutex<()>,
    capacity: Arc<Semaphore>,
    workers: Mutex<Workers>,
    stopping: tokio::sync::watch::Sender<bool>,
    // Armed before drain, so a retry already asleep sees the same deadline.
    writer_cutoff: tokio::sync::watch::Sender<Option<Instant>>,
}
impl Owner {
    pub(in crate::orchestrator::lifecycle_v2) fn new(
        storage: Arc<dyn Storage>,
        spool: Arc<dyn FinishSpool>,
        caller: Caller,
        current_lineage: String,
    ) -> Arc<Self> {
        Arc::new(Self {
            storage,
            spool,
            caller,
            current_lineage,
            runtime_policy: false,
            events: OnceLock::new(),
            #[cfg(test)]
            finish_observer: Default::default(),
            #[cfg(test)]
            retry_budget: Default::default(),
            state: Mutex::new(State::default()),
            serial: Mutex::new(()),
            capacity: Arc::new(Semaphore::new(32)),
            workers: Mutex::new(Workers {
                closed: false,
                tasks: JoinSet::new(),
            }),
            stopping: tokio::sync::watch::channel(false).0,
            writer_cutoff: tokio::sync::watch::channel(None).0,
        })
    }
    pub(in crate::orchestrator::lifecycle_v2) fn new_runtime(
        storage: Arc<dyn Storage>,
        spool: Arc<dyn FinishSpool>,
        caller: Caller,
        lineage: String,
    ) -> Arc<Self> {
        let mut owner = Self::new(storage, spool, caller, lineage);
        Arc::get_mut(&mut owner)
            .expect("new owner is unshared")
            .runtime_policy = true;
        owner
    }
    /// Where a finish's cascade is announced once it has committed.
    pub(in crate::orchestrator::lifecycle_v2) fn publish_to(&self, events: Arc<EventBus>) {
        // Only the runtime that builds this Owner calls it, once.
        let _ = self.events.set(events);
    }
    #[cfg(test)]
    pub(in crate::orchestrator::lifecycle_v2) fn observe_finish(
        &self,
        event: impl FnOnce() -> FinishEvent,
    ) {
        if let Some(observer) = self.finish_observer.lock().unwrap().as_ref() {
            observer(event());
        }
    }

    #[cfg(test)]
    pub(super) async fn hold_serial(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.serial.lock().await
    }

    pub(in crate::orchestrator::lifecycle_v2) async fn workspace_intent(
        &self,
        run: &str,
    ) -> Option<orch_core::store::intents::Intent> {
        self.state
            .lock()
            .await
            .workspace_intents
            .get(run)
            .map(|ticket| ticket.intent.clone())
    }
    pub(in crate::orchestrator::lifecycle_v2) async fn replay_disposals(
        &self,
    ) -> Vec<WorkspaceDisposal> {
        let state = self.state.lock().await;
        state
            .workspace_intents
            .values()
            .filter(|ticket| ticket.acknowledged_replay)
            .cloned()
            .collect()
    }

    pub(in crate::orchestrator::lifecycle_v2) async fn forget_workspace_intent(
        &self,
        run: &str,
        id: u64,
    ) {
        let mut state = self.state.lock().await;
        if state
            .workspace_intents
            .get(run)
            .is_some_and(|ticket| ticket.intent.id == id)
        {
            state.workspace_intents.remove(run);
            #[cfg(test)]
            self.observe_finish(|| FinishEvent::Forgot(run.to_owned(), id));
        }
    }
    pub(in crate::orchestrator::lifecycle_v2) async fn report(&self) -> Report {
        let mut state = self.state.lock().await;
        state.tally();
        state.report.clone()
    }

    /// Hold the same lock that the report awaits, with access to the independent
    /// exhaustion bit so a fixture needs no finish submission.
    #[cfg(test)]
    pub(in crate::orchestrator::lifecycle_v2) async fn lock_exhaustion(
        &self,
    ) -> tokio::sync::MappedMutexGuard<'_, bool> {
        tokio::sync::MutexGuard::map(self.state.lock().await, |state| {
            &mut state.report.counter_exhausted
        })
    }

    /// The error a protected record was refused with.
    #[cfg(test)]
    pub(in crate::orchestrator::lifecycle_v2) async fn refusal(
        &self,
        record: &FinishRecord,
    ) -> Option<String> {
        let key = (record.run.clone(), record.lineage.clone(), record.epoch);
        self.state
            .lock()
            .await
            .refused
            .get(&key)
            .map(|e| e.to_string())
    }

    #[cfg(test)]
    pub(in crate::orchestrator::lifecycle_v2) async fn holds_unconfirmed_finish(
        &self,
        record: &FinishRecord,
    ) -> bool {
        let state = self.state.lock().await;
        state.report.active == 1
            && state.volatile.get(&record.run).is_some_and(|pending| {
                pending.record == *record && pending.published() && pending.disposition.is_none()
            })
            && !state.workspace_intents.contains_key(&record.run)
    }

    /// Leaves no room to admit a finish until the permits are dropped.
    #[cfg(test)]
    pub(in crate::orchestrator::lifecycle_v2) async fn fill_queue(
        &self,
    ) -> tokio::sync::OwnedSemaphorePermit {
        self.capacity.clone().acquire_many_owned(32).await.unwrap()
    }

    /// True only when the writer applied the complete Failed outcome and the
    /// finish owner acknowledged it.
    pub(in crate::orchestrator::lifecycle_v2) async fn submit_failed_start(
        self: &Arc<Self>,
        record: FinishRecord,
        start: &super::super::start::ClaimedStart,
    ) -> OwnedResult<bool> {
        let lease = &start.lease;
        if start.caller != self.caller
            || lease.run != record.run
            || lease.task != record.task
            || lease.agent != record.agent
            || lease.lineage != record.lineage
            || lease.epoch != record.epoch
        {
            return Err(Failure::Invalid);
        }
        self.submit_gap_free_inner(record, Some(start.intent.clone()))
            .await
            .map(|answer| answer.full_failed)
    }

    #[cfg(test)]
    pub(in crate::orchestrator::lifecycle_v2) async fn submit_gap_free(
        self: &Arc<Self>,
        record: FinishRecord,
    ) -> OwnedResult<Disposition> {
        self.submit_gap_free_inner(record, None)
            .await
            .map(|answer| answer.disposition)
    }

    /// Failed starts have no collector. Refuse gap data before admitting them.
    async fn submit_gap_free_inner(
        self: &Arc<Self>,
        record: FinishRecord,
        start_intent: Option<Intent>,
    ) -> OwnedResult<Settlement> {
        if !record.event_gaps.is_empty() {
            return Err(Failure::Invalid);
        }
        self.submit_inner(record, None, None, start_intent, None)
            .await
    }

    #[cfg(test)]
    pub(in crate::orchestrator::lifecycle_v2) async fn submit(
        self: &Arc<Self>,
        record: FinishRecord,
    ) -> OwnedResult<Disposition> {
        self.submit_collected(record, super::collector::Collector::default())
            .await
    }

    #[cfg(test)]
    pub(in crate::orchestrator::lifecycle_v2) async fn submit_collected(
        self: &Arc<Self>,
        record: FinishRecord,
        collector: super::collector::Collector,
    ) -> OwnedResult<Disposition> {
        self.submit_collected_gated(record, collector, &Arc::new(FinishGate::for_test().await))
            .await
    }

    pub(in crate::orchestrator::lifecycle_v2) fn arm_shutdown(&self, cutoff: Instant) {
        self.writer_cutoff.send_if_modified(|current| {
            if current.is_some() {
                return false;
            }
            *current = Some(cutoff);
            true
        });
    }

    pub(in crate::orchestrator::lifecycle_v2) fn writer_closed(&self) -> bool {
        self.writer_cutoff
            .borrow()
            .is_some_and(|end| Instant::now() >= end)
    }

    pub(in crate::orchestrator::lifecycle_v2) fn shutdown_cutoff(&self) -> Option<Instant> {
        *self.writer_cutoff.borrow()
    }

    /// The ended/reaped supervisor's gate must survive the worker and its waiter.
    #[cfg(test)]
    pub(in crate::orchestrator::lifecycle_v2) async fn submit_collected_gated(
        self: &Arc<Self>,
        record: FinishRecord,
        collector: super::collector::Collector,
        gate: &Arc<FinishGate>,
    ) -> OwnedResult<Disposition> {
        self.submit_inner(record, Some(collector), Some(gate.clone()), None, None)
            .await
            .map(|answer| answer.disposition)
    }

    pub(in crate::orchestrator::lifecycle_v2) async fn submit_reaped(
        self: &Arc<Self>,
        record: FinishRecord,
        collector: super::collector::Collector,
        gate: Option<Arc<FinishGate>>,
        transition: Arc<Mutex<()>>,
    ) -> OwnedResult<Disposition> {
        let transition = gate.is_none().then_some(transition);
        self.submit_inner(record, Some(collector), gate, None, transition)
            .await
            .map(|answer| answer.disposition)
    }

    async fn submit_inner(
        self: &Arc<Self>,
        mut record: FinishRecord,
        collector: Option<super::collector::Collector>,
        gate: Option<Arc<FinishGate>>,
        start_intent: Option<Intent>,
        transition: Option<Arc<Mutex<()>>>,
    ) -> OwnedResult<Settlement> {
        let reaped = collector.is_some();
        let collector = collector.unwrap_or_default();
        self.state.lock().await.used = true;
        replay::bound_summary(&mut record.result);
        // Only a stored record may lack decision provenance: absence is the
        // earlier (v2) spool format, which `recover` reads. A finish authored
        // now names its origin or is refused before it is admitted or spooled.
        if record.policy.decision.is_none()
            || record.project != self.caller.project
            || !matches!(self.caller.principal, Principal::Owner { .. })
            || record.policy.completion_override.is_some_and(|status| {
                !matches!(
                    status,
                    TaskStatus::Review
                        | TaskStatus::Done
                        | TaskStatus::Failed
                        | TaskStatus::Cancelled
                )
            })
        {
            return Err(Failure::Invalid);
        }
        // R36: never spool a new finish carrying an earlier generation token.
        if record.lineage != self.current_lineage {
            self.state.lock().await.report.recovery_required = true;
            return Ok(Disposition::RecoveryRequired.into());
        }
        let permit = match self.capacity.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                return self
                    .retain_rejected(record, collector, start_intent, reaped, Failure::Full)
                    .await;
            }
        };
        let mut workers = self.workers.lock().await;
        if workers.closed {
            return self
                .retain_rejected(record, collector, start_intent, reaped, Failure::Stopped)
                .await;
        }
        while let Some(result) = workers.tasks.try_join_next() {
            if result.is_err() {
                let mut state = self.state.lock().await;
                state.report.failed = true;
                state.report.active = state.report.active.saturating_sub(1);
            }
        }
        let submitter = Arc::new(());
        {
            let mut state = self.state.lock().await;
            if let Some(old) = state.volatile.get(&record.run) {
                if old.record != record || old.start_intent != start_intent {
                    return Err(Failure::Spool(SpoolError::Conflict));
                }
                // One logical finish owns this slot. A duplicate waiter must
                // not queue a worker that can outlive its record's retirement.
                drop(state);
                return self
                    .retain_rejected(record, collector, start_intent, reaped, Failure::Full)
                    .await;
            }
            state
                .volatile
                .entry(record.run.clone())
                .or_insert_with(|| Volatile {
                    record: record.clone(),
                    start_intent,
                    disposition: None,
                    publication: None,
                    submitter: Arc::downgrade(&submitter),
                });
            state.report.active += 1;
            // Seal, confirmed settlement, then release: until the second, the
            // record stays held, also if its worker is lost.
            if collector.owes_settlement() {
                state.unsettled.push(submitter.clone());
            }
        }
        let owner = self.clone();
        let (send, receive) = oneshot::channel();
        workers.tasks.spawn(async move {
            let _permit = permit;
            let mut serial = if transition.is_some() {
                None
            } else if reaped {
                let mut cutoff = owner.writer_cutoff.subscribe();
                tokio::select! {
                    biased;
                    _ = cutoff.wait_for(Option::is_some) => None,
                    serial = owner.serial.lock() => Some(serial),
                }
            } else {
                Some(owner.serial.lock().await)
            };
            // Release ownership before unlocking serial, including on unwind.
            let active_submitter = submitter;
            let drained = if owner.writer_closed() {
                // Wait for an already submitted flush before preserving the
                // remaining event ranges. The writer accepts nothing new now.
                collector.flushed().await;
                collector.capture_loss(&mut record);
                true
            } else {
                let tail = collector.share();
                let drained = collector
                    .drain(owner.storage.as_ref(), owner.caller.clone(), &mut record)
                    .await;
                // The admitted flush has answered. After Stop, preserve any
                // remaining unsent ranges in the finish itself.
                if !drained && owner.shutdown_cutoff().is_some() {
                    tail.capture_loss(&mut record);
                    true
                } else {
                    drained
                }
            };
            if !drained {
                // Unconfirmed: the record stays unpublished and the run owned.
                let mut state = owner.state.lock().await;
                state.report.active -= 1;
                state.report.last_error = Some(Failure::Storage);
                state.report.recovery_required = true;
                let _ = send.send(Err(Failure::Storage));
                return;
            }
            {
                let mut state = owner.state.lock().await;
                state
                    .unsettled
                    .retain(|held| !Arc::ptr_eq(held, &active_submitter));
                state
                    .volatile
                    .get_mut(&record.run)
                    .expect("admitted record")
                    .record = record.clone();
            }
            let publication_attempted =
                reaped && (owner.shutdown_cutoff().is_some() || transition.is_some());
            if publication_attempted {
                // Neither finish lock may delay durable custody after Stop.
                let _ = owner.publish_record(&record).await;
            }
            let late_gate = if let Some(transition) = transition {
                let mut cutoff = owner.writer_cutoff.subscribe();
                let gate_or_cutoff = tokio::select! {
                    biased;
                    armed = cutoff.wait_for(Option::is_some) => {
                        let end = *armed.expect("the finish owner keeps the cutoff sender");
                        Err(end.expect("Stop armed"))
                    },
                    gate = FinishGate::acquire(transition.clone()) => Ok(gate),
                };
                match gate_or_cutoff {
                    Ok(gate) => Some(gate),
                    Err(end) => FinishGate::before(transition, end).await,
                }
            } else {
                None
            };
            if serial.is_none() {
                serial = Some(owner.serial.lock().await);
            }
            let result = owner
                .live(
                    record,
                    gate.as_deref().or(late_gate.as_ref()),
                    publication_attempted,
                )
                .await;
            let mut state = owner.state.lock().await;
            state.report.active -= 1;
            if let Err(error) = result {
                state.report.last_error = Some(error);
                // A spent budget parks this finish alone (E456).
                state.report.recovery_required |= error != Failure::RetrySpent;
            }
            drop(active_submitter);
            drop(serial);
            let _ = send.send(result);
        });
        drop(workers);
        receive.await.map_err(|_| Failure::Stopped)?
    }

    async fn retain_rejected(
        &self,
        mut record: FinishRecord,
        collector: super::collector::Collector,
        start_intent: Option<Intent>,
        reaped: bool,
        failure: Failure,
    ) -> OwnedResult<Settlement> {
        collector.flushed().await;
        let owes = collector.owes_settlement();
        collector.capture_loss(&mut record);
        let mut state = self.state.lock().await;
        if let Some(old) = state.volatile.get(&record.run)
            && (old.record != record || old.start_intent != start_intent)
        {
            return Err(Failure::Spool(SpoolError::Conflict));
        }
        let publishing = Arc::new(());
        let mut publish = false;
        let pending = state.volatile.entry(record.run.clone()).or_insert_with(|| {
            publish = reaped && self.shutdown_cutoff().is_some();
            Volatile {
                record: record.clone(),
                start_intent,
                disposition: None,
                publication: None,
                submitter: if publish {
                    Arc::downgrade(&publishing)
                } else {
                    Weak::new()
                },
            }
        });
        // The refused finish drops its collector, and with it the lines no
        // claim holds yet: with no confirmed settlement the run stays owned.
        if owes && !publish && pending.submitter.strong_count() == 0 {
            let held = Arc::new(());
            pending.submitter = Arc::downgrade(&held);
            state.unsettled.push(held);
        }
        state.report.recovery_required = true;
        state.report.last_error = Some(failure);
        drop(state);
        if publish {
            let _ = self.publish_record(&record).await;
        }
        drop(publishing);
        Err(failure)
    }

    /// Retire only the already-settled record that owns this exact disposal.
    /// This path cannot publish a record or start a finish transaction.
    pub(in crate::orchestrator::lifecycle_v2) async fn acknowledge_workspace_finish(
        &self,
        run: &str,
        intent_id: u64,
    ) -> OwnedResult<()> {
        let _serial = self.serial.lock().await;
        let state = self.state.lock().await;
        if !state
            .workspace_intents
            .get(run)
            .is_some_and(|ticket| ticket.intent.id == intent_id)
        {
            return Err(Failure::Invalid);
        }
        let Some(pending) = state.volatile.get(run) else {
            return Ok(());
        };
        if pending.disposition != Some(Disposition::Committed) {
            return Err(Failure::Invalid);
        }
        let record = pending.record.clone();
        drop(state);
        #[cfg(test)]
        if self.finish_observer.lock().unwrap().is_some() {
            self.observe_finish(|| FinishEvent::AckRetry(record.clone(), intent_id));
            let result = self.acknowledge(&record).await;
            if result.is_ok() {
                self.observe_finish(|| FinishEvent::AckRetryReturned(record.clone(), intent_id));
            }
            return result;
        }
        self.acknowledge(&record).await
    }

    async fn acknowledge(&self, record: &FinishRecord) -> OwnedResult<()> {
        let selected = self
            .spool
            .select_exact(record.clone())
            .await
            .map_err(Failure::Spool)?;
        let removed = selected.is_some();
        if let Some(selected) = selected {
            #[cfg(not(test))]
            selected.acknowledge().await.map_err(Failure::Spool)?;
            #[cfg(test)]
            {
                let acknowledged = selected.acknowledge().await.map_err(Failure::Spool);
                self.observe_finish(|| FinishEvent::Ack(record.clone(), acknowledged));
                acknowledged?;
            }
        }
        let mut state = self.state.lock().await;
        if removed {
            state.report.removed = state.report.removed.saturating_add(1);
        }
        state.volatile.remove(&record.run);
        state.report.unspooled = state.volatile.values().filter(|v| !v.published()).count();
        Ok(())
    }

    async fn publish_record(&self, record: &FinishRecord) -> std::result::Result<(), SpoolError> {
        let publication = self.spool.persist(record.clone()).await;
        #[cfg(test)]
        if publication.is_ok() {
            self.observe_finish(|| FinishEvent::Published(record.clone()));
        }
        let mut state = self.state.lock().await;
        if let Err(error) = publication {
            state.report.last_error = Some(Failure::Spool(error));
        }
        state
            .volatile
            .get_mut(&record.run)
            .expect("owned record")
            .publication = Some(publication);
        state.report.unspooled = state.volatile.values().filter(|v| !v.published()).count();
        publication
    }

    async fn live(
        &self,
        record: FinishRecord,
        gate: Option<&FinishGate>,
        publication_attempted: bool,
    ) -> OwnedResult<Settlement> {
        let previous = self
            .state
            .lock()
            .await
            .volatile
            .get(&record.run)
            .and_then(|v| v.disposition);
        self.state
            .lock()
            .await
            .volatile
            .entry(record.run.clone())
            .or_insert_with(|| Volatile {
                record: record.clone(),
                start_intent: None,
                disposition: previous,
                publication: None,
                submitter: Weak::new(),
            });
        let initially_published = if previous.is_some() {
            // A known settlement can retry only the exact acknowledgement.
            false
        } else if publication_attempted {
            self.state.lock().await.volatile[&record.run].published()
        } else {
            // Drain publication before authoritative exact lookup, even when
            // the publication result is ambiguous.
            self.publish_record(&record).await.is_ok()
        };
        let mut handed_off_at_cutoff = false;
        let settlement = match previous {
            Some(d) => d.into(), // never resubmit a known committed finish
            None => match self.apply(&record, gate).await {
                Err(Failure::Stopped) if self.writer_closed() => {
                    // A retry can have changed the exact record's sync result.
                    // Only a synced file is sufficient to hand off to restart.
                    self.state.lock().await.volatile[&record.run]
                        .publication
                        .ok_or(Failure::Stopped)?
                        .map_err(Failure::Spool)?;
                    handed_off_at_cutoff = true;
                    Disposition::RecoveryRequired.into()
                }
                result => result?,
            },
        };
        let disposition = settlement.disposition;
        if matches!(
            disposition,
            Disposition::Committed | Disposition::Closed | Disposition::RestoreClosed
        ) {
            self.state
                .lock()
                .await
                .volatile
                .get_mut(&record.run)
                .expect("owned record")
                .disposition = Some(disposition);
            #[cfg(test)]
            if previous.is_none() && disposition == Disposition::Committed {
                self.observe_finish(|| FinishEvent::SettlementConsumed(record.clone()));
            }
            self.acknowledge(&record).await?;
        } else {
            let mut state = self.state.lock().await;
            state.report.counter_exhausted |= disposition == Disposition::CounterExhausted;
            state.report.recovery_required |= disposition == Disposition::RecoveryRequired;
            // Ordinary parking retains a volatile record if its first sync
            // failed. At the cutoff the last confirmed sync governs custody.
            if initially_published || handed_off_at_cutoff {
                state.volatile.remove(&record.run);
            }
        }
        let step = self
            .spool
            .traverse(&FinishTraversal::default())
            .await
            .map_err(Failure::Spool)?;
        let mut state = self.state.lock().await;
        state.report.pending = step.pending;
        state.report.unknown_names = step.unrecognized.len();
        Ok(settlement)
    }

    fn budget(&self) -> Duration {
        #[cfg(test)]
        if let Some(short) = *self.retry_budget.lock().unwrap() {
            return short;
        }
        RETRY_BUDGET
    }

    /// The finish's retry budget is spent: it stays parked and this Owner never
    /// submits it again. A later start applies its file afresh.
    async fn spend(&self, key: BudgetKey, record: &FinishRecord, closing: bool) -> Failure {
        let mut state = self.state.lock().await;
        if let std::collections::btree_map::Entry::Vacant(entry) = state.exhausted.entry(key) {
            entry.insert(Spent {
                record: record.clone(),
                closing,
            });
            tracing::warn!(
                retry_spent = state.exhausted.len(),
                "finish retry budget spent; the finish stays parked"
            );
        }
        Failure::RetrySpent
    }

    /// These leases were matched to exact checked records on a completed pass.
    pub(in crate::orchestrator::lifecycle_v2) async fn parked_leases(&self) -> Vec<Lease> {
        self.state.lock().await.parked_leases.clone()
    }

    pub(in crate::orchestrator::lifecycle_v2) async fn only_parked_pending(&self) -> bool {
        self.state.lock().await.only_parked_pending
    }

    async fn classify_spent(&self, seen: &BTreeSet<BudgetKey>) -> OwnedResult<Vec<Lease>> {
        if seen.is_empty() {
            return Ok(Vec::new());
        }
        let view = self
            .storage
            .read(self.caller.clone())
            .await
            .map_err(|_| Failure::Storage)?;
        let leases = view.read_leases().await.map_err(|_| Failure::Storage)?;
        let candidates: Vec<_> = {
            let state = self.state.lock().await;
            leases
                .into_iter()
                .filter(|lease| {
                    let key = (lease.run.clone(), lease.lineage.clone(), lease.epoch);
                    seen.contains(&key)
                        && state.exhausted.get(&key).is_some_and(|spent| {
                            let record = &spent.record;
                            !spent.closing
                                && record.project == self.caller.project
                                && record.lineage == self.current_lineage
                                && record.task == lease.task
                                && record.agent == lease.agent
                                && record.valid_decision()
                        })
                })
                .collect()
        };
        let mut matched = Vec::new();
        for lease in candidates {
            let row = view
                .get(EntityKind::Run, &lease.run)
                .await
                .map_err(|_| Failure::Storage)?;
            if matches!(row.map(|row| row.entity), Some(Entity::Run(run))
                if unfinished(run.status) && run.task_id == lease.task && run.agent_id == lease.agent)
            {
                matched.push(lease);
            }
        }
        Ok(matched)
    }

    async fn apply(
        &self,
        record: &FinishRecord,
        gate: Option<&FinishGate>,
    ) -> OwnedResult<Settlement> {
        if self.writer_closed() {
            return Err(Failure::Stopped);
        }
        if gate.is_none() && !record.event_gaps.is_empty() {
            return Err(Failure::Invalid);
        }
        let key = budget_key(record);
        let (parked, start_intent) = {
            let state = self.state.lock().await;
            if state.refused.contains_key(&key) {
                return Ok(Disposition::RecoveryRequired.into());
            }
            if state.exhausted.contains_key(&key) {
                return Err(Failure::RetrySpent);
            }
            let parked = state.parked.get(&key);
            let start_intent = state
                .volatile
                .get(&record.run)
                .filter(|held| &held.record == record)
                .and_then(|held| held.start_intent.as_ref())
                .or_else(|| {
                    let (parked_record, intent) = parked?.start.as_ref()?;
                    (parked_record == record).then_some(intent)
                })
                .cloned();
            (parked.map(|p| (p.kind, p.next)), start_intent)
        };
        if let Some((Disposition::RecoveryRequired, _)) = parked {
            return if self.restore_footprint(&record.run).await? {
                Ok(Disposition::RestoreClosed.into())
            } else {
                Ok(Disposition::RecoveryRequired.into())
            };
        }
        if let Some((Disposition::CounterExhausted, next)) = parked
            && Instant::now() < next
        {
            return Ok(Disposition::CounterExhausted.into());
        }
        let budget = self.budget();
        let mut deadline = None;
        let mut interval = Duration::from_millis(50);
        let mut closing = false;
        loop {
            // A stop may end a retry episode only between settled submissions.
            // Publication has settled and its record remains recoverable.
            if *self.stopping.borrow() || self.writer_closed() {
                return Err(Failure::Stopped);
            }
            if deadline.is_some_and(|end| Instant::now() >= end) {
                return Err(self.spend(key, record, closing).await);
            }
            // No timeout/select wraps the admitted call. An operation admitted
            // before the budget boundary is retained until settlement.
            // The snapshot and writer submission share the coordinator gate.
            // The original record remains the key for publication and ack.
            let prepared = self.prepare_submission(record).await;
            if self.writer_closed() {
                return Err(Failure::Stopped);
            }
            let result = match prepared {
                Err(error) => Err(error),
                Ok(submission) if closing => close_ended_with_start(
                    self.storage.as_ref(),
                    self.caller.clone(),
                    submission,
                    start_intent.clone(),
                )
                .await
                .map(|()| Disposition::Closed.into()),
                Ok(submission) => match finish_unit(
                    self.storage.as_ref(),
                    self.caller.clone(),
                    submission,
                    self.runtime_policy,
                    start_intent.clone(),
                )
                .await
                {
                    Err(error) => Err(error),
                    // Unlike an earlier lineage's parking, no restore footprint
                    // may retire this record.
                    Ok(Submission::DependentRefused(error)) => {
                        let mut state = self.state.lock().await;
                        state.parked.remove(&key);
                        state.refused.insert(key, error);
                        return Ok(Disposition::RecoveryRequired.into());
                    }
                    Ok(Submission::Settled(attempt)) => {
                        if let Some(events) = self.events.get() {
                            for event in attempt.events {
                                events.emit(event);
                            }
                        }
                        if let FinishOutcome::Finished(finished) = &attempt.outcome
                            && let Some(intent) = &finished.workspace_intent
                        {
                            self.state.lock().await.workspace_intents.insert(
                                record.run.clone(),
                                WorkspaceDisposal {
                                    lease: finished.released.clone(),
                                    run: finished.run.clone(),
                                    task: finished.task.clone(),
                                    acknowledged_replay: false,
                                    handed_off: false,
                                    intent: intent.clone(),
                                },
                            );
                        }
                        let full_failed = matches!(
                            &attempt.outcome,
                            FinishOutcome::Finished(finished)
                                if matches!(&finished.run.entity, Entity::Run(run)
                                    if run.status == RunStatus::Failed)
                        );
                        let disposition = match attempt.outcome {
                            FinishOutcome::Refused(FinishRefusal::EarlierLineage) => {
                                if attempt.restore_closed {
                                    Disposition::RestoreClosed
                                } else {
                                    Disposition::RecoveryRequired
                                }
                            }
                            FinishOutcome::Refused(FinishRefusal::NotSupervisor) => {
                                Disposition::NotSupervisor
                            }
                            FinishOutcome::Refused(_) => Disposition::Closed,
                            _ => Disposition::Committed,
                        };
                        Ok(Settlement {
                            disposition,
                            full_failed,
                        })
                    }
                },
            };
            match result {
                Ok(answer) if answer.disposition == Disposition::Closed && !closing => {
                    closing = true;
                    continue;
                }
                Ok(answer) if answer.disposition == Disposition::NotSupervisor => {
                    return Err(Failure::Invalid);
                }
                Ok(answer) if answer.disposition == Disposition::RecoveryRequired => {
                    self.state.lock().await.parked.insert(
                        key,
                        Parked {
                            kind: Disposition::RecoveryRequired,
                            next: Instant::now(),
                            start: None,
                        },
                    );
                    return Ok(Disposition::RecoveryRequired.into());
                }
                Ok(answer) => {
                    self.state.lock().await.parked.remove(&key);
                    return Ok(answer);
                }
                Err(StoreError::CounterExhausted) => {
                    self.state.lock().await.parked.insert(
                        key,
                        Parked {
                            kind: Disposition::CounterExhausted,
                            next: Instant::now() + Duration::from_secs(2),
                            start: start_intent.map(|intent| (record.clone(), intent)),
                        },
                    );
                    return Ok(Disposition::CounterExhausted.into());
                }
                Err(StoreError::Backend(_) | StoreError::StaleRevision { .. }) => {
                    deadline.get_or_insert_with(|| Instant::now() + budget);
                    self.state.lock().await.report.last_error = Some(Failure::Storage);
                }
                Err(
                    StoreError::InvalidFinish(_)
                    | StoreError::InvalidIntent(_)
                    | StoreError::Unrepresentable,
                ) if !closing => {
                    closing = true;
                    continue;
                }
                Err(_) => return Err(Failure::Invalid),
            }
            let end = deadline.expect("retry answer established a deadline");
            let next = (Instant::now() + interval).min(end);
            let mut stopping = self.stopping.subscribe();
            let mut cutoff = self.writer_cutoff.subscribe();
            loop {
                let writer_end = *cutoff.borrow_and_update();
                if *stopping.borrow() || writer_end.is_some_and(|end| Instant::now() >= end) {
                    return Err(Failure::Stopped);
                }
                tokio::select! {
                    biased;
                    _ = stopping.changed() => return Err(Failure::Stopped),
                    _ = cutoff.changed() => continue,
                    _ = tokio::time::sleep_until(next.min(writer_end.unwrap_or(next))) => break,
                }
            }
            if self.writer_closed() {
                return Err(Failure::Stopped);
            }
            if Instant::now() >= end {
                return Err(self.spend(key, record, closing).await);
            }
            // Retry a failed publication while the logical finish is still
            // pending. This owned I/O is settled before the next writer call.
            let retry_publication = self
                .state
                .lock()
                .await
                .volatile
                .get(&record.run)
                .is_some_and(|v| !v.published());
            if retry_publication {
                let _ = self.publish_record(record).await;
            }
            interval = (interval * 2).min(Duration::from_secs(2));
        }
    }

    async fn prepare_submission(&self, record: &FinishRecord) -> Result<FinishRecord> {
        let mut submission = record.clone();
        if !record.event_gaps.is_empty() {
            submission.event_gaps = super::collector::uncovered_gaps(
                self.storage.as_ref(),
                &self.caller,
                &record.run,
                &record.event_gaps,
            )
            .await?;
        }
        Ok(submission)
    }

    /// Recovery runs to a stable examined inventory before any claim can be
    /// enabled. Each call performs a bounded pass; changes require a fresh pass.
    /// Caller cancellation cannot abandon a selected writer: recovery itself is
    /// registered and drained just like a live finish.
    #[cfg(test)]
    pub(in crate::orchestrator::lifecycle_v2) async fn recover(
        self: &Arc<Self>,
    ) -> OwnedResult<Report> {
        self.recover_with(|_| async { Handoff::default() }).await
    }

    #[cfg(test)]
    pub(in crate::orchestrator::lifecycle_v2) async fn recover_with<F, Fut>(
        self: &Arc<Self>,
        handoff: F,
    ) -> OwnedResult<Report>
    where
        F: FnOnce(Arc<Self>) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Handoff> + Send,
    {
        self.recover_with_gate(FinishGate::for_test().await, handoff)
            .await
            .map(|(report, _)| report)
    }

    /// Keep the recovery handoff owned if the admission waiter is dropped. The
    /// worker stays active through the handoff and records what it left
    /// unresolved in the shared report, so a dropped waiter loses no diagnostic.
    pub(in crate::orchestrator::lifecycle_v2) async fn recover_with_gate<F, Fut>(
        self: &Arc<Self>,
        gate: FinishGate,
        handoff: F,
    ) -> OwnedResult<(Report, FinishGate)>
    where
        F: FnOnce(Arc<Self>) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Handoff> + Send,
    {
        let permit = self
            .capacity
            .clone()
            .try_acquire_owned()
            .map_err(|_| Failure::Full)?;
        let mut workers = self.workers.lock().await;
        if workers.closed {
            return Err(Failure::Stopped);
        }
        while let Some(result) = workers.tasks.try_join_next() {
            if result.is_err() {
                let mut state = self.state.lock().await;
                state.report.failed = true;
                state.report.active = state.report.active.saturating_sub(1);
            }
        }
        {
            let mut state = self.state.lock().await;
            state.used = true;
            state.report.active += 1;
        }
        let owner = self.clone();
        let (send, receive) = oneshot::channel();
        workers.tasks.spawn(async move {
            let _permit = permit;
            let _serial = owner.serial.lock().await;
            owner.state.lock().await.refreshing = true;
            let result = owner.recover_pass(&gate).await;
            // A pass that failed before its handoff has judged nothing: it must
            // neither replace an earlier refusal count nor hide a ticket it
            // acknowledged, so only a completed handoff assigns the count.
            let left = match &result {
                Ok(_) => Some(handoff(owner.clone()).await),
                Err(_) => None,
            };
            // Only a traversal that reached its end with nothing unexamined has
            // given every committed finish its ticket, so only then can the
            // store's pending removals be reconciled with this Owner's tickets.
            // Every pass reads them again: a row that no ticket of this Owner
            // accounts for, whichever writer or earlier process left it, is
            // seen by the next admission, with no restart in between.
            let examined =
                matches!(result, Ok(true)) && owner.state.lock().await.report.unexamined == 0;
            let inventory = if examined {
                Some(owner.inventory_removals().await)
            } else {
                None
            };
            let answer = {
                let mut state = owner.state.lock().await;
                state.report.active -= 1;
                state.refreshing = false;
                if let Some(left) = left {
                    state.report.refused_replays = left.refused;
                    for ticket in state.workspace_intents.values_mut() {
                        ticket.handed_off |= ticket.acknowledged_replay;
                    }
                    if left.refused != 0 {
                        state.report.recovery_required = true;
                    }
                }
                if result.is_ok() {
                    state.examined = examined;
                }
                let mut result = result.map(|_| ());
                if let Some(failure) = inventory.and_then(|read| state.absorb_inventory(read)) {
                    result = result.and(Err(failure));
                }
                if let Err(error) = &result {
                    state.report.last_error = Some(*error);
                    state.report.recovery_required = true;
                }
                state.tally();
                result.map(|()| state.report.clone())
            };
            let _ = send.send(answer.map(|report| (report, gate)));
        });
        drop(workers);
        receive.await.map_err(|_| Failure::Stopped)?
    }
    /// Pending workspace removals the store holds for this project that none of
    /// this Owner's tickets accounts for, whatever their age. A finish that
    /// committed its removal intent and retired its spool record in an earlier
    /// process leaves one; so does any write of this process that keeps no
    /// ticket. A row is deducted only by a ticket with its exact id and typed
    /// payload, so tracked live work is not counted twice. Rows are read in
    /// bounded pages, each counted once; a page that does not advance is a
    /// failure. A row is never turned into authority and nothing is written. On
    /// failure what was found so far comes back with the failure.
    async fn inventory_removals(&self) -> std::result::Result<Unowned, (Unowned, Failure)> {
        use orch_core::store::intents::IntentPayload;

        let known: Vec<_> = self
            .state
            .lock()
            .await
            .workspace_intents
            .values()
            .map(|ticket| ticket.intent.clone())
            .collect();
        let view = self
            .storage
            .read(self.caller.clone())
            .await
            .map_err(|_| (Unowned::default(), Failure::Storage))?;
        let (mut after, mut found) = (0, Unowned::default());
        loop {
            let Ok(page) = view.read_pending_intents(after, INVENTORY_PAGE).await else {
                return Err((found, Failure::Storage));
            };
            if page.is_empty() {
                return Ok(found);
            }
            // A page that does not advance would never end: it is incomplete.
            if page.iter().any(|row| row.id <= after) || page.windows(2).any(|w| w[0].id >= w[1].id)
            {
                return Err((found, Failure::Storage));
            }
            after = page[page.len() - 1].id;
            for row in &page {
                let IntentPayload::WorkspaceRemove { task } = &row.payload else {
                    continue;
                };
                if !known
                    .iter()
                    .any(|ticket| ticket.id == row.id && ticket.payload == row.payload)
                {
                    found.rows += 1;
                    found.tasks.insert(task.clone());
                }
            }
        }
    }
    /// Whether the last inventory found a removal of `task`'s workspace that is
    /// pending with no ticket here. Such a task must not be claimed: the claim
    /// would reuse the directory that the removal still names (E451). The answer
    /// is as fresh as the recovery pass the claim has just run.
    pub(in crate::orchestrator::lifecycle_v2) async fn removal_pending(&self, task: &str) -> bool {
        self.state.lock().await.unowned_tasks.contains(task)
    }

    /// E451 disclosure for startup. The project-relative name is only a report:
    /// deriving it neither opens the workspace nor creates a cleanup ticket.
    pub(in crate::orchestrator::lifecycle_v2) async fn retained_workspace_paths(
        &self,
    ) -> Vec<(String, PathBuf)> {
        use orch_core::store::intents::IntentPayload;

        let state = self.state.lock().await;
        let replayed = state.workspace_intents.values().filter_map(|ticket| {
            let payload = &ticket.intent.payload;
            match payload {
                IntentPayload::WorkspaceRemove { task }
                    if ticket.acknowledged_replay && ticket.handed_off =>
                {
                    Some(task)
                }
                _ => None,
            }
        });
        let tasks: BTreeSet<_> = state.unowned_tasks.iter().chain(replayed).collect();
        let root = Path::new(".orchestry/workspaces");
        tasks
            .into_iter()
            .map(|task| (task.clone(), root.join(task)))
            .collect()
    }
    /// The report a joined caller reads. Once recovery has examined every
    /// finish, the removals written since the last admission are counted first,
    /// so a drain or shutdown reports what the store holds without a restart.
    /// Waiting on the serial lock lets any admitted worker settle its tickets.
    pub(in crate::orchestrator::lifecycle_v2) async fn joined_report(&self) -> Report {
        let _serial = self.serial.lock().await;
        let examined = {
            let mut state = self.state.lock().await;
            let examined = state.examined && state.report.unexamined == 0;
            state.refreshing |= examined;
            examined
        };
        let inventory = if examined {
            Some(self.inventory_removals().await)
        } else {
            None
        };
        let mut state = self.state.lock().await;
        if let Some(read) = inventory {
            state.refreshing = false;
            if let Some(failure) = state.absorb_inventory(read) {
                state.report.last_error = Some(failure);
                state.report.recovery_required = true;
            }
        }
        state.tally();
        state.report.clone()
    }
    /// True once, and only if nothing has used this Owner yet. Every claim
    /// admission runs a recovery pass first and every finish is submitted here,
    /// so a true answer means this process has done neither (E445).
    pub(in crate::orchestrator::lifecycle_v2) async fn first_use(&self) -> bool {
        !std::mem::replace(&mut self.state.lock().await.used, true)
    }
    /// The last completed pass reached the end of the spool.
    pub(in crate::orchestrator::lifecycle_v2) async fn examined(&self) -> bool {
        let state = self.state.lock().await;
        state.examined && state.report.unexamined == 0
    }
    /// Whether an expiry pass may run at all. See `State::expiry_inventory_known`.
    pub(in crate::orchestrator::lifecycle_v2) async fn expiry_inventory_known(&self) -> bool {
        self.state.lock().await.expiry_inventory_known()
    }
    /// The checked view, held for expiry's completion unit: no traversal,
    /// inventory result or worker failure is recorded until the guard drops.
    /// `serial` is not taken, so a publication in flight neither delays nor
    /// refuses completion. `None` while the view is unknown.
    pub(in crate::orchestrator::lifecycle_v2) async fn expiry_view(
        &self,
    ) -> Option<impl Sized + '_> {
        let state = self.state.lock().await;
        state.expiry_inventory_known().then_some(state)
    }
    /// Serialize one expiry member with publication and with registration. The
    /// caller holds its admission lock, so a held `serial` withholds custody
    /// instead of waiting out a settlement. Finish submissions register, and
    /// record a failed worker, under state without `serial`: recheck the view
    /// and the ticket after the spool lookup, then keep both locks through this
    /// member's settlement only.
    pub(in crate::orchestrator::lifecycle_v2) async fn expiry_custody(
        &self,
        run: &str,
    ) -> std::result::Result<impl Sized + '_, Withheld> {
        let Ok(serial) = self.serial.try_lock() else {
            let mut state = self.state.lock().await;
            // A refresh holding `serial` is not publication contention.
            if !state.expiry_inventory_known() {
                return Err(Withheld::Unknown);
            }
            state.report.contended_expiries = state.report.contended_expiries.saturating_add(1);
            return Err(Withheld::Contended);
        };
        let free = self.free_under(serial, run).await;
        let state = self.state.lock().await;
        if !state.expiry_inventory_known() {
            return Err(Withheld::Unknown);
        }
        match free {
            Some(serial) if !state.ticketed(run) => Ok((state, serial)),
            _ => Err(Withheld::Owned),
        }
    }

    /// The serial guard, only while neither a ticket nor a spool file has
    /// custody of `run`'s finish and no pass left it parked; a failed lookup
    /// keeps it too. Hold the guard through the fenced write that judges the run.
    pub(in crate::orchestrator::lifecycle_v2) async fn custody_free(
        &self,
        run: &str,
    ) -> Option<tokio::sync::MutexGuard<'_, ()>> {
        let serial = self.serial.lock().await;
        self.free_under(serial, run).await
    }
    /// `custody_free` under a `serial` guard the caller already holds.
    async fn free_under<'a>(
        &self,
        serial: tokio::sync::MutexGuard<'a, ()>,
        run: &str,
    ) -> Option<tokio::sync::MutexGuard<'a, ()>> {
        let ticketed = {
            let state = self.state.lock().await;
            state.ticketed(run)
        };
        if ticketed {
            return None;
        }
        // Only a synced absence answers `None`: any file under this run's name,
        // whatever it holds, is found or refused.
        let probe = presence_probe(&self.caller.project, run);
        matches!(self.spool.select_exact(probe).await, Ok(None)).then_some(serial)
    }
    pub(in crate::orchestrator::lifecycle_v2) async fn report_kept(&self, kept: usize) {
        self.state.lock().await.report.kept_runs = kept;
    }
    /// A count only, never an identity.
    pub(in crate::orchestrator::lifecycle_v2) async fn note_parked(&self) {
        let parked = self.state.lock().await.left_parked.len();
        if parked != 0 {
            tracing::warn!(parked_finishes = parked, "startup left finishes parked");
        }
    }
    async fn restore_footprint(&self, run: &str) -> OwnedResult<bool> {
        let snapshot = self
            .storage
            .read(self.caller.clone())
            .await
            .map_err(|_| Failure::Storage)?;
        let ended = snapshot
            .get(EntityKind::Run, run)
            .await
            .map_err(|_| Failure::Storage)?
            .is_some_and(|row| matches!(row.entity,Entity::Run(r) if !unfinished(r.status)));
        Ok(ended
            && !snapshot
                .read_leases()
                .await
                .map_err(|_| Failure::Storage)?
                .iter()
                .any(|lease| lease.run == run))
    }
    async fn legacy(&self, project: &str, run: &str, lineage: &str) -> OwnedResult<Disposition> {
        if project != self.caller.project {
            return Ok(Disposition::RecoveryRequired);
        }
        // Never build an outcome from absent legacy facts. A known old lineage
        // may be disposed of only on the independently proven restore footprint.
        if lineage != self.current_lineage && self.restore_footprint(run).await? {
            Ok(Disposition::RestoreClosed)
        } else {
            Ok(Disposition::RecoveryRequired)
        }
    }
    /// Retry only the exact acknowledgement of a replay the writer has settled.
    /// A checked acknowledgement of an entry that is already gone is the durable
    /// absence barrier, so one retry covers a failure before the unlink and one
    /// after it. Neither can submit the finish again, and only a durable
    /// acknowledgement makes the removal ticket eligible for disposal.
    async fn discharge(&self, run: &str) -> OwnedResult<()> {
        let Some((selected, answer)) = self
            .state
            .lock()
            .await
            .settled
            .get(run)
            .map(|held| (held.selected.clone(), held.answer))
        else {
            return Ok(());
        };
        selected.acknowledge().await.map_err(Failure::Spool)?;
        let mut state = self.state.lock().await;
        state.settled.remove(run);
        state.report.held_acknowledgements = state.settled.len();
        state.report.removed = state.report.removed.saturating_add(1);
        if answer == Disposition::Committed
            && let StoredFinish::V2(record) = selected.record()
            && let Some(ticket) = state.workspace_intents.get_mut(&record.run)
            && ticket.lease.lineage == record.lineage
            && ticket.lease.epoch == record.epoch
            && ticket.lease.task == record.task
            && ticket.lease.agent == record.agent
        {
            ticket.acknowledged_replay = true;
        }
        Ok(())
    }
    /// Whether the traversal reached its end, as opposed to its per-call bound.
    async fn recover_pass(&self, gate: &FinishGate) -> OwnedResult<bool> {
        {
            let mut state = self.state.lock().await;
            state.report.recovered = false;
            state.traversed = false;
            state.only_parked_pending = false;
            state.parked_leases.clear();
            state.durable_spent.clear();
        }
        // An acknowledgement failure may end this pass, but R129 still
        // requires a publication attempt for each exhausted, unspooled
        // finish. This work takes no new writer budget or classification.
        let unpublished: Vec<_> = {
            let state = self.state.lock().await;
            state
                .volatile
                .values()
                .filter(|v| {
                    v.submitter.strong_count() == 0
                        && !v.published()
                        && state.exhausted.contains_key(&budget_key(&v.record))
                })
                .map(|v| v.record.clone())
                .collect()
        };
        for record in unpublished {
            let _ = self.publish_record(&record).await;
        }
        let held: Vec<_> = self.state.lock().await.settled.keys().cloned().collect();
        for run in held {
            self.discharge(&run).await?;
        }
        let retry: Vec<_> = {
            let state = self.state.lock().await;
            state
                .volatile
                .values()
                .filter(|v| v.submitter.strong_count() == 0)
                // Spent finishes only need publication above and wait for a
                // new owner to submit them again.
                .filter(|v| !state.exhausted.contains_key(&budget_key(&v.record)))
                .map(|v| v.record.clone())
                .collect()
        };
        for record in retry {
            match self.live(record, Some(gate), false).await {
                Err(Failure::RetrySpent) => {}
                answer => {
                    answer?;
                }
            }
        }
        let (mut cursor, mut blocked, mut seen, mut counter) = {
            let state = self.state.lock().await;
            (
                state.cursor.clone(),
                state.pass_blocked,
                state.pass_spent.clone(),
                state.pass_counter,
            )
        };
        // Bound work per call without restarting at the first parked file.
        for _ in 0..256 {
            let step = self.spool.traverse(&cursor).await.map_err(Failure::Spool)?;
            let exhausted = step.exhausted();
            let terminal = step.entry.is_none();
            {
                let mut state = self.state.lock().await;
                state.report.pending = step.pending;
                state.report.unexamined = step.unexamined;
                state.report.unknown_names = step.unrecognized.len();
            }
            cursor = step.cursor;
            if let Some(entry) = step.entry {
                match entry {
                    Err(error) => {
                        blocked = true;
                        self.state.lock().await.report.last_error = Some(Failure::Spool(error));
                    }
                    Ok(selected) => {
                        let answer = match selected.record() {
                            StoredFinish::V2(record) if record.project == self.caller.project => {
                                // An armed finish may publish while this pass
                                // holds the transition gate it still needs.
                                let submitting = self
                                    .state
                                    .lock()
                                    .await
                                    .volatile
                                    .get(&record.run)
                                    .is_some_and(|v| v.submitter.strong_count() != 0);
                                if submitting {
                                    Ok(Disposition::RecoveryRequired)
                                } else {
                                    self.apply(record, Some(gate))
                                        .await
                                        .map(|answer| answer.disposition)
                                }
                            }
                            StoredFinish::Damaged => Ok(Disposition::Closed),
                            StoredFinish::Legacy {
                                project,
                                run,
                                lineage,
                                ..
                            } => self.legacy(project, run, lineage).await,
                            StoredFinish::V2(_) => Ok(Disposition::RecoveryRequired),
                        };
                        if !matches!(
                            answer,
                            Ok(Disposition::Committed
                                | Disposition::Closed
                                | Disposition::RestoreClosed)
                        ) {
                            let left = match selected.record() {
                                StoredFinish::V2(record) => Some((&record.project, &record.run)),
                                StoredFinish::Legacy { project, run, .. } => Some((project, run)),
                                StoredFinish::Damaged => None,
                            };
                            if let Some((project, run)) = left
                                && *project == self.caller.project
                            {
                                self.state.lock().await.left_parked.insert(run.clone());
                            }
                        }
                        match answer {
                            Err(Failure::RetrySpent) => {
                                if let StoredFinish::V2(record) = selected.record() {
                                    let key = budget_key(record);
                                    let state = self.state.lock().await;
                                    let exact = state
                                        .exhausted
                                        .get(&key)
                                        .is_some_and(|spent| &spent.record == record.as_ref());
                                    let published =
                                        state.volatile.get(&record.run).is_none_or(|v| {
                                            v.published() && &v.record == record.as_ref()
                                        });
                                    if exact && published {
                                        seen.insert(key);
                                    } else {
                                        blocked = true;
                                    }
                                }
                            }
                            Err(failure) => return Err(failure),
                            Ok(
                                answer @ (Disposition::Committed
                                | Disposition::Closed
                                | Disposition::RestoreClosed),
                            ) => {
                                if let StoredFinish::V2(record) = selected.record() {
                                    // The writer has settled this finish. Keep its
                                    // exact entry until the acknowledgement is durable.
                                    let run = record.run.clone();
                                    let mut state = self.state.lock().await;
                                    state.settled.insert(
                                        run.clone(),
                                        Settled {
                                            selected: selected.clone(),
                                            answer,
                                        },
                                    );
                                    state.report.held_acknowledgements = state.settled.len();
                                    drop(state);
                                    self.discharge(&run).await?;
                                } else {
                                    selected.acknowledge().await.map_err(Failure::Spool)?;
                                    let mut state = self.state.lock().await;
                                    state.report.removed = state.report.removed.saturating_add(1);
                                    if matches!(selected.record(), StoredFinish::Damaged) {
                                        state.report.terminal_removed =
                                            state.report.terminal_removed.saturating_add(1);
                                    }
                                }
                            }
                            Ok(Disposition::CounterExhausted) => {
                                counter = true;
                                self.state.lock().await.report.counter_exhausted = true;
                            }
                            Ok(Disposition::RecoveryRequired | Disposition::NotSupervisor) => {
                                blocked = true
                            }
                        }
                    }
                }
            }
            if terminal {
                let parked_leases = if exhausted {
                    self.classify_spent(&seen).await
                } else {
                    Ok(Vec::new())
                };
                let mut state = self.state.lock().await;
                state.cursor = FinishTraversal::default();
                state.pass_blocked = false;
                state.pass_spent.clear();
                state.pass_counter = false;
                // Held even if this walk no longer finds its file.
                blocked |= !state.refused.is_empty();
                if exhausted {
                    state.durable_spent = seen;
                    state.parked_leases = parked_leases?;
                    // Every historically spent finish must still be present
                    // and classified; the lease match is independent of that
                    // exact proof of durable custody.
                    blocked |= state.exhausted.keys().any(|key| {
                        !state.parked_leases.iter().any(|lease| {
                            lease.run == key.0 && lease.lineage == key.1 && lease.epoch == key.2
                        })
                    });
                    state.only_parked_pending = !blocked && !counter;
                }
                // Only now: a pass that could not classify its spent leases
                // is a failed pass, and must not reopen expiry.
                state.traversed = true;
                state.report.recovered = exhausted;
                state.report.recovery_required = blocked;
                return Ok(true);
            }
            let mut state = self.state.lock().await;
            state.cursor = cursor.clone();
            state.pass_blocked = blocked;
            state.pass_spent.clone_from(&seen);
            state.pass_counter = counter;
            state.report.recovery_required = blocked;
        }
        Ok(false)
    }
    /// The authorized stop renderer uses identities only for the explicitly
    /// requested loss inventory; routine diagnostics remain counts/classes.
    pub(in crate::orchestrator::lifecycle_v2) async fn unsafe_finishes(&self) -> Vec<String> {
        let mut unsafe_runs = Vec::new();
        let spent = {
            let state = self.state.lock().await;
            let mut spent = Vec::new();
            for (id, v) in &state.volatile {
                if v.disposition.is_some() {
                    continue;
                }
                if !v.published() {
                    unsafe_runs.push(id.clone());
                } else if state.exhausted.contains_key(&budget_key(&v.record)) {
                    spent.push(v.record.clone());
                }
            }
            spent
        };
        for record in spent {
            let run = record.run.clone();
            if !matches!(self.spool.select_exact(record).await, Ok(Some(_))) {
                unsafe_runs.push(run);
            }
        }
        unsafe_runs.sort();
        unsafe_runs
    }
    pub(in crate::orchestrator::lifecycle_v2) async fn shutdown(&self) -> OwnedResult<Report> {
        self.stopping.send_replace(true);
        let mut workers = self.workers.lock().await;
        workers.closed = true;
        while let Some(result) = workers.tasks.join_next().await {
            if result.is_err() {
                let mut state = self.state.lock().await;
                state.report.failed = true;
                state.report.active = state.report.active.saturating_sub(1);
            }
        }
        drop(workers);
        let report = self.joined_report().await;
        if report.failed {
            Err(Failure::Stopped)
        } else {
            Ok(report)
        }
    }
}

/// One finish's retry budget: its run and the claim it finishes.
fn budget_key(record: &FinishRecord) -> BudgetKey {
    (record.run.clone(), record.lineage.clone(), record.epoch)
}

/// R129 names a finish file by project and run alone, which is all this asks
/// for. The other fields are placeholders: a file that differs is a refusal.
fn presence_probe(project: &str, run: &str) -> FinishRecord {
    use crate::container::finish_spool::port::FinishPolicy;
    FinishRecord {
        project: project.to_owned(),
        run: run.to_owned(),
        task: String::new(),
        agent: String::new(),
        lineage: String::new(),
        epoch: 0,
        outcome: orch_core::store::finish::RunOutcome {
            status: RunStatus::Cancelled,
            finished_at: String::new(),
            error: None,
            error_kind: None,
            tokens: None,
        },
        result: None,
        usage: Default::default(),
        last_event_number: None,
        event_gaps: Vec::new(),
        policy: FinishPolicy {
            decision: None,
            attempt: 0,
            max_attempts: 0,
            task_autonomous: false,
            remote_controlled: false,
            approval_policy: None,
            completion_override: None,
            local_accounting: false,
            runtime_ms: 0,
            remove_workspace: false,
            now_ms: 0,
            retry: None,
        },
    }
}

#[cfg(test)]
mod rejection_tests {
    use super::super::{collector::Collector, owner_tests::spool, tests::seed};
    use super::*;
    use crate::container::diagnostic_fixture::Fixture;
    #[tokio::test]
    async fn recovery_leaves_admitted_collector_with_its_worker() {
        for kind in ["file", "sqlite"] {
            let f = Fixture::new(kind).await;
            let record = seed(f.storage.as_ref()).await;
            let owner = Owner::new(
                f.storage.clone(),
                spool(&f).await,
                caller(),
                record.lineage.clone(),
            );
            let final_output = orch_domain::RunEvent {
                timestamp: "2026-01-01T00:00:00.000Z".into(),
                event_type: orch_domain::RunEventType::AgentOutput,
                data: serde_json::json!({"text": "final output"}),
            };
            let mut collector = Collector::default();
            collector.push(final_output.clone()).unwrap();

            // Run the recovery pass with its production serial guard. Polling
            // submission once admits the worker, which cannot drain under this guard.
            let serial = owner.serial.lock().await;
            let mut submission = std::pin::pin!(owner.submit_collected(record.clone(), collector));
            assert!(futures::poll!(&mut submission).is_pending());
            assert_eq!(owner.report().await.active, 1);
            assert!(
                owner
                    .recover_pass(&FinishGate::for_test().await)
                    .await
                    .unwrap()
            );
            let running_during_recovery = {
                let view = f.storage.read(caller()).await.unwrap();
                view.read_lease(&record.task).await.unwrap().is_some()
            };
            drop(serial);

            let answer = submission.await;
            owner.recover().await.unwrap();
            let stopped = owner.shutdown().await.map(|report| report.active);
            let view = f.storage.read(caller()).await.unwrap();
            let rows = view.read_events(&record.run, 0, 10).await.unwrap();
            let output: Vec<_> = rows
                .iter()
                .filter(|row| row.event.event_type == orch_domain::RunEventType::AgentOutput)
                .map(|row| (row.seq, row.event.clone()))
                .collect();
            assert_eq!(
                (running_during_recovery, answer, stopped, output),
                (
                    true,
                    Ok(Disposition::Committed),
                    Ok(0),
                    vec![(1, final_output)]
                ),
                "{kind}"
            );
            assert!(view.read_event_gaps(&record.run).await.unwrap().is_empty());
            assert_eq!(view.read_totals().await.unwrap().runs, 1);
            drop(view);
            if let Some(sqlite) = &f.sqlite {
                sqlite.close().await.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn recovery_retries_after_admitted_worker_is_cancelled() {
        let f = Fixture::new("memory").await;
        let record = seed(f.storage.as_ref()).await;
        let owner = Owner::new(
            f.storage.clone(),
            spool(&f).await,
            caller(),
            record.lineage.clone(),
        );

        let serial = owner.serial.lock().await;
        let mut submission = std::pin::pin!(owner.submit(record.clone()));
        assert!(futures::poll!(&mut submission).is_pending());
        assert!(
            owner
                .recover_pass(&FinishGate::for_test().await)
                .await
                .unwrap()
        );
        assert_eq!(owner.unsafe_finishes().await, vec![record.run.clone()]);
        assert_eq!(owner.submit(record).await, Err(Failure::Full));
        assert_eq!(owner.report().await.active, 1);
        owner.workers.lock().await.tasks.abort_all();
        assert_eq!(submission.await, Err(Failure::Stopped));
        drop(serial);

        let report = owner.recover().await.unwrap();
        assert!(report.failed);
        assert_eq!(report.active, 0);
        assert_eq!(report.unspooled, 0);
        assert_eq!(report.removed, 1);
        assert_eq!(owner.shutdown().await.unwrap_err(), Failure::Stopped);
        let view = f.storage.read(caller()).await.unwrap();
        assert_eq!(view.read_totals().await.unwrap().runs, 1);
    }

    #[tokio::test]
    async fn full_or_stopped_queue_keeps_finish_and_captures_the_dropped_final_collector_gap() {
        for kind in ["memory", "file", "sqlite"] {
            for stopped in [false, true] {
                let f = Fixture::new(kind).await;
                let r = seed(f.storage.as_ref()).await;
                let caller = Caller {
                    project: "p".into(),
                    principal: Principal::Owner {
                        identity: "daemon".into(),
                    },
                };
                let owner = Owner::new(
                    f.storage.clone(),
                    spool(&f).await,
                    caller.clone(),
                    r.lineage.clone(),
                );
                let mut permit = Some(owner.capacity.clone().acquire_many_owned(32).await.unwrap());
                if stopped {
                    drop(permit.take());
                    owner.shutdown().await.unwrap();
                }
                let mut collector = Collector::default();
                for n in 0..3 {
                    collector
                        .push(orch_domain::RunEvent {
                            timestamp: "2026-01-01T00:00:00.000Z".into(),
                            event_type: orch_domain::RunEventType::AgentOutput,
                            data: serde_json::json!(n),
                        })
                        .unwrap();
                }
                assert_eq!(
                    owner.submit_collected(r, collector).await,
                    Err(if stopped {
                        Failure::Stopped
                    } else {
                        Failure::Full
                    })
                );
                assert_eq!(owner.unsafe_finishes().await, vec!["run"]);
                assert_eq!(owner.report().await.unspooled, 1);
                assert!(!owner.report().await.claims_allowed());
                let snap = f.storage.read(caller.clone()).await.unwrap();
                assert!(
                    matches!(snap.get(EntityKind::Run,"run").await.unwrap().unwrap().entity,Entity::Run(r) if r.status==RunStatus::Running)
                );
                assert!(snap.read_event_gaps("run").await.unwrap().is_empty());
                drop(snap);
                if !stopped {
                    // Release held capacity without ever queuing a rejected write.
                    drop(permit.take());
                    owner.recover().await.unwrap();
                    owner.recover().await.unwrap();
                    let gaps = f
                        .storage
                        .read(caller)
                        .await
                        .unwrap()
                        .read_event_gaps("run")
                        .await
                        .unwrap();
                    assert_eq!(
                        gaps,
                        vec![orch_core::store::events::EventGap {
                            after_seq: 0,
                            dropped: 3
                        }]
                    );
                    assert!(owner.unsafe_finishes().await.is_empty());
                    owner.shutdown().await.unwrap();
                }
                if let Some(s) = &f.sqlite {
                    s.close().await.unwrap();
                }
            }
        }
    }

    struct Noncommit {
        inner: Arc<dyn Storage>,
        calls: std::sync::atomic::AtomicUsize,
        times: std::sync::Mutex<Vec<Instant>>,
        stale: bool,
        entered: tokio::sync::Notify,
        delay: Option<fn(&[Instant]) -> Duration>,
    }
    #[async_trait::async_trait]
    impl Storage for Noncommit {
        async fn read(&self, c: Caller) -> Result<Box<dyn orch_core::store::ReadSnapshot>> {
            self.inner.read(c).await
        }
        async fn write(&self, _: Caller, _: Lane, _: orch_core::store::WriteWork) -> Result<()> {
            panic!("ordinary write")
        }
        async fn write_daemon_owned(
            &self,
            _: Caller,
            _: Lane,
            _: orch_core::store::WriteWork,
            _: Arc<dyn orch_core::store::CommitEvidence>,
        ) -> Result<()> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let delay = {
                let mut times = self.times.lock().unwrap();
                times.push(Instant::now());
                self.delay.map(|delay| delay(&times))
            };
            self.entered.notify_one();
            if let Some(delay) = delay.filter(|delay| !delay.is_zero()) {
                tokio::time::sleep(delay).await;
            }
            Err(if self.stale {
                StoreError::StaleRevision {
                    kind: EntityKind::Run,
                    id: "run".into(),
                    expected: orch_core::store::Revision::ONE,
                    actual: None,
                }
            } else {
                StoreError::Backend(orch_core::Error::other("opaque failure"))
            })
        }
    }
    fn caller() -> Caller {
        Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "daemon".into(),
            },
        }
    }
    #[tokio::test]
    async fn retry_budget_never_resubmits_at_boundary_and_exhaustion_parks_same_owner() {
        for stale in [false, true] {
            let f = Fixture::new("memory").await;
            let r = seed(f.storage.as_ref()).await;
            let storage = Arc::new(Noncommit {
                inner: f.storage.clone(),
                calls: Default::default(),
                times: Default::default(),
                stale,
                entered: Default::default(),
                delay: None,
            });
            let owner = Owner::new(
                storage.clone(),
                spool(&f).await,
                caller(),
                r.lineage.clone(),
            );
            tokio::time::pause();
            let start = Instant::now();
            assert_eq!(owner.apply(&r, None).await, Err(Failure::RetrySpent));
            let times = storage.times.lock().unwrap().clone();
            assert!(times.len() > 2);
            assert!(times.iter().all(|t| *t < start + Duration::from_secs(60)));
            assert!(
                times
                    .windows(2)
                    .all(|t| t[1] - t[0] >= Duration::from_millis(50))
            );
            let elapsed = Instant::now() - start;
            assert!((Duration::from_secs(60)..=Duration::from_millis(60_001)).contains(&elapsed));
            assert_eq!(owner.apply(&r, None).await, Err(Failure::RetrySpent));
            assert_eq!(
                storage.calls.load(std::sync::atomic::Ordering::SeqCst),
                times.len()
            );
            tokio::time::resume();
        }
    }
    #[tokio::test]
    async fn budget_starts_at_delayed_first_answer_and_retains_the_admitted_final_call() {
        let f = Fixture::new("memory").await;
        let record = seed(f.storage.as_ref()).await;
        let storage = Arc::new(Noncommit {
            inner: f.storage.clone(),
            calls: Default::default(),
            times: Default::default(),
            stale: false,
            entered: Default::default(),
            delay: Some(|times| {
                if times.len() == 1 {
                    Duration::from_secs(70)
                } else if times[times.len() - 1] - times[0] >= Duration::from_secs(128) {
                    Duration::from_secs(3)
                } else {
                    Duration::ZERO
                }
            }),
        });
        let owner = Owner::new(
            storage.clone(),
            spool(&f).await,
            caller(),
            record.lineage.clone(),
        );
        tokio::time::pause();
        assert_eq!(owner.apply(&record, None).await, Err(Failure::RetrySpent));
        let times = storage.times.lock().unwrap();
        let first_answer = times[0] + Duration::from_secs(70);
        let deadline = first_answer + RETRY_BUDGET;
        assert!(
            (Duration::from_millis(50)..=Duration::from_millis(52))
                .contains(&(times[1] - first_answer))
        );
        let last = *times.last().unwrap();
        assert!(last >= deadline - Duration::from_secs(2) && last < deadline);
        assert!(
            (Duration::from_secs(3)..=Duration::from_millis(3_001))
                .contains(&(Instant::now() - last))
        );
        assert!(Instant::now() > deadline);
        tokio::time::resume();
    }

    #[tokio::test]
    async fn join_au2_finite_noncommit_script_retains_exact_owner_on_both_ports() {
        use crate::container::finish_spool::port::StoredFinish;
        use std::sync::atomic::Ordering::SeqCst;

        for kind in ["sqlite", "file"] {
            let f = Fixture::new(kind).await;
            let record = seed(f.storage.as_ref()).await;
            let sp = spool(&f).await;
            let storage = Arc::new(Noncommit {
                inner: f.storage.clone(),
                calls: Default::default(),
                times: Default::default(),
                stale: false,
                entered: Default::default(),
                delay: None,
            });
            let owner = Owner::new(
                storage.clone(),
                sp.clone(),
                caller(),
                record.lineage.clone(),
            );
            let events = Arc::new(std::sync::Mutex::new(Vec::new()));
            *owner.finish_observer.lock().unwrap() = Some(Box::new({
                let events = events.clone();
                move |event| events.lock().unwrap().push(event)
            }));
            let held = f
                .storage
                .read(caller())
                .await
                .unwrap()
                .read_lease(&record.task)
                .await
                .unwrap();
            *owner.retry_budget.lock().unwrap() = Some(Duration::from_millis(40));
            let controller = async {
                storage.entered.notified().await;
                assert!(owner.holds_unconfirmed_finish(&record).await);
            };
            let (_, outcome) = tokio::time::timeout(Duration::from_secs(30), async {
                tokio::join!(controller, owner.submit(record.clone()))
            })
            .await
            .expect("bounded owner script");
            assert_eq!(outcome, Err(Failure::RetrySpent));
            assert_eq!(storage.calls.load(SeqCst), 1);
            {
                let state = owner.state.lock().await;
                assert!(state.exhausted.contains_key(&(
                    record.run.clone(),
                    record.lineage.clone(),
                    record.epoch
                )));
                let retained = state
                    .volatile
                    .get(&record.run)
                    .expect("AU2 retains exact unresolved custody");
                assert!(retained.published() && retained.disposition.is_none());
                assert_eq!(retained.record, record);
            }
            assert_eq!(owner.apply(&record, None).await, Err(Failure::RetrySpent));
            assert_eq!(storage.calls.load(SeqCst), 1);
            assert!(matches!(events.lock().unwrap().as_slice(),
                [FinishEvent::Published(body)] if body == &record));
            owner.shutdown().await.unwrap();
            let entry = sp.select_exact(record.clone()).await.unwrap().unwrap();
            assert!(matches!(entry.record(), StoredFinish::V2(body) if **body == record));
            // Use a fresh runtime for durable reads after advancing the owner.
            // SQLite's admission converts absolute standard-clock deadlines.
            tokio::task::spawn_blocking(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(async {
                        let view = f.storage.read(caller()).await.unwrap();
                        assert_eq!(view.read_lease(&record.task).await.unwrap(), held);
                        assert_eq!(view.read_totals().await.unwrap().runs, 0);
                        assert!(view.read_run_result(&record.run).await.unwrap().is_none());
                        drop(view);
                        if let Some(sql) = f.sqlite {
                            sql.close().await.unwrap();
                        }
                    });
            })
            .await
            .unwrap();
            eprintln!(
                "AU2 {kind} finite response script: one submission, zero durable finishes or deliveries, exact published record retained"
            );
        }
    }

    #[tokio::test]
    async fn stop_interrupts_retry_wait_without_another_submission_and_keeps_spooled_finish() {
        let f = Fixture::new("memory").await;
        let r = seed(f.storage.as_ref()).await;
        let sp = spool(&f).await;
        let storage = Arc::new(Noncommit {
            inner: f.storage.clone(),
            calls: Default::default(),
            times: Default::default(),
            stale: false,
            entered: Default::default(),
            delay: None,
        });
        let owner = Owner::new(storage.clone(), sp.clone(), caller(), r.lineage.clone());
        let worker = owner.clone();
        let finish = tokio::spawn(async move { worker.submit(r).await });
        storage.entered.notified().await;
        tokio::time::pause();
        let n = storage.calls.load(std::sync::atomic::Ordering::SeqCst);
        let worker = owner.clone();
        let stop = tokio::spawn(async move { worker.shutdown().await });
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(
            stop.is_finished(),
            "a known noncommit retry wait must not delay stop"
        );
        assert!(stop.await.unwrap().is_ok());
        assert_eq!(finish.await.unwrap(), Err(Failure::Stopped));
        assert_eq!(storage.calls.load(std::sync::atomic::Ordering::SeqCst), n);
        tokio::time::resume();
        assert_eq!(
            sp.traverse(&FinishTraversal::default())
                .await
                .unwrap()
                .pending,
            1
        );
    }
}
