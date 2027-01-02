//! Native inbound state for the held SQLite owner.
//!
//! One owner admits one controller session at a time, and the transport
//! serializes that session's operations. Each method is therefore one complete
//! read or write phase against the owner's storage; no reply borrows state
//! across an await. An inbound execution is an ordinary [`Task`] bound to its
//! controller and execution key by labels, so the binding is durable across
//! restart without a new schema. Controller identity routes a request and
//! scopes what it may observe; it is never process custody. A disconnect revokes
//! dispatch eligibility and does not imply that a child has exited.
//!
//! Run events are durable once the native collector drains at finish. While
//! the original child is supervised, Attach and updates also serve its bounded
//! collector tail at the same sequences; a reconnect resumes from the last
//! sequence the controller actually received.
//! One replay is bounded in events and bytes, reads one stored event at a
//! time, and then ends with its gap; the controller continues from the last
//! sequence it was given.
//!
//! A session is its capability, not its identity string: the caller must carry
//! the capability this owner retained when it admitted the session. And no
//! stored row is evidence of custody: an observation needs the supervision
//! this lifecycle holds in memory for the live original child, while a lease
//! and a session label that merely survive a restart confirm nothing.
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    io,
    sync::{Arc, Mutex, OnceLock},
};

use async_trait::async_trait;
use orch_core::{
    adapter::{AgentEvent, AgentEventKind},
    clock::Clock,
    error::Error,
    ids::IdGenerator,
    remote::RemoteOutcome,
    store::{
        Caller, Entity, EntityKind, Filter, Lane, PageRequest, ReadSnapshot, Record, Storage,
        StorageExt, StoreError, events::SequencedEvent, leases::Lease,
    },
};
use orch_domain::{
    AWAITING_APPROVAL_LABEL, AWAITING_APPROVAL_REASON, AgentStatus, ApprovalPolicy,
    OrchestratorConfig, ReviewCriterion, Run, RunEvent, RunEventType, RunStatus, Task, TaskStatus,
};

use super::{
    PeerController, PeerObservation, PeerWorker, PeerWorkerAdmission, PeerWorkerCleanup,
    PeerWorkerCleanupFailure, PeerWorkerReply, PeerWorkerRequest,
};
use crate::orchestrator::lifecycle_v2::assembly::{Lifecycle, effective_agent_config};

const CONTROLLER: &str = "remote-ctl:";
const EXECUTION: &str = "exec:";
const SESSION: &str = "remote-session:";
const FINISHED_ACKNOWLEDGED: &str = "remote-finished-ack";
/// Reports retained for one session. Peer input decides how many execution
/// keys exist, so the least recently told report makes way; an evicted key is
/// simply told again on its next change.
pub(crate) const MAX_REPORTED: usize = 4_096;
/// Peer input decides how many cancelled keys exist, so the retained set is
/// bounded; a key beyond it is cancelled again when next requested.
const MAX_PENDING_CANCELS: usize = 4_096;
const NOT_ADMITTED: &str = "native inbound session is not admitted";
/// A class, never the error's own text: that can carry a local path or an
/// error chain, and neither belongs on the wire.
const STORAGE_ERROR: &str = "worker storage error: read failed";
const MISSING_RECORD: &str = "worker has no execution record";

type Result<T> = std::result::Result<T, Error>;
type StoreResult<T> = std::result::Result<T, StoreError>;
type Reply = PeerWorkerReply;

/// What one `Attach` may read, convert and return for one execution.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ReplayBudget {
    /// The events one attach returns at most.
    max_events: usize,
    /// The encoded payload one attach reads before it stops, except for the
    /// single event that crosses it: an attach always advances.
    max_bytes: usize,
    /// An event whose encoded payload is larger is returned as a marker in its
    /// place, keeping its sequence, kind and timestamp.
    event_max_bytes: usize,
}

impl ReplayBudget {
    /// The event count of the reference worker's ring, one mebibyte of
    /// payload, and no event above half the listener's frame.
    const DEFAULT: Self = Self {
        max_events: 1_000,
        max_bytes: 1024 * 1024,
        event_max_bytes: 512 * 1024,
    };

    /// A small budget, so a test can span several attaches with few events.
    #[cfg(test)]
    pub(crate) fn for_test(max_events: usize, max_bytes: usize, event_max_bytes: usize) -> Self {
        Self {
            max_events,
            max_bytes,
            event_max_bytes,
        }
    }
}

/// The durable events after `after_seq`, oldest first, within one attach's
/// budget, each read on its own through `read`. The port returns decoded
/// events and gives no size before a row is read, so one row per read is the
/// only read that cannot hold more than one event's worth: whatever a history
/// holds, an attach materializes at most the events it returns and one more.
/// The first event after `after_seq` is always returned, so an attach never
/// stalls on one event and never drops one silently: an event too large to
/// return is returned as its truncation marker, at its own sequence.
async fn replay_bounded<F, Fut>(
    budget: ReplayBudget,
    exec_key: &str,
    after_seq: u64,
    mut read: F,
) -> StoreResult<Vec<Reply>>
where
    F: FnMut(u64, usize) -> Fut,
    Fut: Future<Output = StoreResult<Vec<SequencedEvent>>>,
{
    let mut replies = Vec::new();
    let mut bytes = 0usize;
    let mut after = after_seq;
    while replies.len() < budget.max_events {
        let rows = read(after, 1).await?;
        let Some(row) = rows.into_iter().next() else {
            break;
        };
        let mut event = agent_event(&row.event);
        let size = encoded_len(&event.data);
        if size > budget.event_max_bytes {
            event.data = serde_json::json!({
                "truncated": true,
                "message": "event too large for remote replay",
            });
        }
        replies.push(Reply::Event {
            exec_key: exec_key.into(),
            seq: row.seq,
            event,
        });
        bytes = bytes.saturating_add(size);
        after = row.seq;
        if replies.len() == budget.max_events || bytes >= budget.max_bytes {
            break;
        }
    }
    Ok(replies)
}

/// The encoded size of an event's payload, which is what the transport writes
/// for it, measured without a second copy of the payload.
fn encoded_len(data: &serde_json::Value) -> usize {
    struct Counter(usize);
    impl io::Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0 += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut counter = Counter(0);
    serde_json::to_writer(&mut counter, data).map_or(usize::MAX, |()| counter.0)
}

/// The state last reported for each execution key, so `updates` repeats only a
/// change or an outcome the controller has not acknowledged. Bounded: the
/// least recently told key is evicted first and told again when next due.
#[derive(Default)]
struct Reported {
    /// Execution key, with when it was last told and what was told.
    states: BTreeMap<String, (u64, String)>,
    /// When -> execution key, oldest first: the eviction order.
    told: BTreeMap<u64, String>,
    clock: u64,
}

impl Reported {
    fn get(&self, key: &str) -> Option<&str> {
        self.states.get(key).map(|(_, state)| state.as_str())
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.states.len()
    }

    /// Tell `key` as `state` now. Telling a key again makes it the newest.
    fn insert(&mut self, key: &str, state: &str) {
        self.clock += 1;
        if let Some((previous, _)) = self
            .states
            .insert(key.to_owned(), (self.clock, state.to_owned()))
        {
            self.told.remove(&previous);
        }
        self.told.insert(self.clock, key.to_owned());
        while self.states.len() > MAX_REPORTED {
            let Some((_, oldest)) = self.told.pop_first() else {
                break;
            };
            self.states.remove(&oldest);
        }
    }

    fn remove(&mut self, key: &str) {
        if let Some((told_at, _)) = self.states.remove(key) {
            self.told.remove(&told_at);
        }
    }

    /// Forget every key `keep` refuses: one that is gone, acknowledged or
    /// another controller's needs no suppression.
    fn retain(&mut self, keep: impl Fn(&str) -> bool) {
        self.states.retain(|key, (told_at, _)| {
            if keep(key) {
                true
            } else {
                self.told.remove(told_at);
                false
            }
        });
    }
}

/// One execution as this owner currently sees it.
struct Item {
    state: &'static str,
    reason: Option<String>,
    worker_task_id: Option<String>,
    outcome: Option<RemoteOutcome>,
}

impl Item {
    fn unknown(reason: Option<String>, worker_task_id: Option<String>) -> Self {
        Self {
            state: "unknown",
            reason,
            worker_task_id,
            outcome: None,
        }
    }

    fn state_reply(self, exec_key: String) -> Reply {
        Reply::State {
            exec_key,
            state: self.state.to_string(),
            reason: self.reason,
            worker_task_id: self.worker_task_id,
            observation: None,
        }
    }
}

struct Session {
    id: String,
    admission: PeerWorkerAdmission,
    /// The state last reported for each execution key, so `updates` repeats
    /// only a change or an outcome the controller has not acknowledged.
    reported: Reported,
    /// The last sequence offered to each attached execution in this session.
    /// Reconnection creates a fresh map; the controller supplies its cursor.
    attached: BTreeMap<String, u64>,
    /// The first mirror visited last time. Start after it on the next call so
    /// a busy stream cannot keep later attachments behind the shared budget.
    delivery_start: Option<String>,
}

impl Session {
    /// Whether `controller` is this session: the same identity carrying this
    /// session's own capability. A clone of that capability is the same
    /// session; a fresh capability, or an earlier session's, is another caller
    /// whatever identity it names.
    fn serves(&self, controller: &PeerController) -> bool {
        self.id == controller.instance_id && self.admission.same_session(&controller.admission)
    }
}

#[derive(Default)]
struct State {
    stopped: bool,
    session: Option<Session>,
    /// Execution keys whose requested cancel did not apply, with their controller.
    pending: BTreeMap<String, String>,
    cleanup: Vec<Arc<PeerWorkerCleanup>>,
    /// How many of `cleanup` have been drained and had their failures recorded.
    drained: usize,
    /// Typed failures of the transport cleanups drained so far.
    cleanup_failures: Vec<Arc<PeerWorkerCleanupFailure>>,
}

/// The native owner's inbound half. Storage, clock, ids and lifecycle are the
/// same objects the held local runtime uses; nothing here is file-backed.
pub(crate) struct Inbound {
    storage: Arc<dyn Storage>,
    caller: Caller,
    ids: Arc<dyn IdGenerator>,
    clock: Arc<dyn Clock>,
    config: OrchestratorConfig,
    events: Arc<crate::events::EventBus>,
    /// Installed by the assembly once the lifecycle exists; it owns cancellation.
    lifecycle: OnceLock<Arc<Lifecycle>>,
    /// This owner's peer identity, learned from metadata during preparation.
    /// An authority session is minted as `instance:nonce`, the one shape the
    /// listener admits back as a challenge.
    instance: Mutex<Option<String>>,
    replay: Mutex<ReplayBudget>,
    /// Held for one whole cleanup drain, so concurrent shutdowns finish the
    /// same drain rather than each taking a share of it.
    drain: tokio::sync::Mutex<()>,
    state: Mutex<State>,
}

impl Inbound {
    pub(crate) fn new(
        storage: Arc<dyn Storage>,
        caller: Caller,
        ids: Arc<dyn IdGenerator>,
        clock: Arc<dyn Clock>,
        config: OrchestratorConfig,
        events: Arc<crate::events::EventBus>,
    ) -> Self {
        Self {
            storage,
            caller,
            ids,
            clock,
            config,
            events,
            lifecycle: OnceLock::new(),
            instance: Mutex::new(None),
            replay: Mutex::new(ReplayBudget::DEFAULT),
            drain: tokio::sync::Mutex::new(()),
            state: Mutex::new(State::default()),
        }
    }

    pub(crate) fn bind(&self, lifecycle: Arc<Lifecycle>) {
        let _ = self.lifecycle.set(lifecycle);
    }

    /// A smaller replay budget, for a test that spans pages with few events.
    #[cfg(test)]
    pub(crate) fn set_replay_budget(&self, budget: ReplayBudget) {
        *self.replay.lock().unwrap_or_else(|e| e.into_inner()) = budget;
    }

    /// How many reports the admitted session retains, for a test of the bound.
    #[cfg(test)]
    pub(crate) fn reports_retained(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .session
            .as_ref()
            .map_or(0, |session| session.reported.len())
    }

    /// Record the identity the facade prepared with. Set before any session
    /// is admitted; an authority session is minted from it.
    pub(crate) fn set_instance(&self, instance: String) {
        *self.instance.lock().unwrap_or_else(|e| e.into_inner()) = Some(instance);
    }

    /// A new authority session for an execution this owner admits, when the
    /// controller negotiated execution authority.
    fn new_session(&self, execution_authority: bool) -> Result<Option<String>> {
        if !execution_authority {
            return Ok(None);
        }
        let instance = self.instance.lock().unwrap_or_else(|e| e.into_inner());
        let Some(instance) = instance.as_deref() else {
            return Err(Error::other("native inbound owner is not ready"));
        };
        // Six ids join into the 32..=128 byte nonce the listener admits.
        let nonce = (0..6).map(|_| self.ids.generate("obs")).collect::<String>();
        Ok(Some(format!("{instance}:{nonce}")))
    }

    /// Whether an inbound mirror of `controller` may be dispatched now: only
    /// while its own controller is the admitted session with an open
    /// capability. The lifecycle knows a mirror by its controller label alone,
    /// so this samples the session this owner retained. Whether dispatch is on
    /// at all is the daemon's switch; activation must gate every automatic
    /// launch on it as well, while stop, drain, observation and acknowledgement
    /// stay available with it off.
    pub(crate) fn dispatchable(&self, controller: &str) -> bool {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Self::dispatchable_session(&state).is_some_and(|session| session.id == controller)
    }

    /// Snapshot the sole controller eligible for mirror selection. The
    /// lifecycle rechecks this admission before claiming the selected task.
    pub(crate) fn dispatchable_controller(&self) -> Option<String> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Self::dispatchable_session(&state).map(|session| session.id.clone())
    }

    fn dispatchable_session(state: &State) -> Option<&Session> {
        state
            .session
            .as_ref()
            .filter(|session| !state.stopped && session.admission.is_open())
    }

    /// Whether `controller` is the admitted session: the identity it names is
    /// admitted, it carries that session's own capability, and that capability
    /// is still open. A controller object outlives its session and an identity
    /// outlives both, so neither alone tells a caller who it is.
    fn admitted(&self, controller: &PeerController) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .session
            .as_ref()
            .is_some_and(|session| session.serves(controller) && session.admission.is_open())
    }

    /// Drain every transport cleanup this owner retained and keep its typed
    /// failures, so a repeated shutdown reports the same ones. This runs at the
    /// owner's shutdown, never from the worker's own shutdown callback.
    ///
    /// The owner keeps every cleanup until the whole drain is done. A caller
    /// cancelled midway loses nothing but its own report: the failures already
    /// recorded stay, the cleanups not yet drained stay, and the next caller,
    /// concurrent or later, resumes at the first cleanup not yet accounted and
    /// answers only once every one of them has completed.
    pub(crate) async fn drain_cleanup(&self) -> Vec<Arc<PeerWorkerCleanupFailure>> {
        let _drain = self.drain.lock().await;
        loop {
            let next = {
                let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                state.cleanup.get(state.drained).cloned()
            };
            let Some(cleanup) = next else {
                break;
            };
            let failures = cleanup.drain().await;
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.cleanup_failures.extend(failures);
            state.drained += 1;
        }
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .cleanup_failures
            .clone()
    }

    fn report(&self, error: &str, context: &str) {
        self.events
            .emit(orch_domain::OrchestratorEvent::OrchestratorError {
                error: error.into(),
                context: context.into(),
                fatal: false,
            });
    }

    async fn snapshot(&self) -> Result<Box<dyn ReadSnapshot>> {
        self.storage
            .read(self.caller.clone())
            .await
            .map_err(store_error)
    }

    /// The admitted session's own capability, when `controller` is that
    /// session. A write rechecks exactly this, so a capability revoked while
    /// the write was preparing stops it.
    fn admission(&self, controller: &PeerController) -> Option<PeerWorkerAdmission> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .session
            .as_ref()
            .filter(|session| session.serves(controller) && session.admission.is_open())
            .map(|session| session.admission.clone())
    }

    fn attached_after(&self, controller: &PeerController, key: &str) -> Option<u64> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .session
            .as_ref()
            .filter(|session| session.serves(controller))
            .and_then(|session| session.attached.get(key).copied())
    }

    /// The eligibility check repeated inside a write, after its prepare reads.
    /// Revoking the session admission is what disconnect, takeover and stop
    /// have in common, so it is the one fact a write rechecks.
    fn write_admitted(admission: &PeerWorkerAdmission) -> StoreResult<()> {
        if admission.is_open() {
            Ok(())
        } else {
            // The session's authority changed under the phase; nothing writes.
            Err(StoreError::StaleEpoch)
        }
    }

    /// The controller's mirror for one execution key, or none when the key is
    /// unknown or belongs to another controller.
    fn mirror<'a>(tasks: &'a [Record], controller: &str, exec_key: &str) -> Option<&'a Task> {
        tasks
            .iter()
            .filter_map(task)
            .find(|task| controller_of(task) == Some(controller) && key_of(task) == Some(exec_key))
    }

    /// Cancel one mirror and record why on the task. A mirror that is gone or
    /// already terminal is cancelled as far as a controller is concerned.
    async fn cancel_mirror(
        &self,
        controller: &PeerController,
        mirror: &Task,
        reason: String,
    ) -> StoreResult<()> {
        let admission = self
            .admission(controller)
            .filter(|_| controller_of(mirror) == Some(controller.instance_id.as_str()))
            .ok_or(StoreError::StaleEpoch)?;
        if mirror.status == TaskStatus::InProgress {
            // The lifecycle owns a live execution; its cancellation reaps.
            return match self.lifecycle.get() {
                Some(lifecycle) if lifecycle.cancel(&mirror.id).await => Ok(()),
                _ => Err(StoreError::StaleEpoch),
            };
        }
        let id = mirror.id.clone();
        let controller = controller.instance_id.clone();
        let exec_key = key_of(mirror).unwrap_or_default().to_owned();
        let now = self.clock.now_iso();
        self.storage
            .transaction(self.caller.clone(), Lane::Entities, move |unit| {
                Self::write_admitted(&admission)?;
                let Some(fresh) = unit.get(EntityKind::Task, &id)? else {
                    return Ok(());
                };
                let Entity::Task(mut task) = fresh.entity else {
                    return Err(StoreError::Unrepresentable);
                };
                // The binding is rechecked under the write, not assumed.
                if controller_of(&task) != Some(controller.as_str())
                    || key_of(&task) != Some(exec_key.as_str())
                {
                    return Err(StoreError::Unrepresentable);
                }
                if terminal(task.status) {
                    return Ok(());
                }
                // Whatever else the domain lets be cancelled, such as a
                // finished mirror still awaiting review, takes its ordinary
                // transition. An execution that became active since the
                // caller's snapshot is the lifecycle's to cancel; a status
                // overwrite never is.
                if task.status == TaskStatus::InProgress
                    || !orch_domain::can_transition(task.status, TaskStatus::Cancelled)
                {
                    return Err(StoreError::StaleEpoch);
                }
                task.status = TaskStatus::Cancelled;
                task.feedback = Some(reason);
                task.updated_at = now;
                unit.update(Entity::Task(task), fresh.revision)?;
                Ok(())
            })
            .await
    }

    /// Apply a cancel. `retain` keeps a cancel that does not apply for the
    /// next `updates`: an ack the controller cannot trust would retire a
    /// cancellation key that never took. A sync's orphan sweep asks for no
    /// acknowledgement, so it retains nothing.
    async fn cancel(
        &self,
        controller: &PeerController,
        exec_key: &str,
        reason: String,
        retain: bool,
    ) -> Result<bool> {
        let id = controller.instance_id.as_str();
        let applied = async {
            let view = self.snapshot().await?;
            let tasks = all_tasks(view.as_ref()).await.map_err(store_error)?;
            match Self::mirror(&tasks, id, exec_key).filter(|task| !terminal(task.status)) {
                Some(mirror) => self
                    .cancel_mirror(controller, mirror, reason)
                    .await
                    .map_err(store_error),
                None => Ok(()),
            }
        }
        .await;
        match applied {
            Ok(()) => Ok(true),
            Err(error) => {
                self.report(&error.to_string(), "Peer worker cancel mirror");
                if retain {
                    let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    if state.pending.len() < MAX_PENDING_CANCELS
                        || state.pending.contains_key(exec_key)
                    {
                        state.pending.insert(exec_key.into(), id.into());
                    }
                }
                Ok(false)
            }
        }
    }

    async fn sync(&self, controller: &PeerController, active: Vec<String>) -> Result<Vec<Reply>> {
        let active: BTreeSet<String> = active.into_iter().collect();
        let id = controller.instance_id.as_str();
        // A key the controller no longer lists is one it has accounted for, so
        // the mirror is dead work and the reason goes on the task. Cleanup
        // never gates the reply: a mirror this owner cannot cancel is swept
        // again on the controller's next sync.
        let orphaned: Vec<Task> = {
            let view = self.snapshot().await?;
            let tasks = all_tasks(view.as_ref()).await.map_err(store_error)?;
            tasks
                .iter()
                .filter_map(|record| task(record).cloned())
                .filter(|task| {
                    controller_of(task) == Some(id)
                        && key_of(task).is_some_and(|key| !active.contains(key))
                        // A finished mirror awaiting review is not orphaned work.
                        && matches!(
                            task.status,
                            TaskStatus::Todo | TaskStatus::InProgress | TaskStatus::Retrying
                        )
                })
                .collect()
        };
        for mirror in &orphaned {
            let key = key_of(mirror).unwrap_or_default();
            let reason =
                format!("orphaned remote mirror: controller {id} no longer tracks execution {key}");
            if !self
                .cancel(controller, key, reason, false)
                .await
                .unwrap_or(false)
            {
                self.report(
                    "orphan mirror not cancelled; retrying on the next sync",
                    &format!(
                        "Peer worker sync for controller {}; mirror {}",
                        controller.name, mirror.id
                    ),
                );
            }
        }
        // One snapshot after the sweep, so the reply is a single view.
        let view = self.snapshot().await?;
        let tasks = all_tasks(view.as_ref()).await.map_err(store_error)?;
        let leases = view.read_leases().await;
        let mut replies = Vec::with_capacity(active.len());
        let mut told = Vec::new();
        for key in &active {
            let mirror = Self::mirror(&tasks, id, key);
            let item = self.item(view.as_ref(), &leases, mirror).await;
            replies.push(match item.outcome {
                // Attached outcomes go through the same bounded tail drain as
                // updates. Do not mark them told before that drain finishes.
                Some(_) if self.attached_after(controller, key).is_some() => continue,
                Some(outcome) => {
                    told.push((key.clone(), item.state.to_string()));
                    Reply::Finished {
                        exec_key: key.clone(),
                        outcome,
                    }
                }
                None => item.state_reply(key.clone()),
            });
        }
        self.mark_told(controller, told);
        replies.extend(self.deliver(controller).await?);
        Ok(replies)
    }

    /// Record what a sync just told the admitted session, so the update that
    /// follows it does not say the same thing twice. That update also keeps
    /// only the mirrors still live, so a sync forgets a key that is gone
    /// without waiting for the next tick.
    fn mark_told(&self, controller: &PeerController, told: Vec<(String, String)>) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(session) = &mut state.session
            && session.serves(controller)
        {
            for (key, state) in told {
                session.reported.insert(&key, &state);
            }
        }
    }

    /// This owner's view of one mirror, degraded to a stated `unknown` when its
    /// records cannot be read: a mirror this owner cannot read is reported
    /// with a reason instead of failing the session.
    async fn item(
        &self,
        view: &dyn ReadSnapshot,
        leases: &StoreResult<Vec<Lease>>,
        mirror: Option<&Task>,
    ) -> Item {
        let unreadable = |context: &str, error: &StoreError| {
            self.report(&error.to_string(), context);
            Item::unknown(
                Some(STORAGE_ERROR.into()),
                mirror.map(|task| task.id.clone()),
            )
        };
        let leases = match leases {
            Ok(leases) => leases,
            Err(error) => return unreadable("Peer worker read leases", error),
        };
        match item(view, mirror, leases).await {
            Ok(item) => item,
            Err(error) => unreadable("Peer worker read mirror state", &error),
        }
    }

    async fn finished_ack(
        &self,
        controller: &PeerController,
        exec_key: &str,
    ) -> Result<Vec<Reply>> {
        let id = controller.instance_id.as_str();
        let mirror = {
            let view = self.snapshot().await?;
            let tasks = all_tasks(view.as_ref()).await.map_err(store_error)?;
            let Some(mirror) = Self::mirror(&tasks, id, exec_key) else {
                return Ok(vec![]);
            };
            if acknowledged(mirror) {
                return Ok(vec![]);
            }
            let leases = view.read_leases().await;
            // What the controller was told is what may be acknowledged. An
            // outcome settles with or without a run: a mirror cancelled before
            // it was dispatched, or failed before an execution record existed,
            // is finished as far as the controller is concerned. A mirror a
            // lease still holds, or whose result is not settled, is not.
            if self
                .item(view.as_ref(), &leases, Some(mirror))
                .await
                .outcome
                .is_none()
            {
                return Ok(vec![]);
            }
            mirror.clone()
        };
        let Some(admission) = self.admission(controller) else {
            return Err(Error::other(NOT_ADMITTED));
        };
        let task_id = mirror.id;
        let controller_id = controller.instance_id.clone();
        let acknowledged_key = exec_key.to_owned();
        let exec_key = exec_key.to_owned();
        // Not recording the ack costs one resend of the outcome on the next
        // sync, so every fault here simply retries. No reply exists either way.
        let recorded = self
            .storage
            .transaction(self.caller.clone(), Lane::Entities, move |unit| {
                Self::write_admitted(&admission)?;
                let fresh = unit
                    .get(EntityKind::Task, &task_id)?
                    .ok_or(StoreError::Unrepresentable)?;
                let Entity::Task(mut task) = fresh.entity else {
                    return Err(StoreError::Unrepresentable);
                };
                // The binding is rechecked under the write, not assumed.
                if controller_of(&task) != Some(controller_id.as_str())
                    || key_of(&task) != Some(exec_key.as_str())
                {
                    return Err(StoreError::Unrepresentable);
                }
                if !acknowledged(&task) {
                    task.labels.push(FINISHED_ACKNOWLEDGED.into());
                    unit.update(Entity::Task(task), fresh.revision)?;
                }
                Ok(())
            })
            .await;
        match recorded {
            // An acknowledged outcome needs no report left to suppress.
            Ok(()) => {
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(session) = &mut state.session
                    && session.serves(controller)
                {
                    session.reported.remove(&acknowledged_key);
                    session.attached.remove(&acknowledged_key);
                }
            }
            Err(error) => self.report(&error.to_string(), "Peer worker record finished ack"),
        }
        Ok(vec![])
    }

    async fn attach(
        &self,
        controller: &PeerController,
        exec_key: &str,
        after_seq: u64,
        challenge: Option<PeerObservation>,
    ) -> Result<Vec<Reply>> {
        let id = controller.instance_id.as_str();
        let view = self.snapshot().await?;
        let tasks = all_tasks(view.as_ref()).await.map_err(store_error)?;
        let leases = view.read_leases().await;
        let mirror = Self::mirror(&tasks, id, exec_key);
        let run = match mirror {
            Some(mirror) => latest_run(view.as_ref(), &mirror.id).await,
            None => Ok(None),
        };
        let mut replies = Vec::new();
        let mut unreadable = false;
        match &run {
            Ok(Some(run)) => {
                let budget = *self.replay.lock().unwrap_or_else(|e| e.into_inner());
                match self
                    .replay_live(view.as_ref(), mirror, &run.id, exec_key, after_seq, budget)
                    .await
                {
                    Ok(events) => replies.extend(events),
                    Err(error) => {
                        unreadable = true;
                        self.report(&error.to_string(), "Peer worker replay events");
                    }
                }
            }
            Ok(None) => {}
            Err(error) => {
                unreadable = true;
                self.report(&error.to_string(), "Peer worker read run for attach");
            }
        }
        let unfinished = match &run {
            Ok(Some(run)) => matches!(run.status, RunStatus::Preparing | RunStatus::Running),
            Ok(None) => mirror.is_some_and(|task| task.status == TaskStatus::Todo),
            Err(_) => false,
        };
        let attached = self.attached_after(controller, exec_key);
        let exact_challenge = challenge.as_ref().is_some_and(|challenge| {
            mirror.is_some_and(|task| label(task, SESSION) == Some(challenge.session.as_str()))
        });
        let terminal_challenge = !unfinished && exact_challenge;
        let mut drained = unfinished || (attached.is_none() && !terminal_challenge);
        if (unfinished || attached.is_some() || terminal_challenge) && !unreadable {
            let replayed_through = replies
                .iter()
                .filter_map(|reply| match reply {
                    Reply::Event { seq, .. } => Some(*seq),
                    _ => None,
                })
                .max()
                .unwrap_or(after_seq);
            let after = replayed_through.max(attached.unwrap_or(0));
            if !unfinished {
                // For proof, the controller's cursor plus the replay in this
                // reply defines what was drained. An older attachment cursor
                // from a different replay must not stand in for those bytes.
                let checked_after = if terminal_challenge {
                    replayed_through
                } else {
                    after
                };
                drained = match &run {
                    Ok(Some(run)) => match view.read_events(&run.id, checked_after, 1).await {
                        Ok(rows) => {
                            rows.is_empty()
                                && (!terminal_challenge
                                    || mirror.is_none_or(|task| {
                                        self.lifecycle.get().is_none_or(|lifecycle| {
                                            !lifecycle
                                                .live_events(&task.id, &run.id)
                                                .iter()
                                                .any(|row| row.seq > checked_after)
                                        })
                                    }))
                        }
                        Err(error) => {
                            self.report(&error.to_string(), "Peer worker remaining attach events");
                            false
                        }
                    },
                    Ok(None) => true,
                    Err(_) => false,
                };
            }
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(session) = &mut state.session
                && session.serves(controller)
            {
                if !session.attached.contains_key(exec_key)
                    && session.attached.len() >= MAX_REPORTED
                {
                    return Err(Error::other("native peer attachment capacity reached"));
                }
                session.attached.insert(exec_key.into(), after);
            }
        }
        // A gap alone is a valid answer: the controller re-attaches, and a live
        // stream is unaffected.
        replies.push(Reply::Gap {
            exec_key: exec_key.into(),
        });
        if let Some(challenge) = challenge {
            let item = if unreadable {
                Item::unknown(
                    Some(STORAGE_ERROR.into()),
                    mirror.map(|task| task.id.clone()),
                )
            } else if !drained {
                Item::unknown(
                    Some("worker output remains queued".into()),
                    mirror.map(|task| task.id.clone()),
                )
            } else {
                self.item(view.as_ref(), &leases, mirror).await
            };
            // An observation requires the supervision this lifecycle holds
            // right now for that run. A lease and a session label are stored
            // rows: they survive a restart and say nothing about a child.
            let run = run.as_ref().ok().and_then(|run| run.as_ref());
            let observed = item.state == "running"
                && self.admitted(controller)
                && mirror.is_some_and(|task| {
                    !task.awaits_approval()
                        && label(task, SESSION) == Some(challenge.session.as_str())
                        && self.supervised(task, run, &leases)
                });
            replies.push(match item.outcome {
                // Historical replay stays explicit. An existing subscription
                // reaches this branch only after its retained tail was offered.
                Some(outcome) => {
                    let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(session) = &mut state.session
                        && session.serves(controller)
                    {
                        session.attached.remove(exec_key);
                        if attached.is_some() {
                            session.reported.insert(exec_key, item.state);
                        }
                    }
                    match item.worker_task_id.filter(|_| {
                        terminal_challenge
                            && state.session.as_ref().is_some_and(|session| {
                                session.serves(controller) && session.admission.is_open()
                            })
                    }) {
                        Some(worker_task_id) => Reply::ObservedFinished {
                            exec_key: exec_key.into(),
                            worker_task_id,
                            observation: challenge,
                            outcome,
                        },
                        None => Reply::Finished {
                            exec_key: exec_key.into(),
                            outcome,
                        },
                    }
                }
                None => Reply::State {
                    exec_key: exec_key.into(),
                    state: item.state.to_string(),
                    reason: item.reason,
                    worker_task_id: item.worker_task_id,
                    observation: observed.then_some(challenge),
                },
            });
        }
        Ok(replies)
    }

    /// Stored output and the current original collector tail share one replay
    /// budget. `deliver` passes its remaining call-wide budget for each stream.
    async fn replay_live(
        &self,
        view: &dyn ReadSnapshot,
        task: Option<&Task>,
        run: &str,
        exec_key: &str,
        after_seq: u64,
        budget: ReplayBudget,
    ) -> StoreResult<Vec<Reply>> {
        let live = task
            .and_then(|task| {
                self.lifecycle
                    .get()
                    .map(|lifecycle| lifecycle.live_events(&task.id, run))
            })
            .unwrap_or_default();
        replay_bounded(budget, exec_key, after_seq, |after, limit| {
            let live = &live;
            async move {
                let rows = view.read_events(run, after, limit).await?;
                if rows.is_empty() {
                    Ok(live
                        .iter()
                        .filter(|row| row.seq > after)
                        .take(limit)
                        .cloned()
                        .collect())
                } else {
                    Ok(rows)
                }
            }
        })
        .await
    }

    /// Whether this lifecycle holds, right now, the live original child of
    /// `task`: it launched `run` under the lease that a live stored lease still
    /// matches, for the authority session on the task. Only the lifecycle's own
    /// in-memory supervision counts, so nothing a restart leaves behind
    /// confirms an observation, and a cancel asked of the lifecycle ends it.
    fn supervised(&self, task: &Task, run: Option<&Run>, leases: &StoreResult<Vec<Lease>>) -> bool {
        let Some(run) = run else {
            return false;
        };
        let Some(supervision) = self
            .lifecycle
            .get()
            .and_then(|lifecycle| lifecycle.supervision(&task.id))
        else {
            return false;
        };
        let session = label(task, SESSION);
        let now = self.clock.now_ms();
        supervision.run == run.id
            && leases.as_ref().is_ok_and(|leases| {
                leases.iter().any(|lease| {
                    supervision.covers(&task.id, &run.id, session, lease) && lease.expires_at > now
                })
            })
    }

    /// States and outcomes this controller has not yet been told, plus any
    /// requested cancel that did not apply when it arrived.
    async fn deliver(&self, controller: &PeerController) -> Result<Vec<Reply>> {
        let id = controller.instance_id.as_str();
        if !self.admitted(controller) {
            return Err(Error::other(NOT_ADMITTED));
        }
        let mut replies = Vec::new();
        let due: Vec<String> = {
            let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state
                .pending
                .iter()
                .filter(|(_, owner)| *owner == id)
                .map(|(key, _)| key.clone())
                .collect()
        };
        for key in due {
            let reason = format!("cancelled by controller {}", controller.name);
            match self.cancel(controller, &key, reason, true).await {
                Ok(true) => {
                    self.state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .pending
                        .remove(&key);
                    replies.push(Reply::CancelAck {
                        exec_key: key.clone(),
                    });
                }
                Ok(false) => {}
                Err(error) => self.report(&error.to_string(), "Peer worker cancel mirror"),
            }
        }
        // Nothing to send this tick rather than an ended session: the next
        // tick, one second later, tries again.
        let view = match self.snapshot().await {
            Ok(view) => view,
            Err(error) => {
                self.report(&error.to_string(), "Peer worker read mirrors for updates");
                return Ok(replies);
            }
        };
        let tasks = match all_tasks(view.as_ref()).await {
            Ok(tasks) => tasks,
            Err(error) => {
                self.report(&error.to_string(), "Peer worker read mirrors for updates");
                return Ok(replies);
            }
        };
        let leases = view.read_leases().await;
        let mut reported = Vec::new();
        let mut live = BTreeSet::new();
        let mut budget = *self.replay.lock().unwrap_or_else(|e| e.into_inner());
        let mut mirrors: Vec<_> = tasks
            .iter()
            .filter_map(task)
            .filter(|mirror| controller_of(mirror) == Some(id) && !acknowledged(mirror))
            .filter_map(|mirror| key_of(mirror).map(|key| (key, mirror)))
            .collect();
        {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(session) = &mut state.session
                && session.serves(controller)
            {
                if let Some(index) = mirrors
                    .iter()
                    .position(|(key, _)| session.delivery_start.as_deref() == Some(*key))
                {
                    let start = (index + 1) % mirrors.len();
                    mirrors.rotate_left(start);
                }
                session.delivery_start = mirrors.first().map(|(key, _)| (*key).to_owned());
            }
        }
        for (key, mirror) in mirrors {
            live.insert(key.to_owned());
            let after = self.attached_after(controller, key);
            if let Some(after) = after {
                if budget.max_events == 0 || budget.max_bytes == 0 {
                    // Keep the cursor and defer its outcome too. Otherwise a
                    // Finished could overtake a tail left for the next tick.
                    continue;
                }
                match latest_run(view.as_ref(), &mirror.id).await {
                    Ok(Some(run)) => match self
                        .replay_live(view.as_ref(), Some(mirror), &run.id, key, after, budget)
                        .await
                    {
                        Ok(events) => {
                            budget.max_events -= events.len();
                            for reply in &events {
                                if let Reply::Event { event, .. } = reply {
                                    budget.max_bytes =
                                        budget.max_bytes.saturating_sub(encoded_len(&event.data));
                                }
                            }
                            let last = events
                                .iter()
                                .filter_map(|reply| match reply {
                                    Reply::Event { seq, .. } => Some(*seq),
                                    _ => None,
                                })
                                .max();
                            if let Some(last) = last {
                                if events
                                    .iter()
                                    .find_map(|reply| match reply {
                                        Reply::Event { seq, .. } => Some(*seq),
                                        _ => None,
                                    })
                                    .is_some_and(|first| first > after.saturating_add(1))
                                {
                                    replies.push(Reply::Gap {
                                        exec_key: key.into(),
                                    });
                                }
                                replies.extend(events);
                                let mut state =
                                    self.state.lock().unwrap_or_else(|e| e.into_inner());
                                if let Some(session) = &mut state.session
                                    && session.serves(controller)
                                {
                                    session.attached.insert(key.into(), last);
                                }
                            }
                            // On a terminal run there is no future live tail.
                            // Offer its remaining durable events before telling
                            // Finished, including when this tick ran out of budget.
                            if !matches!(run.status, RunStatus::Preparing | RunStatus::Running) {
                                match view.read_events(&run.id, last.unwrap_or(after), 1).await {
                                    Ok(rows) if rows.is_empty() => {}
                                    Ok(_) => continue,
                                    Err(error) => {
                                        self.report(
                                            &error.to_string(),
                                            "Peer worker remaining events",
                                        );
                                        continue;
                                    }
                                }
                            }
                        }
                        Err(error) => {
                            self.report(&error.to_string(), "Peer worker live events");
                            continue;
                        }
                    },
                    Ok(None) => {}
                    Err(error) => {
                        self.report(&error.to_string(), "Peer worker live run");
                        continue;
                    }
                }
            }
            let item = self.item(view.as_ref(), &leases, Some(mirror)).await;
            if item.outcome.is_some() {
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(session) = &mut state.session
                    && session.serves(controller)
                {
                    session.attached.remove(key);
                }
            }
            let already = {
                let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                state.session.as_ref().is_none_or(|session| {
                    !session.serves(controller)
                        || session
                            .reported
                            .get(key)
                            .is_some_and(|seen| seen == item.state)
                })
            };
            if already {
                continue;
            }
            reported.push((key.to_owned(), item.state.to_string()));
            replies.push(match item.outcome {
                Some(outcome) => Reply::Finished {
                    exec_key: key.into(),
                    outcome,
                },
                None => item.state_reply(key.into()),
            });
        }
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(session) = &mut state.session
            && session.serves(controller)
        {
            // Only a mirror of this controller that is still unacknowledged
            // needs its report kept. This runs at the end of every operation,
            // so a key that is gone, acknowledged or another controller's is
            // forgotten by the next tick or sync, whichever comes first.
            session.reported.retain(|key| live.contains(key));
            session.attached.retain(|key, _| live.contains(key));
            for (key, told) in reported {
                session.reported.insert(&key, &told);
            }
        }
        Ok(replies)
    }

    /// Create the mirror for one execution. Every refusal below is known not
    /// to have written; a write whose outcome is unknown acknowledges nothing,
    /// so the controller keeps the key reserved and retries that same key.
    #[allow(
        clippy::too_many_arguments,
        reason = "one submit carries the existing wire fields"
    )]
    async fn submit(
        &self,
        controller: &PeerController,
        exec_key: String,
        agent_id: String,
        from: String,
        prompt: String,
        title: String,
        priority: i64,
        review_criteria: Vec<ReviewCriterion>,
        goal_id: Option<String>,
        execution_authority: bool,
    ) -> Result<Vec<Reply>> {
        let id = controller.instance_id.as_str();
        let rejected = |reason: &str| {
            Ok(vec![Reply::Refused {
                exec_key: exec_key.clone(),
                reason: reason.into(),
            }])
        };
        let view = self.snapshot().await?;
        let tasks = all_tasks(view.as_ref()).await.map_err(store_error)?;
        // Rejected rather than skipped: without the duplicate check this
        // request could create a second mirror for one key.
        if let Some(existing) = tasks
            .iter()
            .filter_map(task)
            .find(|task| key_of(task) == Some(exec_key.as_str()))
        {
            if controller_of(existing) != Some(id) {
                return rejected("execution key belongs to a different controller");
            }
            return Ok(vec![Reply::Submitted {
                exec_key,
                worker_task_id: existing.id.clone(),
                execution_session: execution_authority
                    .then(|| label(existing, SESSION).map(str::to_owned))
                    .flatten(),
            }]);
        }
        let agent = if agent_id.contains('@') {
            None
        } else {
            match view
                .get(EntityKind::Agent, &agent_id)
                .await
                .map_err(store_error)?
            {
                // A remote agent is no local executor for an inbound execution.
                Some(Record {
                    entity: Entity::Agent(agent),
                    ..
                }) if agent.remote.is_none() => Some(agent),
                _ => None,
            }
        };
        // An unknown goal would dangle, so it is refused with the rest.
        let known_goal = match &goal_id {
            Some(goal) => view
                .get(EntityKind::Goal, goal)
                .await
                .map_err(store_error)?
                .is_some(),
            None => true,
        };
        let Some(agent) = agent.filter(|agent| agent.status != AgentStatus::Disabled) else {
            return rejected("invalid submit or unknown/disabled local agent");
        };
        if from.is_empty() || from.contains('@') || title.trim().is_empty() || !known_goal {
            return rejected("invalid submit or unknown/disabled local agent");
        }
        let now = self.clock.now_iso();
        let session = self.new_session(execution_authority)?;
        let mut labels = vec![
            format!("remote:{}", controller.name),
            format!("{CONTROLLER}{id}"),
            format!("{EXECUTION}{exec_key}"),
            format!("remote-from:{from}"),
        ];
        if let Some(session) = &session {
            labels.push(format!("{SESSION}{session}"));
        }
        // Security F4: a peer must not make a suggest/manual agent run
        // unattended. The mirror waits, reported as queued, until this
        // instance's owner approves it.
        if effective_agent_config(&agent, &self.config).approval_policy
            != Some(ApprovalPolicy::Auto)
        {
            labels.push(AWAITING_APPROVAL_LABEL.into());
        }
        let mirror = Task {
            id: self.ids.generate("tsk"),
            title: title.trim().to_owned(),
            // A mirror's prompt is the controller's text, untrimmed.
            description: prompt,
            status: TaskStatus::Todo,
            priority,
            assignee: Some(agent_id),
            labels,
            depends_on: Vec::new(),
            created_at: now.clone(),
            updated_at: now,
            attempts: 0,
            max_attempts: 1,
            workspace_mode: None,
            workspace: None,
            proof: None,
            review_criteria: Some(review_criteria),
            review_results: None,
            scope: None,
            feedback: None,
            goal_id,
            attachments: None,
        };
        drop(view);
        let Some(admission) = self.admission(controller) else {
            return Err(Error::other(NOT_ADMITTED));
        };
        let result = self
            .storage
            .transaction(self.caller.clone(), Lane::Entities, move |unit| {
                Self::write_admitted(&admission)?;
                unit.create(Entity::Task(Box::new(mirror)))
            })
            .await;
        match result {
            Ok(record) => Ok(vec![Reply::Submitted {
                exec_key,
                worker_task_id: task(&record).expect("a created task record").id.clone(),
                execution_session: session,
            }]),
            // Known not to exist: a safe public refusal.
            Err(error) if refused(&error) => {
                rejected("worker could not create the mirror: refused by storage")
            }
            // The commit may have happened. No acknowledgement either way.
            Err(error) => Err(store_error(error)),
        }
    }
}

fn store_error(error: StoreError) -> Error {
    Error::other(error.to_string())
}

fn task(record: &Record) -> Option<&Task> {
    match &record.entity {
        Entity::Task(task) => Some(task),
        _ => None,
    }
}

fn label<'a>(task: &'a Task, prefix: &str) -> Option<&'a str> {
    task.labels
        .iter()
        .find_map(|label| label.strip_prefix(prefix))
}

/// The controller an inbound mirror belongs to, from the label the reference
/// worker and this owner both write. A bare `remote-ctl:` label yields `""`.
pub(crate) fn controller_of(task: &Task) -> Option<&str> {
    label(task, CONTROLLER)
}

/// The authority session an inbound mirror was submitted under, from its label.
pub(crate) fn session_of(task: &Task) -> Option<&str> {
    label(task, SESSION)
}

/// Whether the controller has durably acknowledged the mirror's outcome.
fn acknowledged(task: &Task) -> bool {
    task.labels
        .iter()
        .any(|label| label == FINISHED_ACKNOWLEDGED)
}

fn key_of(task: &Task) -> Option<&str> {
    label(task, EXECUTION)
}

/// A mirror in this state is finished as far as a controller's cancel goes.
fn terminal(status: TaskStatus) -> bool {
    matches!(
        status,
        TaskStatus::Done | TaskStatus::Failed | TaskStatus::Cancelled
    )
}

async fn all_tasks(view: &dyn ReadSnapshot) -> StoreResult<Vec<Record>> {
    let mut request = PageRequest::default();
    let mut records = Vec::new();
    loop {
        let page = view
            .list(
                &Filter::Tasks {
                    status: None,
                    goal: None,
                },
                &request,
            )
            .await?;
        records.extend(page.items);
        let Some(next) = page.next_cursor else {
            return Ok(records);
        };
        request.cursor = Some(next);
    }
}

async fn latest_run(view: &dyn ReadSnapshot, task: &str) -> StoreResult<Option<Run>> {
    let mut request = PageRequest::default();
    let mut latest: Option<Run> = None;
    loop {
        let page = view
            .list(
                &Filter::Runs {
                    task: Some(task.into()),
                    agent: None,
                    finished_since: None,
                },
                &request,
            )
            .await?;
        for record in page.items {
            if let Entity::Run(run) = record.entity
                && latest
                    .as_ref()
                    .is_none_or(|current| run.attempt >= current.attempt)
            {
                latest = Some(*run);
            }
        }
        let Some(next) = page.next_cursor else {
            return Ok(latest);
        };
        request.cursor = Some(next);
    }
}

/// The controller's view of one execution. The caller's snapshot supplies the
/// task and every lease; nothing here rereads or guesses.
async fn item(
    view: &dyn ReadSnapshot,
    mirror: Option<&Task>,
    leases: &[Lease],
) -> StoreResult<Item> {
    let Some(task) = mirror else {
        return Ok(Item::unknown(None, None));
    };
    if leases.iter().any(|lease| lease.task == task.id) {
        return Ok(Item {
            state: "running",
            reason: None,
            worker_task_id: Some(task.id.clone()),
            outcome: None,
        });
    }
    let run = latest_run(view, &task.id).await?;
    let mut item = match (&run, task.status) {
        (None, TaskStatus::Done | TaskStatus::Review) => {
            Item::unknown(Some(MISSING_RECORD.into()), Some(task.id.clone()))
        }
        (run, status) => {
            let outcome = derive_outcome(task, run.as_ref());
            let state = if outcome.is_some() {
                "finished"
            } else if matches!(
                status,
                TaskStatus::InProgress | TaskStatus::Review | TaskStatus::Done | TaskStatus::Failed
            ) {
                "running"
            } else {
                "queued"
            };
            Item {
                state,
                reason: None,
                worker_task_id: Some(task.id.clone()),
                outcome,
            }
        }
    };
    // A peer must not make a suggest/manual agent run unattended. Naming the
    // command is the only way the controller's owner can tell this apart from
    // a worker that is merely busy.
    if task.awaits_approval() {
        item.reason = Some(format!(
            "{AWAITING_APPROVAL_REASON} run `orch task approve {}` on this worker",
            task.id
        ));
    }
    Ok(item)
}

/// The outcome a controller is told for a terminal mirror, or none while the
/// result is not settled. This mirrors the existing worker's derivation so a
/// controller reads both kinds of worker the same way.
pub(crate) fn derive_outcome(task: &Task, run: Option<&Run>) -> Option<RemoteOutcome> {
    if task.status == TaskStatus::Cancelled {
        return Some(RemoteOutcome::Cancelled {
            // A Running run's merge warning is not its reason yet (#1591).
            reason: run
                .filter(|run| run.pending_workspace_merge().is_none())
                .and_then(|run| run.error.clone())
                .or_else(|| task.feedback.clone())
                .unwrap_or_else(|| "Worker task cancelled".into()),
        });
    }
    if !matches!(
        task.status,
        TaskStatus::Done | TaskStatus::Review | TaskStatus::Failed
    ) {
        return None;
    }
    if task.status == TaskStatus::Failed && run.is_none() {
        return Some(RemoteOutcome::Failed {
            error: "Worker task failed before an execution record was created".into(),
            error_kind: None,
        });
    }
    let run = run?;
    match run.status {
        RunStatus::Failed | RunStatus::TimedOut => Some(RemoteOutcome::Failed {
            error: run
                .error
                .clone()
                .unwrap_or_else(|| "Worker execution failed".into()),
            error_kind: run.error_kind,
        }),
        RunStatus::Cancelled => Some(RemoteOutcome::Cancelled {
            reason: run
                .error
                .clone()
                .unwrap_or_else(|| "Worker run cancelled".into()),
        }),
        RunStatus::Succeeded => {
            let proof = task.proof.clone().unwrap_or_default();
            let summary = proof.agent_summary.unwrap_or_default();
            if task.status == TaskStatus::Review
                && run
                    .error
                    .as_deref()
                    .is_some_and(|error| matches_merge_diagnostic(error, &summary))
            {
                return Some(RemoteOutcome::IntegrationFailed {
                    info: summary.clone(),
                    summary,
                });
            }
            if let Some(results) = &task.review_results
                && results.iter().any(|result| !result.passed)
            {
                return Some(RemoteOutcome::ReviewFailed {
                    summary,
                    review_results: results.clone(),
                });
            }
            // A review record can be persisted before criteria start. Never
            // turn that transient state into a successful outcome.
            if task.review_criteria.as_ref().is_some_and(|criteria| {
                criteria.iter().any(|criterion| {
                    !task.review_results.as_ref().is_some_and(|results| {
                        results.iter().any(|result| result.criterion == *criterion)
                    })
                })
            }) {
                return None;
            }
            Some(RemoteOutcome::Succeeded {
                summary,
                files_changed: proof.files_changed,
                branch: proof.branch,
                review_results: task.review_results.clone(),
                tokens: run.tokens,
            })
        }
        RunStatus::Preparing | RunStatus::Running => None,
    }
}

fn matches_merge_diagnostic(error: &str, summary: &str) -> bool {
    if error.starts_with(orch_core::error::WORKSPACE_MERGE_IDENTITY_PREFIX) {
        // Finish puts the complete refusal before any agent output.
        return summary == error
            || summary
                .strip_prefix(error)
                .is_some_and(|rest| rest.starts_with("\n\n"));
    }

    // A generic merge error can retain the warning recorded before Git ran.
    if let Some((warning, diagnostic)) = error.split_once('\n')
        && warning.starts_with(Run::MERGE_STARTED_PREFIX)
    {
        return diagnostic.starts_with("MERGE ERROR: ") && summary == diagnostic;
    }
    (error.starts_with("MERGE CONFLICT: ") || error.starts_with("MERGE ERROR: "))
        && summary == error
}

/// The inverse of the collector's `AgentEventKind::to_run_event_type`. Tokens
/// and error kind live on the run, not on a replayed event.
fn agent_event(event: &RunEvent) -> AgentEvent {
    let kind = match event.event_type {
        RunEventType::AgentOutput => AgentEventKind::Output,
        RunEventType::FileChanged => AgentEventKind::FileChange,
        RunEventType::CommandRun => AgentEventKind::Command,
        RunEventType::ToolCall => AgentEventKind::ToolCall,
        RunEventType::Error => AgentEventKind::Error,
        RunEventType::Done => AgentEventKind::Done,
    };
    AgentEvent::new(kind, event.timestamp.clone(), event.data.clone())
}

/// A create refused before or at the write is known not to have committed.
/// Anything else may have committed, so the caller acknowledges nothing.
fn refused(error: &StoreError) -> bool {
    matches!(
        error,
        StoreError::AlreadyExists { .. }
            | StoreError::IdAlias { .. }
            | StoreError::Unrepresentable
            | StoreError::CounterExhausted
    )
}

#[async_trait]
impl PeerWorker for Inbound {
    fn retain_transport(&self, cleanup: Arc<PeerWorkerCleanup>) {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .cleanup
            .push(cleanup);
    }

    async fn prepare(&self) -> Result<()> {
        let stopped = self.state.lock().unwrap_or_else(|e| e.into_inner()).stopped;
        let identity = self
            .instance
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some();
        if stopped || !identity || self.lifecycle.get().is_none() {
            return Err(Error::other("native inbound owner is not ready"));
        }
        // The whole owner must be readable before anything binds a socket.
        self.snapshot().await?;
        Ok(())
    }

    async fn connected(&self, controller: &PeerController) -> Result<()> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.stopped {
            return Err(Error::other("native inbound owner is stopping"));
        }
        // Takeover: the previous session of this instance loses eligibility
        // here, before the new one gains it.
        if let Some(previous) = &state.session {
            previous.admission.revoke();
        }
        state.session = Some(Session {
            id: controller.instance_id.clone(),
            admission: controller.admission.clone(),
            reported: Reported::default(),
            attached: BTreeMap::new(),
            delivery_start: None,
        });
        Ok(())
    }

    async fn disconnected(&self, controller: &PeerController) -> Result<()> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        // Only the admitted session itself departs. An earlier object of the
        // same identity, or a capability that never was admitted, must not end
        // the session a later connection holds.
        if state
            .session
            .as_ref()
            .is_some_and(|session| session.serves(controller))
        {
            // Revokes dispatch eligibility only; no execution is inferred.
            controller.admission.revoke();
            state.session = None;
        }
        Ok(())
    }

    async fn handle(
        &self,
        controller: &PeerController,
        request: PeerWorkerRequest,
    ) -> Result<Vec<Reply>> {
        if !self.admitted(controller) {
            return Err(Error::other(NOT_ADMITTED));
        }
        match request {
            PeerWorkerRequest::Sync { active } => self.sync(controller, active).await,
            PeerWorkerRequest::Submit {
                exec_key,
                agent_id,
                from,
                prompt,
                title,
                priority,
                review_criteria,
                goal_id,
                execution_authority,
            } => {
                self.submit(
                    controller,
                    exec_key,
                    agent_id,
                    from,
                    prompt,
                    title,
                    priority,
                    review_criteria,
                    goal_id,
                    execution_authority,
                )
                .await
            }
            PeerWorkerRequest::Attach {
                exec_key,
                after_seq,
                challenge,
            } => {
                self.attach(controller, &exec_key, after_seq, challenge)
                    .await
            }
            PeerWorkerRequest::Cancel { exec_key } => {
                let reason = format!("cancelled by controller {}", controller.name);
                // Unacknowledged when it does not apply; the key is retained.
                if self.cancel(controller, &exec_key, reason, true).await? {
                    self.state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .pending
                        .remove(&exec_key);
                    Ok(vec![Reply::CancelAck { exec_key }])
                } else {
                    Ok(vec![])
                }
            }
            PeerWorkerRequest::FinishedAck { exec_key } => {
                self.finished_ack(controller, &exec_key).await
            }
        }
    }

    async fn updates(&self, controller: &PeerController) -> Result<Vec<Reply>> {
        self.deliver(controller).await
    }

    async fn shutdown(&self) -> Result<()> {
        // Stop admission and keep every uncertain row with this owner. No
        // settlement, release or inferred outcome happens here.
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.stopped = true;
        if let Some(session) = &state.session {
            session.admission.revoke();
        }
        state.session = None;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_core::store::{
        CommitEvidence, Principal, WriteWork,
        events::SequencedEvent,
        leases::{ClaimOutcome, NewLease},
    };
    use orch_domain::{ReviewCriterion, ReviewResult, TaskProof};

    #[test]
    fn every_stored_event_kind_replays_as_its_agent_event() {
        for (event_type, kind) in [
            (RunEventType::AgentOutput, AgentEventKind::Output),
            (RunEventType::FileChanged, AgentEventKind::FileChange),
            (RunEventType::CommandRun, AgentEventKind::Command),
            (RunEventType::ToolCall, AgentEventKind::ToolCall),
            (RunEventType::Error, AgentEventKind::Error),
            (RunEventType::Done, AgentEventKind::Done),
        ] {
            let stored = RunEvent {
                timestamp: "2026-12-09T00:00:00.000Z".into(),
                event_type,
                data: serde_json::json!({ "synthetic": true }),
            };
            let replayed = agent_event(&stored);
            assert_eq!(replayed.kind, kind);
            assert_eq!(replayed.kind.to_run_event_type(), event_type);
            assert_eq!(replayed.timestamp, stored.timestamp);
            assert_eq!(replayed.data, stored.data);
            assert!(replayed.tokens.is_none() && replayed.error_kind.is_none());
        }
    }

    #[test]
    fn only_a_write_known_not_to_commit_is_a_safe_refusal() {
        assert!(refused(&StoreError::Unrepresentable));
        assert!(refused(&StoreError::CounterExhausted));
        assert!(!refused(&StoreError::StaleEpoch));
        assert!(!refused(&StoreError::Backend(Error::other(
            "synthetic commit outcome unknown"
        ))));
    }

    #[test]
    fn an_event_is_measured_by_what_the_transport_would_write() {
        for data in [
            serde_json::json!("plain"),
            serde_json::json!("quote \" backslash \\ and control \u{1f}"),
            serde_json::json!({"x".repeat(300): vec![1, 2, 3]}),
            serde_json::json!("é"),
        ] {
            assert_eq!(
                encoded_len(&data),
                serde_json::to_vec(&data).unwrap().len(),
                "{data}"
            );
        }
    }

    #[test]
    fn a_report_cache_forgets_what_is_gone_and_evicts_the_least_recently_told() {
        let mut reported = Reported::default();
        for index in 0..MAX_REPORTED {
            reported.insert(&format!("key-{index}"), "queued");
        }
        assert_eq!(reported.len(), MAX_REPORTED);
        // Telling a key again makes it the newest.
        reported.insert("key-0", "running");
        // One more evicts the oldest that was not just told.
        reported.insert("one-more", "queued");
        assert_eq!(reported.len(), MAX_REPORTED);
        assert_eq!(reported.get("key-1"), None);
        assert_eq!(reported.get("key-0"), Some("running"));
        // A removed or no-longer-live key is forgotten, and told again later
        // without a stale place in the eviction order.
        reported.remove("one-more");
        reported.retain(|key| key != "key-2");
        assert_eq!(reported.len(), MAX_REPORTED - 2);
        reported.insert("key-1", "finished");
        reported.insert("one-more", "queued");
        assert_eq!(reported.len(), MAX_REPORTED);
        assert_eq!(reported.get("key-1"), Some("finished"));
        // The two that were forgotten are not in the eviction order any more:
        // the next eviction takes the oldest key still retained.
        reported.insert("another", "queued");
        assert_eq!(reported.len(), MAX_REPORTED);
        assert_eq!(reported.get("key-3"), None, "the next oldest made way");
        assert_eq!(reported.get("key-0"), Some("running"));
        // Every retained key has exactly one place in the order.
        assert_eq!(reported.told.len(), reported.states.len());
    }

    /// The outcomes common to the file and native workers.
    #[test]
    fn an_outcome_settles_exactly_as_the_reference_worker_derives_it() {
        let task = |status: TaskStatus, feedback: Option<&str>| Task {
            status,
            feedback: feedback.map(str::to_owned),
            ..orch_core::test_support::make_task()
        };
        let run = |status: RunStatus, error: Option<&str>| Run {
            status,
            error: error.map(str::to_owned),
            ..orch_core::test_support::make_run()
        };
        // Settled with no run at all.
        assert_eq!(
            derive_outcome(&task(TaskStatus::Cancelled, Some("why")), None),
            Some(RemoteOutcome::Cancelled {
                reason: "why".into()
            })
        );
        assert_eq!(
            derive_outcome(&task(TaskStatus::Cancelled, None), None),
            Some(RemoteOutcome::Cancelled {
                reason: "Worker task cancelled".into()
            })
        );
        let failed_before_run = Some(RemoteOutcome::Failed {
            error: "Worker task failed before an execution record was created".into(),
            error_kind: None,
        });
        assert_eq!(
            derive_outcome(&task(TaskStatus::Failed, None), None),
            failed_before_run
        );
        // A cancelled mirror's reason is its run's error when it has one.
        assert_eq!(
            derive_outcome(
                &task(TaskStatus::Cancelled, Some("why")),
                Some(&run(RunStatus::Cancelled, Some("reaped")))
            ),
            Some(RemoteOutcome::Cancelled {
                reason: "reaped".into()
            })
        );
        // Failed and timed out with a run; a cancelled run under a finished task.
        for status in [RunStatus::Failed, RunStatus::TimedOut] {
            assert_eq!(
                derive_outcome(&task(TaskStatus::Failed, None), Some(&run(status, None))),
                Some(RemoteOutcome::Failed {
                    error: "Worker execution failed".into(),
                    error_kind: None,
                })
            );
        }
        assert_eq!(
            derive_outcome(
                &task(TaskStatus::Done, None),
                Some(&run(RunStatus::Cancelled, None))
            ),
            Some(RemoteOutcome::Cancelled {
                reason: "Worker run cancelled".into()
            })
        );
        // Not settled: queued, running, or awaiting a result.
        assert_eq!(derive_outcome(&task(TaskStatus::Todo, None), None), None);
        assert_eq!(
            derive_outcome(
                &task(TaskStatus::InProgress, None),
                Some(&run(RunStatus::Running, None))
            ),
            None
        );
        assert_eq!(derive_outcome(&task(TaskStatus::Review, None), None), None);
        assert_eq!(
            derive_outcome(
                &task(TaskStatus::Done, None),
                Some(&run(RunStatus::Preparing, None))
            ),
            None
        );
        let mut awaiting = task(TaskStatus::Done, None);
        awaiting.review_criteria = Some(vec![ReviewCriterion::TestPass]);
        awaiting.review_results = Some(vec![]);
        assert_eq!(
            derive_outcome(&awaiting, Some(&run(RunStatus::Succeeded, None))),
            None
        );
        // Succeeded and review failed.
        assert_eq!(
            derive_outcome(
                &task(TaskStatus::Done, None),
                Some(&run(RunStatus::Succeeded, None))
            ),
            Some(RemoteOutcome::Succeeded {
                summary: String::new(),
                files_changed: vec![],
                branch: None,
                review_results: None,
                tokens: None,
            })
        );
        let mut reviewed = task(TaskStatus::Done, None);
        reviewed.review_results = Some(vec![ReviewResult {
            criterion: ReviewCriterion::TestPass,
            passed: false,
            output: "failed".into(),
        }]);
        assert_eq!(
            derive_outcome(&reviewed, Some(&run(RunStatus::Succeeded, None))),
            Some(RemoteOutcome::ReviewFailed {
                summary: String::new(),
                review_results: reviewed.review_results.clone().unwrap(),
            })
        );
    }

    #[test]
    fn native_peer_requires_a_matching_settled_merge_diagnostic() {
        let warning = format!("{}branch synthetic", Run::MERGE_STARTED_PREFIX);
        let refusal = orch_core::Error::WorkspaceMergeIdentity {
            branch: "orchestry/tsk_test1/synthetic".into(),
        }
        .to_string();
        for (diagnostic, summary, recorded) in [
            (
                refusal.as_str(),
                format!("{refusal}\n\nAgent output"),
                refusal.clone(),
            ),
            (
                "MERGE CONFLICT: x",
                "MERGE CONFLICT: x".into(),
                "MERGE CONFLICT: x".to_owned(),
            ),
            (
                "MERGE ERROR: y",
                "MERGE ERROR: y".into(),
                "MERGE ERROR: y".to_owned(),
            ),
            (
                "MERGE ERROR: y",
                "MERGE ERROR: y".into(),
                format!("{warning}\nMERGE ERROR: y"),
            ),
        ] {
            let mut task = orch_core::test_support::make_task();
            task.proof = Some(TaskProof {
                agent_summary: Some(summary.clone()),
                ..TaskProof::default()
            });
            let mut run = Run {
                task_id: task.id.clone(),
                status: RunStatus::Succeeded,
                error: None,
                ..orch_core::test_support::make_run()
            };
            let succeeded = Some(RemoteOutcome::Succeeded {
                summary: summary.clone(),
                files_changed: vec![],
                branch: None,
                review_results: None,
                tokens: None,
            });
            task.status = TaskStatus::Done;
            assert_eq!(derive_outcome(&task, Some(&run)), succeeded);
            task.status = TaskStatus::Review;
            assert_eq!(derive_outcome(&task, Some(&run)), succeeded);

            run.error = Some(format!("{diagnostic} (different detail)"));
            assert_eq!(derive_outcome(&task, Some(&run)), succeeded);
            run.error = Some(warning.clone());
            assert_eq!(derive_outcome(&task, Some(&run)), succeeded);

            run.error = Some(recorded);
            assert_eq!(
                derive_outcome(&task, Some(&run)),
                Some(RemoteOutcome::IntegrationFailed {
                    summary: summary.clone(),
                    info: summary,
                })
            );
            task.status = TaskStatus::Done;
            assert_eq!(derive_outcome(&task, Some(&run)), succeeded);
        }
    }

    // Fault only one selected read; every later read uses the same real snapshot.
    struct FaultView {
        inner: Box<dyn ReadSnapshot>,
        fault: Arc<std::sync::atomic::AtomicU8>,
    }

    impl FaultView {
        fn fail_once(&self, kind: u8) -> StoreResult<()> {
            if self
                .fault
                .compare_exchange(
                    kind,
                    0,
                    std::sync::atomic::Ordering::SeqCst,
                    std::sync::atomic::Ordering::SeqCst,
                )
                .is_ok()
            {
                Err(StoreError::Backend(Error::other(
                    "synthetic one-shot read fault",
                )))
            } else {
                Ok(())
            }
        }
    }

    impl orch_core::store::expiry::ExpiryRead for FaultView {}

    #[async_trait]
    impl ReadSnapshot for FaultView {
        fn caller(&self) -> &Caller {
            self.inner.caller()
        }
        async fn get(&self, kind: EntityKind, id: &str) -> StoreResult<Option<Record>> {
            self.inner.get(kind, id).await
        }
        async fn list(
            &self,
            filter: &Filter,
            page: &PageRequest,
        ) -> StoreResult<orch_core::store::Page<Record>> {
            if filter.kind() == EntityKind::Run {
                self.fail_once(1)?;
            }
            self.inner.list(filter, page).await
        }
    }

    mod fault_finish {
        use super::*;
        use orch_core::RunUsage;
        use orch_core::store::Result;
        use orch_core::store::finish::*;
        #[async_trait]
        impl FinishRead for FaultView {
            async fn read_run_usage(&self, run: &str) -> Result<Option<RunUsage>> {
                self.inner.read_run_usage(run).await
            }
            async fn read_run_result(&self, run: &str) -> Result<Option<RunResult>> {
                self.inner.read_run_result(run).await
            }
            async fn read_totals(&self) -> Result<ProjectTotals> {
                self.inner.read_totals().await
            }
        }
    }

    mod fault_events {
        use super::*;
        use orch_core::store::Result;
        use orch_core::store::events::*;
        #[async_trait]
        impl EventRead for FaultView {
            async fn read_events(
                &self,
                run: &str,
                after_seq: u64,
                limit: usize,
            ) -> Result<Vec<SequencedEvent>> {
                self.fail_once(2)?;
                self.inner.read_events(run, after_seq, limit).await
            }
            async fn read_events_tail(
                &self,
                run: &str,
                count: usize,
            ) -> Result<Vec<SequencedEvent>> {
                self.inner.read_events_tail(run, count).await
            }
            async fn read_event_gaps(&self, run: &str) -> Result<Vec<EventGap>> {
                self.inner.read_event_gaps(run).await
            }
        }
    }

    mod fault_intents {
        use super::*;
        use orch_core::store::Result;
        use orch_core::store::intents::*;
        #[async_trait]
        impl IntentRead for FaultView {
            async fn read_intent(&self, id: u64) -> Result<Option<Intent>> {
                self.inner.read_intent(id).await
            }
            async fn read_pending_intents(&self, after: u64, limit: usize) -> Result<Vec<Intent>> {
                self.inner.read_pending_intents(after, limit).await
            }
        }
    }

    mod fault_leases {
        use super::*;
        use orch_core::store::Result;
        use orch_core::store::leases::*;
        #[async_trait]
        impl LeaseRead for FaultView {
            async fn read_lease(&self, task: &str) -> Result<Option<Lease>> {
                self.inner.read_lease(task).await
            }
            async fn read_agent_lease(&self, agent: &str) -> Result<Option<Lease>> {
                self.inner.read_agent_lease(agent).await
            }
            async fn read_leases(&self) -> Result<Vec<Lease>> {
                self.inner.read_leases().await
            }
        }
    }

    mod fault_retries {
        use super::*;
        use orch_core::store::Result;
        use orch_core::store::retries::*;
        #[async_trait]
        impl RetryRead for FaultView {
            async fn read_retry(&self, task: &str) -> Result<Option<Retry>> {
                self.inner.read_retry(task).await
            }
            async fn read_due_retries(&self, now_ms: i64, limit: usize) -> Result<Vec<Retry>> {
                self.inner.read_due_retries(now_ms, limit).await
            }
            async fn read_retries(
                &self,
                after: Option<&RetryCursor>,
                limit: usize,
            ) -> Result<RetryPage> {
                self.inner.read_retries(after, limit).await
            }
        }
    }

    mod fault_attention {
        use super::*;
        use orch_core::store::Result;
        use orch_core::store::attention::*;
        #[async_trait]
        impl AttentionRead for FaultView {
            async fn read_attention(&self, id: u64) -> Result<Option<Attention>> {
                self.inner.read_attention(id).await
            }
            async fn read_attention_page(
                &self,
                filter: AttentionFilter,
                after: Option<&AttentionCursor>,
                limit: usize,
            ) -> Result<AttentionPage> {
                self.inner.read_attention_page(filter, after, limit).await
            }
        }
    }

    mod fault_stream {
        use super::*;
        use orch_core::store::retries::RetryCursor;
        use orch_core::store::retries::stream::*;
        use tokio_util::sync::CancellationToken;
        #[async_trait]
        impl RetryTextRead for FaultView {
            async fn read_retry_text(
                &self,
                after: Option<&RetryCursor>,
                limit: usize,
                sink: Box<dyn RetryTextSink>,
                cancellation: CancellationToken,
            ) -> std::result::Result<RetryTextPage, RetryStreamError> {
                self.inner
                    .read_retry_text(after, limit, sink, cancellation)
                    .await
            }
        }
    }

    async fn run_status(gated: &Gated, key: &str, status: RunStatus) {
        let key = key.to_owned();
        gated
            .inner
            .transaction(caller(), Lane::Entities, move |unit| {
                let record = unit.get(EntityKind::Run, &format!("run_{key}"))?.unwrap();
                let Entity::Run(mut run) = record.entity else {
                    panic!("run")
                };
                run.status = status;
                unit.update(Entity::Run(run), record.revision)?;
                Ok(())
            })
            .await
            .unwrap();
    }

    async fn append(gated: &Gated, key: &str, rows: Vec<SequencedEvent>) {
        let key = key.to_owned();
        gated
            .inner
            .transaction(caller(), Lane::Entities, move |unit| {
                let new = NewLease {
                    task: format!("tsk_{key}"),
                    agent: "agent-1".into(),
                    run: format!("run_{key}"),
                };
                let ClaimOutcome::Granted(lease) = unit.claim_lease(&new, 0)? else {
                    panic!("lease")
                };
                unit.append_events(&new.run, &lease.lineage, lease.epoch, &rows)?;
                unit.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
                Ok(())
            })
            .await
            .unwrap();
    }

    fn cursor(inbound: &Inbound, key: &str) -> Option<u64> {
        inbound
            .state
            .lock()
            .unwrap()
            .session
            .as_ref()
            .unwrap()
            .attached
            .get(key)
            .copied()
    }

    async fn attached_terminal() -> (Arc<Gated>, Arc<Inbound>, PeerController) {
        let gated = gated(0).await;
        seed(
            &gated,
            &[("tail1", TaskStatus::Done)],
            &[("tail1", (1..=8).map(|seq| line(seq, 100)).collect())],
        )
        .await;
        run_status(&gated, "tail1", RunStatus::Running).await;
        let inbound = inbound(&gated);
        inbound.set_replay_budget(ReplayBudget::for_test(2, 1 << 20, 1 << 20));
        let controller = admit(&inbound).await;
        let (events, _) = attach(&inbound, &controller, "tail1", 0).await;
        assert_eq!(events.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![1, 2]);
        assert_eq!(cursor(&inbound, "tail1"), Some(2));
        run_status(&gated, "tail1", RunStatus::Succeeded).await;
        (gated, inbound, controller)
    }

    async fn terminal_request(
        inbound: &Inbound,
        controller: &PeerController,
        challenged: bool,
    ) -> Vec<Reply> {
        let request = if challenged {
            PeerWorkerRequest::Attach {
                exec_key: "tail1".into(),
                after_seq: cursor(inbound, "tail1").unwrap_or(8),
                challenge: Some(PeerObservation {
                    session: "worker:nonce".into(),
                    nonce: "challenge".into(),
                }),
            }
        } else {
            PeerWorkerRequest::Sync {
                active: vec!["tail1".into()],
            }
        };
        PeerWorker::handle(inbound, controller, request)
            .await
            .unwrap()
    }

    async fn check_terminal_order(challenged: bool) {
        let (_gated, inbound, controller) = attached_terminal().await;
        let mut seen = vec![1, 2];
        let mut finished = false;
        for _ in 0..8 {
            let replies = terminal_request(&inbound, &controller, challenged).await;
            assert!(
                replies
                    .iter()
                    .filter(|r| matches!(r, Reply::Event { .. }))
                    .count()
                    <= 2
            );
            for reply in replies {
                match reply {
                    Reply::Event { seq, .. } => {
                        assert!(!finished);
                        seen.push(seq);
                    }
                    Reply::Finished { .. } => {
                        assert_eq!(
                            seen,
                            (1..=8).collect::<Vec<_>>(),
                            "terminal overtook attached events"
                        );
                        finished = true;
                    }
                    _ => {}
                }
            }
            if finished {
                break;
            }
        }
        assert!(finished);
        assert_eq!(cursor(&inbound, "tail1"), None);
    }

    #[tokio::test]
    async fn inbound_attached_sync_drains_before_finished() {
        check_terminal_order(false).await;
    }

    #[tokio::test]
    async fn inbound_attached_challenge_drains_before_finished() {
        check_terminal_order(true).await;
    }

    #[tokio::test]
    async fn inbound_attached_read_failure_defers_and_recovers() {
        for fault in [1, 2] {
            let (gated, inbound, controller) = attached_terminal().await;
            gated
                .read_fault
                .store(fault, std::sync::atomic::Ordering::SeqCst);
            let replies = PeerWorker::updates(inbound.as_ref(), &controller)
                .await
                .unwrap();
            assert!(
                !replies.iter().any(|r| matches!(r, Reply::Finished { .. })),
                "read failure bypassed tail barrier"
            );
            assert_eq!(cursor(&inbound, "tail1"), Some(2));
            assert_eq!(
                gated.read_fault.load(std::sync::atomic::Ordering::SeqCst),
                0
            );
            let mut seen = Vec::new();
            let mut finished = false;
            for _ in 0..6 {
                for reply in PeerWorker::updates(inbound.as_ref(), &controller)
                    .await
                    .unwrap()
                {
                    match reply {
                        Reply::Event { seq, .. } => {
                            assert!(!finished);
                            seen.push(seq);
                        }
                        Reply::Finished { .. } => {
                            assert_eq!(seen, (3..=8).collect::<Vec<_>>());
                            finished = true;
                        }
                        _ => {}
                    }
                }
                if finished {
                    break;
                }
            }
            assert!(finished);
            assert_eq!(cursor(&inbound, "tail1"), None);
        }
    }

    async fn competing_production(target: &str) {
        for budget in [
            ReplayBudget::for_test(2, 1 << 20, 1 << 20),
            ReplayBudget::for_test(100, 150, 1 << 20),
        ] {
            let gated = gated(0).await;
            seed(
                &gated,
                &[
                    ("storm1", TaskStatus::InProgress),
                    ("storm2", TaskStatus::InProgress),
                    ("quiet1", TaskStatus::Done),
                    ("later1", TaskStatus::Done),
                    ("live1", TaskStatus::InProgress),
                ],
                &[("later1", (1..=4).map(|seq| line(seq, 100)).collect())],
            )
            .await;
            for key in ["storm1", "storm2", "live1"] {
                run_status(&gated, key, RunStatus::Running).await;
            }
            let inbound = inbound(&gated);
            inbound.set_replay_budget(budget);
            let controller = admit(&inbound).await;
            {
                let mut state = inbound.state.lock().unwrap();
                for key in ["storm1", "storm2", "quiet1", "later1", "live1"] {
                    state
                        .session
                        .as_mut()
                        .unwrap()
                        .attached
                        .insert(key.into(), 0);
                }
            }
            let mut finished = BTreeSet::new();
            let mut later = Vec::new();
            let mut live_seen = false;
            for tick in 0..12 {
                for key in ["storm1", "storm2", "live1"] {
                    append(
                        &gated,
                        key,
                        (1..=4).map(|n| line(tick * 4 + n, 100)).collect(),
                    )
                    .await;
                }
                let replies = PeerWorker::updates(inbound.as_ref(), &controller)
                    .await
                    .unwrap();
                let count = replies
                    .iter()
                    .filter(|r| matches!(r, Reply::Event { .. }))
                    .count();
                let bytes: usize = replies
                    .iter()
                    .filter_map(|r| match r {
                        Reply::Event { event, .. } => Some(encoded_len(&event.data)),
                        _ => None,
                    })
                    .sum();
                assert!(count <= budget.max_events);
                assert!(bytes <= budget.max_bytes + 102);
                for reply in replies {
                    match reply {
                        Reply::Event { exec_key, seq, .. } if exec_key == "later1" => {
                            assert!(!finished.contains("later1"));
                            later.push(seq);
                        }
                        Reply::Event { exec_key, .. } if exec_key == "live1" => live_seen = true,
                        Reply::Finished { exec_key, .. } => {
                            assert_ne!(exec_key, "live1");
                            if exec_key == "later1" {
                                assert_eq!(later, vec![1, 2, 3, 4]);
                            }
                            finished.insert(exec_key);
                        }
                        _ => {}
                    }
                }
                if (target == "live1" && live_seen) || finished.contains(target) {
                    break;
                }
            }
            assert!(
                (target == "live1" && live_seen) || finished.contains(target),
                "later mirror {target} starved"
            );
        }
    }

    #[tokio::test]
    async fn inbound_attached_empty_mirror_progresses_during_continued_production() {
        competing_production("quiet1").await;
    }

    #[tokio::test]
    async fn inbound_attached_queued_mirror_progresses_during_continued_production() {
        competing_production("later1").await;
    }

    #[tokio::test]
    async fn inbound_attached_live_mirror_progresses_during_continued_production() {
        competing_production("live1").await;
    }

    #[tokio::test]
    async fn inbound_attached_running_challenge_and_reconnect_keep_their_cursors() {
        let (gated, inbound, controller) = attached_terminal().await;
        run_status(&gated, "tail1", RunStatus::Running).await;
        for after in [2, 4] {
            let replies = terminal_request(&inbound, &controller, true).await;
            assert!(replies.iter().any(
                |r| matches!(r, Reply::State { state, observation: None, .. } if state == "running")
            ));
            assert_eq!(cursor(&inbound, "tail1"), Some(after + 2));
        }
        PeerWorker::disconnected(inbound.as_ref(), &controller)
            .await
            .unwrap();
        let next = admit(&inbound).await;
        assert_eq!(cursor(&inbound, "tail1"), None);
        let (events, gap) = attach(&inbound, &next, "tail1", 6).await;
        assert!(gap);
        assert_eq!(events.iter().map(|r| r.seq).collect::<Vec<_>>(), vec![7, 8]);
        assert_eq!(cursor(&inbound, "tail1"), Some(8));
    }

    /// A storage whose writes wait for the test. A phase can be stopped
    /// between capturing its admission and running its write, and a write can
    /// be made to fail with its outcome unknown.
    struct Gated {
        inner: orch_core::store::fake::FakeStorage,
        permits: tokio::sync::Semaphore,
        fail: std::sync::atomic::AtomicBool,
        read_fault: Arc<std::sync::atomic::AtomicU8>,
    }

    #[async_trait]
    impl Storage for Gated {
        async fn read(&self, caller: Caller) -> StoreResult<Box<dyn ReadSnapshot>> {
            Ok(Box::new(FaultView {
                inner: self.inner.read(caller).await?,
                fault: self.read_fault.clone(),
            }))
        }
        async fn write_daemon_owned(
            &self,
            caller: Caller,
            lane: Lane,
            work: WriteWork,
            _evidence: Arc<dyn CommitEvidence>,
        ) -> StoreResult<()> {
            self.write(caller, lane, work).await
        }
        async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> StoreResult<()> {
            self.permits
                .acquire()
                .await
                .expect("the gate is never closed")
                .forget();
            if self.fail.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(StoreError::Backend(Error::other(
                    "synthetic write: commit outcome unknown",
                )));
            }
            self.inner.write(caller, lane, work).await
        }
    }

    fn caller() -> Caller {
        Caller {
            project: "native-inbound-unit".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    fn controller() -> PeerController {
        PeerController {
            instance_id: "controller-1".into(),
            name: "controller".into(),
            admission: PeerWorkerAdmission::default(),
        }
    }

    /// One inbound owner over a gated storage that lets `writes` through
    /// before making the rest wait, before any session.
    async fn gated(writes: usize) -> Arc<Gated> {
        Arc::new(Gated {
            inner: orch_core::store::fake::FakeStorage::default(),
            permits: tokio::sync::Semaphore::new(writes),
            fail: std::sync::atomic::AtomicBool::new(false),
            read_fault: Arc::new(std::sync::atomic::AtomicU8::new(0)),
        })
    }

    fn inbound(gated: &Arc<Gated>) -> Arc<Inbound> {
        let seams = crate::container::EngineSeams::default();
        let (ids, clock) = (seams.ids, seams.clock);
        Arc::new(Inbound::new(
            gated.clone(),
            caller(),
            ids,
            clock,
            OrchestratorConfig::default(),
            Arc::new(crate::events::EventBus::new()),
        ))
    }

    async fn admit(inbound: &Inbound) -> PeerController {
        let controller = controller();
        PeerWorker::connected(inbound, &controller).await.unwrap();
        controller
    }

    /// Let `count` prepared writes through the gate.
    fn commit(gated: &Gated, count: usize) {
        gated.permits.add_permits(count);
    }

    async fn stored(gated: &Gated, id: &str) -> Option<Task> {
        let id = id.to_owned();
        gated
            .inner
            .transaction(caller(), Lane::Entities, move |unit| {
                Ok(unit
                    .get(EntityKind::Task, &id)?
                    .map(|record| match record.entity {
                        Entity::Task(task) => *task,
                        _ => unreachable!("a task record"),
                    }))
            })
            .await
            .unwrap()
    }

    fn mirror(key: &str, status: TaskStatus) -> Task {
        let mut task = orch_core::test_support::make_task();
        task.id = format!("tsk_{key}");
        task.status = status;
        task.assignee = Some("agent-1".into());
        task.labels = vec!["remote-ctl:controller-1".into(), format!("exec:{key}")];
        task
    }

    fn submit(key: &str) -> PeerWorkerRequest {
        PeerWorkerRequest::Submit {
            exec_key: key.into(),
            agent_id: "agent-1".into(),
            from: "owner".into(),
            prompt: "synthetic".into(),
            title: "synthetic".into(),
            priority: 2,
            review_criteria: vec![],
            goal_id: None,
            execution_authority: false,
        }
    }

    /// One local agent, one mirror with one succeeded run for each key, and
    /// the durable events of each run given.
    async fn seed(
        gated: &Gated,
        mirrors: &[(&str, TaskStatus)],
        events: &[(&str, Vec<SequencedEvent>)],
    ) {
        let mut agent = orch_core::test_support::make_agent();
        agent.id = "agent-1".into();
        agent.adapter = "shell".into();
        agent.config.command = Some("printf synthetic".into());
        agent.config.approval_policy = Some(ApprovalPolicy::Auto);
        let mirrors: Vec<_> = mirrors
            .iter()
            .map(|(key, status)| ((*key).to_owned(), *status))
            .collect();
        let events: Vec<_> = events
            .iter()
            .map(|(key, rows)| ((*key).to_owned(), rows.clone()))
            .collect();
        gated
            .inner
            .transaction(caller(), Lane::Entities, move |unit| {
                seeded(unit, agent, mirrors, events)
            })
            .await
            .unwrap();
    }

    fn seeded(
        unit: &mut dyn orch_core::store::UnitOfWork,
        agent: orch_domain::Agent,
        mirrors: Vec<(String, TaskStatus)>,
        events: Vec<(String, Vec<SequencedEvent>)>,
    ) -> StoreResult<()> {
        unit.create(Entity::Agent(Box::new(agent)))?;
        for (key, status) in mirrors {
            unit.create(Entity::Task(Box::new(mirror(&key, status))))?;
            let mut run = orch_core::test_support::make_run();
            run.id = format!("run_{key}");
            run.task_id = format!("tsk_{key}");
            run.agent_id = "agent-1".into();
            run.status = RunStatus::Succeeded;
            unit.create(Entity::Run(Box::new(run)))?;
        }
        for (key, rows) in events {
            let lease = NewLease {
                task: format!("tsk_{key}"),
                agent: "agent-1".into(),
                run: format!("run_{key}"),
            };
            let ClaimOutcome::Granted(held) = unit.claim_lease(&lease, 0)? else {
                panic!("a synthetic lease")
            };
            unit.append_events(&lease.run, &held.lineage, held.epoch, &rows)?;
            unit.release_lease(&held.task, &held.lineage, held.epoch)?;
        }
        Ok(())
    }

    fn line(seq: u64, bytes: usize) -> SequencedEvent {
        SequencedEvent {
            seq,
            event: RunEvent {
                timestamp: "synthetic".into(),
                event_type: RunEventType::AgentOutput,
                data: serde_json::json!("x".repeat(bytes)),
            },
        }
    }

    struct Replayed {
        seq: u64,
        bytes: usize,
        truncated: bool,
    }

    /// One attach's events, and whether it ended with its gap.
    async fn attach(
        inbound: &Inbound,
        controller: &PeerController,
        key: &str,
        after_seq: u64,
    ) -> (Vec<Replayed>, bool) {
        let replies = PeerWorker::handle(
            inbound,
            controller,
            PeerWorkerRequest::Attach {
                exec_key: key.into(),
                after_seq,
                challenge: None,
            },
        )
        .await
        .unwrap();
        let gap = matches!(replies.last(), Some(Reply::Gap { .. }));
        let events = replies
            .iter()
            .filter_map(|reply| match reply {
                Reply::Event { seq, event, .. } => Some(Replayed {
                    seq: *seq,
                    bytes: encoded_len(&event.data),
                    truncated: event.data["truncated"] == true,
                }),
                _ => None,
            })
            .collect();
        (events, gap)
    }

    /// Attach again and again from the last sequence given, until an attach
    /// returns no event. Every attach must end with its gap and return at most
    /// `limit` events; what comes back is in order with nothing repeated.
    async fn drain(
        inbound: &Inbound,
        controller: &PeerController,
        key: &str,
        limit: usize,
    ) -> Vec<Vec<Replayed>> {
        let mut batches = Vec::new();
        let mut after = 0;
        loop {
            let (events, gap) = attach(inbound, controller, key, after).await;
            assert!(gap, "an attach ends with its gap");
            assert!(
                events.len() <= limit,
                "{} events in one attach",
                events.len()
            );
            for event in &events {
                assert!(event.seq > after, "strictly after the sequence requested");
                after = event.seq;
            }
            if events.is_empty() {
                return batches;
            }
            batches.push(events);
        }
    }

    #[tokio::test]
    async fn inbound_live_updates_share_one_budget_and_finish_only_after_the_tail() {
        for budget in [
            ReplayBudget::for_test(7, 1 << 20, 1 << 20),
            ReplayBudget::for_test(100, 250, 1 << 20),
        ] {
            let gated = gated(0).await;
            let history: Vec<_> = (1..=10).map(|seq| line(seq, 100)).collect();
            seed(
                &gated,
                &[
                    ("one1", TaskStatus::Done),
                    ("two1", TaskStatus::Done),
                    ("three1", TaskStatus::Done),
                ],
                &[
                    ("one1", history.clone()),
                    ("two1", history.clone()),
                    ("three1", history),
                ],
            )
            .await;
            let inbound = inbound(&gated);
            inbound.set_replay_budget(budget);
            let controller = admit(&inbound).await;
            {
                let mut state = inbound.state.lock().unwrap();
                let session = state.session.as_mut().unwrap();
                for key in ["one1", "two1", "three1"] {
                    session.attached.insert(key.into(), 0);
                }
            }
            let mut seen: BTreeMap<String, Vec<u64>> = BTreeMap::new();
            let mut finished = BTreeSet::new();
            for _ in 0..40 {
                let replies = PeerWorker::updates(inbound.as_ref(), &controller)
                    .await
                    .unwrap();
                let count = replies
                    .iter()
                    .filter(|reply| matches!(reply, Reply::Event { .. }))
                    .count();
                assert!(
                    count <= budget.max_events,
                    "all streams share one count budget: {count}"
                );
                let bytes: usize = replies
                    .iter()
                    .filter_map(|reply| match reply {
                        Reply::Event { event, .. } => Some(encoded_len(&event.data)),
                        _ => None,
                    })
                    .sum();
                // As in Attach, the final event may cross the byte budget so
                // each operation advances; its individual size stays bounded.
                assert!(
                    bytes <= budget.max_bytes.saturating_add(200),
                    "all streams share one byte budget: {bytes}"
                );
                for reply in replies {
                    match reply {
                        Reply::Event { exec_key, seq, .. } => {
                            assert!(!finished.contains(&exec_key));
                            seen.entry(exec_key).or_default().push(seq);
                        }
                        Reply::Finished { exec_key, .. } => {
                            assert_eq!(
                                seen.get(&exec_key).unwrap(),
                                &(1..=10).collect::<Vec<_>>(),
                                "finish cannot overtake queued events"
                            );
                            finished.insert(exec_key);
                        }
                        _ => {}
                    }
                }
                if finished.len() == 3 {
                    break;
                }
            }
            assert_eq!(finished.len(), 3);
            assert!(
                inbound
                    .state
                    .lock()
                    .unwrap()
                    .session
                    .as_ref()
                    .unwrap()
                    .attached
                    .is_empty()
            );
        }
    }

    #[tokio::test]
    async fn inbound_live_attachment_capacity_keeps_finished_replay_and_reconnect_available() {
        let gated = gated(0).await;
        seed(
            &gated,
            &[("done1", TaskStatus::Done)],
            &[("done1", vec![line(1, 10)])],
        )
        .await;
        gated
            .inner
            .transaction(caller(), Lane::Entities, |unit| {
                unit.create(Entity::Task(Box::new(mirror("queued1", TaskStatus::Todo))))?;
                Ok(())
            })
            .await
            .unwrap();
        let inbound = inbound(&gated);
        let controller = admit(&inbound).await;
        {
            let mut state = inbound.state.lock().unwrap();
            let session = state.session.as_mut().unwrap();
            for index in 0..MAX_REPORTED {
                session.attached.insert(format!("key{index}"), 0);
            }
        }
        let queued = || PeerWorkerRequest::Attach {
            exec_key: "queued1".into(),
            after_seq: 0,
            challenge: None,
        };
        assert!(
            PeerWorker::handle(inbound.as_ref(), &controller, queued())
                .await
                .is_err()
        );
        let (events, gap) = attach(&inbound, &controller, "done1", 0).await;
        assert!(gap);
        assert_eq!(events.len(), 1);
        assert_eq!(
            inbound
                .state
                .lock()
                .unwrap()
                .session
                .as_ref()
                .unwrap()
                .attached
                .len(),
            MAX_REPORTED
        );
        PeerWorker::disconnected(inbound.as_ref(), &controller)
            .await
            .unwrap();
        let next = admit(&inbound).await;
        assert!(
            inbound
                .state
                .lock()
                .unwrap()
                .session
                .as_ref()
                .unwrap()
                .attached
                .is_empty()
        );
        assert!(
            PeerWorker::handle(inbound.as_ref(), &controller, queued())
                .await
                .is_err()
        );
        assert!(
            PeerWorker::handle(inbound.as_ref(), &next, queued())
                .await
                .is_ok()
        );
        assert_eq!(
            inbound
                .state
                .lock()
                .unwrap()
                .session
                .as_ref()
                .unwrap()
                .attached
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn a_replay_stops_at_its_event_budget_and_resumes_from_the_last_sequence() {
        let gated = gated(0).await;
        let history: Vec<_> = (1..=40).map(|seq| line(seq, 100)).collect();
        seed(
            &gated,
            &[("long1", TaskStatus::Done)],
            &[("long1", history)],
        )
        .await;
        let inbound = inbound(&gated);
        inbound.set_replay_budget(ReplayBudget::for_test(7, 1 << 20, 1 << 20));
        let controller = admit(inbound.as_ref()).await;
        let batches = drain(inbound.as_ref(), &controller, "long1", 7).await;
        let sequences: Vec<_> = batches.iter().flatten().map(|event| event.seq).collect();
        assert_eq!(batches.len(), 6, "five pages of seven and one of five");
        assert_eq!(sequences, (1..=40).collect::<Vec<_>>());
        assert!(batches.iter().take(5).all(|batch| batch.len() == 7));
        assert!(
            batches
                .iter()
                .flatten()
                .all(|event| !event.truncated && event.bytes == 102)
        );
    }

    #[tokio::test]
    async fn a_replay_stops_at_its_byte_budget_after_the_event_that_crosses_it() {
        let gated = gated(0).await;
        // Two row sizes, and far more events than one attach may return, so
        // that many attaches in a row end on the byte budget.
        let history: Vec<_> = (1..=2_000)
            .map(|seq| line(seq, if seq <= 30 { 100 } else { 1_000 }))
            .collect();
        seed(
            &gated,
            &[("heavy1", TaskStatus::Done)],
            &[("heavy1", history)],
        )
        .await;
        let inbound = inbound(&gated);
        inbound.set_replay_budget(ReplayBudget::for_test(1_000, 8_000, 1 << 20));
        let controller = admit(inbound.as_ref()).await;
        let batches = drain(inbound.as_ref(), &controller, "heavy1", 1_000).await;
        let sequences: Vec<_> = batches.iter().flatten().map(|event| event.seq).collect();
        assert_eq!(sequences, (1..=2_000).collect::<Vec<_>>());
        assert!(batches.len() > 200, "{} attaches", batches.len());
        for batch in &batches[..batches.len() - 1] {
            let total: usize = batch.iter().map(|event| event.bytes).sum();
            let without_last = total - batch.last().unwrap().bytes;
            // It stopped at the event that crossed the budget, not before it
            // and not after it: everything but that event was within it.
            assert!(total >= 8_000, "{total}");
            assert!(without_last < 8_000, "{without_last}");
        }
    }

    /// One attach over `history` through a reader that honors the limit it is
    /// asked for and records every request.
    async fn replay_recorded(
        history: &[SequencedEvent],
        budget: ReplayBudget,
        exec_key: &str,
        after_seq: u64,
        requests: &Mutex<Vec<(u64, usize)>>,
    ) -> Vec<Reply> {
        replay_bounded(budget, exec_key, after_seq, |after, limit| {
            requests.lock().unwrap().push((after, limit));
            let rows = history
                .iter()
                .filter(|row| row.seq > after)
                .take(limit)
                .cloned()
                .collect();
            async move { Ok(rows) }
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_replay_reads_one_stored_event_at_a_time() {
        let history: Vec<_> = (1..=2_500).map(|seq| line(seq, 100)).collect();
        let requests = Mutex::new(Vec::new());
        let mut after = 0;
        let mut seen = Vec::new();
        // Attach again and again from the last sequence given, as a controller
        // does, until the history is at its end.
        loop {
            let replies =
                replay_recorded(&history, ReplayBudget::DEFAULT, "long1", after, &requests).await;
            let seqs: Vec<u64> = replies
                .iter()
                .filter_map(|reply| match reply {
                    Reply::Event { seq, .. } => Some(*seq),
                    _ => None,
                })
                .collect();
            if seqs.is_empty() {
                break;
            }
            seen.extend(seqs);
            after = *seen.last().unwrap();
        }
        assert_eq!(seen, (1..=2_500).collect::<Vec<_>>());
        let asked = requests.into_inner().unwrap();
        // Every read asks for exactly one stored event, each after the
        // sequence before it, and nothing is read that is not returned, except
        // the read that finds the end of the history: once by the attach that
        // returns its last event, and once more by the attach after it.
        assert!(
            asked.iter().all(|(_, limit)| *limit == 1),
            "a read asked for more than one event: {asked:?}"
        );
        let mut expected: Vec<u64> = (0..=2_500).collect();
        expected.push(2_500);
        assert_eq!(
            asked.iter().map(|(after, _)| *after).collect::<Vec<_>>(),
            expected
        );
        // On the byte budget, the event that crosses it is the last one read:
        // nothing is read beyond it for that attach.
        let requests = Mutex::new(Vec::new());
        let replies = replay_recorded(
            &history,
            ReplayBudget::for_test(1_000, 250, 1 << 20),
            "long1",
            0,
            &requests,
        )
        .await;
        assert_eq!(
            replies.len(),
            3,
            "102 payload bytes each; the third crosses 250"
        );
        assert_eq!(requests.into_inner().unwrap(), vec![(0, 1), (1, 1), (2, 1)]);
    }

    #[tokio::test]
    async fn an_oversized_event_is_returned_as_its_marker_and_never_stalls_the_replay() {
        let gated = gated(0).await;
        let history = vec![line(1, 100), line(2, 4_096), line(3, 100)];
        seed(
            &gated,
            &[("huge1", TaskStatus::Done)],
            &[("huge1", history)],
        )
        .await;
        let inbound = inbound(&gated);
        inbound.set_replay_budget(ReplayBudget::for_test(1_000, 1 << 20, 256));
        let controller = admit(inbound.as_ref()).await;
        let (events, _) = attach(inbound.as_ref(), &controller, "huge1", 0).await;
        assert_eq!(
            events.iter().map(|event| event.seq).collect::<Vec<_>>(),
            [1, 2, 3]
        );
        assert_eq!(
            events
                .iter()
                .map(|event| event.truncated)
                .collect::<Vec<_>>(),
            [false, true, false]
        );
        assert!(events[1].bytes <= 256);
        // The next attach resumes after it: nothing is retried for ever and
        // nothing after it is lost.
        let (rest, gap) = attach(inbound.as_ref(), &controller, "huge1", 2).await;
        assert_eq!(rest.iter().map(|event| event.seq).collect::<Vec<_>>(), [3]);
        assert!(gap);
        let (none, gap) = attach(inbound.as_ref(), &controller, "huge1", 3).await;
        assert!(none.is_empty() && gap);
        // One event alone above the byte budget is still delivered alone.
        inbound.set_replay_budget(ReplayBudget::for_test(1_000, 50, 256));
        let (alone, gap) = attach(inbound.as_ref(), &controller, "huge1", 1).await;
        assert_eq!(alone.iter().map(|event| event.seq).collect::<Vec<_>>(), [2]);
        assert!(gap);
    }

    /// Poll one owner phase until it waits for the writer: by then it has read
    /// what it needs and captured its admission, and has committed nothing.
    fn parked<'a>(
        phase: impl std::future::Future<Output = Result<Vec<Reply>>> + 'a,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<Reply>>> + 'a>> {
        let mut phase = Box::pin(phase);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(
            phase.as_mut().poll(&mut context).is_pending(),
            "the phase must be waiting for the writer"
        );
        phase
    }

    #[tokio::test]
    async fn sync_keeps_an_untracked_review_mirror_until_explicit_cancel() {
        let gated = gated(3).await;
        seed(
            &gated,
            &[("review1", TaskStatus::Review), ("todo1", TaskStatus::Todo)],
            &[],
        )
        .await;
        let before = stored(&gated, "tsk_review1").await.expect("review mirror");
        let inbound = inbound(&gated);
        let controller = admit(inbound.as_ref()).await;

        PeerWorker::handle(
            inbound.as_ref(),
            &controller,
            PeerWorkerRequest::Sync { active: vec![] },
        )
        .await
        .expect("sync");
        assert_eq!(stored(&gated, "tsk_review1").await, Some(before));
        assert_eq!(
            stored(&gated, "tsk_todo1")
                .await
                .expect("todo mirror")
                .status,
            TaskStatus::Cancelled
        );

        let replies = PeerWorker::handle(
            inbound.as_ref(),
            &controller,
            PeerWorkerRequest::Cancel {
                exec_key: "review1".into(),
            },
        )
        .await
        .expect("explicit cancel");
        assert!(matches!(&replies[..], [Reply::CancelAck { exec_key }] if exec_key == "review1"));
        assert_eq!(
            stored(&gated, "tsk_review1")
                .await
                .expect("review mirror")
                .status,
            TaskStatus::Cancelled
        );
    }

    #[tokio::test]
    async fn a_session_revoked_before_the_commit_stops_every_write_it_had_prepared() {
        let gated = gated(0).await;
        seed(
            &gated,
            &[
                ("cancel1", TaskStatus::Todo),
                ("done1", TaskStatus::Cancelled),
            ],
            &[],
        )
        .await;
        let inbound = inbound(&gated);
        let controller = admit(inbound.as_ref()).await;
        let cancel = parked(PeerWorker::handle(
            inbound.as_ref(),
            &controller,
            PeerWorkerRequest::Cancel {
                exec_key: "cancel1".into(),
            },
        ));
        let submit = parked(PeerWorker::handle(
            inbound.as_ref(),
            &controller,
            submit("fresh1"),
        ));
        let ack = parked(PeerWorker::handle(
            inbound.as_ref(),
            &controller,
            PeerWorkerRequest::FinishedAck {
                exec_key: "done1".into(),
            },
        ));
        // Takeover or disconnect, while all three wait for the writer.
        controller.admission.revoke();
        commit(&gated, 3);
        assert!(cancel.await.unwrap().is_empty(), "no acknowledgement");
        assert!(submit.await.is_err(), "no acknowledgement either way");
        assert!(ack.await.unwrap().is_empty());
        assert_eq!(
            stored(&gated, "tsk_cancel1").await.unwrap().status,
            TaskStatus::Todo
        );
        assert!(stored(&gated, "tsk_fresh1").await.is_none());
        assert!(!acknowledged(&stored(&gated, "tsk_done1").await.unwrap()));
        assert!(!inbound.dispatchable("controller-1"));
    }

    #[tokio::test]
    async fn an_acknowledgement_with_an_unknown_commit_is_answered_again_until_it_commits() {
        let gated = gated(0).await;
        seed(&gated, &[("done1", TaskStatus::Cancelled)], &[]).await;
        let inbound = inbound(&gated);
        let first = admit(inbound.as_ref()).await;
        gated.fail.store(true, std::sync::atomic::Ordering::SeqCst);
        commit(&gated, 1);
        assert!(
            PeerWorker::handle(
                inbound.as_ref(),
                &first,
                PeerWorkerRequest::FinishedAck {
                    exec_key: "done1".into()
                }
            )
            .await
            .unwrap()
            .is_empty()
        );
        assert!(!acknowledged(&stored(&gated, "tsk_done1").await.unwrap()));
        // A later session is told the outcome again, once.
        let second = admit(inbound.as_ref()).await;
        assert!(matches!(
            PeerWorker::updates(inbound.as_ref(), &second)
                .await
                .unwrap()
                .as_slice(),
            [Reply::Finished {
                exec_key,
                outcome: RemoteOutcome::Cancelled { .. }
            }] if exec_key == "done1"
        ));
        assert!(
            PeerWorker::updates(inbound.as_ref(), &second)
                .await
                .unwrap()
                .is_empty()
        );
        // Until its write is known to have committed; then never again.
        gated.fail.store(false, std::sync::atomic::Ordering::SeqCst);
        commit(&gated, 1);
        PeerWorker::handle(
            inbound.as_ref(),
            &second,
            PeerWorkerRequest::FinishedAck {
                exec_key: "done1".into(),
            },
        )
        .await
        .unwrap();
        assert!(acknowledged(&stored(&gated, "tsk_done1").await.unwrap()));
        assert_eq!(inbound.reports_retained(), 0);
        let third = admit(inbound.as_ref()).await;
        assert!(
            PeerWorker::updates(inbound.as_ref(), &third)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn only_the_admitted_sessions_own_capability_is_served_and_only_it_can_depart() {
        // The admitted session's own writes go through; a write by anyone
        // else would go through too, and fail the assertions below.
        let gated = gated(4).await;
        seed(&gated, &[("kept1", TaskStatus::Todo)], &[]).await;
        let inbound = inbound(&gated);
        let first = admit(inbound.as_ref()).await;
        // The same identity with a capability that was never admitted.
        let stranger = controller();
        assert_eq!(stranger.instance_id, first.instance_id);
        assert!(
            PeerWorker::handle(inbound.as_ref(), &stranger, submit("never"))
                .await
                .is_err()
        );
        assert!(
            PeerWorker::updates(inbound.as_ref(), &stranger)
                .await
                .is_err()
        );
        // It does not end the admitted session either.
        PeerWorker::disconnected(inbound.as_ref(), &stranger)
            .await
            .unwrap();
        assert!(inbound.dispatchable("controller-1"));
        assert!(
            PeerWorker::handle(inbound.as_ref(), &first, submit("kept1"))
                .await
                .is_ok()
        );
        // A later session of the same identity takes over; the earlier object
        // is no longer served and no longer departs anything.
        let second = admit(inbound.as_ref()).await;
        assert!(
            PeerWorker::handle(inbound.as_ref(), &first, submit("too-late"))
                .await
                .is_err()
        );
        PeerWorker::disconnected(inbound.as_ref(), &first)
            .await
            .unwrap();
        assert!(inbound.dispatchable("controller-1"));
        assert!(
            PeerWorker::handle(inbound.as_ref(), &second, submit("kept1"))
                .await
                .is_ok()
        );
        // The session itself departs once.
        PeerWorker::disconnected(inbound.as_ref(), &second)
            .await
            .unwrap();
        assert!(!inbound.dispatchable("controller-1"));
        assert!(!second.admission.is_open());
    }

    /// #1591: the merge warning of a Running run never reaches a controller.
    /// Once the run is closed, the reason of its cancellation carries it.
    #[tokio::test]
    async fn a_controller_is_not_told_the_warning_of_a_running_run() {
        use orch_core::store::{Entity, Lane, Storage, StorageExt};

        let warning = format!("{}branch synthetic", orch_domain::Run::MERGE_STARTED_PREFIX);
        let caller = Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "daemon".into(),
            },
        };
        let told = |item: Item| {
            format!(
                "{:?} {:?} {}",
                item.reason,
                item.worker_task_id,
                serde_json::to_string(&item.outcome).unwrap()
            )
        };
        for (run_status, task_status) in [
            (RunStatus::Running, TaskStatus::InProgress),
            (RunStatus::Running, TaskStatus::Review),
            (RunStatus::Running, TaskStatus::Done),
            (RunStatus::Running, TaskStatus::Failed),
            (RunStatus::Running, TaskStatus::Todo),
            (RunStatus::Cancelled, TaskStatus::Cancelled),
        ] {
            let storage = orch_core::store::fake::FakeStorage::default();
            let mut task = orch_core::test_support::make_task();
            task.status = task_status;
            let mut run = orch_core::test_support::make_run();
            run.task_id = task.id.clone();
            run.status = run_status;
            run.error = Some(warning.clone());
            storage
                .transaction(caller.clone(), Lane::Entities, move |unit| {
                    unit.create(Entity::Run(Box::new(run)))?;
                    Ok(())
                })
                .await
                .unwrap();
            let view = storage.read(caller.clone()).await.unwrap();
            let item = item(view.as_ref(), Some(&task), &[]).await.unwrap();
            let text = told(item);
            assert_eq!(
                text.contains(orch_domain::Run::MERGE_STARTED_PREFIX),
                run_status != RunStatus::Running,
                "{run_status:?}/{task_status:?}: {text}"
            );
        }
    }

    /// #1591: a Cancelled task whose run still says Running, with no lease,
    /// gives its own reason and never that run's merge warning.
    #[tokio::test]
    async fn a_cancelled_task_without_a_lease_hides_the_running_merge_warning() {
        let warning = format!("{}branch synthetic", orch_domain::Run::MERGE_STARTED_PREFIX);
        for (feedback, reason) in [
            (None, "Worker task cancelled"),
            (Some("synthetic feedback"), "synthetic feedback"),
        ] {
            let mut task = orch_core::test_support::make_task();
            task.status = TaskStatus::Cancelled;
            task.feedback = feedback.map(str::to_owned);
            let mut run = orch_core::test_support::make_run();
            run.task_id = task.id.clone();
            run.status = RunStatus::Running;
            run.error = Some(warning.clone());
            assert!(matches!(
                derive_outcome(&task, Some(&run)),
                Some(RemoteOutcome::Cancelled { reason: told }) if told == reason
            ));
        }
    }
}
