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
        !state.stopped
            && state
                .session
                .as_ref()
                .is_some_and(|session| session.id == controller && session.admission.is_open())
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
                        && !terminal(task.status)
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
fn derive_outcome(task: &Task, run: Option<&Run>) -> Option<RemoteOutcome> {
    if task.status == TaskStatus::Cancelled {
        return Some(RemoteOutcome::Cancelled {
            reason: run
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
            if summary.starts_with("MERGE CONFLICT:") || summary.starts_with("MERGE ERROR:") {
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
