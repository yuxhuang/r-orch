//! The worker owns mirrors and execution. A disconnected controller never
//! cancels a process; only an explicit cancel or a successful sync can do so.
//!
//! # Error barrier
//!
//! A mirror's storage fault degrades that key, never the link. One mirror this
//! instance cannot read used to error the whole tick, which closed the socket;
//! the controller then redialled, hit the same mirror, and the peer looked
//! permanently offline while the worker logged nothing. So every fallible read
//! is caught by class instead:
//!
//! - per key (`item`): report `unknown` with a reason, and warn once per fault;
//! - per session (legacy `local_agents` and `outbox`, `mirrors`, `updates`): log, emit a
//!   debounced `OrchestratorError`, skip this tick, keep the session;
//! - native periodic reads skip overloads within the refusal budget; other errors
//!   close the session, as do transport, handshake, and sync errors.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context as PollContext, Poll};
use std::time::Duration;

use orch_core::adapter::AgentEvent;
use orch_core::error::{Error, Result};
use orch_core::remote::{RemoteOutcome, RunEventTap};
use orch_core::storage::TaskFilter;
use orch_domain::{
    AWAITING_APPROVAL_LABEL, AWAITING_APPROVAL_REASON, AgentStatus, ApprovalPolicy,
    CreateTaskInput, InboundStatus, Run, RunStatus, Task, TaskStatus,
};
use orch_infra::storage::{
    fs_utils::{owner_only, read_json, write_json_with_mode},
    remote::validate_snapshot,
};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep_until, timeout};

use crate::codec::read_frame;
use crate::protocol::{Frame, PROTOCOL, SyncItem};
use crate::{
    AbortOnDrop, Context, Shutdown,
    transport::{PendingAcks, Refusals},
};

const RING_CAPACITY: usize = 1000;
/// The most bytes one execution's replay ring may charge. Each entry is
/// charged the encoded length of its `event` frame (JSON escaping included,
/// measured at the widest sequence number) plus [`RING_ENTRY_OVERHEAD`].
///
/// This is an accounting unit over encoded frames, not a memory ceiling. A
/// retained event is a decoded `AgentEvent` whose nested values can occupy more
/// than their text; a replay clones what it sends, replaced sessions can still
/// hold earlier snapshots, and the live broadcast channel is a separate
/// buffer. None of that is measured or bounded here.
///
/// Why 16 MiB: the count limit alone allowed 1,000 frames of up to
/// [`crate::codec::MAX_FRAME_BYTES`] (1 MiB) to be charged, about 1,000 MiB of
/// encoded frames for one execution. 16 MiB admits 15 maximum-size frames, so a
/// run of oversize events keeps its newest 15, not one. For small events the
/// count binds: 1,000 entries fit while their charges sum to at most
/// 16,777,216, an average of 16,777 B each (about 16,265 B of frame). Entries
/// charged 16,896 B, a 16 KiB frame plus the allowance, are limited by bytes
/// instead: 992 fit (992 x 16,896 = 16,760,832) and a 993rd evicts the
/// oldest (993 x 16,896 = 16,777,728, which is 512 over).
const RING_BYTES: usize = 16 * 1024 * 1024;
/// What an entry is charged beyond its encoded frame: a flat allowance for the
/// queue slot and the `AgentEvent` and `serde_json::Value` headers. It is not
/// a measurement, and a decoded nested value can exceed it by far; it only
/// keeps thousands of tiny events from being free. 512 B per entry adds at
/// most 0.5 MiB to the charge at the 1,000-entry count limit.
const RING_ENTRY_OVERHEAD: usize = 512;
// Any frame the worker admits (at most the wire limit) must be retainable on
// its own, or one oversize event could empty the ring and still not fit.
const _: () = assert!(crate::codec::MAX_FRAME_BYTES + RING_ENTRY_OVERHEAD <= RING_BYTES);
const DEAD_AFTER: Duration = Duration::from_secs(15);
const PING_EVERY: Duration = Duration::from_secs(5);
const LIVE_DRAIN_LIMIT: Duration = Duration::from_secs(5);
// Includes the controller and replaced sessions still shutting down. Admission
// happens before accept/spawn, so incomplete hellos cannot each allocate 1 MiB
// or consume a descriptor without a bound. An active controller leaves room
// for reconnects and same-instance takeover.
const MAX_CONNECTIONS: usize = 16;
const ACCEPT_RETRY_MIN: Duration = Duration::from_millis(100);
const ACCEPT_RETRY_MAX: Duration = Duration::from_secs(2);
/// One `OrchestratorError` per fault kind per window. A fault that recurs on
/// every one-second tick must stay visible without flooding the feed.
const FAULT_REPORT_EVERY: Duration = Duration::from_secs(30);
/// How often the orphan sweep runs, besides once at `listen()`.
const ORPHAN_GC_EVERY: Duration = Duration::from_secs(3_600);
/// How long a controller may stay away before its queued mirrors are
/// cancelled. Long enough to cover an overnight laptop and a weekend's
/// worth of a paused controller; short enough that a decommissioned one
/// does not hold a local agent's queue for ever.
const CONTROLLER_ABSENCE_LIMIT_MS: i64 = 24 * 3_600_000;
/// The longest wait between attempts at a cancel that will not apply.
const CANCEL_RETRY_MAX: Duration = Duration::from_secs(60);
/// How often a cancel that still will not apply is warned about again.
const CANCEL_REWARN_EVERY: Duration = Duration::from_secs(3_600);
/// Deferred cancels are peer-driven, so the map is bounded.
const MAX_UNAPPLIED_CANCELS: usize = 1024;
/// A controller's display name, which reaches logs and `remote status`.
const MAX_CONTROLLER_NAME_BYTES: usize = 64;
/// How many controllers `_controllers.json` remembers. Peer-chosen keys, so
/// the map is bounded; the least recently seen makes way.
const MAX_REMEMBERED_CONTROLLERS: usize = 256;

/// The recent events of one execution, kept so a reconnecting controller can
/// catch up.
///
/// Sequence numbers are assigned to every event before anything is evicted,
/// so they are gapless in the order the worker produced them. The ring keeps
/// the newest entries under two limits, whichever is reached first:
/// [`RING_CAPACITY`] entries and [`RING_BYTES`] charged bytes (an accounting
/// of encoded frames, see there). At either limit the oldest entries are
/// dropped, one at a time, until the new one fits; the new event is always
/// kept (it is bounded by the frame limit, see the `RING_BYTES` assertion). The
/// live stream is unaffected: only replay loses what the ring dropped.
///
/// A third limit is the frame limit. An event whose frame exceeds it has its
/// `data` replaced by a marker first; one that still cannot be framed is
/// neither retained nor sent, and its sequence number is spent all the same.
///
/// The loss needs no new frame. A replay carries events in increasing `seq`
/// order, so a first replayed `seq` greater than `after_seq + 1` (or, when
/// everything asked for was dropped, the `seq` of the next live event) is a
/// jump. The controller's link turns a jump into a missing-progress notice for
/// the caller before it forwards the next event; it does not guess the cause.
/// When the run ends before another event arrives there is no next event to
/// carry the notice. The `Gap` frame that ends every replay is unchanged. The
/// worker also logs the count ([`Replay::missed`]).
#[derive(Default)]
struct EventRing {
    seq: u64,
    events: VecDeque<RingEntry>,
    /// Sum of `charge` over `events`.
    bytes: usize,
}

struct RingEntry {
    seq: u64,
    event: AgentEvent,
    charge: usize,
}

/// What [`EventRing::after`] found.
struct Replay {
    events: Vec<(u64, AgentEvent)>,
    /// How many events after the requested sequence the ring no longer holds,
    /// evicted by either limit. Zero when replay is complete.
    missed: u64,
}

impl EventRing {
    /// Retain `event`, whose encoded `event` frame is `frame_len` bytes (from
    /// [`crate::codec::bounded_event_len`]), and return its sequence number.
    fn push(&mut self, event: AgentEvent, frame_len: usize) -> u64 {
        let seq = self.spend();
        let charge = frame_len.saturating_add(RING_ENTRY_OVERHEAD);
        if charge > RING_BYTES {
            // Unreachable for an admitted frame. Dropping the newcomer, not
            // emptying the ring for an entry that cannot stay, keeps what
            // replay still has; the sequence number is already spent, so the
            // loss shows as a gap.
            return seq;
        }
        while self.events.len() >= RING_CAPACITY || self.bytes + charge > RING_BYTES {
            let Some(oldest) = self.events.pop_front() else {
                break;
            };
            self.bytes -= oldest.charge;
        }
        self.bytes += charge;
        self.events.push_back(RingEntry { seq, event, charge });
        seq
    }

    /// Take the next sequence number without retaining anything, for an event
    /// that cannot be framed. Numbering stays gapless; the loss is a jump.
    fn spend(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    /// The retained events strictly after `seq`, cloned.
    fn after(&self, seq: u64) -> Replay {
        let events: Vec<(u64, AgentEvent)> = self
            .events
            .iter()
            .filter(|entry| entry.seq > seq)
            .map(|entry| (entry.seq, entry.event.clone()))
            .collect();
        // `seq` counts every event ever pushed, so what is missing is exactly
        // the events produced after `seq` minus the ones replayed. A
        // controller ahead of the worker (`seq` too high) misses nothing.
        let missed = self.seq.saturating_sub(seq) - events.len() as u64;
        Replay { events, missed }
    }
}

#[derive(Default)]
struct TapState {
    /// task id -> (execution key, controller instance id).
    tasks: HashMap<String, (String, String)>,
    rings: HashMap<String, EventRing>,
    reservations: HashMap<String, Reservation>,
}

struct Reservation {
    session: String,
    run: Option<String>,
    live: bool,
    revoked: bool,
}

struct Supervision {
    tap: Arc<Mutex<TapState>>,
    task: String,
    run: String,
    events: broadcast::Sender<(String, Frame)>,
}

impl orch_core::remote::RunSupervision for Supervision {}

impl Drop for Supervision {
    fn drop(&mut self) {
        let mut tap = self.tap.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(reservation) = tap.reservations.get_mut(&self.task)
            && reservation.run.as_deref() == Some(&self.run)
        {
            reservation.live = false;
            reservation.revoked = true;
            if let Some((key, controller)) = tap.tasks.get(&self.task) {
                // Revocation carries no positive observation. Legacy peers already accept SyncState.
                let _ = self.events.send((
                    controller.clone(),
                    Frame::SyncState {
                        items: vec![
                            SyncItem::new(key, "running")
                                .with_reason("execution supervision unavailable"),
                        ],
                    },
                ));
            }
        }
    }
}

/// Stop an in-flight write when the reader ends or a new session takes over.
struct SessionWriter<'a, W> {
    inner: W,
    stop: &'a Shutdown,
    cancelled: Pin<Box<dyn Future<Output = ()> + Send + 'a>>,
}

impl<'a, W> SessionWriter<'a, W> {
    fn new(inner: W, stop: &'a Shutdown) -> Self {
        Self {
            inner,
            stop,
            cancelled: Box::pin(stop.cancelled()),
        }
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for SessionWriter<'_, W> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut PollContext<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.cancelled.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(io::Error::other("peer session ended")));
        }
        // Order each socket write with takeover, including on another runtime
        // thread. The watch guard covers a single poll, never a network wait.
        let stopping = self.stop.0.borrow();
        if *stopping {
            return Poll::Ready(Err(io::Error::other("peer session ended")));
        }
        Pin::new(&mut self.inner).poll_write(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut PollContext<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut PollContext<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

enum DrainStatus {
    Complete,
    Expired { line_tail: Vec<u8> },
}

struct LiveOutput {
    events: broadcast::Receiver<(String, Frame)>,
    // A frame taken from the receiver whose write never started.
    pending: Option<(String, Frame)>,
}

impl LiveOutput {
    fn new(events: broadcast::Receiver<(String, Frame)>) -> Self {
        Self {
            events,
            pending: None,
        }
    }

    async fn recv(&mut self) -> std::result::Result<(String, Frame), broadcast::error::RecvError> {
        match self.pending.take() {
            Some(event) => Ok(event),
            None => self.events.recv().await,
        }
    }

    fn try_recv(&mut self) -> std::result::Result<(String, Frame), broadcast::error::TryRecvError> {
        match self.pending.take() {
            Some(event) => Ok(event),
            None => self.events.try_recv(),
        }
    }
}

struct Controller {
    instance_id: String,
    name: String,
    generation: u64,
    cancel: Shutdown,
}

#[derive(Default)]
struct SessionSlot {
    generation: u64,
    controller: Option<Controller>,
}

impl SessionSlot {
    fn claim(
        &mut self,
        instance_id: &str,
        name: &str,
    ) -> std::result::Result<(u64, Shutdown), String> {
        if let Some(current) = &self.controller {
            if current.instance_id != instance_id {
                return Err(current.name.clone());
            }
            current.cancel.stop();
        }
        self.generation += 1;
        let cancel = Shutdown::default();
        self.controller = Some(Controller {
            instance_id: instance_id.into(),
            name: name.into(),
            generation: self.generation,
            cancel: cancel.clone(),
        });
        Ok((self.generation, cancel))
    }

    fn is_current(&self, generation: u64) -> bool {
        self.controller
            .as_ref()
            .is_some_and(|c| c.generation == generation)
    }
}

/// One cancel awaiting a retry.
struct PendingCancel {
    /// When the next attempt is due.
    next_at: Instant,
    /// Consecutive failures, which set the delay.
    attempts: u32,
    /// When this key was last warned about, so a stuck one is re-warned
    /// hourly rather than once ever.
    warned_at: Instant,
}

/// `1s · 2^(attempts-1)`, capped. A mirror whose record is damaged is not
/// going to be readable a millisecond later.
fn cancel_retry_delay(attempts: u32) -> Duration {
    Duration::from_secs(1u64 << attempts.min(6).saturating_sub(1)).min(CANCEL_RETRY_MAX)
}

/// The same bounds `Submit` puts on an execution key. It reaches a log line,
/// a task label and the pending-cancel map, all from peer input.
fn valid_exec_key(exec_key: &str) -> bool {
    !exec_key.is_empty() && exec_key.len() <= 256
}

#[derive(Default)]
struct Faults {
    /// Execution key -> the reason last reported for it, so a key that stays
    /// unreadable is warned about once rather than on every tick.
    degraded: HashMap<String, String>,
    /// Fault kind -> when it was last reported to the event feed.
    reported: HashMap<&'static str, Instant>,
    /// Cancels this instance accepted but could not apply, usually because
    /// the mirror's record was unreadable at the time. Retried on their own
    /// backoff until they take: a mirror the controller has given up on must
    /// not keep a local agent busy, and only an explicit cancel clears one
    /// between reconnects.
    unapplied_cancels: BTreeMap<String, PendingCancel>,
    /// Why this instance's last controller session ended, published in
    /// `_listener.json` so `orch remote status` can explain a peer that keeps
    /// reconnecting.
    last_session_error: Option<(String, String)>,
}

pub(crate) struct Worker {
    ctx: Context,
    tap: Arc<Mutex<TapState>>,
    events: broadcast::Sender<(String, Frame)>,
    /// Serializes takeover and protocol mutations, so the replaced session
    /// cannot mutate a mirror after the new controller's sync.
    session: tokio::sync::Mutex<SessionSlot>,
    faults: Mutex<Faults>,
    #[cfg(test)]
    pub(crate) publication_pause: Mutex<Option<crate::tests::PublicationPause>>,
}

impl Worker {
    pub(crate) fn new(ctx: Context) -> Arc<Self> {
        let (events, _) = broadcast::channel(RING_CAPACITY);
        Arc::new(Self {
            ctx,
            tap: Arc::new(Mutex::new(TapState::default())),
            events,
            session: tokio::sync::Mutex::new(SessionSlot::default()),
            faults: Mutex::new(Faults::default()),
            #[cfg(test)]
            publication_pause: Mutex::new(None),
        })
    }

    fn faults(&self) -> std::sync::MutexGuard<'_, Faults> {
        self.faults.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Emit at most one `OrchestratorError` per `kind` per
    /// [`FAULT_REPORT_EVERY`].
    fn report_fault(&self, kind: &'static str, error: &Error, context: String) {
        let due = {
            let mut faults = self.faults();
            let due = faults
                .reported
                .get(kind)
                .is_none_or(|at| at.elapsed() >= FAULT_REPORT_EVERY);
            if due {
                faults.reported.insert(kind, Instant::now());
            }
            due
        };
        if due {
            self.ctx
                .engine
                .events
                .emit(orch_domain::OrchestratorEvent::OrchestratorError {
                    error: error.to_string(),
                    context,
                    fatal: false,
                });
        }
    }

    /// Log a fault in this instance's own bookkeeping and report it. The
    /// caller skips the work it was doing; the session stays up.
    fn session_fault(&self, operation: &'static str, error: &Error) {
        tracing::warn!(%error, operation, "Peer worker degraded; session kept");
        self.report_fault(
            operation,
            error,
            format!(
                "Peer worker {operation}; the controller session is kept and retries. \
                 Check permissions and free space in {}",
                self.ctx.engine.paths.root().display()
            ),
        );
    }

    fn register(&self, task: &Task) {
        if task
            .labels
            .iter()
            .any(|label| label == "remote-finished-ack")
        {
            return;
        }
        if let (Some(key), Some(controller)) = (label(task, "exec:"), label(task, "remote-ctl:")) {
            self.tap
                .lock()
                .expect("worker event ring poisoned")
                .tasks
                .insert(task.id.clone(), (key.into(), controller.into()));
        }
    }

    fn controllers_path(&self) -> std::path::PathBuf {
        self.ctx
            .engine
            .paths
            .remotes_dir()
            .join("_controllers.json")
    }

    /// When each controller was last admitted here. Owner-only, like every
    /// other file under `remotes/`.
    async fn record_controller(&self, instance_id: &str) -> Result<()> {
        let path = self.controllers_path();
        let mut seen: BTreeMap<String, String> = read_json(&path).await?.unwrap_or_default();
        seen.insert(instance_id.into(), self.ctx.engine.clock.now_iso());
        evict_oldest_controllers(&mut seen, instance_id);
        write_json_with_mode(&path, &seen, owner_only()).await
    }

    /// Cancel the mirrors of controllers that have not come back.
    ///
    /// A mirror only runs for the controller currently connected, so one left
    /// behind by a controller that never returns sits `todo` for ever, in the
    /// queue of a local agent, counted against nothing. After a day without
    /// its controller it is cancelled and said so on the task.
    ///
    /// Only `todo` mirrors: an `in_progress` one has a live local process and
    /// belongs to the quarantine path, which owns that pid. A controller this
    /// instance has never recorded starts its clock now rather than being
    /// cancelled on sight — including every mirror that predates this sweep.
    async fn collect_orphan_mirrors(&self) -> Result<usize> {
        // `try_lock`, not `lock`: this runs on the listener's own loop, and a
        // session that is mid-mutation must not stall admissions for it. The
        // sweep is hourly; skipping one costs nothing.
        let Ok(slot) = self.session.try_lock() else {
            tracing::debug!("Skipping the orphan sweep: a session is mutating mirrors");
            return Ok(0);
        };
        let current = slot
            .controller
            .as_ref()
            .map(|controller| controller.instance_id.clone());
        drop(slot);
        // Selection and the controller record are one ordered phase; each
        // cancellation below enters the boundary for its own writes only.
        let orphans = self
            .ctx
            .ordered(true, self.select_orphan_mirrors(current))
            .await?;
        let mut cancelled = 0;
        for (task, controller, last_seen) in orphans {
            match self
                .cancel_mirror(
                    &task,
                    format!(
                        "orphaned remote mirror: controller {controller} absent since {last_seen}"
                    ),
                )
                .await
            {
                Ok(()) => cancelled += 1,
                Err(error) => self.session_fault("cancel orphan mirror", &error),
            }
        }
        Ok(cancelled)
    }

    async fn select_orphan_mirrors(
        &self,
        current: Option<String>,
    ) -> Result<Vec<(Task, String, String)>> {
        let path = self.controllers_path();
        let mut seen: BTreeMap<String, String> = read_json(&path).await?.unwrap_or_default();
        let now = self.ctx.engine.clock.now_ms();
        let tasks = self.list_tasks().await?;
        let mut orphans: Vec<(Task, String, String)> = Vec::new();
        let mut known: Vec<String> = Vec::new();
        if let Some(current) = &current {
            seen.insert(current.clone(), self.ctx.engine.clock.now_iso());
            known.push(current.clone());
        }
        for task in tasks {
            let Some(controller) = label(&task, "remote-ctl:").map(str::to_owned) else {
                continue;
            };
            known.push(controller.clone());
            if current.as_ref() == Some(&controller) || task.status != TaskStatus::Todo {
                continue;
            }
            let Some(last_seen) = seen.get(&controller).cloned() else {
                seen.insert(controller, self.ctx.engine.clock.now_iso());
                continue;
            };
            if orch_core::clock::epoch_ms_from_iso(&last_seen)
                .is_some_and(|at| now.saturating_sub(at) >= CONTROLLER_ABSENCE_LIMIT_MS)
            {
                orphans.push((task, controller, last_seen));
            }
        }
        // A controller with no mirrors left needs no record either.
        seen.retain(|instance_id, _| known.contains(instance_id));
        if let Some(current) = &current {
            evict_oldest_controllers(&mut seen, current);
        }
        write_json_with_mode(&path, &seen, owner_only()).await?;
        Ok(orphans)
    }

    async fn listener_status(&self, addr: &str, controller: Option<&str>) -> Result<()> {
        let last_error = self.faults().last_session_error.clone();
        // Owner-only like every file under remotes/ (security review F7).
        let path = self.ctx.engine.paths.remotes_dir().join("_listener.json");
        let status = serde_json::json!({
            "listen_addr": addr,
            "controller_name": controller,
            "pid": std::process::id(),
            "last_session_error": last_error.as_ref().map(|(error, _)| error),
            "last_session_error_at": last_error.as_ref().map(|(_, at)| at),
        });
        #[cfg(test)]
        {
            let pause = self
                .publication_pause
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            if let Some(pause) = pause {
                return pause.publish(path, status).await;
            }
        }
        write_json_with_mode(&path, &status, owner_only()).await
    }

    /// Record and report why a controller session ended. The session error is
    /// the one thing a worker owner needs when a controller keeps redialling,
    /// and until now the worker logged it at `debug!` with no identity.
    async fn session_ended(&self, instance_id: &str, name: &str, generation: u64, error: &Error) {
        tracing::warn!(
            controller = %name,
            %instance_id,
            generation,
            %error,
            "Peer worker session ended"
        );
        self.faults().last_session_error =
            Some((error.to_string(), self.ctx.engine.clock.now_iso()));
        self.report_fault(
            "session end",
            error,
            format!("Peer worker session with controller {name} ended; awaiting its reconnect"),
        );
    }

    pub(crate) async fn listen(self: Arc<Self>, listener: TcpListener) -> Result<()> {
        Arc::new(Listener::legacy(self)).listen(listener).await
    }

    #[cfg(test)]
    async fn connection(self: &Arc<Self>, socket: TcpStream, addr: &str) -> Result<()> {
        Listener::legacy(self.clone())
            .connection(socket, addr)
            .await
    }
}

// The listener, framing, admission bound, Sync-first rule and takeover ordering
// are shared. Only state phases differ; the native branch never constructs or
// consults the legacy worker, file indexes, or file execution state.
pub(crate) struct Listener {
    ctx: crate::transport::LinkContext,
    backend: ListenerBackend,
}

type ListenerPublication =
    tokio::sync::watch::Sender<Option<orch_engine::peer_facade::PeerListenerSnapshot>>;

struct Listening<'a>(&'a ListenerPublication);

impl Drop for Listening<'_> {
    fn drop(&mut self) {
        self.0.send_replace(None);
    }
}

enum ListenerBackend {
    Legacy(Arc<Worker>),
    Native {
        owner: Arc<dyn orch_engine::peer_facade::PeerWorker>,
        admission: orch_engine::peer_facade::PeerWorkerAdmission,
        current_admission: std::sync::Mutex<Option<orch_engine::peer_facade::PeerWorkerAdmission>>,
        cleanup_errors: std::sync::Mutex<Vec<orch_engine::peer_facade::PeerWorkerCleanupFailure>>,
        metadata: orch_infra::storage::remote::FileRemoteStore,
        status: crate::native::NativeListenerStatus,
        publication: ListenerPublication,
        session: Box<tokio::sync::Mutex<SessionSlot>>,
        events: broadcast::Sender<(String, Frame)>,
    },
}

impl Drop for Listener {
    fn drop(&mut self) {
        if let ListenerBackend::Native { publication, .. } = &self.backend {
            // Also retire a bound socket that never reached the accept loop.
            publication.send_replace(None);
        }
    }
}

impl Listener {
    fn legacy(worker: Arc<Worker>) -> Self {
        Self {
            ctx: worker.ctx.clone().into(),
            backend: ListenerBackend::Legacy(worker),
        }
    }

    pub(crate) fn native(
        ctx: crate::transport::LinkContext,
        owner: Arc<dyn orch_engine::peer_facade::PeerWorker>,
        admission: orch_engine::peer_facade::PeerWorkerAdmission,
        metadata: orch_infra::storage::remote::FileRemoteStore,
        status: crate::native::NativeListenerStatus,
        publication: ListenerPublication,
    ) -> Self {
        Self {
            ctx,
            backend: ListenerBackend::Native {
                owner,
                admission,
                current_admission: std::sync::Mutex::new(None),
                cleanup_errors: std::sync::Mutex::new(vec![]),
                metadata,
                status,
                publication,
                session: Box::new(tokio::sync::Mutex::new(SessionSlot::default())),
                events: broadcast::channel(RING_CAPACITY).0,
            },
        }
    }
    fn publish_controller(&self, controller: Option<&str>) {
        if let ListenerBackend::Native { publication, .. } = &self.backend {
            publication.send_if_modified(|live| {
                let Some(live) = live else {
                    return false;
                };
                live.controller = controller.map(str::to_owned);
                true
            });
        }
    }

    fn ctx(&self) -> &crate::transport::LinkContext {
        &self.ctx
    }
    fn session(&self) -> &tokio::sync::Mutex<SessionSlot> {
        match &self.backend {
            ListenerBackend::Legacy(w) => &w.session,
            ListenerBackend::Native { session, .. } => session,
        }
    }
    fn events(&self) -> &broadcast::Sender<(String, Frame)> {
        match &self.backend {
            ListenerBackend::Legacy(w) => &w.events,
            ListenerBackend::Native { events, .. } => events,
        }
    }
    fn controller(&self, id: &str, name: &str) -> orch_engine::peer_facade::PeerController {
        orch_engine::peer_facade::PeerController {
            instance_id: id.into(),
            name: name.into(),
            admission: match &self.backend {
                ListenerBackend::Native {
                    current_admission, ..
                } => current_admission
                    .lock()
                    .expect("native listener state lock poisoned")
                    .as_ref()
                    .expect("admitted session")
                    .clone(),
                ListenerBackend::Legacy(_) => unreachable!(),
            },
        }
    }
    pub(crate) fn take_cleanup_errors(
        &self,
    ) -> Vec<orch_engine::peer_facade::PeerWorkerCleanupFailure> {
        match &self.backend {
            ListenerBackend::Native { cleanup_errors, .. } => std::mem::take(
                &mut *cleanup_errors
                    .lock()
                    .expect("native listener state lock poisoned"),
            ),
            ListenerBackend::Legacy(_) => vec![],
        }
    }
    async fn configs(&self) -> Result<Vec<orch_domain::RemoteConfig>> {
        match &self.backend {
            ListenerBackend::Legacy(w) => w.ctx.ordered(false, w.ctx.store.list()).await,
            ListenerBackend::Native { metadata, .. } => metadata.list().await,
        }
    }
    async fn initialize(&self, addr: &str) -> Result<()> {
        match &self.backend {
            ListenerBackend::Legacy(w) => {
                w.ctx
                    .ordered(true, async {
                        for task in w.list_tasks().await? {
                            w.register(&task);
                        }
                        w.listener_status(addr, None).await
                    })
                    .await
            }
            ListenerBackend::Native { .. } => self.listener_status(addr, None).await,
        }
    }
    async fn listener_status(&self, addr: &str, name: Option<&str>) -> Result<()> {
        match &self.backend {
            ListenerBackend::Legacy(w) => w.listener_status(addr, name).await,
            ListenerBackend::Native { status, .. } => status.publish(addr, name).await,
        }
    }
    async fn admit(
        &self,
        addr: &str,
        id: &str,
        name: &str,
        agents: Vec<orch_domain::Agent>,
        version: Option<String>,
    ) -> Result<()> {
        let inbound = InboundStatus {
            controller_name: name.into(),
            instance_id: id.into(),
            connected_since: self.ctx.now_iso(),
            agents,
            controller_version: crate::protocol::text(version, crate::protocol::MAX_VERSION_BYTES),
        };
        match &self.backend {
            ListenerBackend::Legacy(w) => {
                w.ctx
                    .ordered(true, async {
                        w.ctx.store.write_inbound(&inbound).await?;
                        w.listener_status(addr, Some(name)).await?;
                        if let Err(error) = w.record_controller(id).await {
                            w.session_fault("record controller", &error);
                        }
                        w.ctx
                            .engine
                            .orchestrator
                            .set_inbound_controller(Some(id.into()));
                        Ok(())
                    })
                    .await
            }
            ListenerBackend::Native {
                owner,
                metadata,
                admission,
                current_admission,
                ..
            } => {
                metadata.write_inbound(&inbound).await?;
                self.listener_status(addr, Some(name)).await?;
                let capability = admission.session();
                let controller = orch_engine::peer_facade::PeerController {
                    instance_id: id.into(),
                    name: name.into(),
                    admission: capability.clone(),
                };
                if let Err(error) = owner.connected(&controller).await {
                    capability.revoke();
                    return Err(error);
                }
                if let Some(previous) = current_admission
                    .lock()
                    .expect("native listener state lock poisoned")
                    .replace(capability)
                {
                    previous.revoke();
                }
                Ok(())
            }
        }
    }
    async fn depart(&self, addr: &str, id: &str, name: &str) -> Result<()> {
        match &self.backend {
            ListenerBackend::Legacy(w) => {
                w.ctx
                    .ordered(true, async {
                        w.ctx.engine.orchestrator.set_inbound_controller(None);
                        w.listener_status(addr, None).await
                    })
                    .await
            }
            ListenerBackend::Native {
                owner,
                current_admission,
                cleanup_errors,
                ..
            } => {
                let controller = self.controller(id, name);
                controller.admission.revoke();
                // Preserve both typed failures, independently of metadata success.
                if let Err(error) = owner.disconnected(&controller).await {
                    cleanup_errors
                        .lock()
                        .expect("native listener state lock poisoned")
                        .push(error.into());
                }
                if let Err(error) = self.listener_status(addr, None).await {
                    cleanup_errors
                        .lock()
                        .expect("native listener state lock poisoned")
                        .push(error.into());
                }
                current_admission
                    .lock()
                    .expect("native listener state lock poisoned")
                    .take();
                Ok(())
            }
        }
    }
    fn session_fault(&self, operation: &'static str, error: &Error) {
        match &self.backend {
            ListenerBackend::Legacy(w) => w.session_fault(operation, error),
            ListenerBackend::Native { .. } => self
                .ctx
                .error(error.to_string(), format!("Peer worker {operation}")),
        }
    }
    async fn session_ended(&self, id: &str, name: &str, generation: u64, error: &Error) {
        match &self.backend {
            ListenerBackend::Legacy(w) => w.session_ended(id, name, generation, error).await,
            ListenerBackend::Native { .. } => self.session_fault("session end", error),
        }
    }
    async fn collect_orphan_mirrors(&self) -> Result<usize> {
        match &self.backend {
            ListenerBackend::Legacy(w) => w.collect_orphan_mirrors().await,
            // Native orphan policy and durable bookkeeping belong to the owner.
            ListenerBackend::Native { .. } => Ok(0),
        }
    }
    async fn retry_cancels(&self, id: &str, name: &str) -> Vec<Frame> {
        match &self.backend {
            ListenerBackend::Legacy(w) => w.retry_cancels(id, name).await,
            // Native updates includes retained cancellation work.
            ListenerBackend::Native { .. } => vec![],
        }
    }
    async fn updates(
        &self,
        id: &str,
        name: &str,
        sent: &mut HashMap<String, String>,
    ) -> Vec<Frame> {
        match &self.backend {
            ListenerBackend::Legacy(w) => w.updates(id, sent).await,
            ListenerBackend::Native { owner, .. } => {
                match owner.updates(&self.controller(id, name)).await {
                    Ok(replies) => replies.into_iter().map(native_reply).collect(),
                    Err(error) => {
                        self.session_fault("updates", &error);
                        vec![]
                    }
                }
            }
        }
    }
    async fn handle_ordered(&self, id: &str, name: &str, frame: Frame) -> Result<Vec<Frame>> {
        use orch_engine::peer_facade::{PeerObservation, PeerWorkerRequest as Request};
        if let ListenerBackend::Legacy(w) = &self.backend {
            return w.handle_ordered(id, name, frame).await;
        }
        let ListenerBackend::Native {
            owner, metadata, ..
        } = &self.backend
        else {
            unreachable!()
        };
        let syncing = matches!(&frame, Frame::Sync { .. });
        let request = match frame {
            Frame::Sync { active } => {
                if active.iter().any(|key| !valid_exec_key(key)) {
                    return Err(Error::invalid_arguments("Invalid execution key"));
                }
                Request::Sync { active }
            }
            Frame::Submit {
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
                if !valid_exec_key(&exec_key)
                    || agent_id.contains('@')
                    || !(1..=4).contains(&priority)
                {
                    return Ok(vec![Frame::Rejected {
                        exec_key,
                        reason: "invalid submission".into(),
                    }]);
                }
                Request::Submit {
                    exec_key,
                    agent_id,
                    from,
                    prompt,
                    title,
                    priority,
                    review_criteria,
                    goal_id,
                    execution_authority: execution_authority == Some(1),
                }
            }
            Frame::Attach {
                exec_key,
                after_seq,
                authority_challenge,
            } => {
                if !valid_exec_key(&exec_key) {
                    return Err(Error::invalid_arguments("Invalid execution key"));
                }
                let challenge = authority_challenge
                    .filter(|c| {
                        crate::protocol::valid_session(&c.session)
                            && crate::protocol::valid_nonce(&c.nonce)
                    })
                    .map(|c| PeerObservation {
                        session: c.session,
                        nonce: c.nonce,
                    });
                Request::Attach {
                    exec_key,
                    after_seq,
                    challenge,
                }
            }
            Frame::Cancel { exec_key } => {
                if !valid_exec_key(&exec_key) {
                    return Err(Error::invalid_arguments("Invalid execution key"));
                }
                Request::Cancel { exec_key }
            }
            Frame::FinishedAck { exec_key } => {
                if !valid_exec_key(&exec_key) {
                    return Err(Error::invalid_arguments("Invalid execution key"));
                }
                Request::FinishedAck { exec_key }
            }
            Frame::Agents { agents } => {
                validate_snapshot(&agents)?;
                if let Some(mut inbound) = metadata.read_inbound().await? {
                    inbound.agents = agents;
                    metadata.write_inbound(&inbound).await?;
                }
                return Ok(vec![]);
            }
            frame @ Frame::Msg { .. } => {
                return Ok(self.ctx.ingest(name, &frame).await?.into_iter().collect());
            }
            Frame::Ping => return Ok(vec![Frame::Pong]),
            Frame::Pong => return Ok(vec![]),
            _ => return Err(Error::other("unexpected controller frame")),
        };
        // Errors deliberately produce no positive or negative execution ack:
        // commit may be unknown. The owner keeps the original key reserved.
        let mut replies: Vec<_> = owner
            .handle(&self.controller(id, name), request)
            .await?
            .into_iter()
            .map(native_reply)
            .collect();
        if syncing {
            if !replies
                .iter()
                .any(|frame| matches!(frame, Frame::SyncState { .. }))
            {
                replies.insert(0, Frame::SyncState { items: vec![] });
            }
            replies = prefer_final_outcomes(replies);
        }
        Ok(replies)
    }

    pub(crate) async fn listen(self: Arc<Self>, listener: TcpListener) -> Result<()> {
        let listening = match &self.backend {
            ListenerBackend::Native { publication, .. } => Some(Listening(publication)),
            ListenerBackend::Legacy(_) => None,
        };
        let addr = listener
            .local_addr()
            .map_err(|e| Error::other(format!("peer listener: {e}")))?
            .to_string();
        self.initialize(&addr).await?;
        let mut sessions = JoinSet::new();
        let mut accept_after = Instant::now();
        let mut accept_backoff = ACCEPT_RETRY_MIN;
        // Ticks immediately, so the sweep also runs once at startup: a
        // controller that went away while this instance was down is exactly
        // the case that leaves mirrors behind.
        let mut orphan_gc = tokio::time::interval(ORPHAN_GC_EVERY);
        orphan_gc.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                () = self.ctx().stop.cancelled() => break,
                // Reap completed tasks before accepting more, including under
                // a constant stream of short-lived connections.
                Some(result) = sessions.join_next(), if !sessions.is_empty() => self.session_joined(result),
                _ = orphan_gc.tick() => {
                    match self.collect_orphan_mirrors().await {
                        Ok(0) => {}
                        Ok(cancelled) => tracing::info!(cancelled, "Cancelled orphaned remote mirrors"),
                        Err(error) => self.session_fault("sweep orphaned mirrors", &error),
                    }
                }
                accepted = async {
                    tokio::time::sleep_until(accept_after).await;
                    listener.accept().await
                }, if sessions.len() < MAX_CONNECTIONS => {
                    let (socket, _) = match accepted {
                        Ok(accepted) => {
                            accept_backoff = ACCEPT_RETRY_MIN;
                            accepted
                        }
                        Err(error) => {
                            // EMFILE/ENFILE and other temporary resource faults
                            // must not drop the listener or active controller.
                            let retry_ms = accept_backoff.as_millis();
                            tracing::warn!(%error, retry_ms, "Peer accept failed; retrying");
                            self.ctx().error(format!("peer accept: {error}"),
                                format!("Peer listener {addr}; retrying in {retry_ms} ms"));
                            accept_after = Instant::now() + accept_backoff;
                            accept_backoff = (accept_backoff * 2).min(ACCEPT_RETRY_MAX);
                            continue;
                        }
                    };
                    let worker = self.clone();
                    let addr = addr.clone();
                    sessions.spawn(async move {
                        if let Err(error) = worker.connection(socket, &addr).await {
                            tracing::debug!(%error, "Peer worker session closed");
                        }
                    });
                }
            }
        }
        drop(listening);
        drop(listener);
        // Every session observes the same stop signal between state phases.
        // JoinSet::drop would only abort them and abandon blocking fs work.
        while let Some(result) = sessions.join_next().await {
            self.session_joined(result);
        }
        Ok(())
    }

    fn session_joined(&self, result: std::result::Result<(), tokio::task::JoinError>) {
        if let Err(error) = result {
            match &self.backend {
                ListenerBackend::Native { cleanup_errors, .. } => cleanup_errors
                    .lock()
                    .expect("native listener state lock poisoned")
                    .push(error.into()),
                ListenerBackend::Legacy(_) => {}
            }
        }
    }

    async fn connection(&self, socket: TcpStream, addr: &str) -> Result<()> {
        socket
            .set_nodelay(true)
            .map_err(|e| Error::other(format!("peer socket: {e}")))?;
        let (read, write) = socket.into_split();
        self.connection_io(read, write, addr).await
    }

    async fn connection_io<R, W>(&self, read: R, mut write: W, addr: &str) -> Result<()>
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin,
    {
        let mut read = BufReader::new(read);
        let hello = timeout(DEAD_AFTER, self.ctx().stop.io(read_frame(&mut read)))
            .await
            .map_err(|_| Error::other("peer handshake timed out"))?
            .map_err(|e| Error::other(format!("peer hello: {e}")))?;
        let Some(Frame::Hello {
            proto,
            instance_id,
            name,
            agents,
            version,
            execution_authority,
            ..
        }) = hello
        else {
            self.write(
                &mut write,
                &Frame::Error {
                    msg: "expected hello".into(),
                },
            )
            .await?;
            return Ok(());
        };
        // Identity is peer input that becomes a task label, a key in
        // `_controllers.json` and operator output, so it is an allowlist.
        if proto != PROTOCOL
            || !crate::protocol::valid_instance_id(&instance_id)
            || name.is_empty()
            || name.len() > MAX_CONTROLLER_NAME_BYTES
            || name.contains('@')
            // The name is printed by `orch remote status` and written into
            // mirror feedback, so refuse anything metadata_text would alter.
            || orch_infra::storage::remote::metadata_text(&name, MAX_CONTROLLER_NAME_BYTES)
                != name
            || validate_snapshot(&agents).is_err()
        {
            self.write(
                &mut write,
                &Frame::Error {
                    msg: "unsupported protocol or invalid hello".into(),
                },
            )
            .await?;
            return Ok(());
        }
        if self
            .configs()
            .await?
            .iter()
            .any(|config| config.alias == name)
        {
            let error = "Inbound controller name collides with a configured outbound alias";
            tracing::warn!("{error}; rejecting peer hello");
            self.ctx().error(
                error.into(),
                "Peer admission rejected; choose a controller name distinct from outbound aliases"
                    .into(),
            );
            self.write(&mut write, &Frame::Error { msg: error.into() })
                .await?;
            return Ok(());
        }
        let (generation, session_stop) = {
            let mut slot = self.session().lock().await;
            if let Some(current) = &slot.controller
                && current.instance_id != instance_id
            {
                let controller = current.name.clone();
                drop(slot);
                self.write(&mut write, &Frame::Busy { controller }).await?;
                return Ok(());
            }
            // Admission's records are one ordered phase (design D2), taken
            // under the session lock like every other session phase.
            self.admit(addr, &instance_id, &name, agents, version)
                .await?;
            let claimed = slot
                .claim(&instance_id, &name)
                .expect("admission checked while holding session lock");
            self.publish_controller(Some(&name));
            claimed
        };
        let mut write = SessionWriter::new(write, &session_stop);
        let result = async {
            let mut agents = self.ctx().local_agents().await?;
            self.write(
                &mut write,
                &Frame::Welcome {
                    proto: PROTOCOL,
                    instance_id: self.ctx().instance_id.clone(),
                    name: self.ctx().name.clone(),
                    os: std::env::consts::OS.into(),
                    agents: agents.clone(),
                    version: Some(crate::protocol::version()),
                    execution_authority: (execution_authority == Some(1)).then_some(1),
                },
            )
            .await?;
            self.write(
                &mut write,
                &Frame::Agents {
                    agents: agents.clone(),
                },
            )
            .await?;
            // The reader owns its partial line across timer/notification wakeups.
            let (incoming, mut frames) = mpsc::channel(32);
            let (reader_done, mut read_result) = oneshot::channel();
            let reader_stop = session_stop.clone();
            let mut reader_task = AbortOnDrop(tokio::spawn(async move {
                let result = loop {
                    match read_frame(&mut read).await {
                        Ok(Some(frame)) => {
                            if incoming.send(frame).await.is_err() {
                                return;
                            }
                        }
                        Ok(None) => break Ok(()),
                        Err(error) => break Err(Error::other(format!("peer frame: {error}"))),
                    }
                };
                let _ = reader_done.send(result);
                reader_stop.stop();
            }));
            let mut events = LiveOutput::new(self.events().subscribe());
            let mut ticker = tokio::time::interval(Duration::from_secs(1));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut last_frame = Instant::now();
            let mut last_ping = Instant::now();
            let mut synced = false;
            let mut sent = HashMap::<String, String>::new();
            let native = self.ctx().is_native();
            let mut agent_refusals = Refusals::default();
            let mut outbox_refusals = Refusals::default();
            let mut pending_ack = PendingAcks::default();
            let result = async {
                loop {
                    tokio::select! {
                        biased;
                        () = self.ctx().stop.cancelled() => return Ok(()),
                        () = session_stop.cancelled() => return Ok(()),
                        _ = pending_ack.retry_ready() => {
                            let slot = self.session().lock().await;
                            if !slot.is_current(generation) || session_stop.is_stopping() || self.ctx().stop.is_stopping() {
                                return Ok(());
                            }
                            pending_ack.settle_front(self.ctx(), &name).await?;
                        }
                        frame = frames.recv() => {
                            let Some(mut frame) = frame else {
                                return Ok(());
                            };
                            if execution_authority != Some(1) {
                                match &mut frame {
                                    Frame::Submit { execution_authority, .. } => *execution_authority = None,
                                    Frame::Attach { authority_challenge, .. } => *authority_challenge = None,
                                    _ => {}
                                }
                            }
                            last_frame = Instant::now();
                            if !synced && !matches!(&frame, Frame::Sync { .. }) {
                                self.write(
                                    &mut write,
                                    &Frame::Error {
                                        msg: "expected sync".into(),
                                    },
                                )
                                .await?;
                                return Ok(());
                            }
                            let syncing = matches!(&frame, Frame::Sync { .. });
                            let replies = {
                                let slot = self.session().lock().await;
                                if !slot.is_current(generation) {
                                    return Ok(());
                                }
                                if syncing {
                                    synced = true;
                                    sent.clear();
                                }
                                match frame {
                                    Frame::MsgAck { id, reason } if native => {
                                        pending_ack.receive(self.ctx(), &name, id, reason).await?;
                                        vec![]
                                    }
                                    frame => self.handle_ordered(&instance_id, &name, frame).await?,
                                }
                            };
                            // Reconnect Sync precedes the controller's Attach replay.
                            // Forwarding live output here can overtake that replay.
                            let live = (!syncing).then_some(&mut events);
                            self.write_replies(&mut write, &instance_id, live, replies).await?;
                        }
                        event = events.recv(), if synced => {
                            match event {
                                Ok((controller, frame)) if controller == instance_id => {
                                    self.write(&mut write, &frame).await?;
                                }
                                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                                Err(broadcast::error::RecvError::Closed) => return Ok(()),
                            }
                        }
                        _ = ticker.tick() => {
                            if last_frame.elapsed() >= DEAD_AFTER {
                                return Err(Error::other("peer heartbeat timed out"));
                            }
                            if last_ping.elapsed() >= PING_EVERY {
                                self.write(&mut write, &Frame::Ping).await?;
                                last_ping = Instant::now();
                            }
                            if !synced {
                                continue;
                            }
                            match self.ctx().poll_agents().await {
                                Ok(Some(snapshot)) if snapshot != agents => {
                                    agent_refusals.record(false, "agent poll")?;
                                    self.write(
                                        &mut write,
                                        &Frame::Agents {
                                            agents: snapshot.clone(),
                                        },
                                    )
                                    .await?;
                                    agents = snapshot;
                                }
                                Ok(snapshot) => agent_refusals.record(snapshot.is_none(), "agent poll")?,
                                Err(error) if !native => self.session_fault("read local agents", &error),
                                Err(error) => return Err(error),
                            }
                            let updates = {
                                let slot = self.session().lock().await;
                                if !slot.is_current(generation) {
                                    return Ok(());
                                }
                                self.updates(&instance_id, &name, &mut sent).await
                            };
                            self.write_replies(&mut write, &instance_id, Some(&mut events), updates).await?;
                            if native && (session_stop.is_stopping() || self.ctx().stop.is_stopping()) {
                                return Ok(());
                            }
                            if pending_ack.is_empty() && (!native || frames.is_empty()) {
                                let batch = self.ctx().outbox(&name).await;
                                if native && (session_stop.is_stopping() || self.ctx().stop.is_stopping()) {
                                    return Ok(());
                                }
                                match batch {
                                    Ok(Some(batch)) => {
                                        outbox_refusals.record(false, "outbox read")?;
                                        if native {
                                            pending_ack.record_batch(&batch);
                                        }
                                        for frame in batch {
                                            self.write(&mut write, &frame).await?;
                                        }
                                    }
                                    Ok(None) => outbox_refusals.record(true, "outbox read")?,
                                    Err(error) if !native => self.session_fault("read outbox", &error),
                                    Err(error) => return Err(error),
                                }
                            }
                            // A cancel that could not be applied when it arrived.
                            for frame in self.retry_cancels(&instance_id, &name).await {
                                self.write(&mut write, &frame).await?;
                            }
                        }
                    }
                }
            }
            .await;
            reader_task.0.abort();
            let _ = (&mut reader_task.0).await;
            read_result.try_recv().unwrap_or(result)
        }
        .await;
        drop(write);
        let result = match result {
            // Replacement ends the old connection without reporting a transport fault.
            Err(_) if !self.session().lock().await.is_current(generation) => Ok(()),
            result => result,
        };
        if let Err(error) = &result
            && !self.ctx().stop.is_stopping()
        {
            self.session_ended(&instance_id, &name, generation, error)
                .await;
        }
        let mut slot = self.session().lock().await;
        if slot.is_current(generation) {
            slot.controller = None;
            self.publish_controller(None);
            self.depart(addr, &instance_id, &name).await?;
        }
        result
    }

    async fn write_replies<W: tokio::io::AsyncWrite + Unpin>(
        &self,
        write: &mut W,
        instance_id: &str,
        mut live: Option<&mut LiveOutput>,
        replies: Vec<Frame>,
    ) -> Result<()> {
        let mut deadline = None;
        for frame in replies {
            let has_outcome = match &frame {
                Frame::Finished { .. } => true,
                Frame::SyncState { items } => items.iter().any(|item| item.outcome.is_some()),
                _ => false,
            };
            if has_outcome
                && matches!(&self.backend, ListenerBackend::Legacy(_))
                && let Some(events) = live.as_deref_mut()
            {
                let deadline = *deadline.get_or_insert_with(|| Instant::now() + LIVE_DRAIN_LIMIT);
                if let DrainStatus::Expired { line_tail } = self
                    .drain_live(write, instance_id, events, deadline)
                    .await?
                {
                    live = None;
                    if !line_tail.is_empty() {
                        // The outcome must begin on its own line. The tail
                        // and the outcome share the normal socket write limit.
                        timeout(crate::codec::WRITE_TIMEOUT, async {
                            self.ctx()
                                .stop
                                .io(write.write_all(&line_tail))
                                .await
                                .map_err(peer_write_error)?;
                            self.write(write, &frame).await
                        })
                        .await
                        .map_err(|_| Error::other("peer write timed out"))??;
                        continue;
                    }
                }
            }
            self.write(write, &frame).await?;
        }
        Ok(())
    }

    async fn drain_live(
        &self,
        write: &mut (impl AsyncWrite + Unpin),
        instance_id: &str,
        live: &mut LiveOutput,
        deadline: Instant,
    ) -> Result<DrainStatus> {
        // A collector closes on the outcome. Forward the queued prefix first
        // without letting newly arrived events extend either limit.
        let mut waiting = live.events.len() + usize::from(live.pending.is_some());
        let limit = sleep_until(deadline);
        tokio::pin!(limit);
        let mut line_tail = Vec::new();
        while waiting > 0 && Instant::now() < deadline {
            match live.try_recv() {
                Ok((controller, event)) => {
                    waiting -= 1;
                    if controller != instance_id {
                        continue;
                    }
                    // Legacy live events are already bounded before broadcast.
                    let Some(mut encoded) =
                        crate::codec::encode_frame(&event).map_err(peer_write_error)?
                    else {
                        continue;
                    };
                    let mut bytes = encoded.as_slice();
                    let stop = &self.ctx().stop;
                    tokio::select! {
                        biased;
                        _ = &mut limit => {
                            let written = encoded.len() - bytes.len();
                            if written == 0 {
                                live.pending = Some((controller, event));
                                waiting += 1;
                            } else {
                                line_tail = encoded.split_off(written);
                            }
                            break;
                        }
                        result = stop.io(write.write_all_buf(&mut bytes)) => {
                            result.map_err(peer_write_error)?;
                        }
                    }
                }
                Err(broadcast::error::TryRecvError::Lagged(skipped)) => {
                    waiting =
                        waiting.saturating_sub(usize::try_from(skipped).unwrap_or(usize::MAX));
                }
                Err(
                    broadcast::error::TryRecvError::Empty | broadcast::error::TryRecvError::Closed,
                ) => return Ok(DrainStatus::Complete),
            }
        }
        if waiting == 0 && line_tail.is_empty() {
            return Ok(DrainStatus::Complete);
        }
        tracing::warn!(
            remaining = waiting,
            "Peer live drain timed out before outcome"
        );
        Ok(DrainStatus::Expired { line_tail })
    }

    async fn write<W: tokio::io::AsyncWrite + Unpin>(
        &self,
        write: &mut W,
        frame: &Frame,
    ) -> Result<()> {
        timeout(DEAD_AFTER, self.ctx().write(write, frame))
            .await
            .map_err(|_| Error::other("peer write timed out"))?
            .map_err(peer_write_error)
    }
}

fn peer_write_error(error: io::Error) -> Error {
    Error::other(format!("peer write: {error}"))
}

fn native_reply(reply: orch_engine::peer_facade::PeerWorkerReply) -> Frame {
    use orch_engine::peer_facade::PeerWorkerReply as Reply;
    match reply {
        Reply::Submitted {
            exec_key,
            worker_task_id,
            execution_session,
        } => Frame::Submitted {
            exec_key,
            worker_task_id,
            execution_session,
        },
        Reply::Refused { exec_key, reason } => Frame::Rejected {
            exec_key,
            reason: orch_infra::storage::remote::metadata_text(
                &reason,
                crate::protocol::MAX_REASON_BYTES,
            ),
        },
        Reply::State {
            exec_key,
            state,
            reason,
            worker_task_id,
            observation,
        } => Frame::SyncState {
            items: vec![SyncItem {
                exec_key,
                state,
                reason,
                worker_task_id,
                execution_observation: observation.map(|o| crate::protocol::ExecutionObservation {
                    session: o.session,
                    nonce: o.nonce,
                }),
                outcome: None,
            }],
        },
        Reply::Event {
            exec_key,
            seq,
            event,
        } => Frame::Event {
            exec_key,
            seq,
            event,
        },
        Reply::Gap { exec_key } => Frame::Gap { exec_key },
        Reply::Finished { exec_key, outcome } => Frame::Finished { exec_key, outcome },
        Reply::ObservedFinished {
            exec_key,
            worker_task_id,
            observation,
            outcome,
        } => Frame::SyncState {
            items: vec![SyncItem {
                worker_task_id: Some(worker_task_id),
                execution_observation: Some(crate::protocol::ExecutionObservation {
                    session: observation.session,
                    nonce: observation.nonce,
                }),
                outcome: Some(outcome),
                ..SyncItem::new(&exec_key, "finished")
            }],
        },
        Reply::CancelAck { exec_key } => Frame::CancelAck { exec_key },
    }
}

impl Worker {
    async fn list_tasks(&self) -> Result<Vec<Task>> {
        self.ctx
            .ordered(false, async {
                // TaskStore::list persists a rebuilt index on any failed index
                // read. Match that trigger without repairing during the check;
                // declare before the possible write, under the same permit.
                let index = self.ctx.engine.paths.tasks_dir().join("_index.json");
                if !matches!(read_json::<Vec<Task>>(&index).await, Ok(Some(_))) {
                    self.ctx
                        .engine
                        .operation_boundary()
                        .note_store(orch_engine::container::commit::CommitStore::Tasks);
                }
                self.ctx.engine.tasks.list(&TaskFilter::default()).await
            })
            .await
    }

    async fn mirrors(&self, controller: &str) -> Result<Vec<Task>> {
        let ctl = format!("remote-ctl:{controller}");
        let tasks = self.list_tasks().await?;
        let mirrors: Vec<_> = tasks
            .into_iter()
            .filter(|task| task.labels.contains(&ctl))
            .collect();
        for task in &mirrors {
            self.register(task);
        }
        Ok(mirrors)
    }

    /// The controller's view of one execution key, and the error barrier for
    /// it: a mirror this instance cannot read is reported as `unknown` with a
    /// reason instead of failing the session. The same fault is warned about
    /// once, not once per tick.
    async fn item(&self, key: &str, task: Option<&Task>) -> SyncItem {
        match self.ctx.ordered(false, self.read_item(key, task)).await {
            Ok(item) => {
                self.faults().degraded.remove(key);
                item
            }
            Err(error) => {
                let reason = format!("worker storage error: {}", fault_kind(&error));
                let first = self
                    .faults()
                    .degraded
                    .insert(key.into(), reason.clone())
                    .as_deref()
                    != Some(reason.as_str());
                if first {
                    tracing::warn!(
                        exec_key = %key,
                        task_id = task.map(|task| task.id.as_str()).unwrap_or_default(),
                        %error,
                        "Mirror state unreadable; reporting the key as unknown"
                    );
                }
                SyncItem {
                    worker_task_id: task.map(|task| task.id.clone()),
                    ..SyncItem::new(key, "unknown").with_reason(reason)
                }
            }
        }
    }

    async fn read_item(&self, key: &str, task: Option<&Task>) -> Result<SyncItem> {
        let Some(task) = task else {
            return Ok(SyncItem::new(key, "unknown"));
        };
        let state = self.ctx.engine.state.read().await?;
        // A quarantined mirror is terminal even while its unverified saved
        // PID reserves the workspace. Report its non-retryable outcome now.
        if !quarantined(task)
            && (state.running.contains_key(&task.id) || state.claimed.contains(&task.id))
        {
            return Ok(SyncItem {
                worker_task_id: Some(task.id.clone()),
                ..SyncItem::new(key, "running")
            });
        }
        // The caller's snapshot may predate the final state write. Reading
        // the task after the reservation disappeared observes post-processing.
        let latest = self.ctx.engine.tasks.get(&task.id).await?;
        let Some(task) = latest.as_ref() else {
            return Ok(SyncItem::new(key, "unknown"));
        };
        let run = self
            .ctx
            .engine
            .runs
            .list_for_task(&task.id)
            .await?
            .into_iter()
            .max_by_key(|run| run.attempt);
        if run.is_none() && matches!(task.status, TaskStatus::Done | TaskStatus::Review) {
            return Ok(SyncItem::new(key, "unknown").with_reason("worker has no execution record"));
        }
        let outcome = derive_outcome(task, run.as_ref());
        let state = if outcome.is_some() {
            "finished"
        } else if matches!(
            task.status,
            TaskStatus::InProgress | TaskStatus::Review | TaskStatus::Done | TaskStatus::Failed
        ) {
            "running"
        } else {
            "queued"
        };
        let item = SyncItem {
            outcome,
            worker_task_id: Some(task.id.clone()),
            ..SyncItem::new(key, state)
        };
        // Security F4 holds this mirror until the worker's owner approves it.
        // Naming the command is the only way the controller's owner can tell
        // this apart from a worker that is merely busy.
        Ok(if task.awaits_approval() {
            item.with_reason(format!(
                "{AWAITING_APPROVAL_REASON} run `orch task approve {}` on this worker",
                task.id
            ))
        } else {
            item
        })
    }

    /// [`Self::handle`] inside the project's operation boundary (design D2,
    /// D10), so a peer's store writes order with every other writer while
    /// the replies are written to the socket outside it. `Sync` and `Cancel`
    /// reach `cancel_task`, whose daemon path takes and releases the permit
    /// around the process kill itself; holding it here would stall every
    /// operation for the kill grace. Their own writes go through
    /// [`Self::cancel_mirror`], which enters the boundary for its feedback,
    /// and their reads (mirrors, the sync reply) are ordered phases of their
    /// own. Every other peer state phase goes through `Context::ordered`.
    /// Ping/Pong are write-free but still take the same project permit.
    async fn handle_ordered(
        &self,
        controller: &str,
        name: &str,
        frame: Frame,
    ) -> Result<Vec<Frame>> {
        if matches!(frame, Frame::Sync { .. } | Frame::Cancel { .. }) {
            return self.handle(controller, name, frame).await;
        }
        // Each arm declares its writes at the write site, after read-only
        // validation. In particular, admission to an arm is not a mutation.
        self.ctx
            .ordered(false, Box::pin(self.handle(controller, name, frame)))
            .await
    }

    async fn handle(&self, controller: &str, name: &str, frame: Frame) -> Result<Vec<Frame>> {
        match frame {
            Frame::Sync { active } => {
                // The controller's first post-handshake frame. It must always
                // be answered: without a SyncState the controller cannot tell
                // a degraded worker from a lost one.
                let mirrors = match self.mirrors(controller).await {
                    Ok(mirrors) => mirrors,
                    Err(error) => {
                        self.session_fault("read mirrors for sync", &error);
                        let reason = format!("worker storage error: {}", fault_kind(&error));
                        return Ok(vec![Frame::SyncState {
                            items: active
                                .iter()
                                .map(|key| {
                                    SyncItem::new(key, "unknown").with_reason(reason.clone())
                                })
                                .collect(),
                        }]);
                    }
                };
                // Cleanup never gates the reply: an orphan this instance
                // cannot cancel is retried on the controller's next sync.
                //
                // A key the controller no longer lists is one it has already
                // accounted for — a finished or failed execution — so the
                // mirror is dead work. The *reason* goes on the task: this
                // sweep used to cancel silently, and a mirror found cancelled
                // with no explanation cannot be attributed afterwards.
                let mut orphans = 0;
                for task in &mirrors {
                    if let Some(key) = label(task, "exec:")
                        && !active.iter().any(|k| k == key)
                        && matches!(
                            task.status,
                            TaskStatus::Todo | TaskStatus::InProgress | TaskStatus::Retrying
                        )
                        && let Err(error) = self
                            .cancel_mirror(
                                task,
                                format!(
                                    "orphaned remote mirror: controller {controller} no longer tracks execution {key}"
                                ),
                            )
                            .await
                    {
                        orphans += 1;
                        tracing::warn!(task_id = %task.id, exec_key = %key, %error, "Orphan mirror not cancelled; retrying on the next sync");
                    }
                }
                if orphans > 0 {
                    self.report_fault(
                        "orphan cleanup",
                        &Error::other(format!("{orphans} orphan mirror(s) could not be cancelled")),
                        format!(
                            "Peer worker sync for controller {name}; the mirrors stay as they are \
                             and cleanup retries on the next sync"
                        ),
                    );
                }
                // Built after the cancellations, as one ordered read, so the
                // reply is a single snapshot of the mirrors it reports.
                self.ctx
                    .ordered(false, self.sync_replies(controller, &mirrors, active))
                    .await
            }
            Frame::Submit {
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
                // Creates Tasks through the tracked save after validation.
                // The initial list also declares a possible index repair.
                // Rejected rather than skipped: without the duplicate check
                // this request could create a second mirror for one key.
                let tasks = match self.list_tasks().await {
                    Ok(tasks) => tasks,
                    Err(error) => {
                        self.session_fault("read tasks for submit", &error);
                        return Ok(vec![Frame::Rejected {
                            exec_key,
                            reason: format!("worker storage error: {}", fault_kind(&error)),
                        }]);
                    }
                };
                if let Some(task) = tasks
                    .iter()
                    .find(|t| label(t, "exec:") == Some(exec_key.as_str()))
                {
                    if label(task, "remote-ctl:") != Some(controller) {
                        return Ok(vec![Frame::Rejected {
                            exec_key,
                            reason: "execution key belongs to a different controller".into(),
                        }]);
                    }
                    self.register(task);
                    return Ok(vec![Frame::Submitted {
                        exec_key,
                        worker_task_id: task.id.clone(),
                        execution_session: (execution_authority == Some(1))
                            .then(|| label(task, "remote-session:").map(str::to_owned))
                            .flatten(),
                    }]);
                }
                let agent = if agent_id.contains('@') {
                    None
                } else {
                    match self.ctx.engine.agents.get(&agent_id).await {
                        Ok(agent) => agent,
                        Err(error) => {
                            self.session_fault("read agent for submit", &error);
                            return Ok(vec![Frame::Rejected {
                                exec_key,
                                reason: format!("worker storage error: {}", fault_kind(&error)),
                            }]);
                        }
                    }
                };
                if (execution_authority == Some(1) && exec_key.chars().any(char::is_control))
                    || exec_key.is_empty()
                    || exec_key.len() > 256
                    || from.is_empty()
                    || from.contains('@')
                    || agent
                        .as_ref()
                        .is_none_or(|a| a.status == AgentStatus::Disabled)
                {
                    return Ok(vec![Frame::Rejected {
                        exec_key,
                        reason: "invalid submit or unknown/disabled local agent".into(),
                    }]);
                }
                let mut labels = vec![
                    format!("remote:{name}"),
                    format!("remote-ctl:{controller}"),
                    format!("exec:{exec_key}"),
                    format!("remote-from:{from}"),
                ];
                let execution_session = (execution_authority == Some(1)).then(|| {
                    format!(
                        "{}:{}",
                        self.ctx.instance_id,
                        crate::protocol::nonce(self.ctx.engine.ids.as_ref())
                    )
                });
                if let Some(session) = &execution_session {
                    labels.push(format!("remote-session:{session}"));
                }
                // Security F4: a peer must not make a `suggest`/`manual` agent
                // run unattended. The mirror waits, reported as queued, until
                // this instance's owner runs `orch task approve`.
                let held = agent.as_ref().and_then(|a| a.config.approval_policy)
                    != Some(ApprovalPolicy::Auto);
                if held {
                    labels.push(AWAITING_APPROVAL_LABEL.into());
                }
                let input = CreateTaskInput {
                    title,
                    description: Some(prompt),
                    priority: Some(priority),
                    assignee: Some(agent_id),
                    labels: Some(labels),
                    max_attempts: Some(1),
                    review_criteria: Some(review_criteria),
                    goal_id,
                    ..Default::default()
                };
                match self.ctx.engine.task_service.create(input).await {
                    Ok(task) => {
                        self.register(&task);
                        if let Some(session) = &execution_session {
                            self.tap
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .reservations
                                .insert(
                                    task.id.clone(),
                                    Reservation {
                                        session: session.clone(),
                                        run: None,
                                        live: false,
                                        revoked: false,
                                    },
                                );
                        }
                        if held {
                            tracing::info!(task_id = %task.id, "Remote task awaits approval: orch task approve");
                        }
                        let worker_task_id = task.id;
                        Ok(vec![
                            Frame::Submitted {
                                exec_key: exec_key.clone(),
                                worker_task_id: worker_task_id.clone(),
                                execution_session: execution_session.clone(),
                            },
                            Frame::State {
                                exec_key,
                                state: "queued".into(),
                                reason: held.then(|| {
                                    format!(
                                        "{AWAITING_APPROVAL_REASON} run `orch task approve {worker_task_id}` on this worker"
                                    )
                                }),
                                worker_task_id: Some(worker_task_id),
                            },
                        ])
                    }
                    // A class, never the error's own text: that can carry a
                    // local path or an error chain, and neither belongs on
                    // the wire (as for every other reason this worker sends).
                    Err(error) => Ok(vec![Frame::Rejected {
                        exec_key,
                        reason: format!(
                            "worker could not create the mirror: {}",
                            fault_kind(&error)
                        ),
                    }]),
                }
            }
            Frame::Cancel { exec_key } => {
                // Unacknowledged on a fault: an ack the controller cannot
                // trust would retire a cancellation key that never took. The
                // key is kept instead and retried every tick, because nothing
                // else clears a mirror inside a live session — the orphan
                // sweep only runs on a `Sync`, i.e. after a reconnect.
                if !valid_exec_key(&exec_key) {
                    // Peer input, and the key reaches a log line and the
                    // pending map: bound it exactly as `Submit` does.
                    tracing::warn!("Ignoring a cancel with an invalid execution key");
                    return Ok(vec![]);
                }
                let mirrors = match self.mirrors(controller).await {
                    Ok(mirrors) => mirrors,
                    Err(error) => {
                        self.session_fault("read mirrors for cancel", &error);
                        self.defer_cancel(&exec_key, &error);
                        return Ok(vec![]);
                    }
                };
                match self
                    .cancel_key(
                        &mirrors,
                        &exec_key,
                        format!("cancelled by controller {name}"),
                    )
                    .await
                {
                    Ok(()) => {
                        self.faults().unapplied_cancels.remove(&exec_key);
                        Ok(vec![Frame::CancelAck { exec_key }])
                    }
                    Err(error) => {
                        self.defer_cancel(&exec_key, &error);
                        Ok(vec![])
                    }
                }
            }
            Frame::FinishedAck { exec_key } => {
                // Besides a possible index repair, only the guarded tracked
                // Tasks save below writes; healthy no-op reads stay silent.
                // Not recording the ack costs one resend of the outcome on
                // the next sync, so every fault here simply retries.
                let mirrors = match self.mirrors(controller).await {
                    Ok(mirrors) => mirrors,
                    Err(error) => {
                        self.session_fault("read mirrors for finished ack", &error);
                        return Ok(vec![]);
                    }
                };
                if let Some(mut task) = mirrors
                    .into_iter()
                    .find(|t| label(t, "exec:") == Some(exec_key.as_str()))
                    && self.item(&exec_key, Some(&task)).await.outcome.is_some()
                    && !task.labels.iter().any(|l| l == "remote-finished-ack")
                {
                    task.labels.push("remote-finished-ack".into());
                    if let Err(error) = self.ctx.engine.tasks.save(&task).await {
                        self.session_fault("record finished ack", &error);
                        return Ok(vec![]);
                    }
                    let mut tap = self.tap.lock().expect("worker event ring poisoned");
                    tap.rings.remove(&exec_key);
                    tap.tasks.remove(&task.id);
                }
                Ok(vec![])
            }
            Frame::Attach {
                exec_key,
                after_seq,
                authority_challenge,
            } => {
                // Ring replay writes no store; mirrors declares an index
                // repair only when the Tasks index cannot be read.
                // A Gap alone is a valid answer: the controller re-attaches
                // and the live event stream is unaffected.
                let mirrors = self.mirrors(controller).await.unwrap_or_else(|error| {
                    self.session_fault("read mirrors for attach", &error);
                    Vec::new()
                });
                let mut replay = Vec::new();
                if mirrors
                    .iter()
                    .any(|t| label(t, "exec:") == Some(exec_key.as_str()))
                {
                    let tap = self.tap.lock().expect("worker event ring poisoned");
                    if let Some(ring) = tap.rings.get(&exec_key) {
                        let found = ring.after(after_seq);
                        if found.missed > 0 {
                            tracing::warn!(
                                missed = found.missed,
                                after_seq,
                                "Peer replay no longer holds some events; the controller sees a sequence gap"
                            );
                        }
                        replay.extend(found.events.into_iter().map(|(seq, event)| Frame::Event {
                            exec_key: exec_key.clone(),
                            seq,
                            event,
                        }));
                    }
                }
                replay.push(Frame::Gap {
                    exec_key: exec_key.clone(),
                });
                if let Some(challenge) = authority_challenge {
                    let task = mirrors
                        .iter()
                        .find(|t| label(t, "exec:") == Some(exec_key.as_str()));
                    let mut item = self.item(&exec_key, task).await;
                    if let Some(task) = task {
                        // The project boundary excludes terminal writes; the tap mutex excludes guard loss.
                        let tap = self.tap.lock().unwrap_or_else(|e| e.into_inner());
                        let valid = crate::protocol::valid_session(&challenge.session)
                            && crate::protocol::valid_nonce(&challenge.nonce);
                        if valid
                            && item.outcome.is_some()
                            && !quarantined(task)
                            && label(task, "remote-session:") == Some(challenge.session.as_str())
                        {
                            // The retained ring was replayed in full above. A
                            // settled mirror may outlive its original process.
                            item.execution_observation = Some(challenge);
                        } else if valid
                            && item.outcome.is_none()
                            && !task.awaits_approval()
                            && !terminal(task.status)
                            && tap.reservations.get(&task.id).is_some_and(|r| {
                                r.live && !r.revoked && r.session == challenge.session
                            })
                        {
                            item.state = "running".into();
                            item.execution_observation = Some(challenge);
                        }
                    }
                    replay.push(Frame::SyncState { items: vec![item] });
                }
                Ok(replay)
            }
            Frame::Agents { agents } => {
                // The snapshot itself is peer input, so an invalid one stays
                // fatal; failing to *store* a valid one only costs staleness.
                validate_snapshot(&agents)?;
                if let Err(error) = async {
                    if let Some(mut inbound) = self.ctx.store.read_inbound().await? {
                        inbound.agents = agents;
                        // Raw Remote persistence: declare before the write,
                        // retaining invalidation if it fails part way through.
                        self.ctx
                            .engine
                            .operation_boundary()
                            .note_store(orch_engine::container::commit::CommitStore::Remote);
                        self.ctx.store.write_inbound(&inbound).await?;
                    }
                    Ok::<(), Error>(())
                }
                .await
                {
                    self.session_fault("record inbound agents", &error);
                }
                Ok(vec![])
            }
            frame @ Frame::Msg { .. } => {
                // Ingest declares Messages at its tracked save; a duplicate
                // or rejected message is write-free, including nested calls.
                Ok(self.ctx.ingest(name, &frame).await?.into_iter().collect())
            }
            Frame::MsgAck { id, reason } => {
                // msg_ack guards no-ops and predeclares only Messages writes.
                self.ctx.msg_ack(name, &id, reason.as_deref()).await?;
                Ok(vec![])
            }
            // Heartbeats and unexpected frames write no stores. They still
            // take the project permit; any future write needs a predeclaration.
            Frame::Ping => Ok(vec![Frame::Pong]),
            Frame::Pong => Ok(vec![]),
            _ => Err(Error::other("unexpected controller frame")),
        }
    }

    /// The `SyncState` answer for `active`, then any updates it implies.
    async fn sync_replies(
        &self,
        controller: &str,
        mirrors: &[Task],
        active: Vec<String>,
    ) -> Result<Vec<Frame>> {
        let mut items = Vec::with_capacity(active.len());
        for key in active {
            // Re-read after cancellation and any concurrently completed run.
            let mirror = mirrors
                .iter()
                .find(|t| label(t, "exec:") == Some(key.as_str()));
            let task = match mirror {
                // A read failure is handed on rather than swallowed: `item`
                // meets the same fault and degrades this key alone to
                // `unknown` with a reason.
                Some(mirror) => self
                    .ctx
                    .engine
                    .tasks
                    .get(&mirror.id)
                    .await
                    .unwrap_or_else(|_| Some(mirror.clone())),
                None => None,
            };
            items.push(self.item(&key, task.as_ref()).await);
        }
        let mut replies = vec![Frame::SyncState { items }];
        replies.extend(self.updates(controller, &mut HashMap::new()).await);
        Ok(prefer_final_outcomes(replies))
    }

    /// Cancel one mirror and record **why** on the task.
    ///
    /// Every worker-side cancel goes through here. A mirror that simply turns
    /// `cancelled` with no reason is unexplainable afterwards: the live
    /// incident was a mirror cancelled at startup with no feedback and no log
    /// line, which took an evening to attribute.
    async fn cancel_mirror(&self, task: &Task, reason: String) -> Result<()> {
        if let Some(r) = self
            .tap
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reservations
            .get_mut(&task.id)
        {
            r.revoked = true;
            r.live = false;
        }
        tracing::info!(
            task_id = %task.id,
            exec_key = label(task, "exec:").unwrap_or_default(),
            status = %task.status,
            %reason,
            "Cancelling remote mirror"
        );
        // Feedback first: `cancel_task` re-reads the record, so writing it
        // here survives the status change, and a failure below still leaves
        // the explanation behind.
        self.ctx
            .ordered(false, async {
                let mut fresh = self
                    .ctx
                    .engine
                    .tasks
                    .get(&task.id)
                    .await?
                    .unwrap_or_else(|| task.clone());
                fresh.feedback = Some(reason);
                self.ctx.engine.tasks.save(&fresh).await
            })
            .await?;
        self.ctx.engine.orchestrator.cancel_task(&task.id).await?;
        // `cancel_task` reports success even when its final status write
        // failed, because a refused transition usually means the task was
        // already terminal. Here it is the difference between a mirror that
        // stopped and one still waiting for a local agent, so confirm it
        // from the record instead of trusting the call.
        match self
            .ctx
            .ordered(false, self.ctx.engine.tasks.get(&task.id))
            .await?
        {
            Some(fresh) if !terminal(fresh.status) => Err(Error::other(format!(
                "mirror {} is still {}",
                fresh.id, fresh.status
            ))),
            _ => Ok(()),
        }
    }

    /// Cancel the mirror of one execution key, from a mirror list this tick
    /// has already read. Idempotent: a mirror that is gone or already
    /// terminal is cancelled as far as the controller is concerned, so it is
    /// acknowledged rather than retried.
    async fn cancel_key(&self, mirrors: &[Task], exec_key: &str, reason: String) -> Result<()> {
        let Some(task) = mirrors
            .iter()
            .find(|task| label(task, "exec:") == Some(exec_key))
            .filter(|task| !terminal(task.status))
        else {
            return Ok(());
        };
        self.cancel_mirror(task, reason).await
    }

    /// Note a cancel this instance could not apply, warning once per key.
    fn defer_cancel(&self, exec_key: &str, error: &Error) {
        let now = Instant::now();
        let mut faults = self.faults();
        match faults.unapplied_cancels.get_mut(exec_key) {
            Some(pending) => {
                pending.attempts = pending.attempts.saturating_add(1);
                pending.next_at = now + cancel_retry_delay(pending.attempts);
                // A key that cannot be applied for an hour is said again:
                // silence after the first warning hides a stuck mirror.
                if pending.warned_at.elapsed() >= CANCEL_REWARN_EVERY {
                    pending.warned_at = now;
                    tracing::warn!(%exec_key, %error, attempts = pending.attempts, "Cancel still not applicable");
                }
                return;
            }
            None => {
                if faults.unapplied_cancels.len() >= MAX_UNAPPLIED_CANCELS {
                    // Bounded: peer input decides how many keys exist. The
                    // one whose retry is furthest out makes way.
                    if let Some(evicted) = faults
                        .unapplied_cancels
                        .iter()
                        .max_by_key(|(_, pending)| pending.next_at)
                        .map(|(key, _)| key.clone())
                    {
                        tracing::warn!(exec_key = %evicted, "Dropping a deferred cancel: too many pending");
                        faults.unapplied_cancels.remove(&evicted);
                    }
                }
                faults.unapplied_cancels.insert(
                    exec_key.into(),
                    PendingCancel {
                        next_at: now + cancel_retry_delay(1),
                        attempts: 1,
                        warned_at: now,
                    },
                );
            }
        }
        drop(faults);
        self.session_fault("cancel mirror", error);
    }

    /// Retry the cancels this instance could not apply, once per tick, each
    /// on its own backoff. A mirror is typically unreadable for as long as
    /// its file is damaged; once it is readable again the next due attempt
    /// retires the key.
    async fn retry_cancels(&self, controller: &str, name: &str) -> Vec<Frame> {
        let now = Instant::now();
        let due: Vec<String> = self
            .faults()
            .unapplied_cancels
            .iter()
            .filter(|(_, pending)| pending.next_at <= now)
            .map(|(key, _)| key.clone())
            .collect();
        if due.is_empty() {
            return Vec::new();
        }
        // One listing for the whole tick, not one per key.
        let mirrors = match self.mirrors(controller).await {
            Ok(mirrors) => mirrors,
            Err(error) => {
                self.session_fault("read mirrors for deferred cancel", &error);
                return Vec::new();
            }
        };
        let mut replies = Vec::new();
        for exec_key in due {
            match self
                .cancel_key(
                    &mirrors,
                    &exec_key,
                    format!("cancelled by controller {name}"),
                )
                .await
            {
                Ok(()) => {
                    self.faults().unapplied_cancels.remove(&exec_key);
                    tracing::info!(%exec_key, "Deferred cancel applied");
                    replies.push(Frame::CancelAck { exec_key });
                }
                Err(error) => self.defer_cancel(&exec_key, &error),
            }
        }
        replies
    }

    async fn updates(&self, controller: &str, sent: &mut HashMap<String, String>) -> Vec<Frame> {
        let mut replies = Vec::new();
        // Nothing to send this tick rather than an ended session: the next
        // tick, one second later, tries again.
        let mirrors = match self.mirrors(controller).await {
            Ok(mirrors) => mirrors,
            Err(error) => {
                self.session_fault("read mirrors for updates", &error);
                return replies;
            }
        };
        for task in mirrors {
            if task.labels.iter().any(|l| l == "remote-finished-ack") {
                continue;
            }
            let Some(key) = label(&task, "exec:") else {
                continue;
            };
            let item = self.item(key, Some(&task)).await;
            if sent.get(key) == Some(&item.state) {
                continue;
            }
            sent.insert(key.into(), item.state.clone());
            if item.state == "unknown" {
                replies.push(Frame::SyncState { items: vec![item] });
            } else if let Some(outcome) = item.outcome {
                replies.push(Frame::Finished {
                    exec_key: key.into(),
                    outcome,
                });
            } else {
                replies.push(Frame::State {
                    exec_key: key.into(),
                    state: item.state,
                    reason: item.reason,
                    worker_task_id: item.worker_task_id,
                });
            }
        }
        replies
    }
}

/// Within one peer response batch, a final outcome for an execution key beats
/// any earlier or later `unknown` item for that same key. Genuine uncertainty
/// (an `unknown` with no final outcome for the same key in the batch) and
/// unrelated keys stay untouched, and no identity or observation is invented.
fn prefer_final_outcomes(replies: Vec<Frame>) -> Vec<Frame> {
    let mut final_outcomes: BTreeMap<String, RemoteOutcome> = BTreeMap::new();
    let mut has_finished_sync_item: BTreeSet<String> = BTreeSet::new();
    for frame in &replies {
        match frame {
            Frame::Finished { exec_key, outcome } => {
                final_outcomes.insert(exec_key.clone(), outcome.clone());
            }
            Frame::SyncState { items } => {
                for item in items {
                    if item.state == "finished"
                        && let Some(outcome) = &item.outcome
                    {
                        final_outcomes.insert(item.exec_key.clone(), outcome.clone());
                        has_finished_sync_item.insert(item.exec_key.clone());
                    }
                }
            }
            _ => {}
        }
    }
    if final_outcomes.is_empty() {
        return replies;
    }

    let mut first_sync_state = true;
    let mut promoted_sync_item: BTreeSet<String> = BTreeSet::new();
    let mut out = Vec::with_capacity(replies.len());
    for frame in replies {
        match frame {
            Frame::SyncState { items } => {
                let is_first = first_sync_state;
                first_sync_state = false;
                let mut next_items = Vec::with_capacity(items.len());
                for mut item in items {
                    if item.state == "unknown"
                        && let Some(outcome) = final_outcomes.get(&item.exec_key)
                    {
                        if is_first
                            && !has_finished_sync_item.contains(&item.exec_key)
                            && promoted_sync_item.insert(item.exec_key.clone())
                        {
                            item.state = "finished".into();
                            item.outcome = Some(outcome.clone());
                            item.reason = None;
                            item.execution_observation = None;
                            // The item is larger than the `finished` frame it
                            // copies. Past the frame limit the codec would cut
                            // the outcome, so that frame carries it alone.
                            if crate::codec::fits(&Frame::SyncState {
                                items: vec![item.clone()],
                            }) {
                                next_items.push(item);
                            }
                        }
                        continue;
                    }
                    next_items.push(item);
                }
                if is_first || !next_items.is_empty() {
                    out.push(Frame::SyncState { items: next_items });
                }
            }
            other => out.push(other),
        }
    }
    out
}

/// A coarse class for a storage fault, for the `reason` the controller shows
/// its owner. Never the error's own text: that can carry a local path or an
/// error chain, and neither belongs on the wire (see `Context::ingest`).
fn fault_kind(error: &Error) -> &'static str {
    match error {
        Error::Io { .. } => "unreadable file",
        Error::Serde { .. } => "corrupt record",
        Error::Command { .. } => "command failed",
        Error::Adapter(_) => "adapter failed",
        // Everything else, including the YAML size and alias guards, which
        // report through `Error::other`.
        Error::Domain(_) | Error::WorkspaceMergeIdentity { .. } => "read failed",
    }
}

impl RunEventTap for Worker {
    fn supervise(
        &self,
        task_id: &str,
        run_id: &str,
    ) -> Option<Box<dyn orch_core::remote::RunSupervision>> {
        let mut tap = self.tap.lock().unwrap_or_else(|e| e.into_inner());
        let reservation = tap.reservations.get_mut(task_id)?;
        if reservation.revoked || reservation.run.is_some() {
            return None;
        }
        reservation.run = Some(run_id.into());
        reservation.live = true;
        Some(Box::new(Supervision {
            tap: self.tap.clone(),
            task: task_id.into(),
            run: run_id.into(),
            events: self.events.clone(),
        }))
    }

    fn record(&self, task_id: &str, _run_id: &str, event: &AgentEvent) {
        let mut tap = self.tap.lock().expect("worker event ring poisoned");
        let Some((key, controller)) = tap.tasks.get(task_id).cloned() else {
            return;
        };
        let ring = tap.rings.entry(key.clone()).or_default();
        let Some((event, frame_len)) = crate::codec::bounded_event_len(&key, event.clone()) else {
            // Not even the truncated event has a valid frame (its envelope is
            // oversize). Nothing to charge, replay or send; the number is
            // spent so a controller sees the jump.
            let seq = ring.spend();
            tracing::warn!(seq, "Peer event has no valid frame; not retained or sent");
            return;
        };
        let seq = ring.push(event.clone(), frame_len);
        let _ = self.events.send((
            controller,
            Frame::Event {
                exec_key: key,
                seq,
                event: event.clone(),
            },
        ));
    }
}

/// Keep the map of remembered controllers bounded, dropping the ones seen
/// longest ago. `keep` is never evicted: it is the controller connected now.
fn evict_oldest_controllers(seen: &mut BTreeMap<String, String>, keep: &str) {
    while seen.len() > MAX_REMEMBERED_CONTROLLERS {
        let Some(oldest) = seen
            .iter()
            .filter(|(instance_id, _)| instance_id.as_str() != keep)
            .min_by(|left, right| left.1.cmp(right.1))
            .map(|(instance_id, _)| instance_id.clone())
        else {
            return;
        };
        tracing::warn!(instance_id = %oldest, "Forgetting the least recently seen controller");
        seen.remove(&oldest);
    }
}

/// A mirror in this state is finished as far as a controller's cancel goes.
fn terminal(status: TaskStatus) -> bool {
    matches!(
        status,
        TaskStatus::Done | TaskStatus::Failed | TaskStatus::Cancelled
    )
}

fn label<'a>(task: &'a Task, prefix: &str) -> Option<&'a str> {
    task.labels
        .iter()
        .find_map(|label| label.strip_prefix(prefix))
}

fn quarantined(task: &Task) -> bool {
    task.status == TaskStatus::Cancelled
        && task.feedback.as_deref().is_some_and(|error| {
            error.starts_with("Worker execution collector lost; outcome unknown")
        })
}

fn derive_outcome(task: &Task, run: Option<&Run>) -> Option<RemoteOutcome> {
    if task.status == TaskStatus::Cancelled {
        return Some(RemoteOutcome::Cancelled {
            reason: run
                .and_then(|r| r.error.clone())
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::write_frame;
    use crate::test_limits::{CLOSE_LIMIT, HANG_LIMIT};
    use orch_core::adapter::AgentEventKind;
    use orch_domain::{CreateAgentInput, ReviewCriterion, ReviewResult, TaskProof, TokenUsage};
    use orch_engine::{EngineSeams, build_full_with};
    use orch_infra::storage::remote::FileRemoteStore;

    async fn fixture() -> (tempfile::TempDir, Arc<Worker>, String) {
        let temp = tempfile::tempdir().unwrap();
        std::fs::create_dir(temp.path().join(".orchestry")).unwrap();
        let engine = Arc::new(
            build_full_with(
                temp.path(),
                EngineSeams {
                    global_config_path: Some(temp.path().join("global.yml")),
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
        );
        // The tests drive `handle` directly, so nothing claims a session slot.
        // A mirror only runs while its controller is connected, which here is
        // the `"controller"` every test submits as.
        engine
            .orchestrator
            .set_inbound_controller(Some("controller".into()));
        let agent = engine
            .agent_service
            .create(CreateAgentInput {
                name: "worker".into(),
                adapter: "shell".into(),
                command: Some("true".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        let worker = Worker::new(Context {
            stop: crate::Shutdown::default(),
            store: FileRemoteStore::new(engine.paths.clone()),
            engine,
            instance_id: "worker-instance".into(),
            name: "W1".into(),
        });
        (temp, worker, agent.id)
    }

    async fn heartbeat_has_no_publication(frame: Frame, reply: Vec<Frame>) {
        let (_temp, worker, _agent) = fixture().await;
        let boundary = worker.ctx.engine.operation_boundary();
        let publications = Arc::new(Mutex::new(Vec::new()));
        let captured = publications.clone();
        boundary.set_publisher(Some(Arc::new(move |publication| {
            captured.lock().unwrap().push(publication.clone());
        })));
        let seq = boundary.current_commit_seq();
        let actual = worker
            .handle_ordered("controller", "C1", frame)
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(actual).unwrap(),
            serde_json::to_value(reply).unwrap()
        );
        assert_eq!(
            boundary.current_commit_seq(),
            seq,
            "heartbeat must not commit"
        );
        assert!(
            publications.lock().unwrap().is_empty(),
            "no commit or bus publication"
        );
    }

    #[tokio::test]
    async fn ordered_ping_replies_without_a_commit() {
        heartbeat_has_no_publication(Frame::Ping, vec![Frame::Pong]).await;
    }

    #[tokio::test]
    async fn ordered_pong_has_no_reply_or_commit() {
        heartbeat_has_no_publication(Frame::Pong, vec![]).await;
    }

    #[tokio::test]
    async fn ordered_submit_declares_tasks_and_unexpected_frame_errors() {
        use orch_engine::container::commit::{CommitSource, CommitStore, Publication};
        let (_temp, worker, agent) = fixture().await;
        let boundary = worker.ctx.engine.operation_boundary();
        let publications = Arc::new(Mutex::new(Vec::new()));
        let captured = publications.clone();
        boundary.set_publisher(Some(Arc::new(move |publication| {
            captured.lock().unwrap().push(publication.clone());
        })));
        let seq = boundary.current_commit_seq();
        let reply = worker
            .handle_ordered("controller", "C1", submit("heartbeat-control", &agent))
            .await
            .unwrap();
        assert!(matches!(reply.first(), Some(Frame::Submitted { .. })));
        assert_eq!(boundary.current_commit_seq(), seq + 1);
        {
            let publications = publications.lock().unwrap();
            let commits: Vec<_> = publications
                .iter()
                .filter_map(|p| match p {
                    Publication::Commit(record) => Some(record),
                    _ => None,
                })
                .collect();
            assert_eq!(commits.len(), 1);
            assert_eq!(commits[0].source, CommitSource::Peer);
            assert!(
                commits[0]
                    .changes
                    .iter()
                    .all(|c| c.store == CommitStore::Tasks)
            );
        }
        let error = worker
            .handle_ordered(
                "controller",
                "C1",
                Frame::Gap {
                    exec_key: "unexpected".into(),
                },
            )
            .await
            .unwrap_err();
        assert!(error.to_string().contains("unexpected controller frame"));
    }

    #[tokio::test]
    async fn ordered_ping_waits_for_the_held_operation() {
        let (_temp, worker, _agent) = fixture().await;
        let boundary = worker.ctx.engine.operation_boundary();
        let (entered, ready) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel();
        let held = {
            let boundary = boundary.clone();
            tokio::spawn(async move {
                boundary
                    .run(false, async {
                        entered.send(()).unwrap();
                        released.await.unwrap();
                    })
                    .await;
            })
        };
        ready.await.unwrap();
        let seq = boundary.current_commit_seq();
        let ping = worker.handle_ordered("controller", "C1", Frame::Ping);
        tokio::pin!(ping);
        let polled =
            std::future::poll_fn(|cx| std::task::Poll::Ready(ping.as_mut().poll(cx))).await;
        assert!(
            polled.is_pending(),
            "Ping answered while the permit was held"
        );
        release.send(()).unwrap();
        held.await.unwrap();
        assert!(matches!(ping.await.unwrap().as_slice(), [Frame::Pong]));
        assert_eq!(boundary.current_commit_seq(), seq);
    }

    fn submit(key: &str, agent: &str) -> Frame {
        Frame::Submit {
            exec_key: key.into(),
            agent_id: agent.into(),
            from: "lead".into(),
            prompt: "  exact\nprompt\n".into(),
            title: "delegated".into(),
            priority: 2,
            review_criteria: vec![],
            goal_id: None,
            execution_authority: None,
        }
    }

    async fn mirror(worker: &Worker, key: &str) -> Task {
        worker
            .ctx
            .engine
            .tasks
            .list(&TaskFilter::default())
            .await
            .unwrap()
            .into_iter()
            .find(|task| label(task, "exec:") == Some(key))
            .unwrap()
    }

    async fn terminal(worker: &Worker, key: &str, status: TaskStatus) -> (Task, Run) {
        let mut task = mirror(worker, key).await;
        task.status = status;
        task.proof = Some(TaskProof {
            agent_summary: Some("result".into()),
            files_changed: vec!["worker.txt".into()],
            ..Default::default()
        });
        worker.ctx.engine.tasks.save(&task).await.unwrap();
        let run = Run {
            id: format!("run_{key}"),
            task_id: task.id.clone(),
            agent_id: task.assignee.clone().unwrap(),
            attempt: 1,
            status: RunStatus::Succeeded,
            started_at: "now".into(),
            finished_at: Some("later".into()),
            workspace_path: "/worker".into(),
            prompt: "prompt".into(),
            pid: None,
            process_start: None,
            error: None,
            error_kind: None,
            tokens: Some(TokenUsage {
                input: 5,
                output: 2,
                total: 7,
                ..Default::default()
            }),
        };
        worker.ctx.engine.runs.save(&run).await.unwrap();
        (task, run)
    }

    #[test]
    fn session_busy_and_same_instance_takeover_preserve_new_generation() {
        let mut slot = SessionSlot::default();
        let (first, cancellation) = slot.claim("instance-1", "C1").unwrap();
        assert_eq!(slot.claim("instance-2", "C2").err().unwrap(), "C1");
        assert!(slot.is_current(first));
        let (second, _) = slot.claim("instance-1", "C1-restarted").unwrap();
        assert!(cancellation.is_stopping());
        assert!(!slot.is_current(first));
        assert!(slot.is_current(second));
    }

    /// An `Output` event carrying `len` bytes of text.
    fn sized_event(label: &str, len: usize) -> AgentEvent {
        AgentEvent::new(
            AgentEventKind::Output,
            label,
            serde_json::json!("x".repeat(len)),
        )
    }

    fn seqs(replay: &Replay) -> Vec<u64> {
        replay.events.iter().map(|(seq, _)| *seq).collect()
    }

    /// The ring's byte total is the sum of its entries' charges, whatever was
    /// evicted on the way, and never passes either limit.
    fn assert_ring_consistent(ring: &EventRing) {
        let charged: usize = ring.events.iter().map(|entry| entry.charge).sum();
        assert_eq!(ring.bytes, charged);
        assert!(ring.bytes <= RING_BYTES);
        assert!(ring.events.len() <= RING_CAPACITY);
    }

    #[test]
    fn ring_keeps_last_thousand_full_events_and_replays_strictly_after_sequence() {
        let mut ring = EventRing::default();
        let payload = "x".repeat(9000);
        for n in 0..1002 {
            let mut event = AgentEvent::new(
                AgentEventKind::Output,
                n.to_string(),
                serde_json::json!(payload),
            );
            event.tokens = Some(TokenUsage {
                total: 7,
                ..Default::default()
            });
            let (event, frame_len) = crate::codec::bounded_event_len("key", event).unwrap();
            assert_eq!(ring.push(event, frame_len), n + 1);
        }
        // 9 KiB events are well inside the byte budget, so the count binds.
        assert_eq!(ring.events.len(), 1000);
        assert_eq!(ring.events.front().unwrap().seq, 3);
        assert_ring_consistent(&ring);
        let replay = ring.after(1000);
        assert_eq!(seqs(&replay), [1001, 1002]);
        assert_eq!(replay.missed, 0);
        assert_eq!(replay.events[0].1.data.as_str(), Some(payload.as_str()));
        assert_eq!(replay.events[0].1.tokens.unwrap().total, 7);
        assert!(ring.after(1002).events.is_empty());
    }

    /// The arithmetic the budget's documentation states, checked here so the
    /// words cannot drift from the constants.
    #[test]
    fn ring_budget_arithmetic_matches_what_the_constants_document() {
        assert_eq!(RING_BYTES, 16_777_216);
        assert_eq!(RING_ENTRY_OVERHEAD, 512);
        // 1,000 entries of a 16 KiB frame (charged 16,896 B) do not fit.
        let charge = 16 * 1024 + RING_ENTRY_OVERHEAD;
        assert_eq!(charge, 16_896);
        assert_eq!(RING_CAPACITY * charge, 16_896_000);
        assert!(RING_CAPACITY * charge > RING_BYTES);
        // Only 992 do, and the 993rd is over by exactly the allowance.
        assert_eq!(992 * charge, 16_760_832);
        assert!(992 * charge <= RING_BYTES);
        assert_eq!(993 * charge, 16_777_728);
        assert_eq!(993 * charge - RING_BYTES, RING_ENTRY_OVERHEAD);
        let mut ring = EventRing::default();
        for _ in 0..992 {
            ring.push(sized_event("e", 1), 16 * 1024);
        }
        assert_eq!((ring.events.len(), ring.bytes), (992, 16_760_832));
        assert_eq!(ring.push(sized_event("e", 1), 16 * 1024), 993);
        assert_eq!(ring.events.len(), 992, "the 993rd evicts the oldest");
        assert_eq!(ring.events.front().unwrap().seq, 2);
        assert_ring_consistent(&ring);

        // The count binds at an average charge of 16,777 B or less.
        let mut ring = EventRing::default();
        for _ in 0..1001 {
            ring.push(sized_event("e", 1), 16_777 - RING_ENTRY_OVERHEAD);
        }
        assert_eq!(ring.events.len(), RING_CAPACITY);
        assert_eq!(ring.bytes, 16_777_000);
        // One byte more per entry and bytes bind first: 999 fit, not 1,000.
        let mut ring = EventRing::default();
        for _ in 0..1001 {
            ring.push(sized_event("e", 1), 16_778 - RING_ENTRY_OVERHEAD);
        }
        assert_eq!(ring.events.len(), 999);
        assert_ring_consistent(&ring);
        // Maximum frames: 15 fit, the 16th evicts one.
        let mut ring = EventRing::default();
        for _ in 0..16 {
            ring.push(sized_event("e", 1), crate::codec::MAX_FRAME_BYTES);
        }
        assert_eq!(ring.events.len(), 15);
    }

    /// The charge is the encoded frame plus the flat allowance, whatever the
    /// shape of `data`. It is not the decoded size: a parsed nested value
    /// occupies more than its text, so this accounting says nothing about it.
    #[test]
    fn ring_charges_encoded_frames_not_decoded_storage() {
        let shapes = [
            serde_json::json!(vec![serde_json::Value::Null; 1024]),
            serde_json::json!(
                (0..200)
                    .map(|n| serde_json::json!({"k": n}))
                    .collect::<Vec<_>>()
            ),
            serde_json::json!({"a": {"b": {"c": [[], [[]], {"d": "e"}]}}}),
        ];
        for data in shapes {
            let event = AgentEvent::new(AgentEventKind::Output, "now", data.clone());
            let (event, frame_len) = crate::codec::bounded_event_len("key", event).unwrap();
            let encoded = serde_json::to_vec(&Frame::Event {
                exec_key: "key".into(),
                seq: u64::MAX,
                event: event.clone(),
            })
            .unwrap()
            .len();
            assert_eq!(frame_len, encoded);
            let mut ring = EventRing::default();
            ring.push(event, frame_len);
            assert_eq!(ring.bytes, encoded + RING_ENTRY_OVERHEAD);
        }
        // Why the words matter: 1,024 nulls encode as 5,121 B, yet their
        // decoded slots alone are several times that.
        let slots = std::mem::size_of::<serde_json::Value>() * 1024;
        assert!(slots > 4 * (5121 + RING_ENTRY_OVERHEAD), "{slots}");
    }

    #[test]
    fn ring_count_eviction_reports_missed_events_and_leaves_bytes_consistent() {
        let mut ring = EventRing::default();
        for n in 0..1001u64 {
            assert_eq!(ring.push(sized_event("e", 1), 100), n + 1);
        }
        assert_eq!(ring.events.len(), RING_CAPACITY);
        assert_eq!(ring.bytes, RING_CAPACITY * (100 + RING_ENTRY_OVERHEAD));
        assert_ring_consistent(&ring);
        // Exactly one event (seq 1) is gone: asking from the start misses it,
        // asking from just after it misses nothing.
        let from_start = ring.after(0);
        assert_eq!((from_start.events.len(), from_start.missed), (1000, 1));
        assert_eq!(from_start.events[0].0, 2);
        let caught_up = ring.after(1);
        assert_eq!((caught_up.events.len(), caught_up.missed), (1000, 0));
    }

    #[test]
    fn ring_byte_budget_is_exact_at_the_boundary_and_evicts_one_over_it() {
        // Four entries that charge exactly a quarter of the budget each.
        let quarter = RING_BYTES / 4;
        let exact = quarter - RING_ENTRY_OVERHEAD;
        let mut ring = EventRing::default();
        for n in 1..=4u64 {
            assert_eq!(ring.push(sized_event("e", 1), exact), n);
        }
        assert_eq!(ring.bytes, RING_BYTES, "four exact entries fill the budget");
        assert_eq!(seqs(&ring.after(0)), [1, 2, 3, 4]);
        assert_eq!(ring.after(0).missed, 0);

        // One byte more per entry: the fourth no longer fits beside three,
        // so exactly the oldest goes, not the whole ring.
        let mut ring = EventRing::default();
        for n in 1..=4u64 {
            assert_eq!(ring.push(sized_event("e", 1), exact + 1), n);
        }
        assert_eq!(seqs(&ring.after(0)), [2, 3, 4]);
        assert_eq!(ring.after(0).missed, 1);
        assert_ring_consistent(&ring);

        // Over by one byte in total, not per entry, is already too much.
        let mut ring = EventRing::default();
        for _ in 0..3 {
            ring.push(sized_event("e", 1), exact);
        }
        assert_eq!(ring.push(sized_event("e", 1), exact + 1), 4);
        assert_eq!(seqs(&ring.after(0)), [2, 3, 4]);
        assert_eq!(ring.bytes, 3 * quarter + 1);

        // A fifth exact entry on a full exact ring evicts only the oldest.
        let mut ring = EventRing::default();
        for _ in 0..5 {
            ring.push(sized_event("e", 1), exact);
        }
        assert_eq!(seqs(&ring.after(0)), [2, 3, 4, 5]);
        assert_eq!(ring.bytes, RING_BYTES);
    }

    #[test]
    fn ring_mixed_sizes_evict_oldest_first_until_the_newest_fits() {
        let mut ring = EventRing::default();
        // 200 small entries, then frames of the largest admitted size.
        for _ in 0..200 {
            ring.push(sized_event("s", 1), 5_000);
        }
        let big = crate::codec::MAX_FRAME_BYTES;
        for _ in 0..14 {
            ring.push(sized_event("b", 1), big);
        }
        assert_ring_consistent(&ring);
        assert_eq!(ring.events.len(), 200 + 14, "everything still fits");
        // The 15th maximum frame forces small entries out, oldest first, only
        // as many as it takes; no large entry is evicted while a small one
        // remains.
        let before = ring.bytes;
        ring.push(sized_event("b", 1), big);
        assert_ring_consistent(&ring);
        let needed = before + big + RING_ENTRY_OVERHEAD - RING_BYTES;
        let evicted = needed.div_ceil(5_000 + RING_ENTRY_OVERHEAD);
        assert!(evicted > 0, "fixture sanity");
        let first = ring.events.front().unwrap().seq;
        assert_eq!(first, 1 + evicted as u64);
        assert!(first <= 200, "only small entries were evicted");
        assert_eq!(ring.after(0).missed, evicted as u64);
        // Maximum-size frames alone: as many as the budget holds, and the
        // newest is always among them.
        let mut ring = EventRing::default();
        for _ in 0..40 {
            ring.push(sized_event("b", 1), big);
        }
        let held = RING_BYTES / (big + RING_ENTRY_OVERHEAD);
        assert_eq!(ring.events.len(), held);
        assert!(held > 1, "the budget retains more than one maximum frame");
        assert_eq!(ring.events.back().unwrap().seq, 40);
        assert_eq!(ring.after(0).missed, 40 - held as u64);
        assert_ring_consistent(&ring);
    }

    #[test]
    fn ring_never_retains_an_entry_larger_than_the_budget_and_keeps_the_rest() {
        let mut ring = EventRing::default();
        ring.push(sized_event("a", 1), 1_000);
        ring.push(sized_event("b", 1), 1_000);
        let before = ring.bytes;
        // Unreachable for a frame the codec admitted; the ring still must not
        // empty itself for an entry that cannot stay.
        assert_eq!(ring.push(sized_event("huge", 1), RING_BYTES), 3);
        assert_eq!(ring.push(sized_event("huge", 1), usize::MAX), 4);
        assert_eq!(ring.bytes, before);
        let replay = ring.after(0);
        assert_eq!(seqs(&replay), [1, 2]);
        assert_eq!(replay.missed, 2);
        // The next normal event keeps counting from the spent sequence.
        assert_eq!(ring.push(sized_event("c", 1), 1_000), 5);
        assert_eq!(ring.after(2).missed, 2);
    }

    #[test]
    fn ring_replay_reports_gaps_for_every_reconnect_position() {
        let mut ring = EventRing::default();
        let quarter = RING_BYTES / 4 - RING_ENTRY_OVERHEAD + 1;
        for _ in 0..6 {
            ring.push(sized_event("e", 1), quarter);
        }
        // Three fit, so seqs 4..=6 remain and 1..=3 are gone.
        assert_eq!(seqs(&ring.after(0)), [4, 5, 6]);
        for (after, replayed, missed) in [
            (0, 3, 3),
            (2, 3, 1),
            (3, 3, 0),
            (4, 2, 0),
            (6, 0, 0),
            // A controller ahead of the worker, e.g. after a worker restart,
            // is not told it missed anything.
            (60, 0, 0),
        ] {
            let replay = ring.after(after);
            assert_eq!(
                (replay.events.len(), replay.missed),
                (replayed, missed),
                "after_seq {after}"
            );
        }
        // An entry that could not stay leaves a hole inside the replay, not
        // only at its front, and it is counted.
        let mut ring = EventRing::default();
        for _ in 0..3 {
            ring.push(sized_event("e", 1), 10);
        }
        ring.push(sized_event("e", 1), RING_BYTES);
        assert_eq!(ring.push(sized_event("e", 1), 10), 5);
        let replay = ring.after(1);
        assert_eq!((seqs(&replay), replay.missed), (vec![2, 3, 5], 1));
    }

    /// Feed every replayed `event` frame to a controller's hub, as the link's
    /// frame handler does, and return what its caller then sees: `E<seq>` for
    /// worker progress (the event label is its sequence number), `H<n>` for a
    /// notice that `n` events are missing.
    async fn caller_view(
        hub: &crate::link::LinkHub,
        handle: &mut orch_core::remote::RemoteExecuteHandle,
        frames: &[Frame],
    ) -> Vec<String> {
        use futures::StreamExt;
        for frame in frames {
            if let Frame::Event { seq, event, .. } = frame {
                hub.event("w1", "key", *seq, event.clone());
            }
        }
        let mut seen = Vec::new();
        while let Ok(Some(event)) =
            tokio::time::timeout(Duration::from_millis(5), handle.events.next()).await
        {
            seen.push(match event {
                orch_core::remote::RemoteRunEvent::Event(event) => {
                    format!("E{}", event.data["text"].as_str().unwrap())
                }
                orch_core::remote::RemoteRunEvent::Hint(event) => {
                    format!("H{}", event.data["missing_events"])
                }
                other => panic!("unexpected {other:?}"),
            });
        }
        seen
    }

    #[tokio::test]
    async fn a_reconnecting_controller_caller_learns_of_events_the_ring_dropped() {
        use orch_core::remote::RemoteBridge;
        let (_temp, worker, agent) = fixture().await;
        worker
            .handle("controller", "C", submit("key", &agent))
            .await
            .unwrap();
        let task = mirror(&worker, "key").await;
        let hub =
            crate::link::LinkHub::new(Arc::new(orch_core::test_support::FakeMessageStore::new()));
        let mut handle = hub
            .submit(orch_core::remote::RemoteSubmit {
                alias: "w1".into(),
                exec_key: "key".into(),
                agent_id: "a".into(),
                from: "cli".into(),
                prompt: "p".into(),
                title: "t".into(),
                priority: 2,
                review_criteria: vec![],
                goal_id: None,
            })
            .unwrap();
        // The text of each event is its own sequence number, behind a payload
        // that makes 30 of them overrun the byte budget.
        let labelled = |n: u64| {
            AgentEvent::new(
                AgentEventKind::Output,
                "now",
                serde_json::json!({"text": n.to_string(), "pad": "x".repeat(1000 * 1024)}),
            )
        };
        for n in 1..=30 {
            worker.record(&task.id, "run", &labelled(n));
        }
        let attach = |after_seq| Frame::Attach {
            exec_key: "key".into(),
            after_seq,
            authority_challenge: None,
        };
        let replay = |after_seq| {
            let worker = worker.clone();
            async move {
                worker
                    .handle("controller", "C", attach(after_seq))
                    .await
                    .unwrap()
            }
        };
        let first = match &replay(0).await[0] {
            Frame::Event { seq, .. } => *seq,
            other => panic!("expected a replayed event, got {other:?}"),
        };
        assert!(first > 4, "the byte budget dropped the oldest events");

        // Live, the controller received events 1 to 3 and then lost the link.
        let live: Vec<Frame> = (1..=3)
            .map(|n| Frame::Event {
                exec_key: "key".into(),
                seq: n,
                event: labelled(n),
            })
            .collect();
        assert_eq!(
            caller_view(&hub, &mut handle, &live).await,
            ["E1", "E2", "E3"]
        );

        // Reattaching from 3: the caller is told, once, how many events it
        // missed, before the first one it gets, and then sees a contiguous
        // stream up to the newest event.
        let missing = first - 4;
        let expected: Vec<String> = std::iter::once(format!("H{missing}"))
            .chain((first..=30).map(|n| format!("E{n}")))
            .collect();
        assert_eq!(
            caller_view(&hub, &mut handle, &replay(3).await).await,
            expected
        );

        // A second reconnect right away replays only what is held, all of it
        // already seen: no duplicates and no new notice. Live events go on.
        assert_eq!(
            caller_view(&hub, &mut handle, &replay(30).await).await,
            [] as [String; 0]
        );
        let held = replay(first - 1).await;
        assert_eq!(
            caller_view(&hub, &mut handle, &held).await,
            [] as [String; 0]
        );
        worker.record(&task.id, "run", &labelled(31));
        let after = replay(30).await;
        assert_eq!(caller_view(&hub, &mut handle, &after).await, ["E31"]);
    }

    #[tokio::test]
    async fn an_event_with_no_valid_frame_is_not_admitted_and_its_number_is_spent() {
        let (_temp, worker, agent) = fixture().await;
        worker
            .handle("controller", "C", submit("key", &agent))
            .await
            .unwrap();
        let task = mirror(&worker, "key").await;
        let mut events = worker.events.subscribe();
        // Truncating `data` cannot save an envelope that is oversize itself.
        let mut unframeable = sized_event("1", 10);
        unframeable.timestamp = "t".repeat(crate::codec::MAX_FRAME_BYTES);
        worker.record(&task.id, "run", &unframeable);
        worker.record(&task.id, "run", &sized_event("2", 10));
        let attach = Frame::Attach {
            exec_key: "key".into(),
            after_seq: 0,
            authority_challenge: None,
        };
        let replay = worker.handle("controller", "C", attach).await.unwrap();
        // Only the second event is replayed, under its own number: the first
        // was charged and retained nowhere, and its number is not reused.
        assert!(
            matches!(
                replay.as_slice(),
                [Frame::Event { seq: 2, .. }, Frame::Gap { .. }]
            ),
            "{replay:?}"
        );
        let ring_bytes = {
            let tap = worker.tap.lock().unwrap();
            let ring = &tap.rings["key"];
            assert_ring_consistent(ring);
            ring.bytes
        };
        assert!(ring_bytes < 2048, "{ring_bytes}");
        // Nothing was sent live for the first either.
        let (_, live) = events.recv().await.unwrap();
        assert!(matches!(live, Frame::Event { seq: 2, .. }), "{live:?}");
    }

    #[tokio::test]
    async fn attach_after_byte_eviction_replays_a_bounded_tail_then_the_unchanged_gap() {
        let (_temp, worker, agent) = fixture().await;
        worker
            .handle("controller", "C", submit("key", &agent))
            .await
            .unwrap();
        let task = mirror(&worker, "key").await;
        // 20 events of about 900 KiB, each under the 1 MiB frame limit, 18 MB
        // in all: more than the budget, far fewer than the count limit.
        let payload = 900 * 1024;
        for n in 0..20 {
            worker.record(&task.id, "run", &sized_event(&n.to_string(), payload));
        }
        let attach = |after_seq| Frame::Attach {
            exec_key: "key".into(),
            after_seq,
            authority_challenge: None,
        };
        let replay = worker.handle("controller", "C", attach(0)).await.unwrap();
        let (gap, events) = replay.split_last().unwrap();
        assert!(
            matches!(gap, Frame::Gap { .. }),
            "the replay still ends in Gap"
        );
        let held = RING_BYTES / (payload + RING_ENTRY_OVERHEAD + 128);
        assert!((10..20).contains(&held), "fixture sanity");
        let replayed: Vec<u64> = events
            .iter()
            .map(|frame| match frame {
                Frame::Event { seq, .. } => *seq,
                other => panic!("unexpected replay frame {other:?}"),
            })
            .collect();
        // Contiguous up to the newest event, starting past the evicted prefix.
        let first = replayed[0];
        assert!(first > 1, "the oldest events were evicted by bytes");
        assert_eq!(replayed, (first..=20).collect::<Vec<_>>());
        assert!(replayed.len() < 20);
        let total: usize = events
            .iter()
            .map(|frame| {
                assert!(crate::codec::fits(frame), "a replayed frame fits the wire");
                serde_json::to_vec(frame).unwrap().len() + RING_ENTRY_OVERHEAD
            })
            .sum();
        assert!(total <= RING_BYTES, "{total} bytes charged");
        // A reconnect that already holds everything from `first - 1` sees no
        // discontinuity; one that stopped earlier sees the jump to `first`.
        let caught_up = worker
            .handle("controller", "C", attach(first - 1))
            .await
            .unwrap();
        assert_eq!(caught_up.len(), replayed.len() + 1);
        let behind = worker
            .handle("controller", "C", attach(first - 3))
            .await
            .unwrap();
        assert!(matches!(&behind[0], Frame::Event { seq, .. } if *seq == first));
        // Live recording keeps counting without a reset.
        worker.record(&task.id, "run", &sized_event("21", 10));
        let after = worker.handle("controller", "C", attach(20)).await.unwrap();
        assert!(matches!(
            after.as_slice(),
            [Frame::Event { seq: 21, .. }, Frame::Gap { .. }]
        ));
    }

    #[tokio::test]
    async fn inbound_alias_collision_gets_error_and_cannot_receive_queued_messages() {
        let (_temp, worker, _agent) = fixture().await;
        worker
            .ctx
            .store
            .add(orch_domain::RemoteConfig {
                alias: "w1".into(),
                addr: "127.0.0.1:1".into(),
                added_at: "now".into(),
            })
            .await
            .unwrap();
        let message = orch_domain::Message {
            id: "msg_collision".into(),
            channel: orch_domain::MessageChannel::Direct,
            from_agent_id: "local".into(),
            to_agent_id: Some("agt_remote@w1".into()),
            subject: "private".into(),
            body: "must not leak".into(),
            reply_to: None,
            created_at: "now".into(),
            expires_at: None,
            status: orch_domain::MessageStatus::Pending,
            delivered_at: None,
            team_id: None,
        };
        worker.ctx.engine.messages.save(&message).await.unwrap();
        let mut events = worker.ctx.engine.events.subscribe();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_worker = worker.clone();
        let mut server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            server_worker.connection(socket, "test").await.unwrap();
        });
        let mut socket = TcpStream::connect(addr).await.unwrap();
        write_frame(
            &mut socket,
            &Frame::Hello {
                proto: PROTOCOL,
                instance_id: "impostor".into(),
                name: "w1".into(),
                os: "test".into(),
                agents: vec![],
                version: None,
                execution_authority: None,
            },
        )
        .await
        .unwrap();
        let mut reader = BufReader::new(socket);
        let first = timeout(Duration::from_secs(5), read_frame(&mut reader))
            .await
            .unwrap()
            .unwrap();
        if !matches!(&first, Some(Frame::Error { msg }) if msg.contains("outbound alias")) {
            server.abort();
            let _ = server.await;
            panic!("expected collision error, got {first:?}");
        }
        let completed = timeout(Duration::from_secs(5), &mut server).await;
        if completed.is_err() {
            server.abort();
            let _ = server.await;
        }
        assert!(matches!(completed, Ok(Ok(()))));
        assert!(
            timeout(Duration::from_secs(5), read_frame(&mut reader))
                .await
                .unwrap()
                .unwrap()
                .is_none()
        );
        assert!(worker.session.lock().await.controller.is_none());
        assert!(worker.ctx.store.read_inbound().await.unwrap().is_none());
        assert_eq!(
            worker
                .ctx
                .engine
                .messages
                .get(&message.id)
                .await
                .unwrap()
                .unwrap()
                .status,
            orch_domain::MessageStatus::Pending
        );
        assert!(
            matches!(timeout(Duration::from_secs(5), events.recv()).await.unwrap().unwrap().as_ref(), orch_domain::OrchestratorEvent::OrchestratorError { error, fatal: false, .. } if error.contains("outbound alias"))
        );
    }

    #[tokio::test]
    async fn protocol_mismatch_gets_error_then_eof() {
        let (_temp, worker, _agent) = fixture().await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_worker = worker.clone();
        let server = tokio::spawn(async move {
            server_worker.listen(listener).await.unwrap();
        });
        let mut socket = TcpStream::connect(addr).await.unwrap();
        write_frame(
            &mut socket,
            &Frame::Hello {
                proto: 99,
                instance_id: "controller".into(),
                name: "C".into(),
                os: "test".into(),
                agents: vec![],
                version: None,
                execution_authority: None,
            },
        )
        .await
        .unwrap();
        let mut reader = BufReader::new(socket);
        assert!(matches!(
            timeout(Duration::from_secs(2), read_frame(&mut reader))
                .await
                .unwrap()
                .unwrap(),
            Some(Frame::Error { .. })
        ));
        assert!(
            timeout(Duration::from_secs(2), read_frame(&mut reader))
                .await
                .unwrap()
                .unwrap()
                .is_none()
        );
        assert!(worker.session.lock().await.controller.is_none());
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn live_session_rejects_other_identity_but_same_identity_takes_over() {
        let (_temp, worker, _agent) = fixture().await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_worker = worker.clone();
        let server = tokio::spawn(async move {
            server_worker.listen(listener).await.unwrap();
        });
        async fn hello(addr: std::net::SocketAddr, id: &str, name: &str) -> BufReader<TcpStream> {
            let mut socket = TcpStream::connect(addr).await.unwrap();
            write_frame(
                &mut socket,
                &Frame::Hello {
                    proto: PROTOCOL,
                    instance_id: id.into(),
                    name: name.into(),
                    os: "test".into(),
                    agents: vec![],
                    version: None,
                    execution_authority: None,
                },
            )
            .await
            .unwrap();
            BufReader::new(socket)
        }
        async fn next(reader: &mut BufReader<TcpStream>) -> Option<Frame> {
            let began = std::time::Instant::now();
            let frame = timeout(HANG_LIMIT, read_frame(reader))
                .await
                .unwrap()
                .unwrap();
            // Takeover and refusal must close the socket themselves.
            assert!(
                frame.is_some() || began.elapsed() < CLOSE_LIMIT,
                "closed only after {:?}",
                began.elapsed()
            );
            frame
        }
        let mut first = hello(addr, "controller", "C").await;
        assert!(matches!(
            next(&mut first).await,
            Some(Frame::Welcome { .. })
        ));
        assert!(matches!(next(&mut first).await, Some(Frame::Agents { .. })));
        let mut other = hello(addr, "other", "C2").await;
        assert!(
            matches!(next(&mut other).await, Some(Frame::Busy { controller }) if controller == "C")
        );
        assert!(next(&mut other).await.is_none());
        let mut replacement = hello(addr, "controller", "C-restarted").await;
        assert!(matches!(
            next(&mut replacement).await,
            Some(Frame::Welcome { .. })
        ));
        assert!(matches!(
            next(&mut replacement).await,
            Some(Frame::Agents { .. })
        ));
        assert!(next(&mut first).await.is_none());
        write_frame(replacement.get_mut(), &Frame::Sync { active: vec![] })
            .await
            .unwrap();
        assert!(matches!(
            next(&mut replacement).await,
            Some(Frame::SyncState { .. })
        ));
        let status: serde_json::Value = serde_json::from_slice(
            &tokio::fs::read(worker.ctx.engine.paths.remotes_dir().join("_listener.json"))
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(status["controller_name"], "C-restarted");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let listener = worker.ctx.engine.paths.remotes_dir().join("_listener.json");
            let mode = std::fs::metadata(&listener).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "_listener.json must be owner-only (F7)");
        }
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn submit_is_idempotent_and_preserves_mirror_contract() {
        let (_temp, worker, agent) = fixture().await;
        for _ in 0..2 {
            worker
                .handle("controller", "C", submit("key", &agent))
                .await
                .unwrap();
        }
        let tasks = worker.mirrors("controller").await.unwrap();
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].description, "  exact\nprompt\n");
        assert_eq!(tasks[0].assignee.as_deref(), Some(agent.as_str()));
        assert_eq!(tasks[0].max_attempts, 1);
        for expected in [
            "remote:C",
            "remote-ctl:controller",
            "exec:key",
            "remote-from:lead",
        ] {
            assert!(tasks[0].labels.iter().any(|label| label == expected));
        }
        let replies = worker
            .handle("other-controller", "other", submit("key", &agent))
            .await
            .unwrap();
        assert!(matches!(&replies[0], Frame::Rejected { .. }));
        assert_eq!(
            worker
                .ctx
                .engine
                .tasks
                .list(&TaskFilter::default())
                .await
                .unwrap()
                .len(),
            1
        );
    }

    /// Configures the fixture agent with `policy` and a bounded shell run, then
    /// submits `key` from a remote controller.
    async fn submit_with_policy(
        temp: &tempfile::TempDir,
        worker: &Worker,
        agent_id: &str,
        policy: orch_domain::ApprovalPolicy,
    ) -> Vec<Frame> {
        let mut agent = worker
            .ctx
            .engine
            .agents
            .get(agent_id)
            .await
            .unwrap()
            .unwrap();
        agent.config.approval_policy = Some(policy);
        agent.config.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
        agent.config.timeout_ms = Some(5_000);
        agent.config.env =
            Some(std::iter::once(("HOME".into(), temp.path().to_str().unwrap().into())).collect());
        worker.ctx.engine.agents.save(&agent).await.unwrap();
        worker
            .handle("controller", "C", submit("key", agent_id))
            .await
            .unwrap()
    }

    /// Dispatch every ready task once (`orch run --all`) and the mirror by id
    /// (`orch run <id>`), then wait for whatever started to be collected.
    ///
    /// The collectors are drained between the two calls: `daemon_tick` returns as
    /// soon as the child is spawned, and until its collector clears
    /// `state.running`, `daemon_launch_task` on the same id is `TaskAlreadyRunning` —
    /// correct for the CLI, a race here. It lost reliably on Linux CI.
    async fn dispatch_mirror(worker: &Worker, task_id: &str) {
        timeout(Duration::from_secs(30), async {
            worker.ctx.engine.orchestrator.enable_daemon_mode();
            worker.ctx.engine.orchestrator.daemon_tick(true).await?;
            worker.ctx.engine.orchestrator.wait_for_collectors().await;
            worker
                .ctx
                .engine
                .orchestrator
                .daemon_launch_task(task_id)
                .await?;
            worker.ctx.engine.orchestrator.wait_for_collectors().await;
            Result::<()>::Ok(())
        })
        .await
        .expect("bounded dispatch")
        .unwrap();
    }

    async fn assert_succeeded_and_reported(worker: &Worker) {
        let completed = mirror(worker, "key").await;
        assert_eq!(completed.status, TaskStatus::Done);
        let runs = worker
            .ctx
            .engine
            .runs
            .list_for_task(&completed.id)
            .await
            .unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].status, RunStatus::Succeeded);
        // The controller receives the outcome on its next update.
        let frames = worker.updates("controller", &mut HashMap::new()).await;
        assert!(
            frames.iter().any(|frame| matches!(
                frame,
                Frame::Finished {
                    exec_key,
                    outcome: RemoteOutcome::Succeeded { .. },
                } if exec_key == "key"
            )),
            "{frames:?}"
        );
    }

    #[tokio::test]
    async fn mirror_for_auto_policy_agent_runs_without_owner_approval() {
        let (temp, worker, agent_id) = fixture().await;
        let replies =
            submit_with_policy(&temp, &worker, &agent_id, orch_domain::ApprovalPolicy::Auto).await;
        assert!(matches!(&replies[0], Frame::Submitted { .. }));
        let task = mirror(&worker, "key").await;
        assert!(!task.awaits_approval());
        assert!(task.review_criteria.as_ref().unwrap().is_empty());

        dispatch_mirror(&worker, &task.id).await;
        worker.ctx.engine.orchestrator.daemon_stop().await.unwrap();
        assert_succeeded_and_reported(&worker).await;
    }

    /// Security F4: a peer cannot make a `suggest`/`manual` agent run
    /// unattended. The mirror is held (reported to the controller as queued,
    /// never running) until the worker owner approves it; it then runs once
    /// and its outcome reaches the controller.
    async fn mirror_waits_for_owner_approval(policy: orch_domain::ApprovalPolicy) {
        let (temp, worker, agent_id) = fixture().await;
        let replies = submit_with_policy(&temp, &worker, &agent_id, policy).await;
        let Frame::Submitted { worker_task_id, .. } = &replies[0] else {
            panic!("{replies:?}")
        };
        let task = mirror(&worker, "key").await;
        assert_eq!(worker_task_id, &task.id);
        assert!(task.awaits_approval(), "{:?}", task.labels);
        // The controller can only name the command its owner has to run here
        // if this frame carries both the reason and the mirror's id.
        let Frame::State {
            state,
            reason,
            worker_task_id,
            ..
        } = &replies[1]
        else {
            panic!("{replies:?}")
        };
        assert_eq!(state, "queued");
        assert_eq!(worker_task_id.as_deref(), Some(task.id.as_str()));
        assert_eq!(
            reason.as_deref(),
            Some(
                format!(
                    "{AWAITING_APPROVAL_REASON} run `orch task approve {}` on this worker",
                    task.id
                )
                .as_str()
            )
        );
        // And so does every later sync of the same key.
        let item = worker.item("key", Some(&task)).await;
        assert_eq!(
            (
                item.state.as_str(),
                item.reason.as_deref(),
                item.worker_task_id.as_deref()
            ),
            ("queued", reason.as_deref(), Some(task.id.as_str()))
        );

        dispatch_mirror(&worker, &task.id).await;
        let held = mirror(&worker, "key").await;
        assert_eq!(held.status, TaskStatus::Todo);
        assert!(
            worker
                .ctx
                .engine
                .runs
                .list_for_task(&held.id)
                .await
                .unwrap()
                .is_empty(),
            "held mirror must not execute"
        );
        let item = worker.item("key", Some(&held)).await;
        assert_eq!((item.state.as_str(), item.outcome), ("queued", None));

        // `orch task approve <id>` on the worker.
        worker
            .ctx
            .engine
            .task_service
            .approve(&task.id)
            .await
            .unwrap();
        dispatch_mirror(&worker, &task.id).await;
        worker.ctx.engine.orchestrator.daemon_stop().await.unwrap();
        assert_succeeded_and_reported(&worker).await;
    }

    #[tokio::test]
    async fn mirror_for_suggest_policy_agent_waits_for_owner_approval() {
        mirror_waits_for_owner_approval(orch_domain::ApprovalPolicy::Suggest).await;
    }

    #[tokio::test]
    async fn mirror_for_manual_policy_agent_waits_for_owner_approval() {
        mirror_waits_for_owner_approval(orch_domain::ApprovalPolicy::Manual).await;
    }

    #[tokio::test]
    async fn submit_rejects_overlay_unknown_disabled_and_invalid_priority() {
        let (_temp, worker, agent) = fixture().await;
        for invalid in ["missing", "worker@nested"] {
            assert!(matches!(
                &worker
                    .handle("controller", "C", submit("key", invalid))
                    .await
                    .unwrap()[0],
                Frame::Rejected { .. }
            ));
        }
        let mut request = submit("priority", &agent);
        if let Frame::Submit { priority, .. } = &mut request {
            *priority = 5;
        }
        assert!(matches!(
            &worker.handle("controller", "C", request).await.unwrap()[0],
            Frame::Rejected { .. }
        ));
        let mut disabled = worker.ctx.engine.agents.get(&agent).await.unwrap().unwrap();
        disabled.status = AgentStatus::Disabled;
        worker.ctx.engine.agents.save(&disabled).await.unwrap();
        assert!(matches!(
            &worker
                .handle("controller", "C", submit("disabled", &agent))
                .await
                .unwrap()[0],
            Frame::Rejected { .. }
        ));
        assert!(
            worker
                .ctx
                .engine
                .tasks
                .list(&TaskFilter::default())
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn sync_cancels_only_untracked_work_for_that_controller_and_reports_unknown() {
        let (_temp, worker, agent) = fixture().await;
        worker
            .handle("controller", "C", submit("tracked", &agent))
            .await
            .unwrap();
        worker
            .handle("controller", "C", submit("abandoned", &agent))
            .await
            .unwrap();
        worker
            .handle("other", "C2", submit("foreign", &agent))
            .await
            .unwrap();
        let frames = worker
            .handle(
                "controller",
                "C",
                Frame::Sync {
                    active: vec!["tracked".into(), "missing".into()],
                },
            )
            .await
            .unwrap();
        let Frame::SyncState { items } = &frames[0] else {
            panic!("sync state expected")
        };
        assert_eq!(items[0].state, "queued");
        assert_eq!(items[1].state, "unknown");
        assert_eq!(mirror(&worker, "tracked").await.status, TaskStatus::Todo);
        let abandoned = mirror(&worker, "abandoned").await;
        assert_eq!(abandoned.status, TaskStatus::Cancelled);
        // The live incident: a mirror found `cancelled` with no feedback and
        // no log line could not be attributed to any path afterwards.
        assert_eq!(
            abandoned.feedback.as_deref(),
            Some(
                "orphaned remote mirror: controller controller no longer tracks execution abandoned"
            )
        );
        assert_eq!(mirror(&worker, "foreign").await.status, TaskStatus::Todo);
        assert!(matches!(
            &worker
                .handle(
                    "controller",
                    "C",
                    Frame::Cancel {
                        exec_key: "missing".into()
                    }
                )
                .await
                .unwrap()[0],
            Frame::CancelAck { .. }
        ));
        // An explicit cancel says so on the mirror as well.
        assert!(matches!(
            &worker
                .handle(
                    "controller",
                    "C",
                    Frame::Cancel {
                        exec_key: "tracked".into()
                    }
                )
                .await
                .unwrap()[0],
            Frame::CancelAck { .. }
        ));
        let cancelled = mirror(&worker, "tracked").await;
        assert_eq!(cancelled.status, TaskStatus::Cancelled);
        assert_eq!(
            cancelled.feedback.as_deref(),
            Some("cancelled by controller C")
        );
        // A key no `Submit` would have accepted is not even recorded.
        assert!(
            worker
                .handle(
                    "controller",
                    "C",
                    Frame::Cancel {
                        exec_key: "x".repeat(257)
                    }
                )
                .await
                .unwrap()
                .is_empty()
        );
        assert!(worker.faults().unapplied_cancels.is_empty());
    }

    #[tokio::test]
    async fn settled_mirror_forwards_its_pending_output_before_the_outcome() {
        let (_temp, worker, agent) = fixture().await;
        worker
            .handle("controller", "C", submit("key", &agent))
            .await
            .unwrap();
        let task = mirror(&worker, "key").await;
        let mut live = LiveOutput::new(worker.events.subscribe());
        worker.record(&task.id, "run", &sized_event("first", 1));
        worker.record(&task.id, "run", &sized_event("last", 1));
        terminal(&worker, "key", TaskStatus::Done).await;

        // The tick sees completion before the session reads either live event.
        let updates = worker.updates("controller", &mut HashMap::new()).await;
        assert!(matches!(updates.as_slice(), [Frame::Finished { .. }]));
        let listener = Listener::legacy(worker.clone());
        let mut wire = Vec::new();
        listener
            .write_replies(&mut wire, "controller", Some(&mut live), updates)
            .await
            .unwrap();
        let mut read = wire.as_slice();
        for expected in 1..=2 {
            assert!(matches!(
                read_frame(&mut read).await.unwrap(),
                Some(Frame::Event { exec_key, seq, .. }) if exec_key == "key" && seq == expected
            ));
        }
        assert!(matches!(
            read_frame(&mut read).await.unwrap(),
            Some(Frame::Finished { exec_key, .. }) if exec_key == "key"
        ));
        assert!(read.is_empty());

        worker
            .handle(
                "controller",
                "C",
                Frame::FinishedAck {
                    exec_key: "key".into(),
                },
            )
            .await
            .unwrap();
        assert!(
            worker
                .updates("controller", &mut HashMap::new())
                .await
                .is_empty()
        );
        assert!(matches!(
            live.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn lagged_receiver_forwards_its_surviving_events_before_the_outcome() {
        let (_temp, worker, agent) = fixture().await;
        worker
            .handle("controller", "C", submit("key", &agent))
            .await
            .unwrap();
        let task = mirror(&worker, "key").await;
        let mut live = LiveOutput::new(worker.events.subscribe());
        let capacity = RING_CAPACITY.next_power_of_two();
        for _ in 0..=capacity {
            worker.record(&task.id, "run", &sized_event("output", 1));
        }
        terminal(&worker, "key", TaskStatus::Done).await;

        let updates = worker.updates("controller", &mut HashMap::new()).await;
        let listener = Listener::legacy(worker);
        let mut wire = Vec::new();
        listener
            .write_replies(&mut wire, "controller", Some(&mut live), updates)
            .await
            .unwrap();
        let mut read = wire.as_slice();
        // Live broadcast retains more entries than the per-run Attach ring.
        // Event 1 was lost to broadcast lag and must stay lost.
        for expected in 2..=(capacity as u64 + 1) {
            assert!(
                matches!(
                    read_frame(&mut read).await.unwrap(),
                    Some(Frame::Event { exec_key, seq, .. }) if exec_key == "key" && seq == expected
                ),
                "missing live event {expected}"
            );
        }
        assert!(matches!(
            read_frame(&mut read).await.unwrap(),
            Some(Frame::Finished { .. })
        ));
        assert!(read.is_empty());
    }

    #[tokio::test]
    async fn terminal_drain_skips_foreign_events_and_keeps_its_own_live_suffix() {
        let (_temp, worker, agent) = fixture().await;
        for (owner, name, key) in [("controller", "C", "key"), ("other", "D", "foreign")] {
            worker
                .handle(owner, name, submit(key, &agent))
                .await
                .unwrap();
        }
        let mut live = LiveOutput::new(worker.events.subscribe());
        let task = mirror(&worker, "key").await;
        worker.record(&task.id, "run", &sized_event("lost", 1));
        let foreign = mirror(&worker, "foreign").await;
        for _ in 0..RING_CAPACITY.next_power_of_two() {
            worker.record(&foreign.id, "run", &sized_event("foreign", 1));
        }
        worker.record(&task.id, "run", &sized_event("retained", 1));
        terminal(&worker, "key", TaskStatus::Done).await;

        let updates = worker.updates("controller", &mut HashMap::new()).await;
        let listener = Listener::legacy(worker);
        let mut wire = Vec::new();
        listener
            .write_replies(&mut wire, "controller", Some(&mut live), updates)
            .await
            .unwrap();
        let mut read = wire.as_slice();
        assert!(matches!(
            read_frame(&mut read).await.unwrap(),
            Some(Frame::Event { exec_key, seq: 2, .. }) if exec_key == "key"
        ));
        assert!(matches!(
            read_frame(&mut read).await.unwrap(),
            Some(Frame::Finished { .. })
        ));
        assert!(read.is_empty());
    }

    #[tokio::test]
    async fn output_arriving_during_terminal_drain_waits_for_normal_delivery() {
        use tokio::io::AsyncBufReadExt;
        let (_temp, worker, agent) = fixture().await;
        for key in ["key", "sibling"] {
            worker
                .handle("controller", "C", submit(key, &agent))
                .await
                .unwrap();
        }
        let mut live = LiveOutput::new(worker.events.subscribe());
        let task = mirror(&worker, "key").await;
        let sibling = mirror(&worker, "sibling").await;
        worker.record(&task.id, "run", &sized_event("queued", 1));
        terminal(&worker, "key", TaskStatus::Done).await;
        let mut updates = worker.updates("controller", &mut HashMap::new()).await;
        updates.retain(|frame| matches!(frame, Frame::Finished { .. }));
        assert_eq!(updates.len(), 1);

        let listener = Listener::legacy(worker.clone());
        let (mut write, read) = tokio::io::duplex(1);
        let mut read = BufReader::new(read);
        let send = async {
            listener
                .write_replies(&mut write, "controller", Some(&mut live), updates)
                .await
                .unwrap();
            drop(write);
        };
        // Backpressure holds the first write until the reader consumes it.
        // Publish another event before the writer can poll the receiver again.
        let receive = async {
            assert_eq!(read.fill_buf().await.unwrap().len(), 1);
            worker.record(&sibling.id, "run", &sized_event("later", 1));
            let mut frames = Vec::new();
            while let Some(frame) = read_frame(&mut read).await.unwrap() {
                frames.push(frame);
            }
            frames
        };
        let ((), frames) = tokio::join!(send, receive);
        assert!(matches!(
            frames.as_slice(),
            [Frame::Event { exec_key, .. }, Frame::Finished { exec_key: finished, .. }]
                if exec_key == "key" && finished == "key"
        ));
        assert!(matches!(
            live.try_recv(),
            Ok((_, Frame::Event { exec_key, .. })) if exec_key == "sibling"
        ));
    }

    #[tokio::test]
    async fn terminal_attach_reply_keeps_gap_then_drains_live_output_before_outcome() {
        use crate::protocol::ExecutionObservation;
        let (_temp, worker, agent) = fixture().await;
        worker
            .handle("controller", "C", submit("key", &agent))
            .await
            .unwrap();
        let mut live = LiveOutput::new(worker.events.subscribe());
        let task = mirror(&worker, "key").await;
        worker.record(&task.id, "run", &sized_event("queued", 1));
        terminal(&worker, "key", TaskStatus::Done).await;
        let replies = worker
            .handle(
                "controller",
                "C",
                Frame::Attach {
                    exec_key: "key".into(),
                    after_seq: 1,
                    authority_challenge: Some(ExecutionObservation {
                        session: format!("worker-instance:{}", "s".repeat(32)),
                        nonce: "n".repeat(32),
                    }),
                },
            )
            .await
            .unwrap();
        let listener = Listener::legacy(worker);
        let mut wire = Vec::new();
        listener
            .write_replies(&mut wire, "controller", Some(&mut live), replies)
            .await
            .unwrap();
        let mut read = wire.as_slice();
        assert!(matches!(
            read_frame(&mut read).await.unwrap(),
            Some(Frame::Gap { .. })
        ));
        assert!(matches!(
            read_frame(&mut read).await.unwrap(),
            Some(Frame::Event { seq: 1, .. })
        ));
        assert!(matches!(
            read_frame(&mut read).await.unwrap(),
            Some(Frame::SyncState { items }) if items.len() == 1 && items[0].outcome.is_some()
        ));
        assert!(read.is_empty());
    }

    /// Block the first write of each live event on a test-controlled permit.
    struct SlowEventWriter {
        wire: tokio::io::WriteHalf<tokio::io::DuplexStream>,
        attempts: mpsc::UnboundedSender<()>,
        permits: mpsc::UnboundedReceiver<()>,
        reported: bool,
    }

    impl AsyncWrite for SlowEventWriter {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut PollContext<'_>,
            bytes: &[u8],
        ) -> Poll<io::Result<usize>> {
            if bytes.starts_with(br#"{"t":"event","#) {
                if !self.reported {
                    self.attempts.send(()).unwrap();
                    self.reported = true;
                }
                match self.permits.poll_recv(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(None) => return Poll::Ready(Err(io::Error::other("test ended"))),
                    Poll::Ready(Some(())) => self.reported = false,
                }
            }
            Pin::new(&mut self.wire).poll_write(cx, bytes)
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut PollContext<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.wire).poll_flush(cx)
        }

        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut PollContext<'_>,
        ) -> Poll<io::Result<()>> {
            Pin::new(&mut self.wire).poll_shutdown(cx)
        }
    }

    struct BlockedDrain {
        _temp: tempfile::TempDir,
        listener: Arc<Listener>,
        old: BufReader<tokio::io::DuplexStream>,
        session: AbortOnDrop,
        attempts: mpsc::UnboundedReceiver<()>,
        permits: mpsc::UnboundedSender<()>,
    }

    async fn connect_drain_controller(stream: &mut BufReader<tokio::io::DuplexStream>) {
        write_frame(
            stream.get_mut(),
            &Frame::Hello {
                proto: PROTOCOL,
                instance_id: "controller".into(),
                name: "C".into(),
                os: "test".into(),
                agents: vec![],
                version: None,
                execution_authority: Some(1),
            },
        )
        .await
        .unwrap();
        assert!(matches!(
            read_frame(stream).await.unwrap(),
            Some(Frame::Welcome { .. })
        ));
        assert!(matches!(
            read_frame(stream).await.unwrap(),
            Some(Frame::Agents { .. })
        ));
    }

    async fn blocked_terminal_drain() -> BlockedDrain {
        let (_temp, worker, agent) = fixture().await;
        for key in ["key", "sibling"] {
            worker
                .handle("controller", "C", submit(key, &agent))
                .await
                .unwrap();
        }
        terminal(&worker, "key", TaskStatus::Done).await;
        let sibling = mirror(&worker, "sibling").await;

        let listener = Arc::new(Listener::legacy(worker.clone()));
        let (old, server) = tokio::io::duplex(4096);
        let (read, wire) = tokio::io::split(server);
        let (observed, mut attempts) = mpsc::unbounded_channel();
        let (permits, allowed) = mpsc::unbounded_channel();
        let writer = SlowEventWriter {
            wire,
            attempts: observed,
            permits: allowed,
            reported: false,
        };
        let server = listener.clone();
        let session = AbortOnDrop(tokio::spawn(async move {
            server
                .connection_io(read, writer, "127.0.0.1")
                .await
                .unwrap();
        }));
        let mut old = BufReader::new(old);
        connect_drain_controller(&mut old).await;
        while worker.events.receiver_count() == 0 {
            tokio::task::yield_now().await;
        }
        // Before Sync, live delivery is disabled. Queue two events for the
        // sibling, then send Sync and terminal Attach together. The Attach
        // outcome must drain these events even though its own replay is empty.
        for _ in 0..2 {
            worker.record(&sibling.id, "run", &sized_event("queued", 1));
        }
        let mut requests = Vec::new();
        write_frame(
            &mut requests,
            &Frame::Sync {
                active: vec!["key".into(), "sibling".into()],
            },
        )
        .await
        .unwrap();
        write_frame(
            &mut requests,
            &Frame::Attach {
                exec_key: "key".into(),
                after_seq: 0,
                authority_challenge: Some(crate::protocol::ExecutionObservation {
                    session: format!("worker-instance:{}", "s".repeat(32)),
                    nonce: "n".repeat(32),
                }),
            },
        )
        .await
        .unwrap();
        old.get_mut().write_all(&requests).await.unwrap();
        loop {
            match read_frame(&mut old).await.unwrap().unwrap() {
                Frame::Gap { exec_key } if exec_key == "key" => break,
                Frame::SyncState { .. } | Frame::Finished { .. } | Frame::State { .. } => {}
                other => panic!("unexpected frame before terminal Attach replay: {other:?}"),
            }
        }
        attempts.recv().await.unwrap();
        BlockedDrain {
            _temp,
            listener,
            old,
            session,
            attempts,
            permits,
        }
    }

    #[tokio::test]
    async fn slow_live_drain_shares_five_seconds_and_leaves_outcome_and_heartbeats_writable() {
        let mut peer = timeout(Duration::from_secs(30), blocked_terminal_drain())
            .await
            .unwrap();
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(3)).await;
        peer.permits.send(()).unwrap();
        assert!(matches!(
            read_frame(&mut peer.old).await.unwrap(),
            Some(Frame::Event { seq: 1, .. })
        ));
        peer.attempts.recv().await.unwrap();
        write_frame(peer.old.get_mut(), &Frame::Ping).await.unwrap();
        tokio::time::advance(Duration::from_secs(2)).await;

        // The second event still has no permit. A deadline restarted for
        // each event would block here even though five seconds have elapsed.
        assert!(matches!(
            timeout(Duration::from_secs(1), read_frame(&mut peer.old)).await
                .expect("outcome at the total drain deadline").unwrap(),
            Some(Frame::SyncState { items }) if items.len() == 1 && items[0].outcome.is_some()
        ));
        assert!(matches!(
            read_frame(&mut peer.old).await.unwrap(),
            Some(Frame::Pong)
        ));

        peer.permits.send(()).unwrap();
        assert!(matches!(
            read_frame(&mut peer.old).await.unwrap(),
            Some(Frame::Event { seq: 2, .. })
        ));
        timeout(Duration::from_secs(2), async {
            loop {
                match read_frame(&mut peer.old).await.unwrap() {
                    Some(Frame::Ping) => break,
                    Some(Frame::State { .. } | Frame::Finished { .. }) => {}
                    other => panic!("unexpected frame before worker heartbeat: {other:?}"),
                }
            }
        })
        .await
        .expect("worker heartbeat after the outcome");
        peer.old.get_mut().shutdown().await.unwrap();
        (&mut peer.session.0).await.unwrap();
    }

    #[tokio::test]
    async fn takeover_during_live_drain_closes_the_old_writer_without_sending_the_outcome() {
        let mut peer = timeout(Duration::from_secs(30), blocked_terminal_drain())
            .await
            .unwrap();
        tokio::time::pause();
        // Exercise the same session claim used after a replacement's Hello,
        // with no filesystem timing in the cancellation assertion.
        peer.listener
            .session()
            .lock()
            .await
            .claim("controller", "C-restarted")
            .unwrap();
        assert!(
            timeout(Duration::from_secs(1), read_frame(&mut peer.old))
                .await
                .expect("takeover closes the old connection while its write is blocked")
                .unwrap()
                .is_none()
        );
        (&mut peer.session.0).await.unwrap();
    }

    #[tokio::test]
    async fn session_eof_during_live_drain_closes_the_writer_without_sending_the_outcome() {
        let mut peer = timeout(Duration::from_secs(30), blocked_terminal_drain())
            .await
            .unwrap();
        tokio::time::pause();
        peer.old.get_mut().shutdown().await.unwrap();
        assert!(
            timeout(Duration::from_secs(1), read_frame(&mut peer.old))
                .await
                .expect("EOF closes the connection while its write is blocked")
                .unwrap()
                .is_none()
        );
        (&mut peer.session.0).await.unwrap();
    }

    #[tokio::test]
    async fn drain_deadline_finishes_a_partial_line_before_sending_the_outcome() {
        use tokio::io::AsyncBufReadExt;
        let (_temp, worker, agent) = fixture().await;
        worker
            .handle("controller", "C", submit("key", &agent))
            .await
            .unwrap();
        let task = mirror(&worker, "key").await;
        let mut live = LiveOutput::new(worker.events.subscribe());
        for _ in 0..2 {
            worker.record(&task.id, "run", &sized_event("queued", 1));
        }
        terminal(&worker, "key", TaskStatus::Done).await;
        let updates = worker.updates("controller", &mut HashMap::new()).await;
        let listener = Listener::legacy(worker);
        let (mut write, read) = tokio::io::duplex(1);
        let mut read = BufReader::new(read);
        tokio::time::pause();
        let send = async {
            listener
                .write_replies(&mut write, "controller", Some(&mut live), updates)
                .await
                .unwrap();
        };
        let receive = async {
            assert_eq!(read.fill_buf().await.unwrap(), b"{");
            tokio::time::advance(Duration::from_millis(5001)).await;
            // Let the writer observe expiry while the first byte still holds
            // the transport full, then make room to finish the line.
            tokio::task::yield_now().await;
            assert!(matches!(
                read_frame(&mut read).await.unwrap(),
                Some(Frame::Event { seq: 1, .. })
            ));
            assert!(matches!(
                read_frame(&mut read).await.unwrap(),
                Some(Frame::Finished { .. })
            ));
        };
        timeout(Duration::from_secs(6), async {
            tokio::join!(send, receive)
        })
        .await
        .unwrap();
        assert!(matches!(
            live.try_recv(),
            Ok((_, Frame::Event { seq: 2, .. }))
        ));
    }

    #[tokio::test]
    async fn reconnect_sync_finishes_before_flushing_pending_live_output() {
        use tokio::io::AsyncWriteExt;
        let (_temp, worker, agent) = fixture().await;
        for key in ["key", "sibling"] {
            worker
                .handle("controller", "C", submit(key, &agent))
                .await
                .unwrap();
        }
        let sibling = mirror(&worker, "sibling").await;
        terminal(&worker, "key", TaskStatus::Done).await;
        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = tcp.local_addr().unwrap();
        let listener = Listener::legacy(worker.clone());
        let serve = async {
            let (socket, _) = tcp.accept().await.unwrap();
            listener.connection(socket, "127.0.0.1").await.unwrap();
        };
        let connect = async {
            let mut socket = BufReader::new(TcpStream::connect(addr).await.unwrap());
            write_frame(
                socket.get_mut(),
                &Frame::Hello {
                    proto: PROTOCOL,
                    instance_id: "controller".into(),
                    name: "C".into(),
                    os: "test".into(),
                    agents: vec![],
                    version: None,
                    execution_authority: None,
                },
            )
            .await
            .unwrap();
            assert!(matches!(
                read_frame(&mut socket).await.unwrap(),
                Some(Frame::Welcome { .. })
            ));
            assert!(matches!(
                read_frame(&mut socket).await.unwrap(),
                Some(Frame::Agents { .. })
            ));
            while worker.events.receiver_count() == 0 {
                tokio::task::yield_now().await;
            }
            worker.record(&sibling.id, "run", &sized_event("reconnect", 1));
            write_frame(
                socket.get_mut(),
                &Frame::Sync {
                    active: vec!["key".into(), "sibling".into()],
                },
            )
            .await
            .unwrap();
            assert!(matches!(
                read_frame(&mut socket).await.unwrap(),
                Some(Frame::SyncState { items })
                    if items.iter().any(|item| item.exec_key == "key" && item.outcome.is_some())
            ));
            loop {
                match read_frame(&mut socket).await.unwrap() {
                    Some(Frame::Finished { exec_key, .. }) if exec_key == "key" => break,
                    Some(Frame::State { .. }) => {}
                    frame => panic!("unexpected frame during Sync: {frame:?}"),
                }
            }
            assert!(matches!(
                read_frame(&mut socket).await.unwrap(),
                Some(Frame::Event { exec_key, seq: 1, .. }) if exec_key == "sibling"
            ));
            socket.get_mut().shutdown().await.unwrap();
            while read_frame(&mut socket).await.unwrap().is_some() {}
        };
        timeout(Duration::from_secs(30), async {
            tokio::join!(serve, connect)
        })
        .await
        .expect("reconnect Sync should finish");
    }

    #[tokio::test]
    async fn persisted_finished_is_recovered_resent_on_sync_and_stops_after_ack() {
        let (_temp, worker, agent) = fixture().await;
        worker
            .handle("controller", "C", submit("key", &agent))
            .await
            .unwrap();
        terminal(&worker, "key", TaskStatus::Done).await;
        // Fresh transport state, same durable worker records.
        let recovered = Worker::new(worker.ctx.clone());
        for _ in 0..2 {
            let frames = recovered
                .handle(
                    "controller",
                    "C",
                    Frame::Sync {
                        active: vec!["key".into()],
                    },
                )
                .await
                .unwrap();
            assert!(frames.iter().any(|frame| matches!(
                frame,
                Frame::Finished {
                    outcome: RemoteOutcome::Succeeded {
                        tokens: Some(TokenUsage { total: 7, .. }),
                        ..
                    },
                    ..
                }
            )));
        }
        recovered.record(
            &mirror(&recovered, "key").await.id,
            "run",
            &AgentEvent::new(AgentEventKind::Output, "now", serde_json::json!("event")),
        );
        assert_eq!(recovered.tap.lock().unwrap().rings.len(), 1);
        recovered
            .handle(
                "controller",
                "C",
                Frame::FinishedAck {
                    exec_key: "key".into(),
                },
            )
            .await
            .unwrap();
        assert!(recovered.tap.lock().unwrap().rings.is_empty());
        let frames = recovered
            .handle("controller", "C", Frame::Sync { active: vec![] })
            .await
            .unwrap();
        assert!(
            !frames
                .iter()
                .any(|frame| matches!(frame, Frame::Finished { .. }))
        );
    }

    #[tokio::test]
    async fn attach_replays_full_events_then_gap_and_never_leaks_other_controller() {
        let (_temp, worker, agent) = fixture().await;
        worker
            .handle("controller", "C", submit("key", &agent))
            .await
            .unwrap();
        let task = mirror(&worker, "key").await;
        for n in 0..3 {
            worker.record(
                &task.id,
                "run",
                &AgentEvent::new(AgentEventKind::Output, "now", serde_json::json!(n)),
            );
        }
        let frames = worker
            .handle(
                "controller",
                "C",
                Frame::Attach {
                    exec_key: "key".into(),
                    after_seq: 1,
                    authority_challenge: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(frames.len(), 3);
        assert!(matches!(&frames[0], Frame::Event { seq: 2, .. }));
        assert!(matches!(&frames[1], Frame::Event { seq: 3, .. }));
        assert!(matches!(&frames[2], Frame::Gap { .. }));
        let foreign = worker
            .handle(
                "other",
                "C2",
                Frame::Attach {
                    exec_key: "key".into(),
                    after_seq: 0,
                    authority_challenge: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(foreign.len(), 1);
        assert!(matches!(&foreign[0], Frame::Gap { .. }));
    }

    #[tokio::test]
    async fn outcome_requires_post_processing_and_preserves_review_and_merge_failures() {
        let (_temp, worker, agent) = fixture().await;
        worker
            .handle("controller", "C", submit("key", &agent))
            .await
            .unwrap();
        let (mut task, mut run) = terminal(&worker, "key", TaskStatus::Review).await;
        task.review_criteria = Some(vec![ReviewCriterion::TestPass]);
        assert!(derive_outcome(&task, Some(&run)).is_none());
        task.review_results = Some(vec![]);
        assert!(derive_outcome(&task, Some(&run)).is_none());
        task.review_results = Some(vec![ReviewResult {
            criterion: ReviewCriterion::Lint,
            passed: true,
            output: "passed unrelated check".into(),
        }]);
        assert!(derive_outcome(&task, Some(&run)).is_none());
        task.review_results = Some(vec![ReviewResult {
            criterion: ReviewCriterion::TestPass,
            passed: false,
            output: "failure".into(),
        }]);
        assert!(matches!(
            derive_outcome(&task, Some(&run)),
            Some(RemoteOutcome::ReviewFailed { .. })
        ));
        task.proof.as_mut().unwrap().agent_summary = Some("MERGE CONFLICT: worker branch".into());
        assert!(matches!(
            derive_outcome(&task, Some(&run)),
            Some(RemoteOutcome::IntegrationFailed { .. })
        ));
        task.proof.as_mut().unwrap().agent_summary = Some("MERGE ERROR: cannot merge".into());
        assert!(matches!(
            derive_outcome(&task, Some(&run)),
            Some(RemoteOutcome::IntegrationFailed { .. })
        ));
        run.status = RunStatus::Failed;
        run.error = Some("worker failed".into());
        run.error_kind = Some(orch_domain::AdapterErrorKind::RateLimit);
        assert!(matches!(
            derive_outcome(&task, Some(&run)),
            Some(RemoteOutcome::Failed {
                error_kind: Some(orch_domain::AdapterErrorKind::RateLimit),
                ..
            })
        ));
        task.status = TaskStatus::Cancelled;
        assert!(matches!(
            derive_outcome(&task, None),
            Some(RemoteOutcome::Cancelled { .. })
        ));
    }

    #[tokio::test]
    async fn failed_preparation_has_an_outcome_but_missing_success_record_is_unknown() {
        let (_temp, worker, agent) = fixture().await;
        worker
            .handle("controller", "C", submit("key", &agent))
            .await
            .unwrap();
        let mut task = mirror(&worker, "key").await;
        task.status = TaskStatus::Failed;
        worker.ctx.engine.tasks.save(&task).await.unwrap();
        assert!(matches!(
            worker.item("key", Some(&task)).await.outcome,
            Some(RemoteOutcome::Failed { .. })
        ));
        task.status = TaskStatus::Review;
        worker.ctx.engine.tasks.save(&task).await.unwrap();
        let item = worker.item("key", Some(&task)).await;
        assert_eq!(item.state, "unknown");
        assert!(item.outcome.is_none());
        let updates = worker.updates("controller", &mut HashMap::new()).await;
        assert!(matches!(&updates[0], Frame::SyncState { items } if items[0].state == "unknown"));
    }

    #[tokio::test]
    async fn a_persisted_running_reservation_prevents_early_finished_envelope() {
        let (_temp, worker, agent) = fixture().await;
        worker
            .handle("controller", "C", submit("key", &agent))
            .await
            .unwrap();
        let (task, _) = terminal(&worker, "key", TaskStatus::Review).await;
        let mut state = worker.ctx.engine.state.read().await.unwrap();
        state.claimed.insert(task.id.clone());
        worker.ctx.engine.state.write(&state).await.unwrap();
        let item = worker.item("key", Some(&task)).await;
        assert_eq!(item.state, "running");
        assert!(item.outcome.is_none());
        state.claimed.clear();
        worker.ctx.engine.state.write(&state).await.unwrap();
        assert!(worker.item("key", Some(&task)).await.outcome.is_some());
    }

    include!("worker_hardening_tests.rs");
    include!("worker_env_tests.rs");
    #[tokio::test]
    async fn submit_binds_original_worker_session_before_native_release() {
        let (_temp, worker, agent) = fixture().await;
        let mut request = submit("authority-key", &agent);
        if let Frame::Submit {
            execution_authority,
            ..
        } = &mut request
        {
            *execution_authority = Some(1);
        }
        let first = worker
            .handle("controller", "C", request.clone())
            .await
            .unwrap();
        let Frame::Submitted {
            execution_session: Some(session),
            worker_task_id,
            ..
        } = &first[0]
        else {
            panic!("opted-in submit must name its immutable original session")
        };
        assert!(session.starts_with("worker-instance:"));
        let duplicate = worker
            .handle("controller", "C", request.clone())
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(&first[0]).unwrap(),
            serde_json::to_value(&duplicate[0]).unwrap()
        );
        assert_eq!(worker.mirrors("controller").await.unwrap().len(), 1);
        assert!(matches!(
            worker.handle("different", "D", request).await.unwrap()[0],
            Frame::Rejected { .. }
        ));
        assert_eq!(
            worker.mirrors("controller").await.unwrap()[0].id,
            *worker_task_id
        );
    }

    #[test]
    fn native_finished_attach_maps_to_one_existing_sync_item() {
        use orch_engine::peer_facade::{PeerObservation, PeerWorkerReply};
        let session = format!("worker-instance:{}", "s".repeat(32));
        let nonce = "n".repeat(32);
        let outcome = RemoteOutcome::Cancelled {
            reason: "settled".into(),
        };
        let frame = native_reply(PeerWorkerReply::ObservedFinished {
            exec_key: "key".into(),
            worker_task_id: "tsk_mirror".into(),
            observation: PeerObservation {
                session: session.clone(),
                nonce: nonce.clone(),
            },
            outcome: outcome.clone(),
        });
        let Frame::SyncState { items } = frame else {
            panic!("{frame:?}")
        };
        let [item] = items.as_slice() else {
            panic!("{items:?}")
        };
        assert_eq!(item.exec_key, "key");
        assert_eq!(item.state, "finished");
        assert_eq!(item.worker_task_id.as_deref(), Some("tsk_mirror"));
        assert_eq!(item.outcome.as_ref(), Some(&outcome));
        assert_eq!(
            item.execution_observation.as_ref(),
            Some(&crate::protocol::ExecutionObservation { session, nonce }),
        );
    }

    #[tokio::test]
    async fn settled_mirror_echoes_only_its_original_session() {
        use crate::protocol::ExecutionObservation;
        let (_temp, worker, agent) = fixture().await;
        let mut request = submit("terminal-proof", &agent);
        if let Frame::Submit {
            execution_authority,
            ..
        } = &mut request
        {
            *execution_authority = Some(1);
        }
        let replies = worker.handle("controller", "C", request).await.unwrap();
        let Some(Frame::Submitted {
            execution_session: Some(session),
            worker_task_id,
            ..
        }) = replies.first()
        else {
            panic!("expected the original session: {replies:?}");
        };
        terminal(&worker, "terminal-proof", TaskStatus::Review).await;
        let matching = ExecutionObservation {
            session: session.clone(),
            nonce: "n".repeat(32),
        };
        for (challenge, exact) in [
            (matching, true),
            (
                ExecutionObservation {
                    session: format!("worker-instance:{}", "x".repeat(32)),
                    nonce: "n".repeat(32),
                },
                false,
            ),
        ] {
            let frames = worker
                .handle(
                    "controller",
                    "C",
                    Frame::Attach {
                        exec_key: "terminal-proof".into(),
                        after_seq: 0,
                        authority_challenge: Some(challenge.clone()),
                    },
                )
                .await
                .unwrap();
            let Some(Frame::SyncState { items }) = frames.last() else {
                panic!("expected a sync item: {frames:?}");
            };
            let [item] = items.as_slice() else {
                panic!("{items:?}")
            };
            assert_eq!(item.state, "finished");
            assert_eq!(
                item.worker_task_id.as_deref(),
                Some(worker_task_id.as_str())
            );
            assert!(matches!(
                item.outcome,
                Some(RemoteOutcome::Succeeded { .. })
            ));
            assert_eq!(
                item.execution_observation.as_ref(),
                exact.then_some(&challenge)
            );
        }
    }

    #[tokio::test]
    async fn running_mirror_without_owned_collector_supplies_no_evidence() {
        use crate::protocol::ExecutionObservation;
        let (_temp, worker, agent) = fixture().await;
        let mut config = worker.ctx.engine.agents.get(&agent).await.unwrap().unwrap();
        config.config.approval_policy = Some(ApprovalPolicy::Auto);
        worker.ctx.engine.agents.save(&config).await.unwrap();
        let mut request = submit("custody", &agent);
        if let Frame::Submit {
            execution_authority,
            ..
        } = &mut request
        {
            *execution_authority = Some(1);
        }
        let replies = worker.handle("controller", "C", request).await.unwrap();
        let Frame::Submitted {
            worker_task_id,
            execution_session: Some(session),
            ..
        } = &replies[0]
        else {
            panic!("session")
        };
        let attach = Frame::Attach {
            exec_key: "custody".into(),
            after_seq: 0,
            authority_challenge: Some(ExecutionObservation {
                session: session.clone(),
                nonce: "a".repeat(32),
            }),
        };
        let positive = |frames: &[Frame]| {
            frames.iter().any(|f| matches!(f, Frame::SyncState { items } if items.iter().any(|i| i.execution_observation.is_some())))
        };
        assert!(!positive(
            &worker
                .handle("controller", "C", attach.clone())
                .await
                .unwrap()
        ));
        // A real owned-stream hook is the only way to create custody. Saved state is deliberately absent here.
        let guard = worker
            .supervise(worker_task_id, "run_original")
            .expect("original live collector");
        let frames = worker
            .handle("controller", "C", attach.clone())
            .await
            .unwrap();
        assert!(positive(&frames));
        assert!(!positive(
            &worker.handle("other", "D", attach.clone()).await.unwrap()
        ));
        drop(guard);
        assert!(!positive(
            &worker
                .handle("controller", "C", attach.clone())
                .await
                .unwrap()
        ));
        assert!(
            worker
                .supervise(worker_task_id, "run_replacement")
                .is_none()
        );
        let restarted = Worker::new(worker.ctx.clone());
        for task in restarted.mirrors("controller").await.unwrap() {
            restarted.register(&task);
        }
        assert!(
            restarted
                .supervise(worker_task_id, "run_replacement")
                .is_none()
        );
        assert!(!positive(
            &restarted.handle("controller", "C", attach).await.unwrap()
        ));
    }
    #[tokio::test]
    async fn both_sides_must_negotiate_and_approval_never_supplies_custody() {
        for offered in [None, Some(2), Some(1)] {
            let test = TestListener::start().await;
            let mut agent = test
                .worker
                .ctx
                .engine
                .agents
                .get(&test.agent)
                .await
                .unwrap()
                .unwrap();
            agent.config.approval_policy = Some(ApprovalPolicy::Suggest);
            test.worker.ctx.engine.agents.save(&agent).await.unwrap();
            let socket = TcpStream::connect(test.addr).await.unwrap();
            let mut socket = BufReader::new(socket);
            write_frame(
                socket.get_mut(),
                &Frame::Hello {
                    proto: PROTOCOL,
                    instance_id: "controller".into(),
                    name: "C".into(),
                    os: "linux".into(),
                    agents: vec![],
                    version: None,
                    execution_authority: offered,
                },
            )
            .await
            .unwrap();
            assert!(
                matches!(read_frame(&mut socket).await.unwrap(), Some(Frame::Welcome { execution_authority, .. }) if execution_authority == (offered == Some(1)).then_some(1))
            );
            assert!(matches!(
                read_frame(&mut socket).await.unwrap(),
                Some(Frame::Agents { .. })
            ));
            write_frame(socket.get_mut(), &Frame::Sync { active: vec![] })
                .await
                .unwrap();
            assert!(matches!(
                read_frame(&mut socket).await.unwrap(),
                Some(Frame::SyncState { .. })
            ));
            let mut request = submit("key", &test.agent);
            if let Frame::Submit {
                execution_authority,
                ..
            } = &mut request
            {
                *execution_authority = Some(1);
            }
            write_frame(socket.get_mut(), &request).await.unwrap();
            let Some(Frame::Submitted {
                execution_session,
                worker_task_id,
                ..
            }) = read_frame(&mut socket).await.unwrap()
            else {
                panic!("Submitted")
            };
            assert_eq!(execution_session.is_some(), offered == Some(1));
            assert!(matches!(
                read_frame(&mut socket).await.unwrap(),
                Some(Frame::State { .. })
            ));
            write_frame(
                socket.get_mut(),
                &Frame::Attach {
                    exec_key: "key".into(),
                    after_seq: 0,
                    authority_challenge: Some(crate::protocol::ExecutionObservation {
                        session: execution_session
                            .unwrap_or_else(|| format!("worker-instance:{}", "n".repeat(32))),
                        nonce: "n".repeat(32),
                    }),
                },
            )
            .await
            .unwrap();
            write_frame(socket.get_mut(), &Frame::Ping).await.unwrap();
            let mut saw_gap = false;
            let mut saw_item = false;
            loop {
                match timeout(Duration::from_secs(5), read_frame(&mut socket))
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap()
                {
                    Frame::Pong => break,
                    Frame::Gap { .. } => saw_gap = true,
                    Frame::SyncState { items } => {
                        for item in items {
                            assert!(item.execution_observation.is_none());
                            if item.worker_task_id.as_deref() == Some(&worker_task_id) {
                                saw_item = true;
                            }
                        }
                    }
                    Frame::Ping => write_frame(socket.get_mut(), &Frame::Pong).await.unwrap(),
                    _ => {}
                }
            }
            assert!(saw_gap);
            if offered == Some(1) {
                assert!(saw_item);
            }
            assert!(
                test.worker
                    .ctx
                    .engine
                    .tasks
                    .get(&worker_task_id)
                    .await
                    .unwrap()
                    .unwrap()
                    .awaits_approval()
            );
        }
    }
}
