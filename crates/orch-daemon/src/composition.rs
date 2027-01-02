//! Inactive native startup custody and E137 transport-first teardown. One latch
//! orders every source of Stop against the steps of the start, and READY is
//! published only with its permit.
//!
//! The startup intake is bound after both locks and before the build, so that
//! the owner's Stop gets through a start. On every way out its socket is removed
//! by one owner, on a thread of its own. The outcome then goes to the callers
//! that wait for it and the intake is closed. Both locks are released last:
//! after the removal, the engine's stop, the close of the intake and a
//! publication of READY have all ended, however each of them ends. The engine's
//! stop gives the directory back to the composer for that. A removal that fails
//! is not a clean stop. One that outlives the bound of the replies answers the
//! callers with a failed stop before it has ended, as an unwind does.
//! [`WIRE_BOUND`] after T0 no caller is written to any more, however far its
//! replies got, and that releases nothing.
//!
//! The parts of a stop report to its ledger as they end. At the cut,
//! [`DRAIN_BOUND`] after T0, a transport that is still being prepared or joined
//! is dropped, and a build that is not back is left to be parked. At
//! [`STORAGE_BOUND`] after T0 every line is past its limit: a task of its own
//! gives the callers the outcome then, while the work and the locks it holds
//! stay where they are. [`STOP_BOUND`] is its last settlement. An error of the
//! stop that no part's line shows is shown on the composer's own.
//!
//! The built runtime decides this start's dispatch state (R44) before preparing
//! a transport. It installs the launch routes and starts the runtime's single
//! maintenance owner before activation. READY carries the state and its reason
//! and requires both successful installation and maintenance startup.
//!
//! An admitted Stop seals the built runtime before the locked step, so the
//! writer's cutoff counts from T0 also while that state is still being saved
//! (R139).
//!
//! When opted in for automatic dispatch, the composer starts and wakes the
//! runtime's retained automatic loop once after READY publication succeeds
//! and before handing waiting sessions over, unless a Stop or ownership loss
//! is already visible. A failure there unwinds through the existing owner
//! without serving requests.

use std::future::{Future, poll_fn};
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use orch_core::error::{Error, Result};
use orch_engine::attention::inputs::DiskProbe;
use orch_engine::container::{
    NativeRuntime, NativeShutdown, NativeStopError, StartupReceipt, StartupSaveError, StopPart,
    StopReporter,
};
use orch_engine::events::EventBus;
use orch_engine::joined_controls::{Book, Controls, DRAIN_BOUND, LineEnd, Seen};
use orch_engine::maintenance::dispatch::StartupDispatch;
use orch_infra::{data_dir::DataDir, storage::remote::FileRemoteStore};
use orch_peer::NativePeerRuntime;
use tokio::net::UnixListener;
use tokio::runtime::Handle;
use tokio::sync::{Notify, oneshot, watch};
use tokio::task::{JoinError, JoinHandle};
use tokio::time::{Instant, sleep_until, timeout, timeout_at};

use crate::DaemonError;
use crate::discovery::{self, SocketState};
use crate::lifecycle::Signals;
use crate::ops::authorization::joined_controls::{
    ledger::{Ledger, Line, STORAGE_BOUND},
    stop::{Control, Install, Phase, Watch},
};
use crate::session::intake::{Attached, Intake, Settled, StopAdmission, StopProgress};
use crate::session::{Server, ServerConfig};
use crate::start_locks::StartLocks;

/// How long after T0 the callers of a Stop have its outcome at the latest.
const STOP_BOUND: Duration = Duration::from_secs(19);
/// How long after T0 a Stop still waits for a publication of READY that has
/// begun, so that READY does not follow the answer to that Stop.
const PUBLICATION_BOUND: Duration = Duration::from_secs(1);
/// What the replies still owed once the outcome is fixed share, a blocked write
/// included.
const REPLY_BOUND: Duration = Duration::from_secs(1);
/// How long after T0 a caller of a Stop is written to at all: [`STOP_BOUND`]
/// for the outcome and [`REPLY_BOUND`] to get it out.
pub(crate) const WIRE_BOUND: Duration = STOP_BOUND.saturating_add(REPLY_BOUND);

type StopResult = std::result::Result<Option<NativeShutdown>, StopFailure>;

/// The built runtime's synchronous seal, given T0. It keeps no runtime alive.
type Seal = Box<dyn FnOnce(Instant) + Send>;

#[derive(Debug, thiserror::Error)]
enum StopFailure {
    #[error(transparent)]
    Owner(#[from] NativeStopError),
    #[error("native composition supervisor failed: {0}")]
    Supervisor(#[from] JoinError),
    #[error("native startup failed: {0}")]
    Build(String),
    #[error("native stop incomplete; waiting for {0}")]
    Incomplete(&'static str),
    #[error("native peer transport shutdown failed")]
    Transport,
    #[error("native stop left its startup socket: {0}")]
    Endpoint(String),
}

/// How the removal of the startup socket ended. An error names what may be left.
type Removal = std::result::Result<(), String>;

/// A stop that left its socket is not clean, whatever the owner's stop said.
fn certified(outcome: StopResult, removal: Removal) -> StopResult {
    outcome.and_then(|report| removal.map(|()| report).map_err(StopFailure::Endpoint))
}

struct Listener {
    metadata: FileRemoteStore,
    status: PathBuf,
    address: String,
}

/// Makes the session layer for the built runtime. `None` while a native runtime
/// has none: the waiting sessions then get no welcome.
type Serve = Box<dyn FnOnce(&NativeRuntime, &Arc<StopControl>) -> Option<Arc<Server>> + Send>;

/// What the startup intake needs: the daemon socket, what a welcome says, and
/// the session layer that takes the waiting sessions at READY.
struct Front {
    socket: PathBuf,
    config: ServerConfig,
    serve: Serve,
    /// `--dispatch on|off`. `None` takes the saved state (R44).
    dispatch: Option<bool>,
}

/// The socket file a start bound, and its one removal. Whoever takes the guard
/// first unlinks the file and keeps the guard until that has ended; every later
/// caller waits there for the same result. So the file is removed at most once,
/// a later daemon's socket at the same path is never taken for this one, and no
/// caller goes on to release a lock while the removal is running.
#[derive(Default)]
struct Endpoint {
    socket: Mutex<Socket>,
    #[cfg(test)]
    gate: Option<Arc<RemovalGate>>,
}

#[derive(Default)]
enum Socket {
    Bound {
        path: PathBuf,
        dev: u64,
        ino: u64,
    },
    /// Removed, replaced by another file, or never bound.
    #[default]
    Gone,
    /// The removal failed.
    Left(String),
}

impl Endpoint {
    fn bound(path: &Path, dev: u64, ino: u64) -> Self {
        Self {
            socket: Mutex::new(Socket::Bound {
                path: path.to_owned(),
                dev,
                ino,
            }),
            #[cfg(test)]
            gate: None,
        }
    }

    /// Whether no removal is left to make or to wait for. Never blocks.
    fn ended(&self) -> bool {
        matches!(
            self.socket.try_lock().as_deref(),
            Ok(Socket::Gone | Socket::Left(_))
        )
    }

    /// Blocks while another caller removes the socket.
    fn remove(&self) -> Removal {
        #[cfg(test)]
        if let Some(gate) = &self.gate {
            gate.asked.fetch_add(1, Ordering::SeqCst);
        }
        let mut socket = self.socket.lock().unwrap_or_else(PoisonError::into_inner);
        if let Socket::Bound { path, dev, ino } = &*socket {
            #[cfg(test)]
            if let Some(gate) = &self.gate {
                gate.hold();
            }
            *socket = match discovery::remove_if_same(path, *dev, *ino) {
                Ok(()) => Socket::Gone,
                Err(error) => {
                    tracing::warn!(%error, "the startup socket could not be removed");
                    Socket::Left(error.to_string())
                }
            };
        }
        match &*socket {
            Socket::Left(error) => Err(error.clone()),
            Socket::Bound { .. } | Socket::Gone => Ok(()),
        }
    }
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        // A failure is logged where it happens; nobody is left to tell.
        let _ = self.remove();
    }
}

/// The socket's removal ahead of a release. It holds `_held`, the custody of a
/// lock, until the removal has ended: dropped on any thread, its work run or
/// not, it removes first.
struct RemoveFirst {
    endpoint: Arc<Endpoint>,
    _held: Box<dyn Send>,
}

impl RemoveFirst {
    fn new(endpoint: &Arc<Endpoint>, held: Box<dyn Send>) -> Self {
        Self {
            endpoint: endpoint.clone(),
            _held: held,
        }
    }
}

impl Drop for RemoveFirst {
    fn drop(&mut self) {
        // `Bound::finish` reads how it ended.
        let _ = self.endpoint.remove();
    }
}

/// Releases `held` once the socket's removal has ended, without making this
/// thread wait for it: a removal that is still to be made, or still running,
/// goes to a thread of its own. For a drop, which cannot await.
fn release_after_removal(endpoint: &Arc<Endpoint>, held: Box<dyn Send>) {
    if endpoint.ended() {
        return;
    }
    let first = RemoveFirst::new(endpoint, held);
    match Handle::try_current() {
        // A runtime that is going down drops the closure unrun, which removes
        // first as well.
        Ok(runtime) => drop(runtime.spawn_blocking(move || drop(first))),
        Err(_) => drop(first),
    }
}

/// Binds the daemon socket. Only a proven stale socket of this user is replaced.
async fn bind(path: &Path) -> Result<(UnixListener, Endpoint)> {
    let refused = |error: DaemonError| Error::other(error.to_string());
    discovery::prepare_private_dir(path.parent().unwrap_or(Path::new("/"))).map_err(refused)?;
    match discovery::classify_socket(path).await.map_err(refused)? {
        SocketState::Absent => {}
        SocketState::Stale { dev, ino } => {
            discovery::remove_if_same(path, dev, ino).map_err(refused)?;
        }
        state => {
            return Err(Error::other(format!(
                "{} is not free for the daemon socket: {state:?}",
                path.display()
            )));
        }
    }
    let (listener, dev, ino) = discovery::bind_private(path).map_err(refused)?;
    let endpoint = Endpoint::bound(path, dev, ino);
    let listener = UnixListener::from_std(listener).map_err(|error| {
        Error::other(match endpoint.remove() {
            Ok(()) => format!("the daemon socket: {error}"),
            Err(left) => format!("the daemon socket: {error}; {left}"),
        })
    })?;
    Ok((listener, endpoint))
}

/// The composer's share in the custody of both locks, which go with the data
/// directory. All that has to end before a replacement may open holds a clone:
/// the supervisor until its intake has closed, the intake tasks themselves,
/// a removal of the socket and a publication of READY. The last
/// one to go gives the share up.
#[derive(Clone)]
pub(crate) struct Custody(Arc<Mutex<Share>>);

enum Share {
    /// Until a stop of the engine begins.
    Own(Arc<DataDir>),
    /// From then on, where that stop sends the directory once it has ended.
    /// It is never read: dropping it drops what was sent, and a stop that ends
    /// later releases by itself.
    Returned(
        #[allow(dead_code, reason = "held only for what dropping it releases")]
        oneshot::Receiver<Arc<DataDir>>,
    ),
}

impl Custody {
    fn new(data: Arc<DataDir>) -> Self {
        Self(Arc::new(Mutex::new(Share::Own(data))))
    }

    fn share(&self) -> MutexGuard<'_, Share> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The directory for the build, before any stop of the engine.
    fn data(&self) -> Arc<DataDir> {
        match &*self.share() {
            Share::Own(data) => data.clone(),
            Share::Returned(_) => unreachable!("no build starts after the engine's stop"),
        }
    }

    /// Gives the composer's own share up to the one stop of the engine, which
    /// is answered with the share and the way to send the directory back.
    fn hand_to_stop(&self) -> (Arc<DataDir>, oneshot::Sender<Arc<DataDir>>) {
        let (give_back, returned) = oneshot::channel();
        match std::mem::replace(&mut *self.share(), Share::Returned(returned)) {
            Share::Own(data) => (data, give_back),
            Share::Returned(_) => unreachable!("the engine is stopped once"),
        }
    }
}

/// The bound intake of one start. It is closed once, on every way out.
struct Bound {
    control: Arc<StopControl>,
    intake: Option<Arc<Intake>>,
    endpoint: Arc<Endpoint>,
    serve: Option<Serve>,
    server: Option<Arc<Server>>,
    // The supervisor took the completed runtime out of build custody.
    runtime_handed_off: bool,
    /// Declared last, so it goes after all the above.
    custody: Custody,
}

impl Bound {
    async fn open(front: Front, control: Arc<StopControl>, data: Arc<DataDir>) -> Result<Self> {
        let (listener, endpoint) = bind(&front.socket).await?;
        #[cfg(test)]
        let endpoint = control.hooks.gated(endpoint);
        let custody = Custody::new(data);
        let intake = Intake::new(front.config, control.clone(), Some(custody.clone()));
        control.hold(&intake);
        intake.listen(listener);
        tokio::spawn(control.clone().expire_drain());
        tokio::spawn(control.clone().expire_storage());
        Ok(Self {
            control,
            intake: Some(intake),
            endpoint: Arc::new(endpoint),
            serve: Some(front.serve),
            server: None,
            runtime_handed_off: false,
            custody,
        })
    }

    /// READY: the waiting sessions go to the session layer, unless a Stop or a
    /// loss is already visible.
    fn hand_over(&mut self, owner: &NativeRuntime) {
        let Some(server) = self
            .serve
            .take()
            .and_then(|serve| serve(owner, &self.control))
        else {
            return;
        };
        if let Some(intake) = &self.intake {
            self.control
                .step(|_, seen| seen.fresh() && intake.ready(&server));
        }
        let _ = self.control.server.set(Arc::downgrade(&server));
        self.server = Some(server);
    }

    /// An admitted Stop ends the sessions that were handed over.
    fn end_sessions(&self) {
        if let Some(server) = &self.server {
            server.begin_drain();
        }
    }

    /// The socket first, then the outcome to the callers that wait for it, then
    /// the intake, and this share of the locks last. Answers how the removal
    /// ended.
    async fn finish(mut self, stop_failed: bool) -> Removal {
        self.end_sessions();
        if let Some(admitted) = self.control.t0() {
            self.control.drain_discovery(admitted).await;
        }
        let first = RemoveFirst::new(&self.endpoint, Box::new(()));
        let removal = self.control.remove_endpoint(first).await;
        let composition = match removal {
            Ok(()) => LineEnd::Done,
            Err(_) => LineEnd::Failed,
        };
        self.control.settle(composition, stop_failed);
        // The intake joins both intent and handed-over session writers.
        self.close_intake().await;
        removal
    }

    /// Parked directory custody stays with the worker independently of intake.
    async fn finish_parked_removal(mut self, removal: JoinHandle<Removal>) -> Removal {
        self.end_sessions();
        let (removed, ()) = tokio::join!(removal, self.close_intake());
        removed.unwrap_or_else(|error| Err(error.to_string()))
    }

    async fn close_intake(&mut self) {
        #[cfg(test)]
        Hooks::pause(&self.control.hooks.after_outcome, None).await;
        if let Some(intake) = self.intake.take() {
            // A reply that is still blocked at the bound is aborted.
            intake.close_within(REPLY_BOUND).await;
        }
        #[cfg(test)]
        Hooks::pause(&self.control.hooks.after_close, None).await;
    }

    /// On unwind the outcome does not wait for removal. Custody waits for
    /// both removal and intake teardown, in either order.
    fn unwind_close(&mut self) -> Option<impl Future<Output = ()> + use<>> {
        let intake = self.intake.take()?;
        let at = Instant::now();
        self.end_sessions();
        let t0 = self.control.admit(at);
        // A terminal panic after handoff has no ordinary drain left to enter.
        // Build still has to win publication before this can settle.
        let terminal_unwind =
            self.runtime_handed_off && std::thread::panicking() && at < t0 + DRAIN_BOUND;
        self.control
            .settle_at(t0, LineEnd::Failed, false, terminal_unwind);
        release_after_removal(&self.endpoint, Box::new(self.custody.clone()));
        let control = self.control.clone();
        let published = control.observers.later.borrow().settled.is_some();
        let close = published.then(|| intake.close_within(REPLY_BOUND));
        let custody = self.custody.clone();
        Some(async move {
            if let Some(close) = close {
                close.await;
            } else {
                loop {
                    let notified = control.notified.notified();
                    if control.observers.later.borrow().settled.is_some() {
                        break;
                    }
                    notified.await;
                }
                intake.close_within(REPLY_BOUND).await;
            }
            #[cfg(test)]
            Hooks::pause(&control.hooks.after_close, None).await;
            drop(custody);
        })
    }
}

impl Drop for Bound {
    fn drop(&mut self) {
        if let Some(close) = self.unwind_close()
            && let Ok(runtime) = Handle::try_current()
        {
            runtime.spawn(close);
        }
    }
}

/// The ledger's line for a part of the owner's stop.
fn ledger_line(part: StopPart) -> Line {
    match part {
        StopPart::Seats => Line::Seats,
        StopPart::Runs => Line::Runs,
        StopPart::Finishes => Line::Finishes,
        StopPart::Disposals => Line::Disposals,
        StopPart::OwedOff => Line::OwedOff,
        StopPart::SaveInFlight => Line::SaveInFlight,
        StopPart::Collectors => Line::Collectors,
        StopPart::Maintenance => Line::Maintenance,
        StopPart::Reads => Line::Reads,
        StopPart::Checkpoint => Line::Checkpoint,
        StopPart::WriterLanes => Line::WriterLanes,
        StopPart::StorageClose => Line::StorageClose,
    }
}

struct Composition {
    transport: Option<NativePeerRuntime>,
    owner: Option<NativeRuntime>,
    endpoint: Arc<Endpoint>,
}

impl Composition {
    fn new(owner: NativeRuntime) -> Self {
        Self {
            transport: None,
            owner: Some(owner),
            endpoint: Arc::default(),
        }
    }

    fn owner(&self) -> &NativeRuntime {
        self.owner.as_ref().expect("composition owns the runtime")
    }

    async fn prepare(&mut self, listener: Listener) -> Result<()> {
        let owner = self.owner();
        self.transport = Some(
            NativePeerRuntime::prepare_with_worker(
                owner.owner(),
                owner.take_issuer()?,
                listener.metadata,
                listener.status,
                &listener.address,
            )
            .await?,
        );
        Ok(())
    }

    fn install(&mut self) -> Result<()> {
        let transport = self.transport.as_mut().expect("prepared transport");
        let owner = self.owner.as_ref().expect("composition owns the runtime");
        owner.install_transport_with_acceptance(
            transport.bridge(),
            transport.execution_authority(),
            transport.take_recovered(),
            transport.acceptance(),
        )?;
        if let Some(listener) = transport.listener_observation() {
            owner.install_peer_listener(listener)?;
        }
        Ok(())
    }

    #[cfg(test)]
    fn prepared_address(&self) -> Option<std::net::SocketAddr> {
        self.transport
            .as_ref()
            .and_then(NativePeerRuntime::listen_addr)
    }

    /// Only an installed transport starts.
    fn start(&mut self) {
        self.transport.as_mut().expect("prepared transport").start();
    }

    /// The retained engine loop is admitted once, only after successful
    /// publication and before serving requests. It rechecks the saved row, disk
    /// and fences on each round and is drained with the engine's other
    /// transitions.
    fn start_automatic(&self) -> Result<()> {
        self.owner()
            .start_automatic_dispatch()
            .map_err(|error| Error::other(format!("start native automatic dispatch: {error}")))
    }

    async fn shutdown(
        mut self,
        admitted: Instant,
        control: &Arc<StopControl>,
        custody: &Custody,
    ) -> StopResult {
        // The ledger is open before a part reports to it.
        control.lock_stop();
        #[cfg(test)]
        if control
            .reverse_shutdown
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            let outcome = self.join_owner(admitted, control, custody).await;
            let transport = self.join_transport(admitted, control).await;
            return outcome.and_then(|report| transport.map(|()| report));
        }
        let transport = self.join_transport(admitted, control).await;
        self.join_owner(admitted, control, custody)
            .await
            .and_then(|report| transport.map(|()| report))
    }

    /// A join that still runs at the cut is dropped, which revokes the
    /// transport's admission and aborts its tasks. The owner's stop follows.
    async fn join_transport(
        &mut self,
        admitted: Instant,
        control: &StopControl,
    ) -> std::result::Result<(), StopFailure> {
        control.reached("peer transport join");
        control
            .settle_transport(
                admitted,
                self.transport.take().map(NativePeerRuntime::shutdown),
            )
            .await
    }

    async fn join_owner(
        &mut self,
        admitted: Instant,
        control: &Arc<StopControl>,
        custody: &Custody,
    ) -> StopResult {
        control.reached("native owner settlement");
        // The socket's removal ends before the owner does. `Bound::finish`
        // reads how it ended.
        let first = RemoveFirst::new(&self.endpoint, Box::new(()));
        let _ = control.remove_endpoint(first).await;
        let owner = self.owner.take().expect("composition owns the runtime");
        // The composer's own share goes before the stop, which then finds only
        // a foreign one.
        let (own, give_back) = custody.hand_to_stop();
        drop(own);
        let mut stop = owner.stop_admitted_reporting(admitted, give_back, control.reporter());
        #[cfg(test)]
        Hooks::tell(&control.hooks.owner_stop_started);
        Ok(Some(stop.wait().await.clone()?))
    }
}

impl Drop for Composition {
    fn drop(&mut self) {
        // E137 contract 1. Unwind closes peer admission synchronously. Any
        // already-admitted lifecycle work can outlive Drop. The joined path
        // above waits for transport cleanup and then settles the owner.
        drop(self.transport.take());
        #[cfg(test)]
        shutdown_proof::between_drops(self);
        // The owner holds both locks, so it goes after the socket's removal.
        // An unwind still has callers to answer and does not wait for that.
        release_after_removal(&self.endpoint, Box::new(self.owner.take()));
    }
}

/// The signals that ask a start to stop, as its supervisor watches them.
trait StopSignals: Send + 'static {
    /// The next one. Cancel safe.
    fn recv(&mut self) -> impl Future<Output = ()> + Send;
    /// Whether one is delivered now, without waiting.
    fn try_recv(&mut self) -> bool;
}

impl StopSignals for Signals {
    async fn recv(&mut self) {
        Signals::recv(self).await;
    }

    fn try_recv(&mut self) -> bool {
        Signals::try_recv(self).is_some()
    }
}

/// A synchronous look for a delivered signal. The signal streams are Tokio
/// watches, which answer Pending once the task has spent its cooperative budget,
/// so the look is taken outside that budget.
fn visible(signals: &mut impl StopSignals) -> bool {
    let look = pin!(tokio::task::coop::unconstrained(poll_fn(|_| {
        Poll::Ready(signals.try_recv())
    })));
    look.poll(&mut Context::from_waker(Waker::noop())) == Poll::Ready(true)
}

/// The callers of a Stop through the intake. Those on the list when `Accepted`
/// is decided share one channel; a later one gets only the final reply.
#[derive(Default)]
struct Observers {
    decided: AtomicBool,
    listed: watch::Sender<StopProgress>,
    later: watch::Sender<StopProgress>,
}

/// The one latch of a start and its stop. T0 and the loss of ownership are
/// published without a lock (controls rule 2). A step then takes the control
/// mutex, the book below it, and reads both once.
pub(crate) struct StopControl {
    controls: Arc<Controls>,
    control: Mutex<Control>,
    /// Empty before the build has returned and once the seal has run. Taken
    /// before the control mutex, never under it.
    seal: Mutex<Option<Seal>>,
    /// Diagnostic discovery spawn custody sealed synchronously on Stop before
    /// the locked step and drained within `DRAIN_BOUND`.
    discovery_work: Mutex<Option<Arc<orch_infra::process::gate::SpawnWork>>>,
    ledger: Ledger,
    notified: Notify,
    stage: Mutex<&'static str>,
    /// The intake to tell about a Stop from any source.
    intake: OnceLock<Weak<Intake>>,
    server: OnceLock<Weak<Server>>,
    observers: Observers,
    /// From the use of the READY permit until the publication has ended.
    publishing: AtomicBool,
    /// Opt-in automatic-loop start after publication and before serving.
    automatic: bool,
    /// Irreversible ordinary ownership, established before ordinary removal.
    ordinary: AtomicBool,
    /// The first build reading is staged independently of publication. The
    /// opener and the source each replay after making their own state visible.
    source: OnceLock<(Instant, LineEnd)>,
    #[cfg(test)]
    reverse_shutdown: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    hooks: Hooks,
}

/// The terminal ledger word rendered for startup intake.
pub(crate) fn settled_stop_reply(ledger: &Ledger) -> Option<Settled> {
    let outcome = ledger.outcome()?;
    Some(Settled {
        failed: outcome.failed.iter().map(|line| line.name()).collect(),
        missed: outcome.missed.iter().map(|line| line.name()).collect(),
    })
}

/// Trusted diagnostic discovery for one native start: the sanitized start-time
/// environment with this daemon's forced routing, never the live process
/// environment.
pub(crate) fn startup_discovery(
    snapshot: &crate::env::Snapshot,
    project_root: &Path,
    socket: Option<&Path>,
) -> Arc<orch_infra::models::SnapshotDiscoveryRuntime> {
    Arc::new(orch_infra::models::SnapshotDiscoveryRuntime::new(
        orch_infra::process::EnvSnapshot {
            base: snapshot.base.clone(),
            forced: crate::env::forced(project_root, socket),
        },
    ))
}

/// Builds the trusted startup discovery runtime from the sanitized snapshot and
/// binds its spawn custody to `control`'s Stop latch.
pub(crate) fn bind_startup_discovery(
    control: &StopControl,
    snapshot: &crate::env::Snapshot,
    project_root: &Path,
    socket: Option<&Path>,
) -> Arc<orch_infra::models::SnapshotDiscoveryRuntime> {
    let runtime = startup_discovery(snapshot, project_root, socket);
    control.hold_discovery_work(Arc::clone(runtime.spawn_work()));
    runtime
}

impl StopControl {
    /// Made before the start takes its locks.
    pub(crate) fn new() -> Self {
        Self {
            controls: Arc::new(Controls::new(|| Instant::now().into_std())),
            control: Mutex::default(),
            seal: Mutex::default(),
            discovery_work: Mutex::default(),
            ledger: Ledger::default(),
            notified: Notify::new(),
            stage: Mutex::new("startup"),
            intake: OnceLock::new(),
            server: OnceLock::new(),
            observers: Observers::default(),
            publishing: AtomicBool::new(false),
            automatic: false,
            ordinary: AtomicBool::new(false),
            source: OnceLock::new(),
            #[cfg(test)]
            reverse_shutdown: false.into(),
            #[cfg(test)]
            hooks: Hooks::default(),
        }
    }

    /// The one removal of the startup socket, for a task that still has callers
    /// to answer: it runs on a thread of its own, which holds what `first`
    /// holds, and if it has not ended within [`REPLY_BOUND`] the callers are
    /// told that the stop is not clean. This still waits for its end, so that no
    /// lock is released before it. Dropped, it leaves both to that thread.
    async fn remove_endpoint(&self, first: RemoveFirst) -> Removal {
        let endpoint = first.endpoint.clone();
        let mut removal = tokio::task::spawn_blocking(move || {
            let removal = first.endpoint.remove();
            // Only now is what it holds released.
            drop(first);
            removal
        });
        let ended = match timeout(REPLY_BOUND, &mut removal).await {
            Ok(ended) => ended,
            Err(_) => {
                #[cfg(test)]
                Hooks::tell(&self.hooks.removal_timed_out);
                self.settle(LineEnd::Failed, false);
                removal.await
            }
        };
        // A task that did not run leaves the removal to this one.
        ended.unwrap_or_else(|_| endpoint.remove())
    }

    /// The one step of every source of Stop: T0 without a lock, then the
    /// waiters, then the seal and the locked step. Answers T0, which only the
    /// first call sets.
    pub(crate) fn admit(&self, at: Instant) -> Instant {
        self.publish_stop(at);
        self.lock_stop();
        self.after_stop();
        self.t0().expect("Stop was just published")
    }

    /// T0 without a lock, then the waiters.
    fn publish_stop(&self, at: Instant) {
        self.controls.fences().publish_stop(at.into_std());
        if let Some(t0) = self.t0()
            && let Some(intake) = self.intake.get().and_then(Weak::upgrade)
        {
            intake.limit_replies(t0 + WIRE_BOUND);
        }
        self.notified.notify_waiters();
    }

    /// Keeps the built runtime's seal for the Stop, and runs it at once where
    /// T0 was published during the build. It is stored before T0 is read, so no
    /// Stop falls between the two.
    fn hold_seal(&self, owner: &NativeRuntime) {
        #[cfg(test)]
        if self.hooks.unsealed.load(Ordering::SeqCst) {
            return;
        }
        *self.seal.lock().unwrap_or_else(PoisonError::into_inner) =
            Some(Box::new(owner.stop_seal()));
        self.seal_admitted();
    }

    /// Binds this start's discovery spawn custody to the Stop latch. If Stop
    /// was already admitted, seals it immediately so no diagnostic spawn opens
    /// after Stop.
    pub(crate) fn hold_discovery_work(&self, work: Arc<orch_infra::process::gate::SpawnWork>) {
        let mut slot = self
            .discovery_work
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let seal_now = self.t0().is_some();
        *slot = Some(Arc::clone(&work));
        drop(slot);
        if seal_now {
            work.seal();
        }
    }

    fn seal_discovery(&self) {
        let work = self
            .discovery_work
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(work) = work {
            work.seal();
        }
    }

    async fn drain_discovery(&self, admitted: Instant) {
        let work = self
            .discovery_work
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(work) = work {
            work.seal();
            let _ = timeout_at(admitted + DRAIN_BOUND, work.wait_idle()).await;
        }
    }

    /// The seal of an admitted Stop, run once, before the locked step and so
    /// before `Accepted`. It runs under its slot's lock: whoever passes here has
    /// a sealed runtime, and no other source of Stop still holds it when its
    /// stop proves the directory free.
    fn seal_admitted(&self) {
        let Some(t0) = self.t0() else {
            return;
        };
        self.seal_discovery();
        let mut slot = self.seal.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(seal) = slot.take() {
            #[cfg(test)]
            {
                let before = (
                    self.lock().phase(),
                    self.observers.decided.load(Ordering::SeqCst),
                );
                self.hooks.seals.lock().expect("seal record").push(before);
            }
            seal(t0);
        }
    }

    /// The locked step of an admitted Stop, after its seal. It does nothing
    /// before T0 and runs once.
    fn lock_stop(&self) {
        self.seal_admitted();
        self.book_step(|control, book, seen| control.lock_stop(book, &self.ledger, seen));
        self.report_source();
    }

    /// Nobody waiting gets a session, and `Accepted` is decided if it may be.
    fn after_stop(&self) {
        // The locked step of an intake's Stop may have opened the ledger.
        self.report_source();
        if let Some(intake) = self.intake.get().and_then(Weak::upgrade) {
            intake.stop();
        }
        self.try_accept();
    }

    fn hold(&self, intake: &Arc<Intake>) {
        // One intake for each start.
        let _ = self.intake.set(Arc::downgrade(intake));
        if let Some(t0) = self.t0() {
            intake.limit_replies(t0 + WIRE_BOUND);
            intake.stop();
        }
    }

    /// The one admission of `Accepted`: after the locked step, and never while
    /// a publication of READY is running, however long that takes. The control
    /// mutex orders it against the use of the READY permit. Once the ledger has
    /// settled it admits nothing.
    fn try_accept(&self) {
        self.step(|control, _| {
            if control.phase() != Phase::Stopping || self.publishing.load(Ordering::SeqCst) {
                return;
            }
            if !self.observers.decided.swap(true, Ordering::SeqCst) && self.ledger.accept() {
                self.observers
                    .listed
                    .send_modify(|progress| progress.accepted = true);
            }
        });
    }

    /// Uses the READY permit and marks the publication as running, in one step.
    fn begin_publication(&self) -> bool {
        self.step(|control, seen| {
            let permitted = control.use_ready_permit(seen);
            if permitted {
                self.publishing.store(true, Ordering::SeqCst);
            }
            permitted
        })
    }

    /// A part has ended. The clock is read after its end.
    fn ended(&self, line: Line) {
        self.record_end(line, LineEnd::Done);
    }

    fn record_end(&self, line: Line, end: LineEnd) {
        if let Some(t0) = self.controls.fences().t0() {
            let reading = Instant::now().into_std();
            self.ledger.record(line, end, t0, reading);
        }
    }

    async fn settle_transport(
        &self,
        admitted: Instant,
        shutdown: Option<impl Future<Output = bool>>,
    ) -> std::result::Result<(), StopFailure> {
        let result = if let Some(shutdown) = shutdown {
            let deadline = admitted + DRAIN_BOUND;
            match timeout_at(deadline, shutdown).await {
                Ok(clean) if Instant::now() < deadline => {
                    if clean {
                        Ok(())
                    } else {
                        Err(StopFailure::Transport)
                    }
                }
                _ => {
                    tracing::error!("Native peer transport missed the shutdown deadline");
                    Err(StopFailure::Incomplete(Line::Transport.name()))
                }
            }
        } else {
            Ok(())
        };
        self.drain_discovery(admitted).await;
        // The ledger classifies this sample as missed at or after the cut.
        self.record_end(
            Line::Transport,
            if result.is_ok() {
                LineEnd::Done
            } else {
                LineEnd::Failed
            },
        );
        result
    }

    /// The engine's parts, each with the reading it was told at.
    fn reporter(self: &Arc<Self>) -> StopReporter {
        let control = self.clone();
        Arc::new(move |part, end, at| {
            if let Some(t0) = control.controls.fences().t0() {
                // assembly::stop_report::storage sends one sample to all four
                // callbacks. Reads is its first callback and carries the group.
                match ledger_line(part) {
                    Line::Reads => {
                        #[cfg(test)]
                        Hooks::tell_close(&control.hooks.close_sampled, end, at);
                        control.ledger.record_close(end, t0, at);
                    }
                    Line::Checkpoint | Line::WriterLanes | Line::StorageClose => {}
                    line => {
                        control.ledger.record(line, end, t0, at);
                    }
                }
            }
        })
    }

    /// Records the composer's own last step, fixes the outcome and tells every
    /// attached caller. What no part has reported by now is missed. An error of
    /// the stop that no other line shows, as after a staging sweep that failed
    /// behind a clean storage close, is shown on the composer's line.
    fn settle(&self, composition: LineEnd, stop_failed: bool) {
        let t0 = self.admit(Instant::now());
        self.settle_at(t0, composition, stop_failed, false);
    }

    fn settle_at(
        &self,
        t0: Instant,
        composition: LineEnd,
        stop_failed: bool,
        terminal_unwind: bool,
    ) {
        let ordinary = (terminal_unwind || self.ordinary.load(Ordering::SeqCst))
            && self.ledger.build_published();
        if !ordinary && !self.ledger.not_admitted() {
            self.publish_outcome();
            return;
        }
        let composition = if stop_failed && self.ledger.all_done_but(Line::Composition) {
            LineEnd::Failed
        } else {
            composition
        };
        let reading = Instant::now().into_std();
        // A publication that is still running is in custody, so the composer is
        // not done.
        if composition == LineEnd::Failed || !self.publishing.load(Ordering::SeqCst) {
            self.ledger
                .record(Line::Composition, composition, t0.into_std(), reading);
        }
        self.ledger.finish_ordinary();
        self.publish_outcome();
    }

    /// The limits of the ledger's lines, from T0 and on a task of its own, so
    /// that nothing the supervisor waits for holds a connected caller past them.
    /// It takes no control lock, ends no work and releases no lock.
    async fn expire_drain(self: Arc<Self>) {
        let t0 = self.admitted().await;
        sleep_until(t0 + DRAIN_BOUND).await;
        #[cfg(test)]
        Hooks::pause(&self.hooks.before_cut_sweep, None).await;
        #[cfg(test)]
        {
            let pause = self
                .hooks
                .before_cut_cas
                .lock()
                .expect("cut CAS hook")
                .take();
            if let Some(pause) = pause {
                let now = Instant::now().into_std();
                let control = self.clone();
                tokio::task::spawn_blocking(move || {
                    let mut arrived = Some(pause.arrived);
                    let retries = control.ledger.sweep_between(t0.into_std(), now, || {
                        if let Some(arrived) = arrived.take() {
                            let _ = arrived.send((now, control.ledger.word()));
                            let _ = pause.resume.recv_timeout(STOP_BOUND);
                        }
                    });
                    drop(arrived);
                    control.publish_outcome();
                    let _ = pause.retries.send(retries);
                })
                .await
                .expect("the expiry task did not panic");
                return;
            }
        }
        self.sweep(t0);
    }

    async fn expire_storage(self: Arc<Self>) {
        let t0 = self.admitted().await;
        sleep_until(t0 + STORAGE_BOUND).await;
        #[cfg(test)]
        Hooks::pause(&self.hooks.before_storage_sweep, None).await;
        self.sweep(t0);
        sleep_until(t0 + STOP_BOUND).await;
        self.ledger.settle_by_guard();
        self.publish_outcome();
    }

    fn sweep(&self, t0: Instant) {
        self.ledger.sweep(t0.into_std(), Instant::now().into_std());
        self.publish_outcome();
    }

    /// Admits the one build of this start, unless a Stop came first.
    fn admit_build(&self) -> bool {
        self.step(|control, seen| control.admit_build(seen))
    }

    /// Runs `work` until the cut of an admitted Stop, and drops it there.
    async fn until_cut<T>(&self, work: impl Future<Output = T>) -> Option<T> {
        let cut = async { sleep_until(self.admitted().await + DRAIN_BOUND).await };
        tokio::select! {
            biased;
            done = work => Some(done),
            () = cut => None,
        }
    }

    /// Publish only a settled word. Neither channel needs the control or book
    /// lock, and a delayed Accepted update is recovered from the word.
    fn publish_outcome(&self) {
        let Some(settled) = settled_stop_reply(&self.ledger) else {
            return;
        };
        if let Some(intake) = self.intake.get().and_then(Weak::upgrade) {
            intake.limit_replies(Instant::now() + REPLY_BOUND);
        }
        self.observers.decided.store(true, Ordering::SeqCst);
        // The settled word also fixes whether Accepted won. Publish it with
        // the outcome even if the admission's own watch update was stalled.
        self.observers.listed.send_modify(|progress| {
            progress.accepted = self.ledger.accepted();
            progress.settled.get_or_insert_with(|| settled.clone());
        });
        self.observers.later.send_modify(|progress| {
            progress.settled.get_or_insert(settled);
        });
        self.notified.notify_waiters();
    }

    /// Loss of ownership: the loss first, so that no permission is given while
    /// T0 is still missing. Which event reports it is not settled (GAP-5).
    fn lose(&self, at: Instant) -> Instant {
        self.controls.fences().publish_loss();
        self.admit(at)
    }

    fn t0(&self) -> Option<Instant> {
        self.controls.fences().t0().map(Instant::from_std)
    }

    fn lock(&self) -> MutexGuard<'_, Control> {
        self.control.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// One step under the control mutex, on an observation taken under it.
    fn step<T>(&self, step: impl FnOnce(&mut Control, Seen) -> T) -> T {
        let mut control = self.lock();
        let seen = self.controls.fences().see(|| Instant::now().into_std());
        step(&mut control, seen)
    }

    /// A step that needs the book too: the control mutex first.
    fn book_step<T>(&self, step: impl FnOnce(&mut Control, &mut Book, Seen) -> T) -> T {
        let mut control = self.lock();
        self.controls
            .step(|book, seen| step(&mut control, book, seen))
    }

    /// The look before a locked step: a delivered signal is earlier than it.
    fn look(&self, signals: &mut impl StopSignals) {
        if visible(signals) {
            self.admit(Instant::now());
        }
    }

    /// Runs `work` to its end. A signal that arrives meanwhile admits Stop at
    /// once, and the work is never dropped for it.
    async fn watched<T>(&self, signals: &mut impl StopSignals, work: impl Future<Output = T>) -> T {
        let mut work = pin!(work);
        tokio::select! {
            biased;
            () = signals.recv() => {
                self.admit(Instant::now());
                work.await
            }
            done = &mut work => done,
        }
    }

    fn may_decide_dispatch(&self) -> bool {
        self.step(|_, seen| !seen.lost() && !seen.past_cut())
    }

    /// Stage the first reading and attempt its publication. Eligibility uses
    /// the sample, and the ledger's CAS decides whether publication won.
    fn source_returned(&self, at: Instant, end: LineEnd) {
        // The first reading stands.
        let _ = self.source.set((at, end));
        self.report_source();
    }

    /// Tells the ledger the build's reading. Before T0, and while the ledger is
    /// unopened, this changes nothing and a later call tells it.
    fn report_source(&self) {
        if let (Some(t0), Some(&(at, end))) = (self.controls.fences().t0(), self.source.get()) {
            self.ledger.record(Line::Build, end, t0, at.into_std());
        }
    }

    fn build_returned(&self, at: Instant, end: LineEnd) -> bool {
        self.book_step(|control, book, seen| {
            control.build_returned(end, at.into_std(), book, &self.ledger, seen)
                == Some(Install::Late)
        })
    }

    async fn admitted(&self) -> Instant {
        loop {
            let notified = self.notified.notified();
            if let Some(t0) = self.t0() {
                return t0;
            }
            notified.await;
        }
    }

    fn reached(&self, stage: &'static str) {
        *self.stage.lock().expect("composition stop stage") = stage;
    }
}

impl StopAdmission for StopControl {
    fn admit(&self) -> Option<Attached> {
        self.publish_stop(Instant::now());
        // From T0, whoever published it, so a later caller gets no more time.
        let cutoff = self.t0().expect("Stop was just published") + WIRE_BOUND;
        self.seal_admitted();
        // In one step with the locked stop: the caller is on its list before
        // `Accepted` can be decided. The first authorized Stop needs no place
        // to watch it.
        let attached = self.book_step(|control, book, seen| {
            let placed = control.lock_stop(book, &self.ledger, seen)
                || control.watch(&self.ledger) != Some(Watch::AtCapacity);
            placed.then(|| {
                if self.observers.decided.load(Ordering::SeqCst) {
                    self.observers.later.subscribe()
                } else {
                    self.observers.listed.subscribe()
                }
            })
        });
        self.after_stop();
        attached.map(|progress| Attached { progress, cutoff })
    }
}

/// Reports the prepared address, then waits for the test.
#[cfg(test)]
type Pause = (
    oneshot::Sender<Option<std::net::SocketAddr>>,
    oneshot::Receiver<()>,
);

#[cfg(test)]
type StartWrite = (
    orch_core::store::Caller,
    crate::start_locks::tests::lifetime::HeldWrite,
);

/// Lets a test use the started runtime, which the supervisor alone holds.
#[cfg(test)]
type UseOwner = Box<dyn FnOnce(&NativeRuntime) + Send>;

/// Points at which a test holds or uses the supervisor. Each is used once.
#[cfg(test)]
#[derive(Default)]
struct Hooks {
    /// Leaves the runtime's seal out of this start's Stop, as a control.
    unsealed: AtomicBool,
    /// At each seal that ran: the phase, and whether `Accepted` was decided.
    seals: Mutex<Vec<(Phase, bool)>>,
    before_save: Mutex<Option<Pause>>,
    startup_receipt: Mutex<Option<StartupReceipt>>,
    /// When the composer's branch for an undecided startup save was taken.
    undecided_taken: Mutex<Option<oneshot::Sender<Instant>>>,
    /// Between a build's own reading and its handoff to the stop.
    before_handoff: Mutex<Option<Pause>>,
    before_source_publication: Mutex<Option<Pause>>,
    before_begun_open: Mutex<Option<Pause>>,
    completion_selected: Mutex<Option<Pause>>,
    /// When the engine takes over the handoff that the composer timed out on.
    handoff_overdue: Mutex<Option<oneshot::Sender<Instant>>>,
    handoff_waiting: Mutex<Option<oneshot::Sender<Instant>>>,
    /// Between the expiry task's cut and its sweep there.
    before_cut_sweep: Mutex<Option<Pause>>,
    /// After the expiry has read and classified the word, before its first CAS.
    before_cut_cas: Mutex<Option<CutPause>>,
    close_sampled: Mutex<Option<CloseSample>>,
    removal_timed_out: Mutex<Option<oneshot::Sender<Instant>>>,
    /// The transport steps this start reached, in order.
    peers: Mutex<Vec<&'static str>>,
    /// Inside the preparation of the transport, before it begins.
    preparing: Mutex<Option<Pause>>,
    /// The started runtime, before the ready receipt.
    with_owner: Mutex<Option<UseOwner>>,
    before_install: Mutex<Option<Pause>>,
    before_launch_install: Mutex<Option<UseOwner>>,
    /// Between the activation and the use of the READY permit.
    before_ready: Mutex<Option<Pause>>,
    /// After READY publication succeeds and before automatic-loop admission.
    before_automatic: Mutex<Option<Pause>>,
    /// After admission succeeds and immediately before starting the automatic loop.
    before_automatic_start: Mutex<Option<UseOwner>>,
    /// A write to enter through the started runtime, before the ready receipt.
    after_start: Mutex<Option<StartWrite>>,
    /// After the owner takes over from the transport join and owns its stop.
    owner_stop_started: Mutex<Option<oneshot::Sender<Instant>>>,
    /// Between the engine's stop and the outcome to the intake's callers.
    after_settlement: Mutex<Option<Pause>>,
    before_storage_sweep: Mutex<Option<Pause>>,
    /// Between that outcome and the close of the intake.
    after_outcome: Mutex<Option<Pause>>,
    /// Between the close of the intake and the release of the composer's share.
    after_close: Mutex<Option<Pause>>,
    /// Put on the socket this start binds.
    removal: Mutex<Option<Arc<RemovalGate>>>,
}

#[cfg(test)]
struct CutPause {
    arrived: oneshot::Sender<(std::time::Instant, u64)>,
    resume: std::sync::mpsc::Receiver<()>,
    retries: oneshot::Sender<u32>,
}

/// Holds the first removal of the startup socket open, inside its guard and
/// before the unlink, and counts who asks for one.
#[cfg(test)]
struct RemovalGate {
    asked: std::sync::atomic::AtomicUsize,
    held: Mutex<Option<(oneshot::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
}

#[cfg(test)]
impl RemovalGate {
    fn hold(&self) {
        let held = self.held.lock().expect("removal gate").take();
        if let Some((arrived, resume)) = held {
            let _ = arrived.send(());
            // A test that fails drops its sender, which ends the wait too.
            // Longer than any wait of a proof for what must come meanwhile.
            let _ = resume.recv_timeout(STOP_BOUND + STOP_BOUND);
        }
    }
}

#[cfg(test)]
type CloseSample = Box<dyn FnOnce(LineEnd, std::time::Instant) + Send>;

#[cfg(test)]
impl Hooks {
    fn tell_close(slot: &Mutex<Option<CloseSample>>, end: LineEnd, at: std::time::Instant) {
        let observer = slot.lock().expect("close sample hook").take();
        if let Some(observer) = observer {
            observer(end, at);
        }
    }

    async fn pause(hook: &Mutex<Option<Pause>>, prepared: Option<std::net::SocketAddr>) {
        let hook = hook.lock().expect("supervisor hook").take();
        if let Some((arrived, resume)) = hook {
            arrived.send(prepared).expect("the test waits to arrive");
            resume.await.expect("the test resumes the supervisor");
        }
    }

    /// Sends the time at which a point was passed, if a test asked for it.
    fn tell(hook: &Mutex<Option<oneshot::Sender<Instant>>>) {
        if let Some(passed) = hook.lock().expect("supervisor hook").take() {
            let _ = passed.send(Instant::now());
        }
    }

    fn use_owner(slot: &Mutex<Option<UseOwner>>, owner: &NativeRuntime) {
        let hook = slot.lock().expect("owner hook").take();
        if let Some(hook) = hook {
            hook(owner);
        }
    }

    fn gated(&self, mut endpoint: Endpoint) -> Endpoint {
        endpoint.gate = self.removal.lock().expect("removal hook").take();
        endpoint
    }

    async fn enter_held_write(&self, owner: &NativeRuntime) {
        let hook = self.after_start.lock().expect("write hook").take();
        if let Some((caller, held)) = hook {
            crate::start_locks::tests::lifetime::until_entered(
                owner.write(caller, held.work),
                held.entered,
            )
            .await;
        }
    }
}

/// Observes the one startup supervisor. A cancelled wait leaves both the
/// receiver and the owned startup or drain in place.
struct Startup {
    control: Arc<StopControl>,
    ready: oneshot::Receiver<Result<()>>,
    driver: JoinHandle<StopResult>,
    timed_out: Option<&'static str>,
    stopped: Option<StopResult>,
}

impl Startup {
    #[cfg(test)]
    fn begin<B, F, P>(
        control: Arc<StopControl>,
        locks: StartLocks,
        listener: Listener,
        front: Front,
        signals: impl StopSignals,
        publish: P,
        build: B,
    ) -> Self
    where
        B: FnOnce(Arc<DataDir>) -> F + Send + 'static,
        F: Future<Output = Result<NativeRuntime>> + Send + 'static,
        P: FnOnce(StartupDispatch) -> Result<()> + Send + 'static,
    {
        Self::begin_with_disk(
            control,
            locks,
            (listener, front),
            Arc::new(tests::AmpleDisk),
            signals,
            publish,
            move |data, _events| build(data),
        )
    }

    /// `control` is made before the caller takes `locks`. `publish` is the one
    /// publication of READY; it may block. The builder uses the supplied event
    /// bus for the native runtime so diagnostics are installed before recovery.
    fn begin_with_disk<B, F, P>(
        control: Arc<StopControl>,
        locks: StartLocks,
        (listener, front): (Listener, Front),
        disk: Arc<dyn DiskProbe>,
        signals: impl StopSignals,
        publish: P,
        build: B,
    ) -> Self
    where
        B: FnOnce(Arc<DataDir>, Arc<EventBus>) -> F + Send + 'static,
        F: Future<Output = Result<NativeRuntime>> + Send + 'static,
        P: FnOnce(StartupDispatch) -> Result<()> + Send + 'static,
    {
        let (ready, startup) = oneshot::channel();
        // The directory carries the 1.0 guard, so this one Arc, made before
        // SQLite opens, holds both locks until its last holder drops.
        let driver = tokio::spawn(supervise(
            Arc::new(locks.data),
            (listener, front, disk),
            build,
            publish,
            signals,
            control.clone(),
            ready,
        ));
        Self {
            control,
            ready: startup,
            driver,
            timed_out: None,
            stopped: None,
        }
    }

    async fn wait_ready(&mut self) -> Result<()> {
        (&mut self.ready)
            .await
            .map_err(|_| Error::other("native startup supervisor lost"))?
    }

    fn request_stop(&self, admitted: Instant) {
        self.control.admit(admitted);
    }

    async fn wait_stopped(&mut self) -> &StopResult {
        if self.stopped.is_none() {
            let admitted = self.control.admitted().await;
            if self.timed_out.is_none() {
                match timeout_at(admitted + STOP_BOUND, &mut self.driver).await {
                    Ok(outcome) => {
                        self.stopped = Some(
                            outcome
                                .map_err(StopFailure::from)
                                .and_then(|outcome| outcome),
                        );
                    }
                    Err(_) => {
                        self.timed_out =
                            Some(*self.control.stage.lock().expect("composition stop stage"));
                    }
                }
            }
            if let Some(stage) = self.timed_out {
                if self
                    .control
                    .server
                    .get()
                    .and_then(Weak::upgrade)
                    .is_some_and(|server| server.has_joined_connections())
                {
                    // Retain the timeout result across waiter cancellation,
                    // but let active sessions finish within the wire budget.
                    let _ = timeout_at(admitted + WIRE_BOUND, &mut self.driver).await;
                }
                self.stopped = Some(Err(StopFailure::Incomplete(stage)));
            }
        }
        self.stopped.as_ref().expect("recorded stop outcome")
    }
}

impl Drop for Startup {
    fn drop(&mut self) {
        self.request_stop(Instant::now());
    }
}

fn driver_error(error: JoinError) -> Error {
    Error::other(format!("native composition task failed: {error}"))
}

fn build_completion<T>(
    result: std::result::Result<(Instant, Result<T>), JoinError>,
) -> (Instant, Result<T>) {
    result.unwrap_or_else(|error| (Instant::now(), Err(driver_error(error))))
}

/// The result of construction plus the startup save, sampled before any
/// endpoint work. The runtime keeps an outstanding or undecided save.
struct BuildDecision {
    at: Instant,
    parked: bool,
    /// The inner `Ok(None)`: a loss or the cut came before the save, so nothing
    /// was entered. It is no failure of the build, and nothing may be installed.
    result: Result<(NativeRuntime, Result<Option<StartupDispatch>>)>,
}

async fn complete_build(
    control: &StopControl,
    (at, built): (Instant, Result<(NativeRuntime, bool)>),
    requested: Option<bool>,
) -> BuildDecision {
    let (owner, build) = match built {
        Ok((owner, upgraded)) => (Some(owner), Ok(upgraded)),
        Err(error) => (None, Err(error)),
    };
    let completion =
        catch_build_unwind(finish_build(control, at, build, owner.as_ref(), requested)).await;
    let (at, end, dispatch, outstanding, unwound) = match completion {
        Ok((at, mut dispatch, outstanding)) => {
            let end = if dispatch.is_ok() {
                LineEnd::Done
            } else {
                LineEnd::Failed
            };
            #[cfg(test)]
            let unwound = catch_build_unwind(Hooks::pause(&control.hooks.before_handoff, None))
                .await
                .err();
            #[cfg(not(test))]
            let unwound: Option<Instant> = None;
            // The already returned save error remains the build's diagnostic.
            // A later unwind of a successful build belongs to Composition.
            if unwound.is_some() && dispatch.is_ok() {
                dispatch = Err(Error::other("native build handoff panicked"));
            }
            (at, end, dispatch, outstanding, unwound)
        }
        Err(unwound) => {
            control.source_returned(unwound, LineEnd::Failed);
            let &(at, end) = control
                .source
                .get()
                .expect("the first build sample was staged");
            (
                at,
                end,
                Err(Error::other("native build completion panicked")),
                false,
                Some(unwound),
            )
        }
    };
    if unwound.is_some() {
        control.admit(Instant::now());
    }
    let parked = control.build_returned(at, end)
        || outstanding
        || unwound
            .zip(control.t0())
            .is_some_and(|(at, t0)| at >= t0 + DRAIN_BOUND);
    let result = match owner {
        Some(owner) => Ok((owner, dispatch)),
        None => Err(dispatch.expect_err("a build without an owner failed")),
    };
    BuildDecision { at, parked, result }
}

/// Catch each poll while the runtime remains outside the fallible future.
async fn catch_build_unwind<T>(work: impl Future<Output = T>) -> std::result::Result<T, Instant> {
    struct SampleUnwind<'a>(&'a mut Option<Instant>);

    impl Drop for SampleUnwind<'_> {
        fn drop(&mut self) {
            if std::thread::panicking() {
                *self.0 = Some(Instant::now());
            }
        }
    }

    let mut work = pin!(work);
    poll_fn(|cx| {
        let mut at = None;
        let polled = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _sample = SampleUnwind(&mut at);
            work.as_mut().poll(cx)
        }));
        match polled {
            Ok(poll) => poll.map(Ok),
            Err(_) => Poll::Ready(Err(at.expect("unwind sampled at the completion boundary"))),
        }
    })
    .await
}

async fn finish_build(
    control: &StopControl,
    mut at: Instant,
    built: Result<bool>,
    owner: Option<&NativeRuntime>,
    requested: Option<bool>,
) -> (Instant, Result<Option<StartupDispatch>>, bool) {
    let mut outstanding = false;
    let result = match built {
        Ok(upgraded) => {
            let owner = owner.expect("a successful build owns the runtime");
            control.hold_seal(owner);
            control.reached("the saved dispatch state");
            #[cfg(test)]
            Hooks::pause(&control.hooks.before_save, None).await;
            let receipt: Option<StartupReceipt> = {
                #[cfg(test)]
                {
                    control
                        .hooks
                        .startup_receipt
                        .lock()
                        .expect("receipt hook")
                        .take()
                }
                #[cfg(not(test))]
                {
                    None
                }
            };
            // Even with Stop admitted, the build can owe Off. Fresh On must
            // still pass the storage ticket and loses to T0 there.
            if control.may_decide_dispatch() {
                let save = owner
                    .serve_dispatch(control.controls.clone(), upgraded, requested, receipt)
                    .await;
                if matches!(&save, Err(StartupSaveError::Undecided(_))) {
                    // Neither a commit nor a rollback is proven, so the build
                    // has not returned. This start cannot serve: it admits its
                    // Stop if none is, and only the build's limit ends it.
                    let t0 = control.admit(Instant::now());
                    #[cfg(test)]
                    Hooks::tell(&control.hooks.undecided_taken);
                    sleep_until(t0 + Line::Build.bound()).await;
                }
                at = Instant::now();
                outstanding = matches!(
                    &save,
                    Err(StartupSaveError::Outstanding | StartupSaveError::Undecided(_))
                );
                save.map(Some)
                    .map_err(|error| Error::other(format!("the saved dispatch state: {error}")))
            } else {
                at = Instant::now();
                Ok(None)
            }
        }
        Err(error) => Err(error),
    };
    let end = match &result {
        Ok(_) => LineEnd::Done,
        _ => LineEnd::Failed,
    };
    let _ = control.source.set((at, end));
    #[cfg(test)]
    Hooks::pause(&control.hooks.before_source_publication, None).await;
    control.report_source();
    (at, result, outstanding)
}

fn joined_build(
    control: &StopControl,
    joined: std::result::Result<BuildDecision, JoinError>,
) -> BuildDecision {
    joined.unwrap_or_else(|error| {
        let at = Instant::now();
        control.source_returned(at, LineEnd::Failed);
        let parked = control.build_returned(at, LineEnd::Failed);
        BuildDecision {
            at,
            parked,
            result: Err(driver_error(error)),
        }
    })
}

/// The begun-build stop. The build's own reading decides: read before the cut,
/// it takes the reported owner stop of a built composition, however late it is
/// handed over; read at or after the cut, the engine parks it with the
/// directory and its receipt. One that is not handed over by the storage bound
/// is left to the engine with that reading still to come.
async fn stop_during_build(
    bound: Bound,
    admitted: Instant,
    handoff: impl Future<Output = BuildDecision> + Send + 'static,
    mut ready: Option<oneshot::Sender<Result<()>>>,
) -> StopResult {
    let control = bound.control.clone();
    #[cfg(test)]
    Hooks::pause(&control.hooks.before_begun_open, None).await;
    // The ledger is open before a part reports to it.
    control.lock_stop();
    let (data, give_back) = bound.custody.hand_to_stop();
    let endpoint = bound.endpoint.clone();
    let removal_custody = data.clone();
    // On a task of its own, so that the wait can end while the build goes on.
    // Only its decision carries its own reading, so the wait is not cut short
    // at the cut: by the storage bound every line has its end.
    let classify = |mut decision: BuildDecision| {
        decision.parked |= !control.ledger.build_published();
        decision
    };
    #[cfg(test)]
    Hooks::tell(&control.hooks.handoff_waiting);
    let mut handoff = Box::pin(handoff);
    let waited = timeout_at(admitted + STORAGE_BOUND, &mut handoff)
        .await
        .map(classify);
    if let Ok(decision) = &waited
        && ready.is_some()
    {
        if !decision.parked {
            if matches!(decision.result, Ok((_, Ok(Some(_))))) {
                control.reached("peer transport preparation");
            }
            #[cfg(test)]
            Hooks::pause(&control.hooks.before_install, None).await;
        }
        answer_stopped_build(ready.take(), decision);
    }
    let (settled, error, parked, removal) = match waited {
        Ok(BuildDecision {
            at,
            parked: false,
            result,
        }) => {
            control.ordinary.store(true, Ordering::SeqCst);
            // A build that a Stop overtook prepares no transport.
            control.ended(Line::Transport);
            let first = RemoveFirst::new(&endpoint, Box::new(removal_custody));
            match result {
                Ok((owner, dispatch)) => {
                    // The socket's removal ends before the owner does, and the
                    // composer's own share goes before the stop.
                    let _ = control.remove_endpoint(first).await;
                    drop(data);
                    let mut stop =
                        owner.stop_admitted_reporting(admitted, give_back, control.reporter());
                    (stop.wait().await.clone(), dispatch.err(), false, None)
                }
                Err(error) => {
                    let removing = control.clone();
                    let build = async move {
                        let _ = removing.remove_endpoint(first).await;
                        (at, false, Err(error))
                    };
                    let mut stop = NativeRuntime::stop_begun_build_with_return_time(
                        data, admitted, build, give_back, None,
                    );
                    (stop.wait().await.clone(), None, false, None)
                }
            }
        }
        waited => {
            let (answer, mut decision) = oneshot::channel();
            let removing = control.clone();
            let build = async move {
                let BuildDecision { at, parked, result } = match waited {
                    Ok(decision) => decision,
                    Err(_) => {
                        #[cfg(test)]
                        Hooks::tell(&removing.hooks.handoff_overdue);
                        let mut decision = handoff.await;
                        decision.parked |= !removing.ledger.build_published();
                        decision
                    }
                };
                let decision = BuildDecision { at, parked, result };
                answer_stopped_build(ready, &decision);
                let (runtime, error) = match decision.result {
                    Ok((owner, dispatch)) => (Ok(owner), dispatch.err()),
                    Err(error) => (Err(error), None),
                };
                if !parked {
                    removing.ordinary.store(true, Ordering::SeqCst);
                    removing.ended(Line::Transport);
                }
                let removal = if parked && runtime.is_err() {
                    let first = RemoveFirst::new(&endpoint, Box::new(removal_custody));
                    Some(tokio::spawn(async move {
                        removing.remove_endpoint(first).await
                    }))
                } else {
                    if !parked {
                        let first = RemoveFirst::new(&endpoint, Box::new(removal_custody));
                        let _ = removing.remove_endpoint(first).await;
                    }
                    None
                };
                let _ = answer.send((parked, error, removal));
                (at, parked, runtime)
            };
            let mut stop = NativeRuntime::stop_begun_build_with_return_time(
                data,
                admitted,
                build,
                give_back,
                Some(control.reporter()),
            );
            let settled = stop.wait().await.clone();
            let (parked, error, removal) = decision.try_recv().unwrap_or_default();
            (settled, error, parked, removal)
        }
    };
    if parked {
        // No storage work begins. Its lines keep their own deadline while the
        // parked runtime and any unobserved receipt remain in custody.
        sleep_until(admitted + STORAGE_BOUND).await;
        control.sweep(admitted);
    }
    let outcome = settled
        .map(Some)
        .map_err(StopFailure::from)
        .and_then(|report| {
            error.map_or(Ok(report), |error| {
                Err(StopFailure::Build(error.to_string()))
            })
        });
    #[cfg(test)]
    Hooks::pause(&control.hooks.after_settlement, None).await;
    let removal = match removal {
        Some(removal) => bound.finish_parked_removal(removal).await,
        None => bound.finish(outcome.is_err()).await,
    };
    certified(outcome, removal)
}

fn answer_stopped_build(ready: Option<oneshot::Sender<Result<()>>>, decision: &BuildDecision) {
    if let Some(ready) = ready {
        let error = match &decision.result {
            Err(error) | Ok((_, Err(error))) => Error::other(error.to_string()),
            Ok(_) if decision.parked => {
                Error::other("native startup returned past the drain deadline")
            }
            Ok((_, Ok(None))) => Error::other("native startup stopped before saving dispatch"),
            Ok((_, Ok(Some(_)))) => {
                Error::other("native startup stopped before transport preparation")
            }
        };
        let _ = ready.send(Err(error));
    }
}

fn native_events() -> Arc<EventBus> {
    let events = Arc::new(EventBus::new());
    crate::diagnostics::attach(&events);
    events
}

async fn supervise<B, F, P>(
    data: Arc<DataDir>,
    (listener, front, disk): (Listener, Front, Arc<dyn DiskProbe>),
    build: B,
    publish: P,
    mut signals: impl StopSignals,
    control: Arc<StopControl>,
    ready: oneshot::Sender<Result<()>>,
) -> StopResult
where
    B: FnOnce(Arc<DataDir>, Arc<EventBus>) -> F + Send + 'static,
    F: Future<Output = Result<NativeRuntime>> + Send + 'static,
    P: FnOnce(StartupDispatch) -> Result<()> + Send + 'static,
{
    control.reached("the startup socket");
    let requested = front.dispatch;
    let mut bound = match Bound::open(front, control.clone(), data).await {
        Ok(bound) => bound,
        Err(error) => {
            let failure = StopFailure::Build(error.to_string());
            let _ = ready.send(Err(error));
            return Err(failure);
        }
    };
    control.reached("the begun build");
    control.look(&mut signals);
    if !control.admit_build() {
        let removal = bound.finish(false).await;
        let _ = ready.send(Err(Error::other("native startup stopped before build")));
        return certified(Ok(None), removal);
    }
    let handle = Handle::current();
    let build_data = bound.custody.data();
    let mut begun = tokio::task::spawn_blocking(move || {
        let built = (|| {
            // The build applies the upgrade, so ask before it opens storage.
            let upgraded = NativeRuntime::upgrade_pending(&build_data)?;
            handle
                .block_on(build(build_data, native_events()))
                .map(|owner| (owner, upgraded))
        })();
        (Instant::now(), built)
    });
    let built = control
        .watched(&mut signals, async {
            tokio::select! {
                biased;
                admitted = control.admitted() => Err(admitted),
                built = &mut begun => Ok(build_completion(built)),
            }
        })
        .await;
    let returned = control.clone();
    let mut completing = match built {
        Ok(built) => tokio::spawn(async move { complete_build(&returned, built, requested).await }),
        Err(admitted) => {
            let _ = ready.send(Err(Error::other("native startup stopped during build")));
            let completion = tokio::spawn(async move {
                complete_build(&returned, build_completion(begun.await), requested).await
            });
            return stop_during_build(
                bound,
                admitted,
                async move { joined_build(&control, completion.await) },
                None,
            )
            .await;
        }
    };
    let decision = control
        .watched(&mut signals, async {
            tokio::select! {
                biased;
                admitted = control.admitted() => Err(admitted),
                joined = &mut completing => Ok(joined_build(&control, joined)),
            }
        })
        .await;
    let decision = match decision {
        Err(admitted) => {
            return stop_during_build(
                bound,
                admitted,
                async move { joined_build(&control, completing.await) },
                Some(ready),
            )
            .await;
        }
        Ok(decision) => decision,
    };
    #[cfg(test)]
    Hooks::pause(&control.hooks.completion_selected, None).await;
    if let Some(admitted) = control.t0() {
        // The Stop poll can miss T0 even though completion wins the select.
        // A cached decision can precede opening and says nothing about who
        // published Build. Reconcile before using it as an ordinary owner.
        control.lock_stop();
        if decision.parked || !control.ledger.build_published() {
            return stop_during_build(bound, admitted, std::future::ready(decision), Some(ready))
                .await;
        }
    }
    let BuildDecision { at, parked, result } = decision;
    let (owner, dispatch) = match result {
        Ok(built) => built,
        Err(error) => {
            let admitted = control.admit(Instant::now());
            if !control.ledger.build_published() {
                let decision = BuildDecision {
                    at,
                    parked: true,
                    result: Err(error),
                };
                return stop_during_build(
                    bound,
                    admitted,
                    std::future::ready(decision),
                    Some(ready),
                )
                .await;
            }
            let failure = StopFailure::Build(error.to_string());
            let _ = ready.send(Err(error));
            control.ordinary.store(true, Ordering::SeqCst);
            let _ = bound.finish(true).await;
            return Err(failure);
        }
    };
    let mut build_failure = dispatch.as_ref().err().map(ToString::to_string);
    // Declared after `bound`, so an unwind drops it first.
    let mut composition = Composition::new(owner);
    composition.endpoint = bound.endpoint.clone();
    bound.runtime_handed_off = !parked;
    control.look(&mut signals);
    let prepared = match dispatch {
        Ok(Some(dispatch)) => {
            control.reached("peer transport preparation");
            if control.step(|_, seen| seen.fresh()) {
                let preparation = async {
                    #[cfg(test)]
                    Hooks::pause(&control.hooks.preparing, None).await;
                    #[cfg(test)]
                    control
                        .hooks
                        .peers
                        .lock()
                        .expect("peer record")
                        .push("prepare");
                    composition.prepare(listener).await
                };
                control
                    .watched(&mut signals, control.until_cut(preparation))
                    .await
                    .unwrap_or_else(|| {
                        Err(Error::other(
                            "native startup stopped during transport preparation",
                        ))
                    })
                    .map(|()| dispatch)
            } else {
                Err(Error::other(
                    "native startup stopped before transport preparation",
                ))
            }
        }
        Ok(None) => Err(Error::other(
            "native startup stopped before saving dispatch",
        )),
        Err(error) => Err(error),
    };
    #[cfg(test)]
    Hooks::pause(
        &control.hooks.before_install,
        composition.prepared_address(),
    )
    .await;
    control.look(&mut signals);
    let started = async {
        let dispatch = prepared?;
        control.step(|_, seen| {
            if !seen.fresh() {
                return Err(Error::other(
                    "native startup stopped before transport install",
                ));
            }
            let owner = composition.owner();
            #[cfg(test)]
            Hooks::use_owner(&control.hooks.before_launch_install, owner);
            owner
                .install_launches(disk.clone())
                .map_err(|error| Error::other(format!("install native launch routes: {error}")))?;
            composition.install()
        })?;
        #[cfg(test)]
        control
            .hooks
            .peers
            .lock()
            .expect("peer record")
            .push("install");

        control.look(&mut signals);
        if !control.step(|_, seen| seen.fresh()) {
            return Err(Error::other("native startup stopped before maintenance"));
        }
        control.reached("native maintenance startup");
        let maintenance = control
            .watched(
                &mut signals,
                control.until_cut(composition.owner().start_maintenance(disk)),
            )
            .await;
        match maintenance {
            Some(Ok(())) => {}
            Some(Err(error)) => {
                let error = format!("start native maintenance: {error}");
                if control.t0().is_none() {
                    build_failure = Some(error.clone());
                }
                return Err(Error::other(error));
            }
            None => return Err(Error::other("native startup stopped during maintenance")),
        }

        // Maintenance startup takes time, so activation observes again. An
        // installed transport that never started is a safe exit.
        control.look(&mut signals);
        if !control.book_step(|control, book, seen| control.activate(book, seen)) {
            return Err(Error::other("native startup stopped before activation"));
        }
        composition.start();
        #[cfg(test)]
        control
            .hooks
            .peers
            .lock()
            .expect("peer record")
            .push("start");
        Ok(dispatch)
    }
    .await;
    let admitted = match started {
        Ok(dispatch) => {
            #[cfg(test)]
            control.hooks.enter_held_write(composition.owner()).await;
            #[cfg(test)]
            Hooks::use_owner(&control.hooks.with_owner, composition.owner());
            #[cfg(test)]
            Hooks::pause(&control.hooks.before_ready, composition.prepared_address()).await;
            control.look(&mut signals);
            if control.begin_publication() {
                let publish = move || publish(dispatch);
                match publish_ready(&control, &bound.custody, &mut signals, publish).await {
                    Ok(()) => {
                        #[cfg(test)]
                        Hooks::pause(&control.hooks.before_automatic, None).await;
                        let automatic = if control.automatic {
                            control.look(&mut signals);
                            if control.step(|_, seen| seen.fresh()) {
                                #[cfg(test)]
                                Hooks::use_owner(
                                    &control.hooks.before_automatic_start,
                                    composition.owner(),
                                );
                                #[cfg(test)]
                                control
                                    .hooks
                                    .peers
                                    .lock()
                                    .expect("peer record")
                                    .push("automatic");
                                composition.start_automatic()
                            } else {
                                Ok(())
                            }
                        } else {
                            Ok(())
                        };
                        match automatic {
                            Ok(()) => {
                                bound.hand_over(composition.owner());
                                let _ = ready.send(Ok(()));
                                control.watched(&mut signals, control.admitted()).await
                            }
                            Err(error) => {
                                let _ = ready.send(Err(error));
                                control.admit(Instant::now())
                            }
                        }
                    }
                    Err(error) => {
                        let _ = ready.send(Err(error));
                        control.admit(Instant::now())
                    }
                }
            } else {
                let _ = ready.send(Err(Error::other("native startup stopped before READY")));
                control.admit(Instant::now())
            }
        }
        Err(error) => {
            let _ = ready.send(Err(error));
            control.admit(Instant::now())
        }
    };
    control.lock_stop();
    bound.end_sessions();
    if !control.ledger.build_published() {
        // Stop can also arrive after the handoff check. Drop the transport
        // before transferring the unpublished runtime to parking custody.
        drop(composition.transport.take());
        let owner = composition
            .owner
            .take()
            .expect("composition owns the runtime");
        let decision = BuildDecision {
            at,
            parked: true,
            result: Ok((owner, Ok(None))),
        };
        return stop_during_build(bound, admitted, std::future::ready(decision), None).await;
    }
    control.ordinary.store(true, Ordering::SeqCst);
    let drained = Box::pin(composition.shutdown(admitted, &control, &bound.custody)).await;
    #[cfg(test)]
    Hooks::pause(&control.hooks.after_settlement, None).await;
    let outcome = drained.and_then(|report| {
        build_failure.map_or(Ok(report), |error| Err(StopFailure::Build(error)))
    });
    let removal = bound.finish(outcome.is_err()).await;
    certified(outcome, removal)
}

/// The actual end of a publication, by return or by panic, on its own thread.
/// Only then may `Accepted` be admitted: neither the permit nor the wait below
/// shows that the publication is over.
struct Publishing(Arc<StopControl>);

impl Drop for Publishing {
    fn drop(&mut self) {
        self.0.publishing.store(false, Ordering::SeqCst);
        self.0.try_accept();
    }
}

/// Publishes READY under the permit already taken. The publication may block on
/// a stopped terminal or a full pipe, so it has its own thread. It delays
/// neither T0 nor, past [`PUBLICATION_BOUND`], the stop. It does keep both
/// locks until it has ended, so that no READY follows their release.
async fn publish_ready(
    control: &Arc<StopControl>,
    custody: &Custody,
    signals: &mut impl StopSignals,
    publish: impl FnOnce() -> Result<()> + Send + 'static,
) -> Result<()> {
    let running = Publishing(control.clone());
    let custody = custody.clone();
    let mut publication = tokio::task::spawn_blocking(move || {
        // Locals go in reverse: the locks after the end of the publication.
        let _custody = custody;
        let _running = running;
        publish()
    });
    let ended = control
        .watched(signals, async {
            tokio::select! {
                biased;
                ended = &mut publication => Some(ended),
                t0 = control.admitted() => {
                    timeout_at(t0 + PUBLICATION_BOUND, &mut publication).await.ok()
                }
            }
        })
        .await;
    match ended {
        Some(ended) => ended.map_err(driver_error).and_then(|published| published),
        None => Err(Error::other(
            "native startup stopped while publishing READY",
        )),
    }
}

mod exit_guard;
#[cfg(test)]
mod shutdown_proof;

#[cfg(test)]
mod tests {
    mod served_1591;

    use super::shutdown_proof::StatusHold;
    use super::*;
    use crate::ops::authorization::joined_controls::ledger::Outcome;
    use crate::ops::authorization::joined_controls::stop::{
        OBSERVER_PLACES, Phase as ControlPhase, answer,
    };
    use crate::session::joined::{self, Answer, Requests, Work};
    use crate::session::{JoinedConnection, JoinedSessions, Peer};
    use crate::start_locks::tests::lifetime::{
        Witness, assert_persisted, contend, held_write, until_entered, witness,
    };
    use crate::start_locks::tests::{Entry, tree};
    use orch_core::store::{Caller, EntityKind, Principal, Storage, StoreError};
    use orch_engine::container::{EngineSeams, LaunchError, NativeReadError};
    use orch_engine::disk_floor::FilesystemSpace;
    use orch_engine::maintenance::dispatch::DispatchReason;
    use orch_engine::peer_facade::RemoveAnswer;
    use orch_infra::{
        data_dir::{DataDirError, Holder, LockKind},
        process::EnvSnapshot,
        sqlite::{
            ConnectionHandle, ConnectionRole, DeletionExclusion, SqliteStorage, StorageOptions,
            Synchronous, migrations, open_connection,
            test_support::{StorageCloseEvent, hook_next_export, hook_next_storage_close},
        },
        storage::paths::Paths,
    };
    use orch_proto::error::ErrorBody;
    use orch_proto::frame::limits;
    use orch_proto::handshake::{
        Caller as WireCaller, CallerKind, HandshakeReply, Hello, HelloFrame, ProjectId, RejectCode,
        Reply, SessionMode, StopState,
    };
    use orch_proto::ops::Request;
    use orch_proto::ops::results::StopOutcome;
    use orch_proto::path::WirePath;
    use orch_proto::v3::request::RequestFrame3;
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    use std::pin::Pin;
    use std::sync::atomic::AtomicUsize;
    use std::sync::mpsc::RecvTimeoutError;
    use tokio::io::{
        AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader,
        DuplexStream, ReadBuf,
    };
    use tokio::net::UnixStream;
    use tokio::sync::mpsc;
    use tokio::time::sleep;

    const PROOF_BOUND: Duration = Duration::from_secs(10);
    const POLL: Duration = Duration::from_millis(5);
    /// How long a client is watched for a reply that must not come.
    const QUIET: Duration = Duration::from_millis(100);

    /// Signals a test raises itself: a real one would reach every test in this
    /// process. Its channel spends the cooperative budget as a signal watch does.
    struct Injected(mpsc::UnboundedReceiver<()>);

    impl StopSignals for Injected {
        async fn recv(&mut self) {
            if self.0.recv().await.is_none() {
                std::future::pending::<()>().await;
            }
        }

        fn try_recv(&mut self) -> bool {
            let mut cx = Context::from_waker(Waker::noop());
            matches!(self.0.poll_recv(&mut cx), Poll::Ready(Some(())))
        }
    }

    fn injected() -> (mpsc::UnboundedSender<()>, Injected) {
        let (raise, signals) = mpsc::unbounded_channel();
        (raise, Injected(signals))
    }

    /// A start that nothing signals, with a publication that succeeds at once.
    fn begin<B, F>(locks: StartLocks, listener: Listener, front: Front, build: B) -> Startup
    where
        B: FnOnce(Arc<DataDir>) -> F + Send + 'static,
        F: Future<Output = Result<NativeRuntime>> + Send + 'static,
    {
        let control = Arc::new(StopControl::new());
        let signals = injected().1;
        Startup::begin(control, locks, listener, front, signals, |_| Ok(()), build)
    }

    #[derive(Debug, Clone, Copy)]
    enum Source {
        Signal,
        Owner,
        Waiter,
        Loss,
    }

    const SOURCES: [Source; 4] = [Source::Signal, Source::Owner, Source::Waiter, Source::Loss];

    /// A start whose signals and publication the test holds.
    struct Watched {
        startup: Startup,
        signal: mpsc::UnboundedSender<()>,
        published: Arc<AtomicUsize>,
    }

    fn watched<B, F>(fixture: &Fixture, build: B) -> Watched
    where
        B: FnOnce(Arc<DataDir>) -> F + Send + 'static,
        F: Future<Output = Result<NativeRuntime>> + Send + 'static,
    {
        let (signal, signals) = injected();
        let published = Arc::new(AtomicUsize::new(0));
        let count = published.clone();
        let publish = move |_: StartupDispatch| {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(())
        };
        let control = Arc::new(StopControl::new());
        let startup = Startup::begin(
            control,
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            signals,
            publish,
            build,
        );
        Watched {
            startup,
            signal,
            published,
        }
    }

    /// Raises one source of Stop and hands back the supervisor to join. The
    /// Startup comes back too, unless dropping it is the source, so that no
    /// second source follows.
    fn raise(
        source: Source,
        mut startup: Startup,
        signal: &mpsc::UnboundedSender<()>,
    ) -> (JoinHandle<StopResult>, Option<Startup>) {
        let driver = std::mem::replace(&mut startup.driver, tokio::spawn(async { Ok(None) }));
        match source {
            Source::Signal => signal.send(()).expect("the supervisor holds the signals"),
            Source::Owner => startup.request_stop(Instant::now()),
            Source::Waiter => return (driver, None),
            Source::Loss => {
                startup.control.lose(Instant::now());
            }
        }
        (driver, Some(startup))
    }

    async fn joined(driver: JoinHandle<StopResult>) -> StopResult {
        within(driver).await.expect("the supervisor ends")
    }

    async fn assert_refused(waiter: Option<Startup>, reason: &str) {
        let Some(mut startup) = waiter else {
            return;
        };
        let error = within(startup.wait_ready())
            .await
            .expect_err("the start was stopped")
            .to_string();
        assert!(error.contains(reason), "{error}");
    }

    struct Fixture {
        temp: tempfile::TempDir,
        project: PathBuf,
        data: PathBuf,
        holder: Holder,
    }

    pub(super) struct IdleDisk;

    #[async_trait::async_trait]
    impl DiskProbe for IdleDisk {
        async fn space(&self, _: &Path) -> std::io::Result<FilesystemSpace> {
            panic!("startup and Stop must not sample launch disk space")
        }
    }

    pub(super) struct AmpleDisk;

    #[async_trait::async_trait]
    impl DiskProbe for AmpleDisk {
        async fn space(&self, _: &Path) -> std::io::Result<FilesystemSpace> {
            Ok(FilesystemSpace {
                available_bytes: 100 * 1024 * 1024 * 1024,
                total_bytes: 200 * 1024 * 1024 * 1024,
            })
        }
    }

    fn composer_holder() -> Holder {
        Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic-composer-holder".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        }
    }

    impl Fixture {
        fn new() -> Self {
            let temp = tempfile::tempdir().expect("invented project");
            let project = temp.path().join("project");
            std::fs::create_dir_all(Paths::new(&project).root()).expect("invented project marker");
            let image = project.join("inert-image");
            std::fs::write(&image, b"#!/bin/sh\nexit 97\n").expect("write inert image");
            std::fs::set_permissions(image, std::fs::Permissions::from_mode(0o700))
                .expect("make inert image executable");
            let data = temp.path().join("data");
            let holder = composer_holder();
            drop(DataDir::acquire(&data, &holder).expect("initialize invented data lock"));
            Self {
                temp,
                project,
                data,
                holder,
            }
        }

        /// A project that already has a 1.0 lock file, naming an earlier holder.
        fn with_legacy_lock_file() -> Self {
            let fixture = Self::new();
            let file = fixture.lock_file();
            std::fs::write(&file, b"4242\n").expect("invented legacy lock");
            std::fs::set_permissions(file, std::fs::Permissions::from_mode(0o600))
                .expect("make the legacy lock private");
            fixture
        }

        fn root(&self) -> &Path {
            self.temp.path()
        }

        fn lock_file(&self) -> PathBuf {
            Paths::new(&self.project).root().join(".daemon-owner.lock")
        }

        /// Metadata and bytes of the 1.0 lock file alone: listener files around
        /// it change in a composed start.
        fn legacy_lock(&self) -> Vec<Entry> {
            tree(&self.lock_file())
        }

        fn locks(&self) -> StartLocks {
            crate::start_locks::take(
                &Paths::new(&self.project).root(),
                &self.data,
                &self.holder,
                || {
                    // There are no legacy endpoints in this invented project.
                    Ok(false)
                },
            )
            .expect("acquire fixture start locks")
        }

        fn socket(&self) -> PathBuf {
            self.temp.path().join("run").join("orch.sock")
        }

        fn assert_no_socket(&self) {
            assert!(!self.socket().try_exists().expect("read the startup socket"));
        }

        async fn socket_bound(&self) {
            within(async {
                while !self.socket().try_exists().expect("read the startup socket") {
                    sleep(POLL).await;
                }
            })
            .await;
        }

        /// What a welcome of this composition says.
        fn config(&self) -> ServerConfig {
            ServerConfig {
                project_root: self.project.clone(),
                project_id: ProjectId { dev: 7, ino: 11 },
                instance: "composer-test".into(),
                pid: std::process::id(),
                protocol: orch_proto::LOCAL_PROTOCOL,
                binary: orch_proto::BINARY_VERSION.into(),
                euid: nix::unistd::geteuid().as_raw(),
            }
        }

        /// Makes the image of a launch leave a marker, and answers its path.
        fn mark_launches(&self) -> PathBuf {
            let marker = self.project.join("launched");
            let script = self.project.join("launched.sh");
            std::fs::write(&script, format!(": > '{}'\nexit 97\n", marker.display()))
                .expect("write the launch script");
            // A held launch runs the image through a descriptor that closes on
            // exec, so the interpreter is given the script by its own path.
            std::fs::write(
                self.project.join("inert-image"),
                format!("#!/bin/sh {}\n", script.display()),
            )
            .expect("replace the inert image");
            marker
        }

        fn front(&self) -> Front {
            Front {
                socket: self.socket(),
                config: self.config(),
                serve: Box::new(|_: &NativeRuntime, _| None),
                dispatch: None,
            }
        }

        fn status(&self) -> PathBuf {
            Paths::new(&self.project)
                .remotes_dir()
                .join("_listener.json")
        }

        fn listener(&self) -> Listener {
            Listener {
                metadata: FileRemoteStore::new(Paths::new(&self.project)),
                status: self.status(),
                address: "127.0.0.1:0".to_owned(),
            }
        }

        fn start(&self) -> Startup {
            let project = self.project.clone();
            begin(self.locks(), self.listener(), self.front(), move |data| {
                build(project, data, false)
            })
        }

        /// A start whose build waits, so that a hook is in place before the
        /// supervisor can pass it.
        fn start_gated(&self, locks: StartLocks) -> (Startup, oneshot::Sender<()>) {
            let project = self.project.clone();
            let (open, opened) = oneshot::channel::<()>();
            let startup = begin(
                locks,
                self.listener(),
                self.front(),
                move |data| async move {
                    opened.await.expect("the test opens the gate");
                    build(project, data, false).await
                },
            );
            (startup, open)
        }

        /// Each lock on its own, from a fresh process.
        async fn assert_both_held(&self, legacy_before: &[Entry]) {
            contend(&self.project, "legacy-held").await;
            contend(self.root(), "native-held").await;
            assert_eq!(self.legacy_lock(), legacy_before);
        }

        /// After the held write is released: the order of the two unlocks, both
        /// locks free again, and the write's row on disk.
        async fn assert_released_in_order(&self, witness: Witness, legacy_before: &[Entry]) {
            witness
                .ordered_release(self.root(), &self.project, &self.lock_file(), legacy_before)
                .await;
            assert_persisted(self.locks().data, caller()).await;
        }

        fn assert_held(&self) {
            assert!(matches!(
                DataDir::acquire(&self.data, &self.holder),
                Err(DataDirError::Held(_))
            ));
        }

        async fn released(&self) {
            within(async {
                loop {
                    match DataDir::acquire(&self.data, &self.holder) {
                        Ok(_) => return,
                        Err(DataDirError::Held(_)) => sleep(POLL).await,
                        Err(error) => panic!("fixture directory reacquisition: {error}"),
                    }
                }
            })
            .await;
        }

        async fn listener_published(&self) {
            within(async {
                while !self
                    .status()
                    .try_exists()
                    .expect("read fixture listener status")
                {
                    sleep(POLL).await;
                }
            })
            .await;
        }
    }

    async fn settlement_reached(control: &StopControl) {
        within(async {
            while *control.stage.lock().expect("stop stage") != "native owner settlement" {
                sleep(POLL).await;
            }
        })
        .await;
    }

    /// The composer's bound and the engine's fall due together, so either one
    /// reports it. Any other owner error is a different failure.
    fn assert_bounded_incomplete(outcome: &StopResult, admitted: Instant) {
        assert!(
            admitted.elapsed() >= STOP_BOUND,
            "answered before the original deadline: {outcome:?}"
        );
        match outcome {
            Err(StopFailure::Incomplete("native owner settlement")) => {}
            Err(StopFailure::Owner(error))
                if !error.directory_free
                    && error.storage.as_deref().is_some_and(|waiting| {
                        waiting.starts_with("stop incomplete at its bound")
                    }) => {}
            other => panic!("expected a bounded incomplete stop: {other:?}"),
        }
    }

    fn caller() -> Caller {
        Caller {
            project: "synthetic-composer".into(),
            principal: Principal::Owner {
                identity: "fixture-owner".into(),
            },
        }
    }

    async fn build(project: PathBuf, data: Arc<DataDir>, refuse: bool) -> Result<NativeRuntime> {
        build_checking(project, data, async move {
            if refuse {
                return Err(Error::other("invented post-open check refusal"));
            }
            Ok(())
        })
        .await
    }

    async fn build_checking(
        project: PathBuf,
        data: Arc<DataDir>,
        check: impl Future<Output = Result<()>> + Send + 'static,
    ) -> Result<NativeRuntime> {
        build_as(project, data, caller(), check).await
    }

    async fn build_as(
        project: PathBuf,
        data: Arc<DataDir>,
        owner: Caller,
        check: impl Future<Output = Result<()>> + Send + 'static,
    ) -> Result<NativeRuntime> {
        NativeRuntime::build_checked(
            project.clone(),
            data,
            owner,
            project.join("inert-image"),
            EnvSnapshot {
                base: vec![("HOME".into(), project.as_os_str().into())],
                forced: vec![],
            },
            EngineSeams {
                global_config_path: Some(project.join("global.yml")),
                claude_prompt_directory: Some(project.join("claude-prompts")),
                ..Default::default()
            },
            move |_| check,
        )
        .await
    }

    #[tokio::test]
    async fn native_diagnostics_write_each_warning_once_to_stderr_and_detached_log() {
        #[cfg(not(feature = "testing"))]
        use crate::test_output::capture_test_output;
        #[cfg(feature = "testing")]
        use crate::testing::capture_test_output;
        use orch_domain::{
            EffortDiagnostic, EffortReason, EffortStatus, OrchestratorEvent, OrchestratorEventType,
        };
        use std::os::fd::AsFd;

        if capture_test_output(
            "composition::tests::native_diagnostics_write_each_warning_once_to_stderr_and_detached_log",
        ) {
            return;
        }
        // Only this private test subprocess redirects its descriptors. It
        // builds an inactive runtime without a listener or a launch.
        let fixture = Fixture::new();
        let project = &fixture.project;
        let events = native_events();
        let runtime = NativeRuntime::build_checked_with_events(
            project.clone(),
            Arc::new(DataDir::acquire(&fixture.data, &fixture.holder).expect("fixture data lock")),
            caller(),
            project.join("inert-image"),
            EnvSnapshot {
                base: vec![("HOME".into(), project.as_os_str().to_owned())],
                forced: vec![],
            },
            EngineSeams {
                global_config_path: Some(project.join("global.yml")),
                claude_prompt_directory: Some(project.join("claude-prompts")),
                ..Default::default()
            },
            events.clone(),
            |_| async { Ok(()) },
        )
        .await
        .expect("assemble the inactive native runtime");

        let warnings = [
            EffortDiagnostic {
                status: EffortStatus::LegacyIgnored,
                reason: EffortReason::LegacyModelRequired,
            },
            EffortDiagnostic {
                status: EffortStatus::CapabilityUnknown,
                reason: EffortReason::CodexManagedModelDefault,
            },
        ];
        let mut follow = runtime
            .follow_events(&caller())
            .expect("same native event bus");
        let saved = std::io::stderr()
            .as_fd()
            .try_clone_to_owned()
            .expect("save capture descriptor");
        let foreground = fixture.root().join("foreground.stderr");
        let captured = std::fs::File::create(&foreground).expect("private stderr capture");
        nix::unistd::dup2_stderr(&captured).expect("capture foreground stderr");
        let emit = || {
            for warning in warnings {
                events.emit(OrchestratorEvent::OrchestratorError {
                    context: "effort preparation for run private-run-marker".into(),
                    error: format!("{warning} (private-suffix-marker\nforged line)"),
                    fatal: false,
                });
            }
        };
        emit();
        nix::unistd::dup2_stderr(&saved).expect("restore stderr after foreground");

        let log = crate::detach::open_log(project).expect("open the existing detached log");
        nix::unistd::dup2_stderr(&log).expect("model the child's inherited log descriptor");
        let detached =
            crate::detach::DetachedLog::capture(project).expect("capture detached stderr");
        emit();
        drop(detached);
        nix::unistd::dup2_stderr(&saved).expect("restore stderr after detach");

        let expected = warnings.map(|warning| format!("  ⚠ effort preparation: {warning}"));
        for path in [foreground, crate::detach::log_path(project)] {
            let output = std::fs::read_to_string(path).expect("read the captured warning lines");
            assert_eq!(output.lines().collect::<Vec<_>>(), expected);
        }
        for warning in warnings.into_iter().cycle().take(4) {
            let event = within(follow.next())
                .await
                .expect("original event remains on the bus");
            assert!(matches!(&*event,
                OrchestratorEvent::OrchestratorError { error, .. }
                    if error.starts_with(&warning.to_string()) && error.contains("private-suffix-marker")
            ));
        }
        assert_eq!(
            events.listener_count(OrchestratorEventType::OrchestratorError),
            1
        );
        runtime
            .stop()
            .wait()
            .await
            .as_ref()
            .expect("close the inactive native runtime");
    }

    async fn within<T>(future: impl Future<Output = T>) -> T {
        timeout(PROOF_BOUND, future)
            .await
            .expect("fixture proof timed out")
    }

    async fn pending<T>(future: impl Future<Output = T>) {
        let mut future = pin!(future);
        assert!(
            poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx)))
                .await
                .is_pending()
        );
    }

    fn assert_clean(outcome: &StopResult) {
        let report = outcome
            .as_ref()
            .expect("clean fixture stop")
            .as_ref()
            .expect("built fixture owner");
        assert_eq!(report.failed, 0);
        assert_eq!(report.restart_remaining, 0);
        assert!(report.workspace_outstanding.is_empty());
    }

    #[tokio::test]
    async fn stop_before_launch_never_calls_builder() {
        let fixture = Fixture::new();
        let (locks, listener) = (fixture.locks(), fixture.listener());
        let mut startup = begin(locks, listener, fixture.front(), |_| async {
            panic!("Stop before launch must prevent calling the builder");
        });
        startup.request_stop(Instant::now());
        assert!(
            within(startup.wait_ready())
                .await
                .expect_err("prelaunch stop")
                .to_string()
                .contains("before build")
        );
        assert!(
            within(startup.wait_stopped())
                .await
                .as_ref()
                .expect("nothing to settle")
                .is_none()
        );
        fixture.released().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn stop_during_blocking_build_keeps_custody_through_cancelled_waits() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let (entered, entry) = oneshot::channel();
        let (release, resume) = std::sync::mpsc::channel();
        let mut startup = begin(
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            move |data| async move {
                entered
                    .send(())
                    .expect("witness independent build capacity");
                resume
                    .recv_timeout(PROOF_BOUND)
                    .expect("resume the blocking fixture builder");
                build(project, data, false).await
            },
        );
        within(entry)
            .await
            .expect("builder reached blocking barrier");
        pending(startup.wait_ready()).await;
        let admitted = Instant::now();
        startup.request_stop(admitted);
        startup.request_stop(admitted + Duration::from_secs(1));
        assert_eq!(startup.control.admitted().await, admitted);
        assert!(
            within(startup.wait_ready())
                .await
                .expect_err("begun build stopped")
                .to_string()
                .contains("during build")
        );
        pending(startup.wait_stopped()).await;
        fixture.assert_held();
        assert!(
            !fixture
                .status()
                .try_exists()
                .expect("check refused listener")
        );
        release
            .send(())
            .expect("build survives cancelled observations");
        assert_clean(within(startup.wait_stopped()).await);
        assert_clean(startup.wait_stopped().await);
        fixture.released().await;
    }

    #[tokio::test]
    async fn joined_dial_only_starts_reports_no_listener_and_stops() {
        joined_optional_listener_status(JoinedPeerMode::DialOnly).await;
    }

    #[tokio::test]
    async fn joined_without_transport_starts_reports_no_listener_and_stops() {
        joined_optional_listener_status(JoinedPeerMode::Absent).await;
    }

    #[tokio::test]
    async fn joined_with_listener_reports_the_bound_address_and_stops() {
        joined_optional_listener_status(JoinedPeerMode::Listening).await;
    }

    fn admit_peer_transport_stop(control: &StopControl) -> Instant {
        assert!(control.step(Control::admit_build));
        assert!(!control.build_returned(Instant::now(), LineEnd::Done));
        let admitted = control.admit(Instant::now());
        control.lock_stop();
        admitted
    }

    #[tokio::test(start_paused = true)]
    async fn peer_transport_join_failure_is_failed_in_the_stop_ledger() {
        let control = StopControl::new();
        let admitted = admit_peer_transport_stop(&control);
        let result = control
            .settle_transport(admitted, Some(async { false }))
            .await;
        assert!(matches!(result, Err(StopFailure::Transport)));
        control.ledger.settle_by_guard();
        let outcome = control.ledger.outcome().expect("settled stop");
        assert!(outcome.failed.contains(&Line::Transport));
        assert!(!outcome.missed.contains(&Line::Transport));
    }

    #[tokio::test(start_paused = true)]
    async fn peer_transport_timeout_drops_the_join_at_the_original_cut() {
        let control = StopControl::new();
        let admitted = admit_peer_transport_stop(&control);
        // Some of the drain budget has already elapsed before the join starts.
        tokio::time::advance(DRAIN_BOUND / 2).await;
        let (held, mut released) = oneshot::channel::<()>();
        let result = control
            .settle_transport(
                admitted,
                Some(async move {
                    let _held = held;
                    std::future::pending().await
                }),
            )
            .await;
        assert!(matches!(result, Err(StopFailure::Incomplete("transport"))));
        let cut = admitted + DRAIN_BOUND;
        assert!(Instant::now() >= cut && Instant::now() < cut + Duration::from_millis(2));
        assert_eq!(
            released.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        );
        control.ledger.settle_by_guard();
        let outcome = control.ledger.outcome().expect("settled stop");
        assert!(outcome.missed.contains(&Line::Transport));
        assert!(!outcome.failed.contains(&Line::Transport));
    }

    #[tokio::test]
    async fn peer_listener_cleanup_failure_still_releases_the_owner() {
        let fixture = Fixture::new();
        let custody = Custody::new(Arc::new(fixture.locks().data));
        let control = Arc::new(StopControl::new());
        let owner = build(fixture.project.clone(), custody.data(), false)
            .await
            .expect("build the idle fixture owner");
        let mut composition = Composition::new(owner);
        composition
            .prepare(fixture.listener())
            .await
            .expect("prepare listener");
        composition.install().expect("install listener");
        // Force both listener publication and final clearing to fail. The
        // bound socket and SQLite owner still have to be released.
        tokio::fs::create_dir(fixture.status())
            .await
            .expect("block the status path");
        composition.start();
        let admitted = admit_peer_transport_stop(&control);
        assert!(
            within(composition.shutdown(admitted, &control, &custody))
                .await
                .is_err()
        );
        control.ledger.settle_by_guard();
        let outcome = control.ledger.outcome().expect("settled stop");
        assert!(outcome.failed.contains(&Line::Transport));
        drop(custody);
        fixture.released().await;
    }

    enum JoinedPeerMode {
        DialOnly,
        Absent,
        Listening,
    }

    async fn joined_optional_listener_status(mode: JoinedPeerMode) {
        use crate::ops::authorization::fixture_remote_status;
        use serde_json::{Value, json};

        let fixture = Fixture::new();
        let custody = Custody::new(Arc::new(fixture.locks().data));
        let control = Arc::new(StopControl::new());
        let owner = build(fixture.project.clone(), custody.data(), false)
            .await
            .expect("build the joined fixture");
        let dispatch = owner
            .serve_dispatch(control.controls.clone(), false, Some(false), None)
            .await
            .expect("save dispatch off");
        assert!(!dispatch.enabled);

        // Drive the optional peer preparations at the composition seam. The
        // inactive startup driver on this branch always takes a listener.
        let mut composition = Composition::new(owner);
        match mode {
            JoinedPeerMode::DialOnly => {
                let owner = composition.owner();
                composition.transport = Some(
                    NativePeerRuntime::prepare(
                        owner.owner(),
                        owner.take_issuer().expect("take the peer issuer"),
                    )
                    .await
                    .expect("prepare dial-only transport"),
                );
            }
            JoinedPeerMode::Listening => composition
                .prepare(fixture.listener())
                .await
                .expect("prepare listening transport"),
            JoinedPeerMode::Absent => {}
        }
        let address = composition.prepared_address();
        assert_eq!(address.is_some(), matches!(mode, JoinedPeerMode::Listening));
        if !matches!(mode, JoinedPeerMode::Absent) {
            composition.install().expect("install the joined transport");
            composition.start();
        }

        let observation = composition
            .transport
            .as_ref()
            .and_then(NativePeerRuntime::listener_observation);
        let owner = composition.owner();
        let status = within(fixture_remote_status(
            caller(),
            |caller, work| owner.read(caller, work),
            fixture.listener().metadata,
            || observation.and_then(|receiver| receiver.borrow().clone()),
        ))
        .await;
        assert_eq!(status.get("listen_configured"), Some(&Value::Null));
        assert_eq!(
            status.get("listen"),
            Some(&json!(address.map(|bound| bound.to_string())))
        );
        assert_eq!(status.get("controller"), Some(&Value::Null));

        let (_, probe) = tokio::sync::watch::channel(None);
        let registration = owner.install_peer_listener(probe);
        if address.is_some() {
            assert_eq!(
                registration
                    .expect_err("listening already installed its observation")
                    .to_string(),
                "Peer listener observation is already installed"
            );
        } else {
            registration.expect("a start without a listener leaves the observation slot empty");
        }
        let admitted = control.admit(Instant::now());
        assert_clean(&within(composition.shutdown(admitted, &control, &custody)).await);
        drop(custody);
        fixture.released().await;
    }

    #[tokio::test]
    async fn joined_transport_clears_listener_before_owner_settlement() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let (entered, entry) = oneshot::channel();
        let (release, resume) = oneshot::channel();
        let mut startup = begin(
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            move |data| async move {
                let owner = build(project, data, false).await?;
                drop(owner.read(caller(), move |_| {
                    Box::pin(async move {
                        entered.send(()).expect("witness owner read");
                        resume.await.expect("release owner read");
                    })
                }));
                Ok(owner)
            },
        );
        within(startup.wait_ready())
            .await
            .expect("fixture transport started");
        within(entry).await.expect("read callback entered");
        fixture.listener_published().await;
        startup.request_stop(Instant::now());
        pending(startup.wait_stopped()).await;
        settlement_reached(&startup.control).await;
        assert!(
            !fixture
                .status()
                .try_exists()
                .expect("listener status cleared before owner join")
        );
        fixture.assert_held();
        pending(startup.wait_stopped()).await;
        release
            .send(())
            .expect("owner still holds the read callback");
        assert_clean(within(startup.wait_stopped()).await);
        fixture.released().await;
    }

    #[tokio::test]
    async fn reversed_composer_order_blocks_owner_while_real_listener_is_live() {
        let fixture = Fixture::new();
        let mut startup = fixture.start();
        within(startup.wait_ready())
            .await
            .expect("fixture transport started");
        fixture.listener_published().await;
        startup
            .control
            .reverse_shutdown
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let admitted = Instant::now();
        startup.request_stop(admitted);
        settlement_reached(&startup.control).await;
        assert!(
            fixture
                .status()
                .try_exists()
                .expect("the joined-order assertion must fail here")
        );
        fixture.assert_held();
        let result = timeout(STOP_BOUND + PROOF_BOUND, startup.wait_stopped())
            .await
            .expect("bounded reversed-order outcome");
        assert_bounded_incomplete(result, admitted);
        fixture.released().await;
        // The transport join is dropped at the cut, which has passed. Its
        // listener's status is then cleared on a task of its own.
        within(async {
            while fixture
                .status()
                .try_exists()
                .expect("reversed control finally stopped its listener")
            {
                sleep(POLL).await;
            }
        })
        .await;
    }

    #[tokio::test]
    async fn post_open_refusal_and_panicked_builder_release_directory() {
        for refuse in [true, false] {
            let fixture = Fixture::new();
            let project = fixture.project.clone();
            let mut startup = begin(
                fixture.locks(),
                fixture.listener(),
                fixture.front(),
                move |data| async move {
                    assert!(refuse, "invented builder panic");
                    build(project, data, true).await
                },
            );
            let error = within(startup.wait_ready())
                .await
                .expect_err("fixture build failure");
            assert!(error.to_string().contains(if refuse {
                "post-open check refusal"
            } else {
                "invented builder panic"
            }));
            startup.request_stop(Instant::now());
            assert!(matches!(
                within(startup.wait_stopped()).await,
                Err(StopFailure::Build(_))
            ));
            fixture.released().await;
            assert!(
                !fixture
                    .status()
                    .try_exists()
                    .expect("failed build did not start listener")
            );
        }
    }

    #[tokio::test]
    async fn preparation_refusal_joins_owner_and_releases_directory() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let mut listener = fixture.listener();
        listener.metadata = FileRemoteStore::new(Paths::new(fixture.project.join("other")));
        let mut startup = begin(fixture.locks(), listener, fixture.front(), move |data| {
            build(project, data, false)
        });
        assert!(
            within(startup.wait_ready())
                .await
                .expect_err("foreign metadata refuses transport preparation")
                .to_string()
                .contains("metadata identity mismatch")
        );
        assert_clean(within(startup.wait_stopped()).await);
        fixture.released().await;
        assert!(
            !fixture
                .status()
                .try_exists()
                .expect("no refused listener publication")
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn linked_legacy_post_open_refusal_keeps_both_locks() {
        let fixture = Fixture::with_legacy_lock_file();
        let legacy_before = fixture.legacy_lock();
        let project = fixture.project.clone();
        let root = fixture.root().to_owned();
        let (observed, observation) = oneshot::channel();
        let mut startup = begin(
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            move |data| async move {
                let legacy_root = project.clone();
                build_checking(project, data, async move {
                    contend(&legacy_root, "legacy-held").await;
                    contend(&root, "native-held").await;
                    observed.send(()).expect("report both locks held");
                    Err(Error::other("invented post-open check refusal"))
                })
                .await
            },
        );
        assert!(
            within(startup.wait_ready())
                .await
                .expect_err("the check refuses the start")
                .to_string()
                .contains("post-open check refusal")
        );
        within(observation)
            .await
            .expect("both locks were seen held after the open");
        startup.request_stop(Instant::now());
        assert!(matches!(
            within(startup.wait_stopped()).await,
            Err(StopFailure::Build(_))
        ));
        fixture.released().await;
        assert_eq!(fixture.legacy_lock(), legacy_before);
        contend(&fixture.project, "legacy-free").await;
        contend(fixture.root(), "native-free").await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn dropping_the_composition_during_a_write_keeps_both_start_locks() {
        let fixture = Fixture::with_legacy_lock_file();
        let legacy_before = fixture.legacy_lock();
        let mut locks = fixture.locks();
        let release = witness(&mut locks.data);
        let mut composition = Composition::new(
            build(fixture.project.clone(), Arc::new(locks.data), false)
                .await
                .expect("build fixture owner"),
        );
        composition
            .prepare(fixture.listener())
            .await
            .expect("prepare real transport");
        composition.install().expect("install real transport");
        composition.start();
        fixture.listener_published().await;
        let (held, allow_commit) = held_write();
        until_entered(composition.owner().write(caller(), held.work), held.entered).await;
        drop(composition);
        fixture.assert_both_held(&legacy_before).await;
        allow_commit.send(()).expect("release the writer");
        fixture
            .assert_released_in_order(release, &legacy_before)
            .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn post_open_failure_during_a_write_keeps_both_start_locks() {
        let fixture = Fixture::with_legacy_lock_file();
        let legacy_before = fixture.legacy_lock();
        let mut locks = fixture.locks();
        let release = witness(&mut locks.data);
        let project = fixture.project.clone();
        let (held, allow_commit) = held_write();
        let front = fixture.front();
        let mut startup = begin(locks, fixture.listener(), front, move |data| async move {
            let owner = build(project, data, false).await?;
            until_entered(owner.write(caller(), held.work), held.entered).await;
            // The unpublished runtime drops with this failure.
            Err(Error::other("invented failure after the open"))
        });
        assert!(
            within(startup.wait_ready())
                .await
                .expect_err("fixture build failure")
                .to_string()
                .contains("failure after the open")
        );
        startup.request_stop(Instant::now());
        assert!(matches!(
            within(startup.wait_stopped()).await,
            Err(StopFailure::Build(_))
        ));
        drop(startup);
        fixture.assert_both_held(&legacy_before).await;
        allow_commit.send(()).expect("release the writer");
        fixture
            .assert_released_in_order(release, &legacy_before)
            .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn discarding_an_incomplete_composed_stop_keeps_both_start_locks() {
        let fixture = Fixture::with_legacy_lock_file();
        let legacy_before = fixture.legacy_lock();
        let mut locks = fixture.locks();
        let release = witness(&mut locks.data);
        let (held, allow_commit) = held_write();
        let (mut startup, open) = fixture.start_gated(locks);
        *startup
            .control
            .hooks
            .after_start
            .lock()
            .expect("write hook") = Some((caller(), held));
        open.send(()).expect("let the build run");
        within(startup.wait_ready())
            .await
            .expect("fixture transport started with an entered write");
        let admitted = Instant::now();
        startup.request_stop(admitted);
        let outcome = timeout(STOP_BOUND + PROOF_BOUND, startup.wait_stopped())
            .await
            .expect("bounded incomplete outcome");
        assert_bounded_incomplete(outcome, admitted);
        drop(startup);
        assert!(
            !fixture
                .status()
                .try_exists()
                .expect("the transport was joined before the owner")
        );
        fixture.assert_both_held(&legacy_before).await;
        allow_commit.send(()).expect("release the writer");
        fixture
            .assert_released_in_order(release, &legacy_before)
            .await;
    }

    #[tokio::test]
    async fn stop_between_preparation_and_install_starts_nothing() {
        let fixture = Fixture::new();
        let (arrive, arrived) = oneshot::channel();
        let (resume, resumed) = oneshot::channel();
        // The current-thread supervisor has not run yet.
        let mut startup = fixture.start();
        *startup
            .control
            .hooks
            .before_launch_install
            .lock()
            .expect("launch install hook") = Some(Box::new(|_| panic!("Stop won before install")));
        *startup
            .control
            .hooks
            .before_install
            .lock()
            .expect("install hook") = Some((arrive, resumed));
        assert!(
            within(arrived)
                .await
                .expect("preparation finished")
                .is_some(),
            "the transport is prepared and bound"
        );
        startup.request_stop(Instant::now());
        pending(startup.wait_stopped()).await;
        resume.send(()).expect("resume the install boundary");
        assert!(
            within(startup.wait_ready())
                .await
                .expect_err("Stop won the install")
                .to_string()
                .contains("before transport install")
        );
        assert_clean(within(startup.wait_stopped()).await);
        fixture.released().await;
        assert!(
            !fixture
                .status()
                .try_exists()
                .expect("a transport never started publishes nothing")
        );
    }

    #[tokio::test]
    async fn launch_routes_install_once_before_ready() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let mut saving = saving(&fixture, false, true, move |data| {
            build(project, data, false)
        });
        *saving
            .startup
            .control
            .hooks
            .with_owner
            .lock()
            .expect("owner hook") = Some(Box::new(|owner| {
            assert!(matches!(
                owner.install_launches(Arc::new(IdleDisk)),
                Err(LaunchError::Runtime(NativeReadError::NotPermitted))
            ));
        }));
        within(saving.answered)
            .await
            .expect("the saved switch answered");
        pending(saving.startup.wait_ready()).await;
        assert_eq!(saving.published.load(Ordering::SeqCst), 0);

        saving.resume.send(()).expect("allow installation");
        within(saving.startup.wait_ready())
            .await
            .expect("READY after installation");
        assert_eq!(saving.published.load(Ordering::SeqCst), 1);
        saving.startup.request_stop(Instant::now());
        assert_clean(within(saving.startup.wait_stopped()).await);
        fixture.released().await;
    }

    #[tokio::test]
    async fn launch_install_failure_cleans_up_before_ready() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let start = watched(&fixture, move |data| build(project, data, false));
        let mut startup = start.startup;
        *startup
            .control
            .hooks
            .before_launch_install
            .lock()
            .expect("launch install hook") = Some(Box::new(|owner| {
            owner
                .install_launches(Arc::new(IdleDisk))
                .expect("the saved switch is ready before launch installation");
        }));

        let error = within(startup.wait_ready())
            .await
            .expect_err("duplicate installation");
        assert!(
            error.to_string().contains("install native launch routes"),
            "{error}"
        );
        assert_eq!(start.published.load(Ordering::SeqCst), 0);
        assert_eq!(
            *startup.control.hooks.peers.lock().expect("peer record"),
            ["prepare"]
        );
        assert_clean(within(startup.wait_stopped()).await);
        fixture.released().await;
        fixture.assert_no_socket();
        assert!(
            !fixture
                .status()
                .try_exists()
                .expect("no peer status published")
        );
    }

    #[tokio::test]
    async fn unwind_drops_real_transport_before_owner() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let data = Arc::new(fixture.locks().data);
        let listener = fixture.listener();
        let (started, ready) = oneshot::channel();
        let (panic_now, unwind) = oneshot::channel();
        let task = tokio::spawn(async move {
            let mut composition = Composition::new(
                build(project, data, false)
                    .await
                    .expect("build fixture owner"),
            );
            composition
                .prepare(listener)
                .await
                .expect("prepare real transport");
            composition.install().expect("install real transport");
            composition.start();
            let weak = Arc::downgrade(&composition.owner().owner());
            started.send(weak).expect("announce started fixture");
            unwind.await.expect("signal fixture unwind");
            panic!("invented composer panic");
        });
        let weak = within(ready).await.expect("started fixture");
        fixture.listener_published().await;
        panic_now.send(()).expect("unwind the composition");
        assert!(within(task).await.expect_err("fixture panicked").is_panic());
        fixture.released().await;
        assert!(weak.upgrade().is_none());
        assert!(
            !fixture
                .status()
                .try_exists()
                .expect("unwound transport cleared listener")
        );
    }

    #[tokio::test]
    async fn each_source_before_launch_admits_no_build() {
        for source in SOURCES {
            let fixture = Fixture::with_legacy_lock_file();
            let called = Arc::new(AtomicBool::new(false));
            let builder = called.clone();
            let start = watched(&fixture, move |_| async move {
                builder.store(true, Ordering::SeqCst);
                Err(Error::other("no build was admitted"))
            });
            // The current-thread supervisor has not run yet.
            let (driver, waiter) = raise(source, start.startup, &start.signal);
            assert!(
                joined(driver).await.expect("nothing to settle").is_none(),
                "{source:?}"
            );
            assert!(!called.load(Ordering::SeqCst), "{source:?}");
            assert_eq!(start.published.load(Ordering::SeqCst), 0, "{source:?}");
            assert_refused(waiter, "before build").await;
            fixture.released().await;
            contend(&fixture.project, "legacy-free").await;
            contend(fixture.root(), "native-free").await;
        }
    }

    #[tokio::test]
    async fn each_source_during_a_held_build_starts_nothing() {
        for source in SOURCES {
            let fixture = Fixture::new();
            let project = fixture.project.clone();
            let (entered, entry) = oneshot::channel();
            let (release, resume) = oneshot::channel::<()>();
            let start = watched(&fixture, move |data| {
                build_checking(project, data, async move {
                    entered.send(()).expect("report the held build");
                    resume.await.expect("release the held build");
                    Ok(())
                })
            });
            let control = start.startup.control.clone();
            within(entry).await.expect("the build reached its check");
            let (mut driver, waiter) = raise(source, start.startup, &start.signal);
            // T0 does not wait for the build.
            within(control.admitted()).await;
            assert_refused(waiter, "during build").await;
            pending(&mut driver).await;
            fixture.assert_held();
            release.send(()).expect("the build is still owned");
            assert_clean(&joined(driver).await);
            assert!(!control.lock().build_outstanding(), "{source:?}");
            assert_eq!(start.published.load(Ordering::SeqCst), 0, "{source:?}");
            assert!(
                !fixture
                    .status()
                    .try_exists()
                    .expect("no listener publication"),
                "{source:?}"
            );
            fixture.released().await;
        }
    }

    #[tokio::test]
    async fn each_source_after_preparation_starts_nothing() {
        for source in SOURCES {
            let fixture = Fixture::new();
            let project = fixture.project.clone();
            let (arrive, arrived) = oneshot::channel();
            let (resume, resumed) = oneshot::channel();
            let start = watched(&fixture, move |data| build(project, data, false));
            *start
                .startup
                .control
                .hooks
                .before_install
                .lock()
                .expect("install hook") = Some((arrive, resumed));
            assert!(
                within(arrived)
                    .await
                    .expect("preparation finished")
                    .is_some(),
                "the transport is prepared and bound"
            );
            let (driver, waiter) = raise(source, start.startup, &start.signal);
            resume.send(()).expect("resume the install boundary");
            assert_clean(&joined(driver).await);
            assert_refused(waiter, "before transport install").await;
            assert_eq!(start.published.load(Ordering::SeqCst), 0, "{source:?}");
            assert!(
                !fixture
                    .status()
                    .try_exists()
                    .expect("a transport never started publishes nothing"),
                "{source:?}"
            );
            fixture.released().await;
        }
    }

    #[tokio::test]
    async fn a_stop_between_activation_and_ready_withdraws_the_permit() {
        for source in SOURCES {
            let fixture = Fixture::new();
            let project = fixture.project.clone();
            let (entered, entry) = oneshot::channel();
            let (release, resume) = oneshot::channel();
            let (arrive, arrived) = oneshot::channel();
            let (proceed, proceeded) = oneshot::channel();
            let start = watched(&fixture, move |data| async move {
                let owner = build(project, data, false).await?;
                // Holds the owner's settlement, to see the order of the joins.
                drop(owner.read(caller(), move |_| {
                    Box::pin(async move {
                        entered.send(()).expect("witness owner read");
                        resume.await.expect("release owner read");
                    })
                }));
                Ok(owner)
            });
            let control = start.startup.control.clone();
            *control.hooks.before_ready.lock().expect("ready hook") = Some((arrive, proceeded));
            within(arrived).await.expect("activated and started");
            within(entry).await.expect("read callback entered");
            fixture.listener_published().await;
            assert_eq!(control.lock().phase(), ControlPhase::Ready);
            let (driver, waiter) = raise(source, start.startup, &start.signal);
            proceed.send(()).expect("resume before READY");
            settlement_reached(&control).await;
            assert!(
                !fixture
                    .status()
                    .try_exists()
                    .expect("the transport was joined before the owner"),
                "{source:?}"
            );
            fixture.assert_held();
            release
                .send(())
                .expect("owner still holds the read callback");
            assert_clean(&joined(driver).await);
            assert_refused(waiter, "before READY").await;
            assert_eq!(start.published.load(Ordering::SeqCst), 0, "{source:?}");
            fixture.released().await;
        }
    }

    #[tokio::test]
    async fn a_loss_without_t0_already_withdraws_the_permit() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let (arrive, arrived) = oneshot::channel();
        let (proceed, proceeded) = oneshot::channel();
        let start = watched(&fixture, move |data| build(project, data, false));
        let mut startup = start.startup;
        *startup
            .control
            .hooks
            .before_ready
            .lock()
            .expect("ready hook") = Some((arrive, proceeded));
        within(arrived).await.expect("activated and started");
        startup.control.controls.fences().publish_loss();
        assert_eq!(startup.control.t0(), None);
        proceed.send(()).expect("resume before READY");
        assert!(
            within(startup.wait_ready())
                .await
                .expect_err("ownership is lost")
                .to_string()
                .contains("before READY")
        );
        assert_clean(within(startup.wait_stopped()).await);
        assert_eq!(start.published.load(Ordering::SeqCst), 0);
        fixture.released().await;
    }

    #[tokio::test]
    async fn an_uninterrupted_start_publishes_once() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let start = watched(&fixture, move |data| build(project, data, false));
        let mut startup = start.startup;
        within(startup.wait_ready())
            .await
            .expect("READY was published");
        assert_eq!(start.published.load(Ordering::SeqCst), 1);
        fixture.listener_published().await;
        pending(startup.wait_stopped()).await;
        assert_eq!(startup.control.t0(), None);
        startup.request_stop(Instant::now());
        assert_clean(within(startup.wait_stopped()).await);
        assert_eq!(start.published.load(Ordering::SeqCst), 1);
        fixture.released().await;
    }

    #[tokio::test]
    async fn a_stop_after_ready_is_an_ordinary_stop() {
        for source in SOURCES {
            let fixture = Fixture::new();
            let project = fixture.project.clone();
            let mut start = watched(&fixture, move |data| build(project, data, false));
            within(start.startup.wait_ready())
                .await
                .expect("READY was published");
            fixture.listener_published().await;
            let (driver, _waiter) = raise(source, start.startup, &start.signal);
            assert_clean(&joined(driver).await);
            assert_eq!(start.published.load(Ordering::SeqCst), 1, "{source:?}");
            assert!(
                !fixture
                    .status()
                    .try_exists()
                    .expect("listener status cleared"),
                "{source:?}"
            );
            fixture.released().await;
        }
    }

    #[tokio::test]
    async fn a_blocked_publication_does_not_delay_t0() {
        for source in [Source::Signal, Source::Owner] {
            let fixture = Fixture::new();
            let project = fixture.project.clone();
            let (signal, signals) = injected();
            let (entered, entry) = oneshot::channel();
            let (release, blocked) = std::sync::mpsc::channel::<()>();
            let publish = move |_: StartupDispatch| {
                entered.send(()).expect("report the publication");
                // Longer than the wait for the whole stop below.
                let _ = blocked.recv_timeout(STOP_BOUND + PROOF_BOUND);
                Ok(())
            };
            let startup = Startup::begin(
                Arc::new(StopControl::new()),
                fixture.locks(),
                fixture.listener(),
                fixture.front(),
                signals,
                publish,
                move |data| build(project, data, false),
            );
            let control = startup.control.clone();
            within(entry).await.expect("publication began");
            let (mut driver, waiter) = raise(source, startup, &signal);
            let t0 = within(control.admitted()).await;
            pending(&mut driver).await;
            // The stop ends while the publication is still blocked.
            assert_clean(&joined(driver).await);
            assert!(t0.elapsed() >= PUBLICATION_BOUND, "{source:?}");
            assert_refused(waiter, "while publishing READY").await;
            release.send(()).expect("the publication is still blocked");
            fixture.released().await;
        }
    }

    #[tokio::test]
    async fn a_failed_publication_stops_the_start() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let mut startup = Startup::begin(
            Arc::new(StopControl::new()),
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            injected().1,
            |_| Err(Error::other("invented publication failure")),
            move |data| build(project, data, false),
        );
        assert!(
            within(startup.wait_ready())
                .await
                .expect_err("READY was not published")
                .to_string()
                .contains("invented publication failure")
        );
        // No source of its own: the failure admits the stop.
        assert_clean(within(startup.wait_stopped()).await);
        fixture.released().await;
    }

    #[tokio::test]
    async fn a_visible_signal_is_seen_with_the_task_budget_spent() {
        let (signal, mut signals) = injected();
        signal.send(()).expect("deliver the signal");
        while tokio::task::coop::has_budget_remaining() {
            tokio::task::coop::consume_budget().await;
        }
        assert!(
            !signals.try_recv(),
            "control: the plain look answers Pending"
        );
        assert!(visible(&mut signals));
    }

    type Client = BufReader<UnixStream>;

    /// A client of the startup socket that has sent `hello`, if any. The pause
    /// lets the daemon read it before the next one connects.
    async fn connect(fixture: &Fixture, hello: Option<Hello>) -> Client {
        let mut client = within(UnixStream::connect(fixture.socket()))
            .await
            .expect("connect to the startup socket");
        if let Some(hello) = hello {
            send_hello(&mut client, hello).await;
        }
        sleep(POLL).await;
        BufReader::new(client)
    }

    async fn send_hello(client: &mut (impl AsyncWriteExt + Unpin), hello: Hello) {
        let mut frame = serde_json::to_vec(&HelloFrame { hello }).expect("a hello encodes");
        frame.push(b'\n');
        within(client.write_all(&frame))
            .await
            .expect("send the hello");
    }

    fn root(config: &ServerConfig) -> WirePath {
        WirePath::new(&config.project_root).expect("a short path")
    }

    fn stop_hello(config: &ServerConfig) -> Hello {
        Hello::stop(root(config), config.project_id)
    }

    fn session_hello(config: &ServerConfig) -> Hello {
        let caller = WireCaller {
            kind: CallerKind::Cli,
            agent_id: None,
            pid: None,
        };
        Hello::session(
            root(config),
            config.project_id,
            &caller,
            SessionMode::Normal,
        )
    }

    async fn reply(client: &mut (impl AsyncBufReadExt + Unpin)) -> Reply {
        reply_within(client, PROOF_BOUND).await
    }

    async fn reply_within(client: &mut (impl AsyncBufReadExt + Unpin), bound: Duration) -> Reply {
        let mut line = String::new();
        timeout(bound, client.read_line(&mut line))
            .await
            .expect("a reply in time")
            .expect("a readable reply");
        serde_json::from_str::<HandshakeReply>(&line)
            .expect("a handshake reply")
            .into_reply()
            .expect("exactly one of welcome and reject")
    }

    async fn stop_state(client: &mut (impl AsyncBufReadExt + Unpin)) -> Option<StopState> {
        match reply(client).await {
            Reply::Welcome(welcome) => welcome.stop_state,
            Reply::Reject(reject) => panic!("expected a welcome, got {reject:?}"),
        }
    }

    /// Still open, and nothing has arrived.
    async fn quiet(client: &mut Client) -> bool {
        timeout(QUIET, client.fill_buf()).await.is_err()
    }

    /// Everything that arrives until the close.
    async fn rest(client: &mut (impl AsyncReadExt + Unpin)) -> Vec<u8> {
        let mut rest = Vec::new();
        within(client.read_to_end(&mut rest))
            .await
            .expect("the close is clean");
        rest
    }

    /// A start whose build waits after the open until the test releases it.
    async fn held(fixture: &Fixture) -> (Watched, oneshot::Sender<()>) {
        let project = fixture.project.clone();
        let (entered, entry) = oneshot::channel();
        let (release, resume) = oneshot::channel::<()>();
        let start = watched(fixture, move |data| {
            build_checking(project, data, async move {
                entered.send(()).expect("report the held build");
                resume.await.expect("release the held build");
                Ok(())
            })
        });
        within(entry).await.expect("the build reached its check");
        (start, release)
    }

    #[tokio::test]
    async fn owner_stop_during_a_held_build_wins_over_waiting_sessions() {
        let fixture = Fixture::with_legacy_lock_file();
        let (start, release) = held(&fixture).await;
        let mut startup = start.startup;
        let config = fixture.config();
        let mut sessions = Vec::new();
        for _ in 0..limits::MAX_SESSIONS {
            sessions.push(connect(&fixture, Some(session_hello(&config))).await);
        }
        let mut beyond = connect(&fixture, Some(session_hello(&config))).await;
        assert!(
            matches!(reply(&mut beyond).await, Reply::Reject(r) if r.code == RejectCode::Busy),
            "the waiting list is full"
        );
        let mut silent = Vec::new();
        for _ in 0..limits::PRE_HANDSHAKE_SLOTS {
            silent.push(connect(&fixture, None).await);
        }

        let mut stop = connect(&fixture, Some(stop_hello(&config))).await;
        assert!(
            rest(&mut silent[0]).await.is_empty(),
            "the oldest silent connection made room"
        );
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
        for session in &mut sessions {
            assert!(rest(session).await.is_empty(), "no welcome before READY");
        }
        assert!(startup.control.lock().build_outstanding());
        fixture.assert_held();
        release.send(()).expect("the build is still owned");
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Completed));
        assert!(rest(&mut stop).await.is_empty());
        assert_clean(within(startup.wait_stopped()).await);
        assert_eq!(start.published.load(Ordering::SeqCst), 0);
        assert!(
            !fixture
                .status()
                .try_exists()
                .expect("no transport was started")
        );
        fixture.assert_no_socket();
        fixture.released().await;
        contend(&fixture.project, "legacy-free").await;
        contend(fixture.root(), "native-free").await;
    }

    #[tokio::test]
    async fn a_stop_from_any_source_closes_the_waiting_sessions() {
        for source in SOURCES {
            let fixture = Fixture::new();
            let (start, release) = held(&fixture).await;
            let mut session = connect(&fixture, Some(session_hello(&fixture.config()))).await;
            assert!(quiet(&mut session).await, "{source:?}");
            let (driver, _waiter) = raise(source, start.startup, &start.signal);
            // Before the build ends, so this is not the close of the intake.
            assert!(rest(&mut session).await.is_empty(), "{source:?}");
            release.send(()).expect("the build is still owned");
            assert_clean(&joined(driver).await);
            fixture.assert_no_socket();
            fixture.released().await;
        }
    }

    #[tokio::test]
    async fn later_stops_get_only_the_final_reply_and_the_places_are_bounded() {
        let fixture = Fixture::new();
        let (start, release) = held(&fixture).await;
        let mut startup = start.startup;
        let config = fixture.config();
        let mut first = connect(&fixture, Some(stop_hello(&config))).await;
        assert_eq!(stop_state(&mut first).await, Some(StopState::Accepted));
        let mut later = Vec::new();
        for _ in 0..OBSERVER_PLACES {
            later.push(connect(&fixture, Some(stop_hello(&config))).await);
        }
        within(async {
            while startup.control.observers.later.receiver_count() < OBSERVER_PLACES {
                sleep(POLL).await;
            }
        })
        .await;
        let mut refused = connect(&fixture, Some(stop_hello(&config))).await;
        assert!(rest(&mut refused).await.is_empty(), "no place, no frame");
        release.send(()).expect("the build is still owned");
        assert_eq!(stop_state(&mut first).await, Some(StopState::Completed));
        for stop in &mut later {
            assert_eq!(stop_state(stop).await, Some(StopState::Completed));
            assert!(rest(stop).await.is_empty());
        }
        assert_clean(within(startup.wait_stopped()).await);
        fixture.released().await;
    }

    #[tokio::test]
    async fn accepted_waits_until_the_publication_has_ended() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let (entered, entry) = oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel::<()>();
        let publish = move |_: StartupDispatch| {
            entered.send(()).expect("report the publication");
            blocked
                .recv_timeout(PROOF_BOUND)
                .expect("the test releases the publication");
            Ok(())
        };
        let mut startup = Startup::begin(
            Arc::new(StopControl::new()),
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            injected().1,
            publish,
            move |data| build(project, data, false),
        );
        within(entry).await.expect("publication began");
        let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
        within(startup.control.admitted()).await;
        assert!(
            quiet(&mut stop).await,
            "no Accepted while the publication runs"
        );
        release.send(()).expect("the publication is blocked");
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Completed));
        assert!(rest(&mut stop).await.is_empty());
        assert_clean(within(startup.wait_stopped()).await);
        fixture.released().await;
    }

    #[tokio::test]
    async fn a_blocked_publication_leaves_only_the_final_reply() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let (entered, entry) = oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel::<()>();
        let publish = move |_: StartupDispatch| {
            entered.send(()).expect("report the publication");
            let _ = blocked.recv_timeout(STOP_BOUND + PROOF_BOUND);
            Ok(())
        };
        let mut startup = Startup::begin(
            Arc::new(StopControl::new()),
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            injected().1,
            publish,
            move |data| build(project, data, false),
        );
        within(entry).await.expect("publication began");
        let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
        // The first frame is the final one: a second or more has passed and no
        // `Accepted` came with it.
        match reply(&mut stop).await {
            Reply::Reject(reject) => {
                assert_eq!(reject.code, RejectCode::StopFailed);
                assert_eq!(
                    reject.message.as_str(),
                    "daemon cleanup was incomplete; recovery evidence is kept; \
                     missed: composition"
                );
            }
            Reply::Welcome(welcome) => panic!("a publication still runs: {welcome:?}"),
        }
        assert!(rest(&mut stop).await.is_empty());
        assert!(
            startup.control.publishing.load(Ordering::SeqCst),
            "the reply came while the publisher was blocked"
        );
        assert_clean(within(startup.wait_stopped()).await);
        fixture.assert_no_socket();
        release.send(()).expect("the publication is still blocked");
        fixture.released().await;
    }

    #[tokio::test]
    async fn ready_serves_the_waiting_sessions() {
        // A native runtime has no session layer yet: the 1.0 one of a daemon on
        // its own invented project stands in.
        let daemon = crate::lifecycle::test_support::start(false, None).await;
        let config = daemon.running.server.config.clone();
        let server = Server::new(config.clone(), daemon.running.handler.clone());
        let fixture = Fixture::new();
        let served = server.clone();
        let front = Front {
            socket: fixture.socket(),
            config: config.clone(),
            serve: Box::new(move |_: &NativeRuntime, _| Some(served)),
            dispatch: None,
        };
        let project = fixture.project.clone();
        let (open, opened) = oneshot::channel::<()>();
        let mut startup = begin(
            fixture.locks(),
            fixture.listener(),
            front,
            move |data| async move {
                opened.await.expect("the test opens the gate");
                build(project, data, false).await
            },
        );
        fixture.socket_bound().await;
        let mut session = connect(&fixture, Some(session_hello(&config))).await;
        assert!(quiet(&mut session).await, "no welcome before READY");
        open.send(()).expect("let the build run");
        within(startup.wait_ready())
            .await
            .expect("READY was published");
        assert!(matches!(reply(&mut session).await, Reply::Welcome(w) if w.compatible));

        let mut stop = connect(&fixture, Some(stop_hello(&config))).await;
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Completed));
        // The Stop drains the session that was handed over.
        rest(&mut session).await;
        assert_clean(within(startup.wait_stopped()).await);
        fixture.assert_no_socket();
        fixture.released().await;
        assert!(server.wait_idle(PROOF_BOUND).await);
        drop(server);
        assert_eq!(daemon.running.shutdown().await.code, 0);
    }

    /// A session front that answers `daemon.stop` on the composer's own latch,
    /// and may stay busy for a while after its connection has ended.
    struct StopSessions {
        latch: Arc<StopControl>,
        lingers: Duration,
        ended: Arc<AtomicBool>,
        reply_padding: usize,
        callers: Option<Arc<tokio::sync::Barrier>>,
    }

    struct Stops {
        latch: Arc<StopControl>,
        reply_padding: usize,
        callers: Option<Arc<tokio::sync::Barrier>>,
    }

    impl Requests for Stops {
        fn accept(&mut self, frame: RequestFrame3) -> Work {
            assert!(matches!(frame.req, Request::DaemonStop(_)), "a stop alone");
            let latch = self.latch.clone();
            let reply_padding = self.reply_padding;
            let callers = self.callers.clone();
            Box::pin(async move {
                let id = frame.id.0.get();
                if let Some(callers) = callers {
                    callers.wait().await;
                }
                let line = match answer(&*latch).await {
                    Ok(outcome) => format!("{{\"id\":{id},\"clean\":{}}}", outcome.clean),
                    Err(error) => format!(
                        "{{\"id\":{id},\"err\":\"{:?}\",\"execution\":\"{:?}\"}}",
                        error.code, error.execution
                    ),
                };
                let mut line = line.into_bytes();
                line.resize(line.len() + reply_padding, b' ');
                line.push(b'\n');
                Answer::Change(line)
            })
        }

        fn retire(&mut self) {}
    }

    impl JoinedSessions for StopSessions {
        fn serve(
            &self,
            connection: JoinedConnection,
        ) -> Pin<Box<dyn Future<Output = std::result::Result<(), ErrorBody>> + Send + '_>> {
            Box::pin(async move {
                let JoinedConnection {
                    reader,
                    write,
                    session,
                    peer,
                    drain,
                    ..
                } = connection;
                let mut requests = Stops {
                    latch: self.latch.clone(),
                    reply_padding: self.reply_padding,
                    callers: self.callers.clone(),
                };
                joined::open(session, peer)
                    .1
                    .serve(reader, write, drain, &mut requests)
                    .await;
                sleep(self.lingers).await;
                self.ended.store(true, Ordering::SeqCst);
                Ok(())
            })
        }

        fn session_counts(&self, _: u32, _: u64) {}
    }

    /// A composed start over an invented project whose sessions reach `latch`.
    async fn stop_front(
        fixture: &Fixture,
        latch: &Arc<StopControl>,
        lingers: Duration,
        reply_padding: usize,
        callers: Option<Arc<tokio::sync::Barrier>>,
    ) -> (Startup, Arc<AtomicBool>) {
        let ended = Arc::new(AtomicBool::new(false));
        let server = Server::joined(
            fixture.config(),
            Arc::new(StopSessions {
                latch: latch.clone(),
                lingers,
                ended: ended.clone(),
                reply_padding,
                callers,
            }),
        );
        let mut front = fixture.front();
        front.serve = Box::new(move |_: &NativeRuntime, _| Some(server));
        let project = fixture.project.clone();
        let mut startup = Startup::begin(
            latch.clone(),
            fixture.locks(),
            fixture.listener(),
            front,
            injected().1,
            |_| Ok(()),
            move |data| build(project, data, false),
        );
        within(startup.wait_ready())
            .await
            .expect("READY was published");
        (startup, ended)
    }

    fn joined_hello(config: &ServerConfig) -> Hello {
        let mut hello = session_hello(config);
        hello.protocol = orch_proto::v3::PROTOCOL;
        hello
    }

    async fn stop_session(
        fixture: &Fixture,
        latch: &Arc<StopControl>,
        lingers: Duration,
    ) -> (Startup, Client, Arc<AtomicBool>) {
        let (startup, ended) = stop_front(fixture, latch, lingers, 0, None).await;
        let mut session = connect(fixture, Some(joined_hello(&fixture.config()))).await;
        assert!(matches!(reply(&mut session).await, Reply::Welcome(w) if w.compatible));
        (startup, session, ended)
    }

    #[tokio::test]
    async fn a_session_stop_is_answered_and_the_session_outlives_no_lock() {
        let fixture = Fixture::new();
        let latch = Arc::new(StopControl::new());
        let (mut startup, mut session, ended) =
            stop_session(&fixture, &latch, Duration::from_millis(200)).await;
        within(
            session
                .get_mut()
                .write_all(b"{\"id\":1,\"req\":{\"op\":\"daemon.stop\",\"args\":{}}}\n"),
        )
        .await
        .expect("send the stop");
        let mut line = String::new();
        within(session.read_line(&mut line)).await.expect("a reply");
        assert_eq!(line, "{\"id\":1,\"clean\":true}\n");
        // The client leaves, so the session ends without its drain's linger.
        drop(session);
        assert_clean(within(startup.wait_stopped()).await);
        assert!(
            ended.load(Ordering::SeqCst),
            "the stop ended beside a session that was still being served"
        );
        fixture.released().await;
    }

    #[tokio::test]
    async fn a_session_that_does_not_end_cannot_hold_the_stop() {
        let fixture = Fixture::new();
        let latch = Arc::new(StopControl::new());
        let (mut startup, session, ended) =
            stop_session(&fixture, &latch, Duration::from_secs(600)).await;
        startup.request_stop(Instant::now());
        drop(session);
        assert_clean(within(startup.wait_stopped()).await);
        assert!(!ended.load(Ordering::SeqCst));
        fixture.released().await;
    }

    #[tokio::test]
    async fn two_session_stops_share_the_one_stop_of_the_latch() {
        let fixture = Fixture::new();
        let latch = Arc::new(StopControl::new());
        let (mut startup, session, _) = stop_session(&fixture, &latch, Duration::ZERO).await;
        let (first, second) =
            within(async { tokio::join!(answer(&*latch), answer(&*latch)) }).await;
        assert_eq!(first, Ok(StopOutcome { clean: true }));
        assert_eq!(second, first);
        drop(session);
        assert_clean(within(startup.wait_stopped()).await);
        assert_eq!(latch.hooks.seals.lock().expect("seal record").len(), 1);
        fixture.released().await;
    }

    const SESSION_STOP: &[u8] = b"{\"id\":1,\"req\":{\"op\":\"daemon.stop\",\"args\":{}}}\n";

    async fn dial_stop(startup: &Startup, config: &ServerConfig) -> BufReader<DuplexStream> {
        let mut peer = dial(startup, config, 1024);
        send_hello(&mut peer, joined_hello(config)).await;
        assert!(matches!(reply(&mut peer).await, Reply::Welcome(w) if w.compatible));
        peer
    }

    #[tokio::test]
    async fn composed_stop_cuts_a_backpressured_session_before_unlock() {
        let fixture = Fixture::with_legacy_lock_file();
        let legacy_before = fixture.legacy_lock();
        let latch = Arc::new(StopControl::new());
        let (mut startup, _) = stop_front(&fixture, &latch, Duration::ZERO, 8 * 1024, None).await;
        let mut peer = dial_stop(&startup, &fixture.config()).await;
        peer.write_all(SESSION_STOP).await.expect("send the Stop");
        assert_eq!(
            within(peer.fill_buf()).await.expect("a partial Stop reply")[0],
            b'{'
        );
        fixture.assert_both_held(&legacy_before).await;
        assert_clean(within(startup.wait_stopped()).await);
        fixture.released().await;
        let partial = ended_now(&mut peer).await;
        assert!(!partial.is_empty() && !partial.contains(&b'\n'));
    }

    #[tokio::test]
    async fn composed_stop_flushes_two_writable_sessions_under_both_locks() {
        let fixture = Fixture::with_legacy_lock_file();
        let legacy_before = fixture.legacy_lock();
        let latch = Arc::new(StopControl::new());
        let (at_outcome, finish) = arm(&latch.hooks.after_outcome);
        let both = Arc::new(tokio::sync::Barrier::new(2));
        let (mut startup, _) = stop_front(&fixture, &latch, Duration::ZERO, 0, Some(both)).await;
        let config = fixture.config();
        let mut first = dial_stop(&startup, &config).await;
        let mut second = dial_stop(&startup, &config).await;
        first
            .write_all(SESSION_STOP)
            .await
            .expect("send the first Stop");
        second
            .write_all(SESSION_STOP)
            .await
            .expect("send the second Stop");
        within(at_outcome).await.expect("outcome published");
        for peer in [&mut first, &mut second] {
            let mut line = String::new();
            within(peer.read_line(&mut line))
                .await
                .expect("read the Stop reply");
            assert_eq!(line, "{\"id\":1,\"clean\":true}\n");
        }
        fixture.assert_both_held(&legacy_before).await;
        assert_eq!(latch.hooks.seals.lock().expect("seal record").len(), 1);
        drop(first);
        drop(second);
        finish.send(()).expect("finish the Stop");
        assert_clean(within(startup.wait_stopped()).await);
        fixture.released().await;
    }

    #[tokio::test]
    async fn composed_stop_keeps_writer_custody_after_a_near_bound_waiter_or_driver_loss() {
        async fn loses(abort_driver: bool) {
            let fixture = Fixture::with_legacy_lock_file();
            let legacy_before = fixture.legacy_lock();
            let latch = Arc::new(StopControl::new());
            let (settled, finish) = arm(&latch.hooks.after_settlement);
            let (at_sweep, sweep) = arm(&latch.hooks.before_storage_sweep);
            let (mut startup, _) =
                stop_front(&fixture, &latch, Duration::ZERO, 8 * 1024, None).await;
            let mut peer = dial_stop(&startup, &fixture.config()).await;
            peer.write_all(SESSION_STOP).await.expect("send the Stop");
            within(settled).await.expect("owner returned the locks");
            let t0 = latch.admitted().await;
            sleep_until(t0 + STOP_BOUND).await;
            at_sweep.await.expect("the storage sweep was delayed");
            sweep.send(()).expect("fix the outcome at the Stop bound");
            let prefix = within(peer.fill_buf()).await.expect("a partial reply");
            assert!(prefix.starts_with(br#"{"id":1,"err":"General","execution":"Unknown"}"#));
            assert!(
                timeout(Duration::from_millis(50), startup.wait_stopped())
                    .await
                    .is_err(),
                "the waiter must give the reply its remaining wire budget"
            );
            fixture.assert_both_held(&legacy_before).await;

            if abort_driver {
                startup.driver.abort();
            }
            drop(startup);
            // Check closure while the original driver is still at the gate.
            // Wait until the cutoff before reading, so the read cannot make
            // room for the rest of the answer before it is due.
            sleep_until(t0 + WIRE_BOUND).await;
            if !abort_driver {
                let partial = rest(&mut peer).await;
                assert!(!partial.is_empty() && !partial.contains(&b'\n'));
                finish.send(()).expect("finish after the cutoff");
            }
            fixture.released().await;
            let remaining = ended_now(&mut peer).await;
            assert!(!remaining.contains(&b'\n'));
        }

        tokio::join!(loses(false), loses(true));
    }

    #[tokio::test]
    async fn a_failed_build_and_an_unwind_remove_the_socket() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let mut startup = begin(
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            move |data| build(project, data, true),
        );
        within(startup.wait_ready())
            .await
            .expect_err("the check refuses the start");
        startup.request_stop(Instant::now());
        assert!(matches!(
            within(startup.wait_stopped()).await,
            Err(StopFailure::Build(_))
        ));
        fixture.assert_no_socket();
        fixture.released().await;

        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let mut front = fixture.front();
        front.serve = Box::new(|_: &NativeRuntime, _| -> Option<Arc<Server>> {
            panic!("invented session layer panic")
        });
        let mut startup = begin(fixture.locks(), fixture.listener(), front, move |data| {
            build(project, data, false)
        });
        within(startup.wait_ready())
            .await
            .expect_err("the supervisor unwinds");
        startup.request_stop(Instant::now());
        assert!(matches!(
            within(startup.wait_stopped()).await,
            Err(StopFailure::Supervisor(_))
        ));
        // The removal runs on its own thread, and ends before the release.
        fixture.released().await;
        fixture.assert_no_socket();
    }

    /// Holds the next pass of `hook`: the receiver says that it has been
    /// reached, and the sender lets it go on.
    fn arm(
        hook: &Mutex<Option<Pause>>,
    ) -> (
        oneshot::Receiver<Option<std::net::SocketAddr>>,
        oneshot::Sender<()>,
    ) {
        let (arrive, arrived) = oneshot::channel();
        let (resume, resumed) = oneshot::channel();
        *hook.lock().expect("supervisor hook") = Some((arrive, resumed));
        (arrived, resume)
    }

    fn intake_of(startup: &Startup) -> Arc<Intake> {
        startup
            .control
            .intake
            .get()
            .and_then(Weak::upgrade)
            .expect("the intake of this start")
    }

    fn admit_stream(
        intake: &Arc<Intake>,
        config: &ServerConfig,
        daemon: impl AsyncRead + AsyncWrite + Send + Unpin + 'static,
    ) {
        intake.admit(
            daemon,
            Peer {
                uid: Some(config.euid),
                pid: None,
            },
        );
    }

    fn dial(startup: &Startup, config: &ServerConfig, buffer: usize) -> BufReader<DuplexStream> {
        let (client, daemon) = tokio::io::duplex(buffer);
        admit_stream(&intake_of(startup), config, daemon);
        BufReader::new(client)
    }

    /// Stop inside the first backpressured write poll. The acknowledgement
    /// follows the partial write and keeps the task in that poll even if close
    /// aborts it or a reply timer becomes ready on another worker.
    struct HeldReply {
        stream: DuplexStream,
        gate: Option<(oneshot::Sender<()>, std::sync::mpsc::Receiver<()>)>,
    }

    impl AsyncRead for HeldReply {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.stream).poll_read(cx, buf)
        }
    }

    impl AsyncWrite for HeldReply {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            let written = Pin::new(&mut self.stream).poll_write(cx, buf);
            if written.is_pending()
                && let Some((entered, release)) = self.gate.take()
            {
                entered.send(()).expect("observe the blocked write");
                release
                    .recv_timeout(PROOF_BOUND)
                    .expect("release the blocked write poll");
            }
            written
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.stream).poll_flush(cx)
        }

        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.stream).poll_shutdown(cx)
        }
    }

    fn dial_held_reply(
        intake: &Arc<Intake>,
        config: &ServerConfig,
    ) -> (
        BufReader<DuplexStream>,
        oneshot::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (client, stream) = tokio::io::duplex(8);
        let (entered, arrival) = oneshot::channel();
        let (release, resume) = std::sync::mpsc::channel();
        admit_stream(
            intake,
            config,
            HeldReply {
                stream,
                gate: Some((entered, resume)),
            },
        );
        (BufReader::new(client), arrival, release)
    }

    async fn read_reply_prefix(
        client: &mut BufReader<DuplexStream>,
        blocked: oneshot::Receiver<()>,
    ) {
        within(blocked).await.expect("reply write is backpressured");
        let mut byte = [0];
        within(client.read_exact(&mut byte))
            .await
            .expect("partial reply reached the peer");
        assert_eq!(byte, [b'{'], "each handshake reply is a JSON object");
    }

    async fn wait_for_later_observer(control: &StopControl) {
        within(async {
            while control.observers.later.receiver_count() == 0 {
                sleep(POLL).await;
            }
        })
        .await;
    }

    /// What is left of a stream that has ended already, in one look: a writer
    /// that is still there would leave it pending. For a stream of [`dial`].
    async fn ended_now(client: &mut BufReader<tokio::io::DuplexStream>) -> Vec<u8> {
        let mut sent = Vec::new();
        {
            let mut read = pin!(tokio::task::coop::unconstrained(
                client.read_to_end(&mut sent)
            ));
            let end = poll_fn(|cx| Poll::Ready(read.as_mut().poll(cx))).await;
            assert!(
                matches!(end, Poll::Ready(Ok(_))),
                "a writer of the intake is still there"
            );
        }
        sent
    }

    /// Both locks are released last. While the final reply is owed, and after
    /// it has been given, each lock refuses a replacement: it opens only once
    /// the intake has closed and a publication of READY that still runs has
    /// ended. Nothing of the old start writes after that. Covers a built
    /// runtime, a held build that succeeds, one that fails, and a publication
    /// of READY that outlives the stop and then returns or panics.
    #[tokio::test]
    async fn a_replacement_is_refused_while_a_reply_is_owed() {
        #[derive(Debug, Clone, Copy, PartialEq)]
        enum Way {
            Ready,
            HeldBuild,
            FailedHeldBuild,
            DetachedPublication,
            PanickedPublication,
        }
        for way in [
            Way::Ready,
            Way::HeldBuild,
            Way::FailedHeldBuild,
            Way::DetachedPublication,
            Way::PanickedPublication,
        ] {
            let held_build = matches!(way, Way::HeldBuild | Way::FailedHeldBuild);
            let detached = matches!(way, Way::DetachedPublication | Way::PanickedPublication);
            let fixture = Fixture::with_legacy_lock_file();
            let legacy_before = fixture.legacy_lock();
            let project = fixture.project.clone();
            let (reached, build_reached) = oneshot::channel();
            let (open, opened) = oneshot::channel::<()>();
            let (entered, publishing) = oneshot::channel();
            let (unblock, blocked) = std::sync::mpsc::channel::<()>();
            // What a publication that outlived the stop still does.
            let late = fixture.root().join("published-late");
            let effect = late.clone();
            let published = Arc::new(AtomicUsize::new(0));
            let count = published.clone();
            let publish = move |_: StartupDispatch| {
                count.fetch_add(1, Ordering::SeqCst);
                entered.send(()).expect("report the publication");
                if detached {
                    blocked
                        .recv_timeout(STOP_BOUND + PROOF_BOUND)
                        .expect("the test releases the publication");
                    std::fs::write(&effect, b"invented").expect("the late effect");
                    assert!(
                        way != Way::PanickedPublication,
                        "invented publication panic"
                    );
                }
                Ok(())
            };
            let control = Arc::new(StopControl::new());
            let (settled, settlement_end) = arm(&control.hooks.after_settlement);
            let (closed, close_end) = arm(&control.hooks.after_close);
            let mut startup = Startup::begin(
                control,
                fixture.locks(),
                fixture.listener(),
                fixture.front(),
                injected().1,
                publish,
                move |data| {
                    build_checking(project, data, async move {
                        reached.send(()).expect("report the build");
                        opened.await.expect("the test lets the build end");
                        if way == Way::FailedHeldBuild {
                            return Err(Error::other("invented held-build refusal"));
                        }
                        Ok(())
                    })
                },
            );
            within(build_reached).await.expect("the build began");
            let mut open = Some(open);
            if !held_build {
                let open = open.take().expect("the build gate");
                open.send(()).expect("let the build end");
                within(publishing).await.expect("the publication began");
            }
            if way == Way::Ready {
                within(startup.wait_ready()).await.expect("READY");
            }
            let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
            if !detached {
                assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
            }
            if let Some(open) = open {
                open.send(()).expect("the build is still owned");
            }

            // The engine's stop has ended and the outcome is not given yet.
            within(settled).await.expect("the engine's stop ended");
            fixture.assert_no_socket();
            assert!(quiet(&mut stop).await, "{way:?}: the final reply is owed");
            fixture.assert_both_held(&legacy_before).await;
            settlement_end.send(()).expect("the supervisor waits");

            let incomplete = way == Way::FailedHeldBuild || detached;
            match reply(&mut stop).await {
                Reply::Welcome(welcome) => {
                    assert!(!incomplete, "{way:?}: {welcome:?}");
                    assert_eq!(welcome.stop_state, Some(StopState::Completed));
                }
                Reply::Reject(reject) => {
                    assert!(incomplete, "{way:?}: {reject:?}");
                    assert_eq!(reject.code, RejectCode::StopFailed);
                }
            }
            assert!(rest(&mut stop).await.is_empty());

            // Given and closed, and still the old start's.
            within(closed).await.expect("the intake closed");
            fixture.assert_both_held(&legacy_before).await;
            close_end.send(()).expect("the supervisor waits");

            let outcome = within(startup.wait_stopped()).await;
            if way == Way::FailedHeldBuild {
                assert!(
                    matches!(outcome, Err(StopFailure::Owner(error)) if error.directory_free),
                    "{outcome:?}"
                );
            } else {
                assert_clean(outcome);
            }
            if detached {
                // Stopped and answered: the publication alone keeps both locks.
                fixture.assert_both_held(&legacy_before).await;
                assert!(!late.try_exists().expect("the late effect"));
                unblock.send(()).expect("the publication is still blocked");
            }
            fixture.released().await;
            // What the publication did, it did before the release.
            assert_eq!(late.try_exists().expect("the late effect"), detached);
            assert_eq!(
                published.load(Ordering::SeqCst),
                usize::from(!held_build),
                "{way:?}"
            );

            let replacement = fixture.locks();
            let before = tree(fixture.root());
            sleep(QUIET).await;
            assert_eq!(tree(fixture.root()), before, "{way:?}");
            fixture.assert_no_socket();
            drop(replacement);
        }
    }

    /// One custody from the entered write to the release: the write, the owed
    /// outcome and the close of the intake each keep both locks, the native one
    /// goes first, and what a replacement then reads is what the write left.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn both_locks_cover_settlement_reply_and_intake_close() {
        for commit in [true, false] {
            let fixture = Fixture::with_legacy_lock_file();
            let legacy_before = fixture.legacy_lock();
            let mut locks = fixture.locks();
            let release = witness(&mut locks.data);
            let (mut held, end_write) = held_write();
            if !commit {
                let entered = held.work;
                held.work = Box::new(move |unit| {
                    entered(unit)?;
                    Err(StoreError::Backend(Error::other("invented rollback")))
                });
            }
            let (mut startup, open) = fixture.start_gated(locks);
            let control = startup.control.clone();
            *control.hooks.after_start.lock().expect("write hook") = Some((caller(), held));
            let (settled, settlement_end) = arm(&control.hooks.after_settlement);
            let (answered, outcome_end) = arm(&control.hooks.after_outcome);
            let (closed, close_end) = arm(&control.hooks.after_close);
            open.send(()).expect("let the build run");
            within(startup.wait_ready())
                .await
                .expect("READY with an entered write");
            fixture.listener_published().await;

            let config = fixture.config();
            let mut stop = connect(&fixture, Some(stop_hello(&config))).await;
            assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
            // A later caller, owed only the final reply, over a narrow stream.
            let (mut slow, reply_blocked, release_reply) =
                dial_held_reply(&intake_of(&startup), &config);
            send_hello(&mut slow, stop_hello(&config)).await;
            wait_for_later_observer(&startup.control).await;

            settlement_reached(&startup.control).await;
            pending(startup.wait_stopped()).await;
            assert!(quiet(&mut stop).await, "no outcome over an entered write");
            fixture.assert_both_held(&legacy_before).await;
            end_write.send(()).expect("the write is still held");

            within(settled).await.expect("the engine's stop ended");
            assert!(quiet(&mut stop).await, "the final reply is owed");
            fixture.assert_both_held(&legacy_before).await;
            settlement_end.send(()).expect("the supervisor waits");

            within(answered).await.expect("the outcome is fixed");
            read_reply_prefix(&mut slow, reply_blocked).await;
            fixture.assert_held();
            assert_eq!(stop_state(&mut stop).await, Some(StopState::Completed));
            assert!(rest(&mut stop).await.is_empty());
            fixture.assert_both_held(&legacy_before).await;
            outcome_end.send(()).expect("the supervisor waits");
            release_reply
                .send(())
                .expect("the final reply is still held");

            within(closed).await.expect("the intake closed");
            assert!(!ended_now(&mut slow).await.contains(&b'\n'));
            fixture.assert_both_held(&legacy_before).await;
            close_end.send(()).expect("the supervisor waits");

            // The supervisor drops the last share, so it waits in the witness.
            release
                .ordered_release(
                    fixture.root(),
                    &fixture.project,
                    &fixture.lock_file(),
                    &legacy_before,
                )
                .await;
            assert_clean(within(startup.wait_stopped()).await);
            fixture.assert_no_socket();
            let data = fixture.locks().data;
            if commit {
                assert_persisted(data, caller()).await;
            } else {
                let reopened = SqliteStorage::open(Arc::new(data), StorageOptions::default())
                    .expect("reopen the settled native database");
                let snapshot = reopened.read(caller()).await.expect("read after reopen");
                let row = snapshot
                    .get(EntityKind::Context, "lock-lifetime")
                    .await
                    .expect("look up the write rolled back before shutdown");
                assert!(row.is_none(), "the rolled back write left a row");
                drop(snapshot);
                reopened.close().await.expect("close the reopened database");
            }
        }
    }

    /// An unwind owes two things before a release, the removal of the socket
    /// and the close of the intake. Either one alone releases nothing, in
    /// either order.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn unwind_waits_for_removal_and_intake_in_either_completion_order() {
        /// How long the retained locks are watched.
        const HELD_WINDOW: Duration = Duration::from_secs(1);
        for removal_first in [true, false] {
            let fixture = Fixture::with_legacy_lock_file();
            let legacy_before = fixture.legacy_lock();
            let control = Arc::new(StopControl::new());
            let (arrived, release_removal) = held_removal(&control);
            let (closed, close_end) = arm(&control.hooks.after_close);
            let (entered, entry) = oneshot::channel();
            let (unwind, unwound) = std::sync::mpsc::channel::<()>();
            let mut front = fixture.front();
            front.serve = Box::new(move |_: &NativeRuntime, _| -> Option<Arc<Server>> {
                entered.send(()).expect("report the session layer");
                let _ = unwound.recv_timeout(PROOF_BOUND);
                panic!("invented session layer panic")
            });
            let project = fixture.project.clone();
            let mut startup = Startup::begin(
                control,
                fixture.locks(),
                fixture.listener(),
                front,
                injected().1,
                |_| Ok(()),
                move |data| build(project, data, false),
            );
            within(entry).await.expect("the session layer is asked for");
            let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
            assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));

            unwind.send(()).expect("the session layer waits");
            within(arrived).await.expect("the removal is held");
            assert_stop_failed(reply(&mut stop).await);
            let outcome = startup.control.ledger.outcome().expect("the reply settled");
            assert_eq!(outcome.failed, [Line::Composition]);
            assert!(!outcome.missed.contains(&Line::Build));
            assert!(
                Line::STORAGE
                    .iter()
                    .all(|line| outcome.missed.contains(line))
            );
            within(closed).await.expect("the intake closed");
            fixture.assert_both_held(&legacy_before).await;

            let close_left = if removal_first {
                release_removal.send(()).expect("the removal is held");
                within(async {
                    while fixture.socket().try_exists().expect("the socket path") {
                        sleep(POLL).await;
                    }
                })
                .await;
                Some(close_end)
            } else {
                close_end.send(()).expect("the close waits");
                None
            };
            assert!(
                timeout(HELD_WINDOW, fixture.released()).await.is_err(),
                "removal first {removal_first}: released with one obligation left"
            );
            fixture.assert_both_held(&legacy_before).await;
            match close_left {
                Some(close_end) => close_end.send(()).expect("the close waits"),
                None => release_removal.send(()).expect("the removal is held"),
            }

            fixture.released().await;
            fixture.assert_no_socket();
            contend(&fixture.project, "legacy-free").await;
            contend(fixture.root(), "native-free").await;
            assert!(matches!(
                within(startup.wait_stopped()).await,
                Err(StopFailure::Supervisor(_))
            ));
        }
    }

    /// The close owner can vanish while a writer is in its last poll. Run
    /// both the normal close and the unwind close destroyed before first poll.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn cancelling_intake_close_keeps_both_locks_through_the_last_writer_poll() {
        for unwind in [false, true] {
            let fixture = Fixture::with_legacy_lock_file();
            let legacy_before = fixture.legacy_lock();
            let control = Arc::new(StopControl::new());
            let mut bound = Bound::open(fixture.front(), control, Arc::new(fixture.locks().data))
                .await
                .expect("bind the fixture intake");
            let intake = bound.intake.as_ref().expect("the bound intake").clone();
            let (mut refused, blocked, release) = dial_held_reply(&intake, &fixture.config());
            within(refused.write_all(b"not a hello\n"))
                .await
                .expect("send the bad frame");
            read_reply_prefix(&mut refused, blocked).await;

            if unwind {
                let first = RemoveFirst::new(&bound.endpoint, Box::new(()));
                within(bound.control.remove_endpoint(first))
                    .await
                    .expect("finish removal before isolating the unwind close");
                let close = bound.unwind_close().expect("cut the intake on unwind");
                drop(close);
                drop(bound);
            } else {
                let finish = tokio::spawn(bound.finish(false));
                within(intake.wait_closed()).await;
                finish.abort();
                assert!(
                    within(finish)
                        .await
                        .expect_err("finish was cancelled")
                        .is_cancelled()
                );
            }
            within(intake.wait_closed()).await;
            fixture.assert_no_socket();
            fixture.assert_both_held(&legacy_before).await;
            release.send(()).expect("finish the last writer poll");
            fixture.released().await;
            assert!(!ended_now(&mut refused).await.contains(&b'\n'));
            fixture.assert_no_socket();
            drop(fixture.locks());
            drop(intake);
        }
    }

    /// Every writer the intake owns has ended when the locks are free. The
    /// final reply and the refusal both reached backpressure, and the other
    /// two clients registered as waiting and silent before Stop was admitted.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn intake_cutoff_terminates_every_old_writer_before_unlock() {
        let fixture = Fixture::with_legacy_lock_file();
        let legacy_before = fixture.legacy_lock();
        let (start, release) = held(&fixture).await;
        let mut startup = start.startup;
        let config = fixture.config();
        let intake = intake_of(&startup);
        let mut session = dial(&startup, &config, 1024);
        send_hello(&mut session, session_hello(&config)).await;
        within(async {
            while intake.registrations() != (0, 1) {
                sleep(POLL).await;
            }
        })
        .await;
        let (mut refused, refusal_blocked, release_refusal) = dial_held_reply(&intake, &config);
        within(refused.write_all(b"not a hello\n"))
            .await
            .expect("send the bad frame");
        read_reply_prefix(&mut refused, refusal_blocked).await;
        let mut silent = dial(&startup, &config, 1024);
        assert_eq!(
            intake.registrations(),
            (1, 1),
            "silent and waiting registrations"
        );

        let mut first = connect(&fixture, Some(stop_hello(&config))).await;
        assert_eq!(stop_state(&mut first).await, Some(StopState::Accepted));
        let (mut slow, reply_blocked, release_reply) = dial_held_reply(&intake, &config);
        send_hello(&mut slow, stop_hello(&config)).await;
        wait_for_later_observer(&startup.control).await;
        release.send(()).expect("the build is still owned");
        read_reply_prefix(&mut slow, reply_blocked).await;
        within(intake.wait_closed()).await;
        fixture.assert_both_held(&legacy_before).await;
        release_refusal.send(()).expect("finish the refusal poll");
        release_reply.send(()).expect("finish the final reply poll");
        drop(intake);

        fixture.released().await;
        assert!(
            !ended_now(&mut slow).await.contains(&b'\n'),
            "the final reply was completed"
        );
        assert!(!ended_now(&mut refused).await.contains(&b'\n'));
        assert!(ended_now(&mut session).await.is_empty());
        assert!(ended_now(&mut silent).await.is_empty());
        fixture.assert_no_socket();
        assert_clean(within(startup.wait_stopped()).await);
    }

    /// The expired held build: the engine's stop gives up at its bound, the
    /// supervisor removes the socket, and the build fails while that removal is
    /// still running, so the engine's next step is to release the directory.
    /// Neither lock may be released before the removal has ended, and the caller
    /// is answered meanwhile.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_expired_held_build_that_ends_late_keeps_both_locks() {
        /// How long the retained locks are watched.
        const HELD_WINDOW: Duration = Duration::from_secs(1);
        let fixture = Fixture::with_legacy_lock_file();
        let legacy_before = fixture.legacy_lock();
        let (arrive, arrived) = oneshot::channel();
        let (release_removal, resume) = std::sync::mpsc::channel();
        let gate = Arc::new(RemovalGate {
            asked: AtomicUsize::new(0),
            held: Mutex::new(Some((arrive, resume))),
        });
        let control = Arc::new(StopControl::new());
        *control.hooks.removal.lock().expect("removal hook") = Some(gate.clone());
        let (closed, close_end) = arm(&control.hooks.after_close);
        let project = fixture.project.clone();
        let (reached, build_reached) = oneshot::channel();
        let (open, opened) = oneshot::channel::<()>();
        let mut startup = Startup::begin(
            control,
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            injected().1,
            |_| Ok(()),
            move |data| {
                build_checking(project, data, async move {
                    reached.send(()).expect("report the build");
                    opened.await.expect("the test lets the build end");
                    Err(Error::other("invented held-build refusal"))
                })
            },
        );
        within(build_reached).await.expect("the build began");
        let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
        let t0 = startup.control.t0().expect("the Stop was admitted");

        // The build stays held past the stop's bound.
        timeout(STOP_BOUND + PROOF_BOUND, arrived)
            .await
            .expect("the supervisor ends the expired start")
            .expect("its removal is held");
        match reply(&mut stop).await {
            Reply::Reject(reject) => assert_eq!(reject.code, RejectCode::StopFailed),
            Reply::Welcome(welcome) => panic!("the build still runs: {welcome:?}"),
        }
        // The held removal adds no wait of its own to the stop's bound.
        assert!(
            t0.elapsed() < STOP_BOUND + REPLY_BOUND,
            "{:?}",
            t0.elapsed()
        );
        assert_eq!(gate.asked.load(Ordering::SeqCst), 1);
        fixture.assert_held();

        open.send(()).expect("the build is still owned");
        // The begun build's own cleanup asks for the removal, and releases next.
        within(async {
            while gate.asked.load(Ordering::SeqCst) < 2 {
                sleep(POLL).await;
            }
        })
        .await;
        assert!(
            timeout(HELD_WINDOW, fixture.released()).await.is_err(),
            "the directory was released while the socket removal was running"
        );
        fixture.assert_both_held(&legacy_before).await;
        assert!(fixture.socket().try_exists().expect("the socket path"));

        release_removal.send(()).expect("the removal is held");
        // The removal and the begun build have ended: the intake's close and
        // the composer's share still keep both locks.
        within(closed).await.expect("the intake closed");
        assert!(
            timeout(HELD_WINDOW, fixture.released()).await.is_err(),
            "the engine released a directory it was to give back"
        );
        fixture.assert_both_held(&legacy_before).await;
        close_end.send(()).expect("the supervisor waits");
        within(startup.wait_stopped())
            .await
            .as_ref()
            .expect_err("the stop expired");
        fixture.assert_no_socket();
        // The build ended past the drain deadline: the engine parks it, and both
        // locks stay until the process ends.
        assert!(
            timeout(HELD_WINDOW, fixture.released()).await.is_err(),
            "a parked build released its directory"
        );
        fixture.assert_both_held(&legacy_before).await;
    }

    /// A timely build takes the ordinary drain even if socket removal runs
    /// past the cut. The removal still owns both locks until it actually ends.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_timely_build_drains_after_held_removal_crosses_the_cut() {
        let fixture = Fixture::with_legacy_lock_file();
        dispatch_start(&fixture, caller(), Some(true))
            .await
            .expect("seed a saved On");
        let mut front = fixture.front();
        front.dispatch = Some(false);
        let legacy_before = fixture.legacy_lock();
        let control = Arc::new(StopControl::new());
        let (removing, release_removal) = held_removal(&control);
        let (settled, release_settlement) = arm(&control.hooks.after_settlement);
        let project = fixture.project.clone();
        let (reached, build_reached) = oneshot::channel();
        let (open, opened) = oneshot::channel();
        let mut startup = Startup::begin(
            control,
            fixture.locks(),
            fixture.listener(),
            front,
            injected().1,
            |_| panic!("Stop won during build"),
            move |data| async move {
                let runtime = build(project, data, false).await?;
                reached.send(()).expect("report the held build");
                opened.await.expect("let the build return");
                Ok(runtime)
            },
        );
        within(build_reached).await.expect("the build is held");
        let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
        let t0 = startup.control.t0().expect("Stop has a T0");
        open.send(()).expect("return the build");
        within(removing)
            .await
            .expect("removal started after build return");
        assert!(t0.elapsed() < orch_engine::joined_controls::DRAIN_BOUND);
        sleep_until(t0 + PAST_CUT).await;
        fixture.assert_both_held(&legacy_before).await;
        release_removal.send(()).expect("finish the held removal");
        within(settled)
            .await
            .expect("the ordinary engine stop settled");
        fixture.assert_both_held(&legacy_before).await;
        release_settlement.send(()).expect("finish composition");
        within(startup.wait_stopped())
            .await
            .as_ref()
            .expect("the engine drained");
        fixture.released().await;
        assert_eq!(saved_row(&fixture).as_deref(), Some("off:2"));
    }

    /// Opens a directory again on every way out, so that the fixture can be
    /// removed.
    struct Reopen<'a>(&'a Path);

    impl Drop for Reopen<'_> {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(self.0, std::fs::Permissions::from_mode(0o700));
        }
    }

    /// Holds the first removal of the socket that `control`'s start binds. The
    /// receiver says when it is held; the sender lets it go.
    fn held_removal(control: &StopControl) -> (oneshot::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (arrive, arrived) = oneshot::channel();
        let (release, resume) = std::sync::mpsc::channel();
        *control.hooks.removal.lock().expect("removal hook") = Some(Arc::new(RemovalGate {
            asked: AtomicUsize::new(0),
            held: Mutex::new(Some((arrive, resume))),
        }));
        (arrived, release)
    }

    struct HeldCut {
        reading: oneshot::Receiver<(std::time::Instant, u64)>,
        resume: std::sync::mpsc::Sender<()>,
        retries: oneshot::Receiver<u32>,
    }

    fn hold_cut_cas(control: &StopControl) -> HeldCut {
        let (arrived, reading) = oneshot::channel();
        let (release, resume) = std::sync::mpsc::channel();
        let (count, retries) = oneshot::channel();
        *control.hooks.before_cut_cas.lock().expect("cut CAS hook") = Some(CutPause {
            arrived,
            resume,
            retries: count,
        });
        HeldCut {
            reading,
            resume: release,
            retries,
        }
    }

    /// The answer to a failed stop.
    fn assert_stop_failed(reply: Reply) {
        match reply {
            Reply::Reject(reject) => assert_eq!(reject.code, RejectCode::StopFailed),
            Reply::Welcome(welcome) => panic!("the stop is not finished: {welcome:?}"),
        }
    }

    /// The answer to a failed stop, with every line it names.
    fn assert_stop_incomplete(reply: Reply, lines: &str) {
        match reply {
            Reply::Reject(reject) => {
                assert_eq!(reject.code, RejectCode::StopFailed);
                assert_eq!(
                    reject.message.as_str(),
                    format!("daemon cleanup was incomplete; recovery evidence is kept; {lines}")
                );
            }
            Reply::Welcome(welcome) => panic!("the stop is not finished: {welcome:?}"),
        }
    }

    const PUBLISHED_PARK_WIRE: &str = "missed: transport, seats and drain places, runs and reaping, finishes, disposals, \
         owed off, save in flight, collectors and events, maintenance, reads, checkpoint call, \
         writer lanes, storage close, composition";

    /// The names a parked build's answer gives [`parked_outcome`] on the wire.
    const PARKED_WIRE: &str = "missed: build, seats and drain places, owed off, save in flight, \
         reads, checkpoint call, writer lanes, storage close, composition";

    /// The lines with the drain deadline as their limit, except the build.
    const DRAIN_LINES: [Line; 9] = [
        Line::Transport,
        Line::Seats,
        Line::Runs,
        Line::Finishes,
        Line::Disposals,
        Line::OwedOff,
        Line::SaveInFlight,
        Line::Collectors,
        Line::Maintenance,
    ];

    /// What a parked build leaves missed: itself, the seats and the switch it
    /// still owes, storage and the composer. Its six absent parts are done.
    fn parked_outcome() -> Outcome {
        Outcome {
            failed: Vec::new(),
            missed: vec![
                Line::Build,
                Line::Seats,
                Line::OwedOff,
                Line::SaveInFlight,
                Line::Reads,
                Line::Checkpoint,
                Line::WriterLanes,
                Line::StorageClose,
                Line::Composition,
            ],
        }
    }

    /// Before the cut, a build still outstanding leaves every line open; after
    /// it, only the lines of the storage bound.
    fn assert_every_line_open(control: &StopControl) {
        for line in Line::ALL {
            assert!(control.ledger.line_is_open(line), "{line:?}");
        }
    }

    fn assert_only_storage_lines_open(control: &StopControl) {
        for line in Line::ALL {
            assert_eq!(
                control.ledger.line_is_open(line),
                line.bound() == STORAGE_BOUND,
                "{line:?}"
            );
        }
        assert_eq!(control.ledger.outcome(), None);
    }

    /// W4: a transport join that still runs at the cut is dropped there, and the
    /// owner stop begins. Every part that stop tells of then ends after the cut.
    /// The dropped join makes the stop incomplete at the transport; an error of
    /// the owner's own stop would be returned in its place.
    #[tokio::test]
    async fn a_transport_join_still_running_at_cut_is_dropped_before_the_owner_stops() {
        let fixture = Fixture::with_legacy_lock_file();
        let legacy_before = fixture.legacy_lock();
        let mut startup = fixture.start();
        let (settled, release_outcome) = arm(&startup.control.hooks.after_outcome);
        let (tell_start, owner_started) = oneshot::channel();
        *startup
            .control
            .hooks
            .owner_stop_started
            .lock()
            .expect("owner start hook") = Some(tell_start);
        within(startup.wait_ready()).await.expect("READY");
        fixture.listener_published().await;
        let hold = StatusHold::install(fixture.status());

        let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
        let t0 = startup.control.t0().expect("the Stop was admitted");
        let writer = hold.join_reached().await;

        let owner_started = timeout_at(t0 + STORAGE_BOUND, owner_started)
            .await
            .expect("the owner starts before the storage bound")
            .expect("the transport waiter yielded to the owner");
        assert!(owner_started >= t0 + DRAIN_BOUND);
        // Dropping the transport waiter leaves the actual cleanup with the
        // owner. Until its status read ends, the owner's storage close and
        // the composer's own end cannot be reported.
        for line in STORAGE_LINES.into_iter().chain([Line::Composition]) {
            assert!(startup.control.ledger.line_is_open(line), "{line:?}");
        }
        hold.release(writer);

        assert_stop_incomplete(
            reply_within(&mut stop, STOP_BOUND).await,
            "missed: transport, seats and drain places, runs and reaping, finishes, disposals, \
             owed off, save in flight, collectors and events, maintenance",
        );
        assert!(t0.elapsed() >= DRAIN_BOUND, "{:?}", t0.elapsed());
        assert!(t0.elapsed() < STORAGE_BOUND, "{:?}", t0.elapsed());
        assert!(rest(&mut stop).await.is_empty());
        within(settled)
            .await
            .expect("the composer settled its outcome");
        assert_eq!(
            startup.control.ledger.outcome(),
            Some(Outcome {
                failed: Vec::new(),
                missed: DRAIN_LINES.to_vec(),
            })
        );
        fixture.assert_both_held(&legacy_before).await;

        release_outcome.send(()).expect("the supervisor waits");
        let stopped = within(startup.wait_stopped()).await;
        assert!(
            matches!(stopped, Err(StopFailure::Incomplete("transport"))),
            "{stopped:?}"
        );
        fixture.released().await;
        fixture.assert_no_socket();
        contend(&fixture.project, "legacy-free").await;
        contend(fixture.root(), "native-free").await;
    }

    /// E868: a part of the drain that ends after the 10 s kill grace and before
    /// the drain deadline is counted, so the caller is told that the stop is
    /// complete. With the deadline at the grace these lines would be missed.
    #[tokio::test]
    async fn a_drain_that_ends_between_the_kill_and_the_deadline_is_a_clean_stop() {
        let fixture = Fixture::with_legacy_lock_file();
        let mut startup = fixture.start();
        within(startup.wait_ready()).await.expect("READY");
        fixture.listener_published().await;
        let hold = StatusHold::install(fixture.status());

        let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
        let t0 = startup.control.t0().expect("the Stop was admitted");
        let writer = hold.join_reached().await;
        let grace = Duration::from_secs(10);
        sleep_until(t0 + grace + Duration::from_millis(300)).await;
        hold.release(writer);

        let last = stop_state(&mut stop).await;
        let replied = t0.elapsed();
        eprintln!("T0-relative: drain ended after the grace; replied at +{replied:?} {last:?}");
        assert_eq!(last, Some(StopState::Completed));
        assert!(replied > grace && replied < STORAGE_BOUND, "+{replied:?}");
        assert!(startup.control.ledger.outcome().expect("settled").clean());
        assert_clean(within(startup.wait_stopped()).await);
        fixture.released().await;
    }

    /// E868: another connection holds the database's write lock while a start's
    /// save waits and a Stop is admitted. The caller is told, inside the wire
    /// bound, that the stop is incomplete and which lines are missed, and the
    /// saved row is unchanged. The parked build keeps the directory, so recovery
    /// by a next start is the engine's held-lock case.
    #[tokio::test]
    async fn a_stop_behind_a_held_write_lock_is_answered_in_time_as_incomplete() {
        let fixture = saved_off().await;
        let project = fixture.project.clone();
        let (keep, kept_lock) = oneshot::channel();
        let (send_data, held_data) = oneshot::channel();
        let saving = saving(&fixture, false, true, move |data| async move {
            let owner = build(project, data.clone(), false).await?;
            assert!(
                keep.send(foreign_write_lock(data.clone()).await).is_ok(),
                "the test keeps the lock"
            );
            assert!(send_data.send(data).is_ok(), "observe the invented guard");
            Ok(owner)
        });
        let mut startup = saving.startup;
        let (end_lock, holder) = within(kept_lock).await.expect("the foreign lock");
        save_reached(&startup.control).await;

        let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
        let t0 = startup.control.t0().expect("the Stop was admitted");
        let reply = reply_within(&mut stop, WIRE_BOUND).await;
        let replied = t0.elapsed();
        let missed = startup.control.ledger.outcome().expect("settled").missed;
        eprintln!("T0-relative: held write lock; replied at +{replied:?}; missed {missed:?}");
        assert_stop_failed(reply);
        assert!(replied < WIRE_BOUND, "+{replied:?}");
        assert!(missed.contains(&Line::Build), "{missed:?}");
        assert!(missed.contains(&Line::StorageClose), "{missed:?}");

        within(startup.wait_ready())
            .await
            .expect_err("the save missed the cut");
        end_lock.send(()).expect("the foreign lock is still held");
        holder.join().expect("the foreign writer ends");
        assert_parked_start(&mut startup).await;
        let data = within(held_data).await.expect("the invented guard");
        assert_eq!(row_while_held(&data).as_deref(), Some("off:1"));
    }

    /// A preparation that still runs at the cut is dropped, and the stop goes on
    /// without its transport.
    #[tokio::test]
    async fn a_preparation_still_running_at_cut_is_dropped() {
        let fixture = Fixture::with_legacy_lock_file();
        let control = Arc::new(StopControl::new());
        // The sender stays: only the drop of the preparation ends the wait.
        let (preparing, _resume) = arm(&control.hooks.preparing);
        let project = fixture.project.clone();
        let mut startup = Startup::begin(
            control,
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            injected().1,
            |_| panic!("Stop won during preparation"),
            move |data| build(project, data, false),
        );
        within(preparing).await.expect("the preparation began");

        let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
        let t0 = startup.control.t0().expect("the Stop was admitted");
        let error = timeout(STORAGE_BOUND, startup.wait_ready())
            .await
            .expect("ready answer")
            .expect_err("the preparation was dropped");
        assert!(t0.elapsed() >= DRAIN_BOUND, "{:?}", t0.elapsed());
        assert!(
            error.to_string().contains("during transport preparation"),
            "{error}"
        );
        assert_stop_failed(reply_within(&mut stop, STORAGE_BOUND).await);
        assert_clean(within(startup.wait_stopped()).await);
        let outcome = startup.control.ledger.outcome().expect("settled");
        assert_eq!(outcome.failed, Vec::new());
        assert_eq!(outcome.missed, DRAIN_LINES.to_vec());
        fixture.released().await;
        fixture.assert_no_socket();
    }

    /// A held build that returns after the cut is parked. What it never started
    /// is done; the build, the saved switch, storage and the composer are not.
    #[tokio::test]
    async fn a_held_build_that_returns_after_cut_is_parked_and_its_lines_are_named() {
        let fixture = Fixture::with_legacy_lock_file();
        let legacy_before = fixture.legacy_lock();
        let (start, release) = held(&fixture).await;
        let mut startup = start.startup;
        let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
        let t0 = startup.control.t0().expect("the Stop was admitted");
        sleep_until(t0 + PAST_CUT).await;
        release.send(()).expect("the build is held");

        assert_stop_failed(reply_within(&mut stop, STOP_BOUND).await);
        assert!(t0.elapsed() >= STORAGE_BOUND, "{:?}", t0.elapsed());
        assert_parked_start(&mut startup).await;
        assert_eq!(startup.control.ledger.outcome(), Some(parked_outcome()));
        assert_eq!(start.published.load(Ordering::SeqCst), 0);
        fixture.assert_no_socket();
        fixture.assert_both_held(&legacy_before).await;
    }

    /// W5 control: the cut is judged on the build's own reading. A build read
    /// before it and handed over only after it takes the ordinary drain, and
    /// only what had not ended by then is missed.
    #[tokio::test]
    async fn a_build_read_before_the_cut_and_handed_over_after_it_still_drains() {
        let fixture = Fixture::with_legacy_lock_file();
        let (start, release) = held(&fixture).await;
        let mut startup = start.startup;
        let (read, hand_over) = arm(&startup.control.hooks.before_handoff);
        let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
        let t0 = startup.control.t0().expect("the Stop was admitted");
        release.send(()).expect("the build is held");
        within(read).await.expect("the build has its own reading");
        assert!(t0.elapsed() < DRAIN_BOUND, "{:?}", t0.elapsed());

        sleep_until(t0 + PAST_CUT).await;
        assert!(!startup.control.ledger.line_is_open(Line::Build));
        hand_over.send(()).expect("the handoff is held");

        assert_stop_failed(reply_within(&mut stop, STOP_BOUND).await);
        assert!(t0.elapsed() < STORAGE_BOUND, "{:?}", t0.elapsed());
        assert_clean(within(startup.wait_stopped()).await);
        assert_eq!(
            startup.control.ledger.outcome(),
            Some(Outcome {
                failed: Vec::new(),
                missed: DRAIN_LINES.to_vec(),
            })
        );
        assert_eq!(start.published.load(Ordering::SeqCst), 0);
        fixture.released().await;
        fixture.assert_no_socket();
    }

    /// The lines that share the storage bound, except the composer's own.
    const STORAGE_LINES: [Line; 4] = [
        Line::Reads,
        Line::Checkpoint,
        Line::WriterLanes,
        Line::StorageClose,
    ];

    /// A ready start with a backup held inside its storage, which the storage
    /// close then waits for. The sender ends the backup. The receiver gets the
    /// time the held backup saw that close begin, so the close cannot have
    /// returned before the sender is used.
    async fn over_a_held_backup(
        fixture: &Fixture,
    ) -> (
        Startup,
        std::sync::mpsc::Sender<()>,
        oneshot::Receiver<Instant>,
    ) {
        let control = Arc::new(StopControl::new());
        let (entered, entry) = oneshot::channel();
        let (closing, close_begun) = oneshot::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let data = fixture.data.clone();
        *control.hooks.with_owner.lock().expect("owner hook") =
            Some(Box::new(move |owner: &NativeRuntime| {
                let mut entered = Some(entered);
                let mut closing = Some(closing);
                hook_next_export(&data, move |point| {
                    if point.at != "setting up the keeper" {
                        return Ok(());
                    }
                    if let Some(entered) = entered.take() {
                        entered.send(()).expect("report the held backup");
                    }
                    // A test that fails drops its sender, which ends the wait too.
                    let until = Instant::now() + STOP_BOUND + PROOF_BOUND;
                    while released.recv_timeout(POLL) == Err(RecvTimeoutError::Timeout)
                        && Instant::now() < until
                    {
                        if point.closing()
                            && let Some(closing) = closing.take()
                        {
                            let _ = closing.send(Instant::now());
                        }
                    }
                    Err(std::io::Error::other("synthetic end of the backup"))
                })
                .expect("hook the invented backup");
                // The work is admitted by the call; its answer is not needed.
                drop(owner.back_up(caller()));
            }));
        let project = fixture.project.clone();
        let mut startup = Startup::begin(
            control,
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            injected().1,
            |_| Ok(()),
            move |data| build(project, data, false),
        );
        within(startup.wait_ready()).await.expect("READY");
        within(entry).await.expect("the backup is held");
        (startup, release, close_begun)
    }

    /// W2: a storage close that ends after the cut and inside the storage bound
    /// is a clean stop. Every line with the cut as its limit has ended by then.
    #[tokio::test]
    async fn a_storage_close_that_ends_after_cut_is_still_a_clean_stop() {
        let fixture = Fixture::with_legacy_lock_file();
        let legacy_before = fixture.legacy_lock();
        let (mut startup, release, close_begun) = over_a_held_backup(&fixture).await;

        let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
        let t0 = startup.control.t0().expect("the Stop was admitted");
        let closed = within(close_begun).await.expect("the storage close began");
        assert!(closed < t0 + DRAIN_BOUND, "{:?}", closed.duration_since(t0));
        sleep_until(t0 + DRAIN_BOUND + Duration::from_secs(2)).await;
        let ledger = &startup.control.ledger;
        assert_eq!(ledger.outcome(), None);
        assert!(!ledger.line_is_open(Line::Build));
        for line in DRAIN_LINES {
            assert!(!ledger.line_is_open(line), "{line:?}");
        }
        for line in STORAGE_LINES {
            assert!(ledger.line_is_open(line), "{line:?}");
        }
        fixture.assert_both_held(&legacy_before).await;
        release.send(()).expect("the backup is held");

        assert_eq!(stop_state(&mut stop).await, Some(StopState::Completed));
        assert!(rest(&mut stop).await.is_empty());
        assert!(startup.control.ledger.outcome().expect("settled").clean());
        assert_clean(within(startup.wait_stopped()).await);
        fixture.released().await;
    }

    /// W6: a storage close still held at the storage bound. Its four lines and
    /// the composer's are missed there, and the callers are told then.
    #[tokio::test]
    async fn a_storage_close_held_past_the_storage_bound_is_missed_there() {
        let fixture = Fixture::with_legacy_lock_file();
        let legacy_before = fixture.legacy_lock();
        let (mut startup, release, close_begun) = over_a_held_backup(&fixture).await;

        let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
        let t0 = startup.control.t0().expect("the Stop was admitted");
        let closed = within(close_begun).await.expect("the storage close began");
        assert!(closed < t0 + DRAIN_BOUND, "{:?}", closed.duration_since(t0));
        assert_stop_failed(reply_within(&mut stop, STOP_BOUND).await);
        assert!(t0.elapsed() >= STORAGE_BOUND, "{:?}", t0.elapsed());
        assert!(t0.elapsed() < STOP_BOUND, "{:?}", t0.elapsed());
        let settled = Outcome {
            failed: Vec::new(),
            missed: STORAGE_LINES
                .into_iter()
                .chain([Line::Composition])
                .collect(),
        };
        assert_eq!(startup.control.ledger.outcome(), Some(settled.clone()));

        fixture.assert_both_held(&legacy_before).await;
        release.send(()).expect("the backup is held");
        assert_clean(within(startup.wait_stopped()).await);
        assert_eq!(startup.control.ledger.outcome(), Some(settled));
        fixture.released().await;
    }

    /// The build's own reading outlives a handoff that stalls while the ledger
    /// is still unopened, with T0 published before the reading or after it.
    #[tokio::test]
    async fn a_build_read_before_the_ledger_opens_is_not_lost_with_its_handoff() {
        for published_first in [false, true] {
            let fixture = Fixture::with_legacy_lock_file();
            // An Off over a saved On is one that a stopped start may still save.
            dispatch_start(&fixture, caller(), Some(true))
                .await
                .expect("seed a saved On");
            let control = Arc::new(StopControl::new());
            let (read, hand_over) = arm(&control.hooks.before_handoff);
            let saving = published_first.then(|| arm(&control.hooks.before_save));
            let opener = published_first.then(|| arm(&control.hooks.before_begun_open));
            let project = fixture.project.clone();
            let mut front = fixture.front();
            front.dispatch = Some(false);
            let mut startup = Startup::begin(
                control.clone(),
                fixture.locks(),
                fixture.listener(),
                front,
                injected().1,
                |_| panic!("Stop won before transport installation"),
                move |data| build(project, data, false),
            );
            if let Some((saving, save)) = saving {
                within(saving).await.expect("the build came back");
                // T0 alone: no step of the latch has opened the ledger.
                control.publish_stop(Instant::now());
                save.send(()).expect("the save is held");
            }
            within(read).await.expect("the build has its own reading");
            assert!(!control.ledger.line_is_open(Line::Composition), "unopened");

            let t0 = control.admit(Instant::now());
            if let Some((opener, resume)) = opener {
                within(opener)
                    .await
                    .expect("hold the supervisor's opening attempt");
                resume.send(()).expect("resume the opener after replay");
            }
            assert!(t0.elapsed() < DRAIN_BOUND);
            assert!(control.ledger.line_is_open(Line::Composition), "opened");
            assert!(
                !control.ledger.line_is_open(Line::Build),
                "published first: {published_first}"
            );
            sleep_until(t0 + PAST_CUT).await;
            assert_only_storage_lines_open(&control);

            hand_over.send(()).expect("the handoff is held");
            within(startup.wait_ready())
                .await
                .expect_err("the start was stopped");
            assert_clean(within(startup.wait_stopped()).await);
            assert_eq!(
                control.ledger.outcome(),
                Some(Outcome {
                    failed: Vec::new(),
                    missed: DRAIN_LINES.to_vec(),
                }),
                "published first: {published_first}"
            );
            fixture.released().await;
            assert_eq!(saved_row(&fixture).as_deref(), Some("off:2"));
            fixture.assert_no_socket();
        }
    }

    /// The completion select has already won with a cached pre-Stop result.
    /// Drive both winners at the boundary between opening and Build replay.
    #[tokio::test]
    async fn a_cached_build_uses_the_ledger_winner_before_ordinary_shutdown() {
        for cutoff_first in [true, false] {
            let fixture = Fixture::with_legacy_lock_file();
            let legacy_before = fixture.legacy_lock();
            let control = Arc::new(StopControl::new());
            let (selected, reconcile) = arm(&control.hooks.completion_selected);
            let (finished, finish) = arm(&control.hooks.after_settlement);
            let closes = Arc::new(AtomicUsize::new(0));
            let observed = closes.clone();
            hook_next_storage_close(&fixture.data, false, move |event| {
                if let StorageCloseEvent::Entered = event {
                    observed.fetch_add(1, Ordering::SeqCst);
                }
            })
            .expect("observe storage close on the invented owner");
            let project = fixture.project.clone();
            let mut startup = Startup::begin(
                control.clone(),
                fixture.locks(),
                fixture.listener(),
                fixture.front(),
                injected().1,
                |_| panic!("Stop precedes READY"),
                move |data| build(project, data, false),
            );
            within(selected)
                .await
                .expect("the completed decision won the select");
            let (at, end) = *control
                .source
                .get()
                .expect("cached completion has a reading");
            assert_eq!(end, LineEnd::Done);
            assert!(control.t0().is_none());
            assert!(!control.ledger.build_published());

            if cutoff_first {
                let (at_cut, run_cut) = arm(&control.hooks.before_cut_sweep);
                control.publish_stop(Instant::now());
                // Split the actual opener's two atomic operations here.
                // The production locked Stop will still run its real replay.
                assert!(control.ledger.open(false));
                let t0 = control.t0().expect("the Stop was published");
                assert!(at <= t0);
                assert!(control.ledger.line_is_open(Line::Build));
                timeout_at(t0 + STORAGE_BOUND, at_cut)
                    .await
                    .expect("reach the drain deadline")
                    .expect("hold the async sweep before Build replay");
                run_cut.send(()).expect("let the real +10 publisher win");
                timeout_at(t0 + STORAGE_BOUND, async {
                    while control.ledger.line_is_open(Line::Build) {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("the drain deadline finalized Build before replay");
                assert!(!control.ledger.build_published());
            }

            let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
            assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
            assert_eq!(control.ledger.build_published(), !cutoff_first);
            fixture.assert_both_held(&legacy_before).await;
            reconcile.send(()).expect("resume the cached outcome");
            timeout(STOP_BOUND, finished)
                .await
                .expect("engine finishes or parks within Stop")
                .expect("actual custody disposition");
            assert_eq!(closes.load(Ordering::SeqCst), usize::from(!cutoff_first));
            fixture.assert_both_held(&legacy_before).await;
            finish.send(()).expect("allow intake to finish");
            if cutoff_first {
                assert_stop_incomplete(reply_within(&mut stop, STOP_BOUND).await, PARKED_WIRE);
                assert_parked_start(&mut startup).await;
                assert_eq!(control.ledger.outcome(), Some(parked_outcome()));
                fixture.assert_both_held(&legacy_before).await;
            } else {
                assert_eq!(stop_state(&mut stop).await, Some(StopState::Completed));
                assert_clean(within(startup.wait_stopped()).await);
                assert_eq!(
                    control.ledger.outcome(),
                    Some(Outcome {
                        failed: vec![],
                        missed: vec![]
                    })
                );
                contend(&fixture.project, "legacy-free").await;
                contend(fixture.root(), "native-free").await;
            }
            fixture.assert_no_socket();
        }
    }

    #[tokio::test]
    async fn an_unwind_after_cut_with_build_unpublished_settles_at_the_storage_bound() {
        let fixture = Fixture::new();
        let control = Arc::new(StopControl::new());
        let (selected, resume) = arm(&control.hooks.completion_selected);
        let project = fixture.project.clone();
        let mut startup = Startup::begin(
            control.clone(),
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            injected().1,
            |_| panic!("Stop precedes READY"),
            move |data| build(project, data, false),
        );
        within(selected)
            .await
            .expect("the completed build was selected");
        assert!(!control.ledger.build_published());

        // Split opening from replay, as in the cutoff-first cached Build case.
        // Expiry wins Build before Stop admission can replay its timely result.
        control.publish_stop(Instant::now());
        assert!(control.ledger.open(false));
        let t0 = control.t0().expect("the original Stop time");
        let (at, end) = *control.source.get().expect("the cached Build sample");
        assert!(at <= t0);
        assert_eq!(end, LineEnd::Done);
        let storage_deadline = t0 + STORAGE_BOUND;
        timeout_at(storage_deadline, async {
            while control.ledger.line_is_open(Line::Build) {
                sleep(POLL).await;
            }
        })
        .await
        .expect("the real drain sweep finalized Build");
        assert!(Instant::now() >= t0 + DRAIN_BOUND);

        let mut stop = timeout_at(storage_deadline, async {
            let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
            assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
            stop
        })
        .await
        .expect("the caller attached before the storage deadline");
        assert!(!control.ledger.build_published());
        assert_only_storage_lines_open(&control);
        let before_unwind = control.ledger.word();

        // Dropping the hook's sender panics in supervise and drops Bound.
        drop(resume);
        assert!(matches!(
            timeout_at(storage_deadline, startup.wait_stopped())
                .await
                .expect("the supervisor unwound before the storage deadline"),
            Err(StopFailure::Supervisor(_))
        ));
        assert_eq!(control.ledger.word(), before_unwind);
        assert_only_storage_lines_open(&control);

        let terminal = timeout_at(t0 + STOP_BOUND, reply(&mut stop))
            .await
            .expect("the terminal frame arrived by the original Stop deadline");
        assert!(Instant::now() >= storage_deadline);
        assert_stop_incomplete(terminal, PARKED_WIRE);
        assert_eq!(control.ledger.outcome(), Some(parked_outcome()));
        assert!(!control.ledger.build_published());
        fixture.released().await;
        fixture.assert_no_socket();
    }

    #[tokio::test]
    async fn a_cached_build_without_stop_still_reaches_ready_and_drains() {
        let fixture = Fixture::with_legacy_lock_file();
        let mut startup = fixture.start();
        within(startup.wait_ready())
            .await
            .expect("normal startup reaches READY");
        assert!(startup.control.t0().is_none());
        startup.request_stop(Instant::now());
        assert_clean(within(startup.wait_stopped()).await);
        contend(&fixture.project, "legacy-free").await;
        contend(fixture.root(), "native-free").await;
        fixture.assert_no_socket();
    }

    /// W5, the acknowledged fallback: a build read before the cut and not handed
    /// over by the storage bound is left to the engine. Its own line stays as it
    /// was read, the callers are told at that bound, and it drains on handoff.
    #[tokio::test]
    async fn a_build_handed_over_past_the_storage_bound_still_drains() {
        let fixture = Fixture::with_legacy_lock_file();
        let legacy_before = fixture.legacy_lock();
        let (start, release) = held(&fixture).await;
        let mut startup = start.startup;
        let (read, hand_over) = arm(&startup.control.hooks.before_handoff);
        let (overdue, fallback) = oneshot::channel();
        *startup
            .control
            .hooks
            .handoff_overdue
            .lock()
            .expect("overdue hook") = Some(overdue);
        let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
        let t0 = startup.control.t0().expect("the Stop was admitted");
        release.send(()).expect("the build is held");
        within(read).await.expect("the build has its own reading");
        assert!(t0.elapsed() < DRAIN_BOUND, "{:?}", t0.elapsed());

        fixture.assert_both_held(&legacy_before).await;
        sleep_until(t0 + PAST_CUT).await;
        let taken = within(fallback)
            .await
            .expect("the composer stopped waiting for the handoff");
        assert!(
            taken >= t0 + STORAGE_BOUND,
            "{:?}",
            taken.duration_since(t0)
        );
        assert_stop_incomplete(
            reply_within(&mut stop, STOP_BOUND).await,
            "missed: transport, seats and drain places, runs and reaping, finishes, disposals, \
             owed off, save in flight, collectors and events, maintenance, reads, \
             checkpoint call, writer lanes, storage close, composition",
        );
        let settled = Outcome {
            failed: Vec::new(),
            missed: DRAIN_LINES
                .into_iter()
                .chain(STORAGE_LINES)
                .chain([Line::Composition])
                .collect(),
        };
        assert_eq!(startup.control.ledger.outcome(), Some(settled.clone()));
        fixture.assert_both_held(&legacy_before).await;

        hand_over.send(()).expect("the handoff is held");
        assert_clean(within(startup.wait_stopped()).await);
        assert_eq!(startup.control.ledger.outcome(), Some(settled));
        assert_eq!(start.published.load(Ordering::SeqCst), 0);
        fixture.released().await;
        fixture.assert_no_socket();
        contend(&fixture.project, "legacy-free").await;
        contend(fixture.root(), "native-free").await;
    }

    /// A build task that unwinds before the cut is a failed build and takes the
    /// ordinary route: what had no part of it is not parked.
    #[tokio::test]
    async fn a_build_task_that_panics_before_cut_is_a_failed_build() {
        let fixture = Fixture::with_legacy_lock_file();
        let legacy_before = fixture.legacy_lock();
        let (entered, built) = oneshot::channel();
        let (release, resume) = oneshot::channel();
        let start = watched(&fixture, move |_| async move {
            entered.send(()).expect("failed builder entered");
            resume.await.expect("release the failed builder");
            Err(Error::other("invented builder error"))
        });
        within(built).await.expect("hold the failed builder");
        let mut startup = start.startup;
        let (saving, panic_now) = arm(&startup.control.hooks.before_handoff);
        let (settled, finish) = arm(&startup.control.hooks.after_settlement);
        let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
        let t0 = startup.control.t0().expect("the Stop was admitted");
        release.send(()).expect("the build is held");
        within(saving).await.expect("the build came back");

        // The hook's own expectation then unwinds the build's task.
        drop(panic_now);
        within(settled).await.expect("the engine's stop ended");
        assert!(t0.elapsed() < DRAIN_BOUND, "{:?}", t0.elapsed());
        fixture.assert_both_held(&legacy_before).await;
        finish.send(()).expect("the supervisor waits");

        assert_stop_incomplete(
            reply_within(&mut stop, STOP_BOUND).await,
            "failed: build; missed: seats and drain places, runs and reaping, finishes, \
             disposals, collectors and events, maintenance, reads, checkpoint call, \
             writer lanes, storage close",
        );
        let Err(StopFailure::Owner(error)) = within(startup.wait_stopped()).await else {
            panic!("the engine's stop of the failed build reports it");
        };
        assert!(
            error
                .storage
                .as_deref()
                .is_some_and(|text| text.contains("the begun build failed:")),
            "{error:?}"
        );
        assert_eq!(
            startup.control.ledger.outcome(),
            Some(Outcome {
                failed: vec![Line::Build],
                missed: vec![
                    Line::Seats,
                    Line::Runs,
                    Line::Finishes,
                    Line::Disposals,
                    Line::Collectors,
                    Line::Maintenance,
                    Line::Reads,
                    Line::Checkpoint,
                    Line::WriterLanes,
                    Line::StorageClose,
                ],
            })
        );
        fixture.released().await;
        fixture.assert_no_socket();
    }

    /// A build task that unwinds from the cut on is parked, however early its
    /// join is seen: the composer's line is not settled ahead of the storage
    /// bound, and both locks stay.
    #[tokio::test]
    async fn a_build_task_that_panics_after_cut_is_parked_without_early_settlement() {
        let fixture = Fixture::with_legacy_lock_file();
        let legacy_before = fixture.legacy_lock();
        let (start, release) = held(&fixture).await;
        let mut startup = start.startup;
        let (saving, panic_now) = arm(&startup.control.hooks.before_save);
        let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
        let t0 = startup.control.t0().expect("the Stop was admitted");
        release.send(()).expect("the build is held");
        within(saving).await.expect("the build came back");

        sleep_until(t0 + PAST_CUT).await;
        drop(panic_now);
        sleep(QUIET).await;
        assert_only_storage_lines_open(&startup.control);

        assert_stop_incomplete(reply_within(&mut stop, STOP_BOUND).await, PARKED_WIRE);
        assert!(t0.elapsed() >= STORAGE_BOUND, "{:?}", t0.elapsed());
        let Err(StopFailure::Owner(error)) = within(startup.wait_stopped()).await else {
            panic!("a late failure must use the engine's parking path");
        };
        assert!(!error.directory_free);
        assert!(
            error
                .storage
                .as_deref()
                .is_some_and(|text| text.contains("is parked")),
            "{error:?}"
        );
        assert_eq!(startup.control.ledger.outcome(), Some(parked_outcome()));
        fixture.assert_no_socket();
        fixture.assert_both_held(&legacy_before).await;
    }

    /// The parked path's last sweep may run before the expiry task has passed
    /// the cut. It then records the six absent parts itself.
    #[tokio::test]
    async fn a_parked_sweep_ahead_of_the_expiry_task_keeps_the_absent_parts_done() {
        let fixture = Fixture::with_legacy_lock_file();
        let legacy_before = fixture.legacy_lock();
        let (start, release) = held(&fixture).await;
        let mut startup = start.startup;
        let (cut, expire) = arm(&startup.control.hooks.before_cut_sweep);
        let (swept, finish) = arm(&startup.control.hooks.after_settlement);
        let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
        let t0 = startup.control.t0().expect("the Stop was admitted");
        sleep_until(t0 + PAST_CUT).await;
        within(cut)
            .await
            .expect("the expiry task is held at the cut");
        release.send(()).expect("the build is held");

        sleep_until(t0 + PAST_SWEEP).await;
        within(swept)
            .await
            .expect("the supervisor passed its sweep");
        assert_eq!(startup.control.ledger.outcome(), Some(parked_outcome()));
        finish.send(()).expect("the supervisor is still held");
        expire.send(()).expect("the expiry task is still held");

        assert_stop_incomplete(reply_within(&mut stop, STOP_BOUND).await, PARKED_WIRE);
        assert_parked_start(&mut startup).await;
        assert_eq!(startup.control.ledger.outcome(), Some(parked_outcome()));
        fixture.assert_both_held(&legacy_before).await;
    }

    /// A2/B7: a timely reading and timely atomic publication are different
    /// boundaries. Both builds return over the exact same handoff timeout.
    #[tokio::test]
    async fn the_completion_first_handoff_distinguishes_staged_and_published_builds() {
        for (publish_first, stale_expiry) in [(false, false), (true, false), (false, true)] {
            let fixture = Fixture::with_legacy_lock_file();
            let legacy_before = fixture.legacy_lock();
            let control = Arc::new(StopControl::new());
            let mut cut = stale_expiry.then(|| hold_cut_cas(&control));
            let (saving, save) = arm(&control.hooks.before_save);
            let (held, release) = if publish_first {
                arm(&control.hooks.before_handoff)
            } else {
                arm(&control.hooks.before_source_publication)
            };
            let (waiting, wait_begun) = oneshot::channel();
            *control
                .hooks
                .handoff_waiting
                .lock()
                .expect("handoff waiting hook") = Some(waiting);
            let (timed_out, timeout_seen) = oneshot::channel();
            *control.hooks.handoff_overdue.lock().expect("handoff hook") = Some(timed_out);
            let (finished, finish) = arm(&control.hooks.after_settlement);
            let closes = Arc::new(AtomicUsize::new(0));
            let observed = closes.clone();
            hook_next_storage_close(&fixture.data, false, move |event| {
                if let StorageCloseEvent::Entered = event {
                    observed.fetch_add(1, Ordering::SeqCst);
                }
            })
            .expect("observe close on the invented owner");
            let project = fixture.project.clone();
            let mut startup = Startup::begin(
                control.clone(),
                fixture.locks(),
                fixture.listener(),
                fixture.front(),
                injected().1,
                |_| panic!("Stop precedes READY"),
                move |data| build(project, data, false),
            );
            within(saving).await.expect("the builder won before Stop");
            let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
            assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
            let t0 = control.t0().expect("admitted Stop");
            within(wait_begun)
                .await
                .expect("Stop opened the ledger and started the handoff wait");
            save.send(()).expect("take the timely sample");
            within(held).await.expect("hold the sampled build");
            let (at, end) = *control.source.get().expect("read the staged source");
            assert!(at < t0 + DRAIN_BOUND);
            assert_eq!(end, LineEnd::Done);
            assert_eq!(control.ledger.build_published(), publish_first);
            fixture.assert_both_held(&legacy_before).await;
            if let Some(cut) = &mut cut {
                let (sampled, old_word) = timeout_at(t0 + STORAGE_BOUND, &mut cut.reading)
                    .await
                    .expect("drain expiry sampled before storage expiry")
                    .expect("drain expiry classified a word before its CAS");
                assert!(sampled >= (t0 + DRAIN_BOUND).into_std());
                assert!(sampled < (t0 + STORAGE_BOUND).into_std());
                assert_eq!(old_word, control.ledger.word());
                assert!(control.ledger.accepted());
                assert!(!control.ledger.not_admitted());
                assert!(
                    Line::ALL
                        .into_iter()
                        .all(|line| control.ledger.line_is_open(line))
                );
            }
            let handed_to_engine = timeout(STOP_BOUND, timeout_seen)
                .await
                .expect("bounded handoff wait")
                .expect("engine took the unfinished handoff");
            assert!(handed_to_engine >= t0 + STORAGE_BOUND);
            let wire = if publish_first {
                PUBLISHED_PARK_WIRE
            } else {
                PARKED_WIRE
            };
            assert_stop_incomplete(reply_within(&mut stop, STOP_BOUND).await, wire);
            let expected = if publish_first {
                Outcome {
                    failed: vec![],
                    missed: Line::ALL[1..].to_vec(),
                }
            } else {
                parked_outcome()
            };
            assert_eq!(control.ledger.outcome(), Some(expected.clone()));
            let winner_word = control.ledger.word();
            if let Some(cut) = cut {
                assert!(Instant::now() >= t0 + STORAGE_BOUND);
                cut.resume.send(()).expect("resume the stale drain expiry");
                assert_eq!(within(cut.retries).await.expect("expiry CAS result"), 1);
                assert_eq!(control.ledger.word(), winner_word);
            }
            assert_eq!(closes.load(Ordering::SeqCst), 0);
            fixture.assert_both_held(&legacy_before).await;
            release.send(()).expect("hand over the actual runtime");
            within(finished)
                .await
                .expect("engine custody ended or parked");
            assert_eq!(closes.load(Ordering::SeqCst), usize::from(publish_first));
            fixture.assert_both_held(&legacy_before).await;
            finish.send(()).expect("finish intake custody");
            if publish_first {
                assert_clean(within(startup.wait_stopped()).await);
                fixture.released().await;
                contend(&fixture.project, "legacy-free").await;
                contend(fixture.root(), "native-free").await;
            } else {
                assert_parked_start(&mut startup).await;
                fixture.assert_both_held(&legacy_before).await;
            }
            assert_eq!(control.ledger.outcome(), Some(expected));
            assert_eq!(control.ledger.word(), winner_word);
        }
    }

    /// A2/B4/B6/B7: a genuine no-runtime failure on both sides of the
    /// initial select, with either timely publication or storage expiry first.
    #[tokio::test]
    async fn a_failed_handoff_without_a_runtime_keeps_its_first_result_in_both_orders() {
        for stop_first in [false, true] {
            for (unwind, late, publish_first) in [
                (false, true, true),
                (true, false, true),
                (true, true, true),
                (false, true, false),
            ] {
                // Opening replays a sample staged before Stop. Hold this
                // losing sample after the ledger has opened.
                if !stop_first && !publish_first {
                    continue;
                }
                let fixture = Fixture::with_legacy_lock_file();
                let legacy_before = fixture.legacy_lock();
                let control = Arc::new(StopControl::new());
                let (source_held, handoff) = if publish_first {
                    arm(&control.hooks.before_handoff)
                } else {
                    arm(&control.hooks.before_source_publication)
                };
                let delayed_cut = (!publish_first).then(|| {
                    let (at_cut, run_cut) = arm(&control.hooks.before_cut_sweep);
                    (at_cut, run_cut, hold_cut_cas(&control))
                });
                let (settled, finish) = arm(&control.hooks.after_settlement);
                let (waiting, wait_begun) = oneshot::channel();
                *control.hooks.handoff_waiting.lock().expect("wait hook") = Some(waiting);
                let (overdue, engine_has_handoff) = oneshot::channel();
                *control.hooks.handoff_overdue.lock().expect("fallback hook") = Some(overdue);
                let (entered, built) = oneshot::channel();
                let (release, resume) = oneshot::channel();
                let mut startup = Startup::begin(
                    control.clone(),
                    fixture.locks(),
                    fixture.listener(),
                    fixture.front(),
                    injected().1,
                    |_| panic!("the builder did not create a runtime"),
                    move |_| async move {
                        entered.send(()).expect("builder entered");
                        resume.await.expect("release the failed builder");
                        Err(Error::other("invented builder failure"))
                    },
                );
                within(built).await.expect("builder entered");
                let mut builder_gate = Some((release, source_held));
                if !stop_first {
                    let (release, source_held) = builder_gate.take().expect("builder gate");
                    release.send(()).expect("builder wins before Stop");
                    within(source_held)
                        .await
                        .expect("builder-first completion is suspended");
                    assert!(control.t0().is_none());
                }
                let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
                assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
                let t0 = control.t0().expect("the Stop was admitted");
                within(wait_begun)
                    .await
                    .expect("the composer began the bounded wait");
                if let Some((release, source_held)) = builder_gate {
                    release
                        .send(())
                        .expect("Stop won before releasing the builder");
                    within(source_held)
                        .await
                        .expect("Stop-first completion is suspended");
                }

                assert_eq!(control.ledger.build_published(), publish_first);
                let (at, end) = *control.source.get().expect("the actual failed sample");
                assert_eq!(end, LineEnd::Failed);
                assert!(at < t0 + DRAIN_BOUND);
                fixture.assert_both_held(&legacy_before).await;

                let delayed_cut = if let Some((at_cut, run_cut, cut)) = delayed_cut {
                    timeout_at(t0 + STORAGE_BOUND, at_cut)
                        .await
                        .expect("drain expiry arrived before storage expiry")
                        .expect("hold the expiry before its read");
                    assert!(control.ledger.accepted());
                    assert!(
                        Line::ALL
                            .into_iter()
                            .all(|line| control.ledger.line_is_open(line))
                    );
                    Some((run_cut, cut))
                } else {
                    None
                };
                let missed = if late {
                    let taken = timeout_at(t0 + STOP_BOUND, engine_has_handoff)
                        .await
                        .expect("the engine starts before the outer bound")
                        .expect("the engine has polled the suspended handoff");
                    assert!(taken >= t0 + STORAGE_BOUND);
                    let wire = if publish_first {
                        format!("failed: build; {PUBLISHED_PARK_WIRE}")
                    } else {
                        PARKED_WIRE.to_owned()
                    };
                    assert_stop_incomplete(reply_within(&mut stop, STOP_BOUND).await, &wire);
                    fixture.assert_both_held(&legacy_before).await;
                    Line::ALL[1..].to_vec()
                } else {
                    vec![
                        Line::Seats,
                        Line::Runs,
                        Line::Finishes,
                        Line::Disposals,
                        Line::Collectors,
                        Line::Maintenance,
                        Line::Reads,
                        Line::Checkpoint,
                        Line::WriterLanes,
                        Line::StorageClose,
                    ]
                };
                let expected = if publish_first {
                    Outcome {
                        failed: vec![Line::Build],
                        missed,
                    }
                } else {
                    parked_outcome()
                };
                if late {
                    assert_eq!(control.ledger.outcome(), Some(expected.clone()));
                }
                let winner_word = control.ledger.word();
                if let Some((run_cut, mut cut)) = delayed_cut {
                    assert!(Instant::now() >= t0 + STORAGE_BOUND);
                    run_cut.send(()).expect("let expiry read the +15 winner");
                    assert_eq!(within(cut.retries).await.expect("expiry CAS result"), 0);
                    assert!(matches!(
                        cut.reading.try_recv(),
                        Err(oneshot::error::TryRecvError::Closed)
                    ));
                    assert_eq!(control.ledger.word(), winner_word);
                }
                if unwind {
                    drop(handoff);
                } else {
                    handoff
                        .send(())
                        .expect("return the original failed build to the engine");
                }
                within(settled)
                    .await
                    .expect("engine custody ended or parked");
                fixture.assert_both_held(&legacy_before).await;
                finish.send(()).expect("finish intake custody");
                if !late {
                    assert_stop_incomplete(
                        reply_within(&mut stop, STOP_BOUND).await,
                        "failed: build; missed: seats and drain places, runs and reaping, finishes, \
                         disposals, collectors and events, maintenance, reads, checkpoint call, \
                         writer lanes, storage close",
                    );
                }
                let Err(StopFailure::Owner(error)) = within(startup.wait_stopped()).await else {
                    panic!("the engine must observe the original failed builder");
                };
                assert!(error.settled.is_none(), "there was no runtime to drain");
                let parked = !publish_first || (late && unwind);
                assert_eq!(error.directory_free, !parked);
                assert_eq!(
                    error.storage.as_deref(),
                    Some(if parked {
                        "the begun build failed past the drain deadline: invented builder failure"
                    } else {
                        "the begun build failed: invented builder failure"
                    })
                );
                assert_eq!(control.ledger.outcome(), Some(expected));
                fixture.assert_no_socket();
                if late {
                    assert_eq!(control.ledger.word(), winner_word);
                }
                if parked {
                    fixture.assert_both_held(&legacy_before).await;
                } else {
                    contend(&fixture.project, "legacy-free").await;
                    contend(fixture.root(), "native-free").await;
                }
            }
        }
    }

    /// The runtime can open and drain normally, but its startup save
    /// fails when it reads this invented persisted setting.
    async fn completion_fixture(failed_save: bool) -> Fixture {
        if !failed_save {
            return Fixture::with_legacy_lock_file();
        }
        let fixture = saved_off().await;
        database(&fixture, |db| {
            db.execute_batch(
                "UPDATE daemon_config SET value = 'invented invalid switch' WHERE key = 'dispatch'",
            )
            .expect("install the unreadable startup setting");
        });
        fixture
    }

    /// B1, B3 and B4: the runtime exists in both initial scheduling orders.
    /// Its first Build disposition survives the subsequent pre-cut unwind.
    #[tokio::test]
    async fn a_pre_cut_completion_unwind_drains_the_live_owner_in_both_routes() {
        for stop_first in [false, true] {
            for (after_publication, failed_save) in [(false, false), (true, false), (true, true)] {
                let fixture = completion_fixture(failed_save).await;
                let legacy_before = fixture.legacy_lock();
                let control = Arc::new(StopControl::new());
                let (saving, save) = arm(&control.hooks.before_save);
                let (sampled, unwind) = arm(&control.hooks.before_handoff);
                let (stopped, finish) = arm(&control.hooks.after_settlement);
                let (built, builder) = oneshot::channel();
                let (release, resume) = oneshot::channel();
                let closes = Arc::new(AtomicUsize::new(0));
                let observed = closes.clone();
                hook_next_storage_close(&fixture.data, false, move |event| {
                    if let StorageCloseEvent::Returned(Ok(())) = event {
                        observed.fetch_add(1, Ordering::SeqCst);
                    }
                })
                .expect("observe the actual owner close");
                let project = fixture.project.clone();
                let mut startup = Startup::begin(
                    control.clone(),
                    fixture.locks(),
                    fixture.listener(),
                    fixture.front(),
                    injected().1,
                    |_| panic!("Stop precedes READY"),
                    move |data| async move {
                        let runtime = build(project, data, false).await?;
                        built.send(()).expect("runtime constructed");
                        resume.await.expect("hand the runtime to completion");
                        Ok(runtime)
                    },
                );
                within(builder)
                    .await
                    .expect("the builder holds a real runtime");
                let mut release = Some(release);
                let mut saving = Some(saving);
                if !stop_first {
                    release
                        .take()
                        .expect("release builder only once")
                        .send(())
                        .expect("handoff held");
                    within(saving.take().expect("save gate"))
                        .await
                        .expect("completion races Stop");
                }
                let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
                assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
                let t0 = control.t0().expect("admitted Stop");
                if let Some(release) = release {
                    release.send(()).expect("Stop won the initial select");
                }
                if let Some(saving) = saving {
                    within(saving)
                        .await
                        .expect("spawned completion entered after Stop");
                }
                if after_publication {
                    save.send(()).expect("allow Build publication");
                    within(sampled)
                        .await
                        .expect("the real sample precedes the unwind");
                    assert!(control.ledger.build_published());
                    assert_eq!(
                        control.source.get().expect("published source").1,
                        if failed_save {
                            LineEnd::Failed
                        } else {
                            LineEnd::Done
                        }
                    );
                    drop(unwind);
                } else {
                    drop(save);
                }
                within(stopped)
                    .await
                    .expect("the live owner's drain returned");
                assert!(t0.elapsed() < DRAIN_BOUND);
                assert_eq!(closes.load(Ordering::SeqCst), 1);
                fixture.assert_both_held(&legacy_before).await;
                finish.send(()).expect("finish intake custody");
                let (wire, failed) = if after_publication && !failed_save {
                    ("failed: composition", Line::Composition)
                } else {
                    ("failed: build", Line::Build)
                };
                assert_stop_incomplete(reply_within(&mut stop, STOP_BOUND).await, wire);
                assert_eq!(
                    control.ledger.outcome(),
                    Some(Outcome {
                        failed: vec![failed],
                        missed: vec![]
                    })
                );
                if failed_save {
                    let Err(StopFailure::Build(error)) = within(startup.wait_stopped()).await
                    else {
                        panic!("the startup save failure remains the diagnostic after unwind");
                    };
                    assert!(error.contains("the saved dispatch state"), "{error}");
                }
                fixture.released().await;
                contend(&fixture.project, "legacy-free").await;
                contend(fixture.root(), "native-free").await;
            }
        }
    }

    /// E722 U2. The actual builder returns an error without creating a runtime.
    /// Removal can finish either side of intake close, without settling early.
    #[tokio::test]
    async fn a_parked_directory_with_held_removal_settles_independently_at_fifteen() {
        for (remove_first, publish_first) in [(false, false), (true, true)] {
            let fixture = Fixture::with_legacy_lock_file();
            let legacy_before = fixture.legacy_lock();
            let control = Arc::new(StopControl::new());
            let (removing, release_removal) = held_removal(&control);
            let (timed_out, timeout_seen) = oneshot::channel();
            *control
                .hooks
                .removal_timed_out
                .lock()
                .expect("timeout hook") = Some(timed_out);
            let (closed, release_close) = arm(&control.hooks.after_close);
            let (outcome, release_outcome) = arm(&control.hooks.after_outcome);
            let (cut, release_cut) = arm(&control.hooks.before_cut_sweep);
            let published = publish_first.then(|| arm(&control.hooks.before_handoff));
            let (entered, built) = oneshot::channel();
            let (release_build, resume) = oneshot::channel();
            let mut startup = Startup::begin(
                control.clone(),
                fixture.locks(),
                fixture.listener(),
                fixture.front(),
                injected().1,
                |_| panic!("the builder has no runtime"),
                move |_| async move {
                    entered.send(()).expect("the builder entered");
                    resume.await.expect("the builder may fail");
                    Err(Error::other("invented builder failure"))
                },
            );
            within(built).await.expect("builder is held");
            let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
            assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
            let t0 = control.t0().expect("admitted Stop");
            let mut release_build = Some(release_build);
            let unwind = if let Some((published, unwind)) = published {
                release_build
                    .take()
                    .expect("first release")
                    .send(())
                    .expect("release the failed builder");
                within(published)
                    .await
                    .expect("the real builder failure was sampled");
                assert!(control.ledger.build_published());
                Some(unwind)
            } else {
                None
            };
            timeout(STORAGE_BOUND, cut)
                .await
                .expect("reach the held +10 publisher")
                .expect("hold the +10 publisher");
            if let Some(release_build) = release_build {
                release_build
                    .send(())
                    .expect("release the failed builder after cut");
            }
            drop(unwind);
            within(removing)
                .await
                .expect("the real endpoint removal is held");
            let timed_out = within(timeout_seen).await.expect("the removal timed out");
            assert!(timed_out < t0 + STORAGE_BOUND);
            assert_eq!(control.ledger.outcome(), None);
            for line in STORAGE_LINES.into_iter().chain([Line::Composition]) {
                assert!(control.ledger.line_is_open(line), "{line:?}");
            }
            assert!(quiet(&mut stop).await, "no final reply before +15");
            fixture.assert_both_held(&legacy_before).await;

            let (expected, text) = if publish_first {
                (
                    Outcome {
                        failed: vec![Line::Build],
                        missed: Line::ALL[1..].to_vec(),
                    },
                    format!("failed: build; {PUBLISHED_PARK_WIRE}"),
                )
            } else {
                (parked_outcome(), PARKED_WIRE.to_owned())
            };
            assert_stop_incomplete(reply_within(&mut stop, STOP_BOUND).await, &text);
            assert!(t0.elapsed() >= STORAGE_BOUND);
            assert_eq!(control.ledger.outcome(), Some(expected.clone()));
            within(outcome).await.expect("outcome precedes close");
            if remove_first {
                release_removal.send(()).expect("removal held");
                within(async {
                    while fixture.socket().try_exists().expect("read invented socket") {
                        sleep(POLL).await;
                    }
                })
                .await;
                fixture.assert_both_held(&legacy_before).await;
                release_outcome.send(()).expect("allow intake to close");
                within(closed).await.expect("intake closed after removal");
            } else {
                release_outcome.send(()).expect("allow intake to close");
                within(closed).await.expect("intake closed before removal");
                fixture.assert_both_held(&legacy_before).await;
                release_removal.send(()).expect("removal held");
            }
            release_close.send(()).expect("finish intake ownership");
            release_cut.send(()).expect("resume the stale sweep");
            let Err(StopFailure::Owner(error)) = within(startup.wait_stopped()).await else {
                panic!("the failed builder must return parked directory custody");
            };
            assert!(!error.directory_free);
            assert!(error.settled.is_none());
            assert_eq!(control.ledger.outcome(), Some(expected));
            fixture.assert_both_held(&legacy_before).await;
            fixture.assert_no_socket();
        }
    }

    /// E722 U2/B5. The builder wins the first select and holds a live runtime
    /// after its timely publication. An actual unwind after cut parks it.
    #[tokio::test]
    async fn a_live_runtime_parked_after_completion_unwind_skips_held_removal() {
        for (stop_first, failed_save) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            let fixture = completion_fixture(failed_save).await;
            let legacy_before = fixture.legacy_lock();
            let control = Arc::new(StopControl::new());
            let (removing, release_removal) = held_removal(&control);
            let (saving, finish_save) = arm(&control.hooks.before_save);
            let (sampled, unwind) = arm(&control.hooks.before_handoff);
            let (parked, finish) = arm(&control.hooks.after_settlement);
            let (cut, release_cut) = arm(&control.hooks.before_cut_sweep);
            let closes = Arc::new(AtomicUsize::new(0));
            let observed = closes.clone();
            hook_next_storage_close(&fixture.data, false, move |_| {
                observed.fetch_add(1, Ordering::SeqCst);
            })
            .expect("arm the invented owner's close observer");
            let (built, entered) = oneshot::channel();
            let (release, resume) = oneshot::channel();
            let project = fixture.project.clone();
            let mut startup = Startup::begin(
                control.clone(),
                fixture.locks(),
                fixture.listener(),
                fixture.front(),
                injected().1,
                |_| panic!("Stop precedes READY"),
                move |data| async move {
                    let owner = build(project, data, false).await?;
                    built.send(()).expect("the owner is held in construction");
                    resume.await.expect("release the constructed owner");
                    Ok(owner)
                },
            );
            within(entered)
                .await
                .expect("the live owner reached the construction gate");
            let mut release = Some(release);
            let mut saving = Some(saving);
            if !stop_first {
                release
                    .take()
                    .expect("one handoff")
                    .send(())
                    .expect("let build win the select");
                within(saving.take().expect("save gate"))
                    .await
                    .expect("completion started before Stop");
            }
            let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
            assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
            if let Some(release) = release {
                release.send(()).expect("let Stop win the select");
            }
            if let Some(saving) = saving {
                within(saving).await.expect("completion started after Stop");
            }
            let t0 = control.t0().expect("admitted Stop");
            finish_save.send(()).expect("let the completion publish");
            within(sampled)
                .await
                .expect("timely Build published before handoff");
            assert!(control.ledger.build_published());
            assert_eq!(
                control.source.get().expect("published source").1,
                if failed_save {
                    LineEnd::Failed
                } else {
                    LineEnd::Done
                }
            );

            timeout(STORAGE_BOUND, cut)
                .await
                .expect("reach the +10 publisher")
                .expect("hold the async drain deadline");
            sleep_until(t0 + PAST_CUT).await;
            drop(unwind);
            tokio::pin!(removing);
            assert!(
                timeout(QUIET, &mut removing).await.is_err(),
                "park must skip removal"
            );
            assert_eq!(control.ledger.outcome(), None);
            fixture.assert_both_held(&legacy_before).await;
            let (wire, failed) = if failed_save {
                (
                    format!("failed: build; {PUBLISHED_PARK_WIRE}"),
                    vec![Line::Build],
                )
            } else {
                (PUBLISHED_PARK_WIRE.to_owned(), vec![])
            };
            assert_stop_incomplete(reply_within(&mut stop, STOP_BOUND).await, &wire);
            within(parked).await.expect("actual engine park");
            let outcome = Outcome {
                failed,
                missed: Line::ALL[1..].to_vec(),
            };
            assert_eq!(control.ledger.outcome(), Some(outcome.clone()));
            assert!(
                timeout(QUIET, &mut removing).await.is_err(),
                "still no removal in engine custody"
            );
            assert_eq!(closes.load(Ordering::SeqCst), 0);
            fixture.assert_both_held(&legacy_before).await;
            release_cut.send(()).expect("resume the stale sweep");
            finish
                .send(())
                .expect("let the independent intake remove its socket");
            within(removing)
                .await
                .expect("intake teardown owns removal");
            release_removal
                .send(())
                .expect("remove during intake teardown");
            assert_parked_start(&mut startup).await;
            assert_eq!(closes.load(Ordering::SeqCst), 0);
            assert_eq!(control.ledger.outcome(), Some(outcome));
            fixture.assert_no_socket();
            fixture.assert_both_held(&legacy_before).await;
        }
    }

    /// W3. All arms use the actual worker join and the same post-return
    /// reporter, with the storage sample optionally held ahead of publication.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn actual_storage_close_outcomes_reach_grouped_stop_publication() {
        for (fail_worker, fail_staging, cutoff_first) in [
            (true, false, false),
            (false, false, false),
            (false, true, false),
            (true, false, true),
            (false, false, true),
        ] {
            let fixture = Fixture::with_legacy_lock_file();
            let legacy_before = fixture.legacy_lock();
            let (events, mut observed) = mpsc::unbounded_channel();
            hook_next_storage_close(&fixture.data, fail_worker, move |event| {
                let event = match event {
                    StorageCloseEvent::Entered => "entered",
                    StorageCloseEvent::WorkerFault => "worker fault",
                    StorageCloseEvent::Returned(Ok(())) => "returned Ok",
                    StorageCloseEvent::Returned(Err(StoreError::Backend(error))) => {
                        assert!(
                            error.to_string().contains("SQLite worker panicked"),
                            "{error}"
                        );
                        "returned Err"
                    }
                    StorageCloseEvent::Returned(Err(error)) => {
                        panic!("unexpected close error: {error}")
                    }
                };
                events
                    .send(event)
                    .expect("record the actual close boundary");
            })
            .expect("arm storage close on the invented directory");
            let (mut startup, release_backup, close_begun) = over_a_held_backup(&fixture).await;
            let run = fixture.data.join("run");
            let reopen = Reopen(&run);
            let (sample, sampled) = oneshot::channel();
            let (publish, resume) = std::sync::mpsc::channel();
            *startup.control.hooks.close_sampled.lock().expect("D3 hook") =
                Some(Box::new(move |end, at| {
                    sample.send((end, at)).expect("record the real D3 sample");
                    resume
                        .recv_timeout(STOP_BOUND)
                        .expect("release D3 publication");
                }));

            let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
            assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
            let t0 = startup.control.t0().expect("admitted Stop");
            assert_eq!(within(observed.recv()).await, Some("entered"));
            within(close_begun)
                .await
                .expect("actual storage close held by backup");
            fixture.assert_both_held(&legacy_before).await;
            if fail_staging {
                std::fs::set_permissions(&run, std::fs::Permissions::from_mode(0o755))
                    .expect("force only the later staging sweep to fail");
            }
            release_backup
                .send(())
                .expect("release backup so close may finish");
            if fail_worker {
                assert_eq!(within(observed.recv()).await, Some("worker fault"));
            }
            assert_eq!(
                within(observed.recv()).await,
                Some(if fail_worker {
                    "returned Err"
                } else {
                    "returned Ok"
                })
            );
            let (end, at) = within(sampled)
                .await
                .expect("post-return, pre-staging sample");
            assert_eq!(
                end,
                if fail_worker {
                    LineEnd::Failed
                } else {
                    LineEnd::Done
                }
            );
            assert!(at < (t0 + STORAGE_BOUND).into_std());
            for line in STORAGE_LINES {
                assert!(startup.control.ledger.line_is_open(line), "{line:?}");
            }

            let expected = if cutoff_first {
                assert_stop_incomplete(
                    reply_within(&mut stop, STOP_BOUND).await,
                    "missed: reads, checkpoint call, writer lanes, storage close, composition",
                );
                fixture.assert_both_held(&legacy_before).await;
                let outcome = Outcome {
                    failed: vec![],
                    missed: STORAGE_LINES
                        .into_iter()
                        .chain([Line::Composition])
                        .collect(),
                };
                assert_eq!(startup.control.ledger.outcome(), Some(outcome.clone()));
                publish.send(()).expect("release the losing D3 report");
                outcome
            } else {
                publish.send(()).expect("let the sampled close win");
                let failed = if fail_worker {
                    assert_stop_incomplete(
                        reply_within(&mut stop, STOP_BOUND).await,
                        "failed: reads, checkpoint call, writer lanes, storage close",
                    );
                    STORAGE_LINES.to_vec()
                } else if fail_staging {
                    assert_stop_incomplete(
                        reply_within(&mut stop, STOP_BOUND).await,
                        "failed: composition",
                    );
                    vec![Line::Composition]
                } else {
                    assert_eq!(stop_state(&mut stop).await, Some(StopState::Completed));
                    vec![]
                };
                Outcome {
                    failed,
                    missed: vec![],
                }
            };
            let stopped = within(startup.wait_stopped()).await;
            if fail_worker || fail_staging {
                assert!(
                    matches!(stopped, Err(StopFailure::Owner(error)) if error.directory_free),
                    "{stopped:?}"
                );
            } else {
                assert_clean(stopped);
            }
            assert_eq!(startup.control.ledger.outcome(), Some(expected));
            drop(reopen);
            fixture.released().await;
            fixture.assert_no_socket();
        }
    }

    /// The engine's stop reports storage before its last step, the sweep of the
    /// session scratch. A failure there is not a completed stop: it is shown on
    /// the composer's line, and the storage lines keep the close's own sample.
    #[tokio::test]
    async fn a_staging_failure_after_a_clean_close_is_never_completed() {
        let fixture = Fixture::with_legacy_lock_file();
        let (mut startup, release, close_begun) = over_a_held_backup(&fixture).await;
        let run = fixture.data.join("run");
        let reopen = Reopen(&run);

        let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
        let t0 = startup.control.t0().expect("the Stop was admitted");
        within(close_begun).await.expect("the storage close began");
        // No longer private, so the sweep after the close refuses it.
        std::fs::set_permissions(&run, std::fs::Permissions::from_mode(0o755))
            .expect("open the invented scratch directory");
        release.send(()).expect("the backup is held");

        assert_stop_incomplete(
            reply_within(&mut stop, STOP_BOUND).await,
            "failed: composition",
        );
        assert!(t0.elapsed() < DRAIN_BOUND, "{:?}", t0.elapsed());
        assert_eq!(
            startup.control.ledger.outcome(),
            Some(Outcome {
                failed: vec![Line::Composition],
                missed: Vec::new(),
            })
        );
        let outcome = within(startup.wait_stopped()).await;
        assert!(
            matches!(
                outcome,
                Err(StopFailure::Owner(error))
                    if error.settled.is_some() && error.storage.is_some()
            ),
            "{outcome:?}"
        );
        drop(reopen);
        fixture.released().await;
    }

    /// The composer's line carries an error of the stop only where no other line
    /// does: a failed storage close is shown once, on its own lines.
    #[test]
    fn the_composer_line_shows_only_an_error_no_other_line_does() {
        for (close, stop_failed, failed) in [
            (LineEnd::Done, true, vec![Line::Composition]),
            (LineEnd::Failed, true, STORAGE_LINES.to_vec()),
            (LineEnd::Done, false, Vec::new()),
        ] {
            let control = StopControl::new();
            assert!(control.admit_build());
            let t0 = control.admit(Instant::now()).into_std();
            for line in Line::ALL {
                if line != Line::Composition && !Line::STORAGE.contains(&line) {
                    assert!(
                        control.ledger.record(line, LineEnd::Done, t0, t0),
                        "{line:?}"
                    );
                }
            }
            assert!(control.ledger.record_close(close, t0, t0));
            control.ordinary.store(true, Ordering::SeqCst);
            control.settle(LineEnd::Done, stop_failed);
            assert_eq!(
                control.ledger.outcome(),
                Some(Outcome {
                    failed,
                    missed: Vec::new(),
                })
            );
        }
    }

    /// The real composition publisher and intake agree on NotAdmitted
    /// outcomes, including the guard's ordered list and a prior failed line.
    #[tokio::test]
    async fn not_admitted_outcomes_reach_the_real_stop_reply() {
        const ABSENT_MISSED: &str = "missed: build, transport, seats and drain places, runs and reaping, \
            finishes, disposals, owed off, save in flight, collectors and events, maintenance, \
            reads, checkpoint call, writer lanes, storage close";
        for (guard, prior) in [
            (false, None),
            (false, Some(LineEnd::Done)),
            (false, Some(LineEnd::Failed)),
            (true, None),
            (true, Some(LineEnd::Done)),
            (true, Some(LineEnd::Failed)),
        ] {
            let fixture = Fixture::new();
            let config = fixture.config();
            let control = Arc::new(StopControl::new());
            let intake = Intake::new(config.clone(), control.clone(), None);
            let t0 = Instant::now();
            control.publish_stop(t0);
            // Leave automatic NotAdmitted reconciliation pending so the
            // selected publisher is the first to classify the absent parts.
            assert!(control.ledger.open(true));
            if let Some(end) = prior {
                assert!(control.ledger.record(
                    Line::Composition,
                    end,
                    t0.into_std(),
                    t0.into_std()
                ));
            }
            if guard {
                control.ledger.settle_by_guard();
            } else {
                control
                    .ledger
                    .sweep(t0.into_std(), (t0 + STORAGE_BOUND).into_std());
            }
            control.publish_outcome();

            let (client, daemon) = tokio::io::duplex(4096);
            admit_stream(&intake, &config, daemon);
            let mut client = BufReader::new(client);
            send_hello(&mut client, stop_hello(&config)).await;
            let reply = reply_within(&mut client, REPLY_BOUND).await;
            let expected = match (guard, prior) {
                (false, None) => "missed: composition".to_owned(),
                (false, Some(LineEnd::Done)) => {
                    assert!(
                        matches!(reply, Reply::Welcome(welcome) if welcome.stop_state == Some(StopState::Completed))
                    );
                    intake.close().await;
                    continue;
                }
                (false, Some(LineEnd::Failed)) => "failed: composition".to_owned(),
                (true, None) => format!("{ABSENT_MISSED}, composition"),
                (true, Some(LineEnd::Done)) => ABSENT_MISSED.to_owned(),
                (true, Some(LineEnd::Failed)) => format!("failed: composition; {ABSENT_MISSED}"),
            };
            assert_stop_incomplete(reply, &expected);
            intake.close().await;
        }
    }

    /// The tasks with their statuses, and how many runs and leases there are.
    fn claimed(connection: &ConnectionHandle<'_>) -> String {
        connection
            .query_row(
                "SELECT (SELECT group_concat(id || ':' || status) \
                 FROM (SELECT id, status FROM tasks ORDER BY id)) \
                 || ' runs=' || (SELECT COUNT(*) FROM runs) \
                 || ' leases=' || (SELECT COUNT(*) FROM leases)",
                [],
                |row| row.get::<_, String>(0),
            )
            .expect("read what was claimed")
    }

    /// A start with dispatch on over work that is waiting, stopped before it
    /// could give any out: no claim, run or lease, no transport installed or
    /// started, and no program launched. A Submit follows a durable claim.
    #[tokio::test]
    async fn a_stopped_start_over_waiting_work_gives_nothing_out() {
        #[derive(Debug, Clone, Copy, PartialEq)]
        enum Way {
            Ready,
            StoppedBeforeInstall,
            Parked,
        }
        for way in [Way::Ready, Way::StoppedBeforeInstall, Way::Parked] {
            let (fixture, owner) = imported().await;
            let launched = fixture.mark_launches();
            let before = database(&fixture, claimed);
            assert!(before.starts_with("tsk_legacy:todo"), "{before}");
            let control = Arc::new(StopControl::new());
            let installing =
                (way == Way::StoppedBeforeInstall).then(|| arm(&control.hooks.before_install));
            let receipt = (way == Way::Parked).then(|| hold_startup_receipt(&control));
            let project = fixture.project.clone();
            let mut front = fixture.front();
            front.dispatch = Some(true);
            let (opened, data) = oneshot::channel();
            let parks = way == Way::Parked;
            let mut startup = Startup::begin(
                control.clone(),
                fixture.locks(),
                fixture.listener(),
                front,
                injected().1,
                |_| Ok(()),
                move |data: Arc<DataDir>| async move {
                    // Only a parked start keeps its directory anyway.
                    if parks {
                        assert!(opened.send(data.clone()).is_ok(), "observe the database");
                    }
                    build_as(project, data, owner, async { Ok(()) }).await
                },
            );
            let peers = || control.hooks.peers.lock().expect("peer record").clone();

            if way == Way::Parked {
                let (observed, _release) = receipt.expect("the receipt is held");
                within(observed).await.expect("the startup write ended");
                startup.request_stop(Instant::now());
                let t0 = control.t0().expect("the Stop was admitted");
                sleep_until(t0 + PAST_CUT).await;
                within(startup.wait_ready())
                    .await
                    .expect_err("the save missed cut");
                assert_parked_start(&mut startup).await;
                assert_eq!(peers(), Vec::<&str>::new());
                let data = within(data).await.expect("the invented database opened");
                let reader = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
                    .expect("read under the held guard");
                assert_eq!(claimed(&reader), before);
                // The comparison can fail: a claim written now is seen.
                let writer = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
                    .expect("write under the held guard");
                writer
                    .execute_batch("UPDATE tasks SET status = 'in_progress';")
                    .expect("write an invented claim");
                assert_ne!(claimed(&reader), before);
            } else {
                let expected: &[&str] = if let Some((installing, install)) = installing {
                    within(installing).await.expect("the transport is prepared");
                    startup.request_stop(Instant::now());
                    install.send(()).expect("installation is held");
                    within(startup.wait_ready())
                        .await
                        .expect_err("the start was stopped");
                    &["prepare"]
                } else {
                    within(startup.wait_ready()).await.expect("READY");
                    startup.request_stop(Instant::now());
                    &["prepare", "install", "start"]
                };
                assert_clean(within(startup.wait_stopped()).await);
                fixture.released().await;
                assert_eq!(peers(), expected, "{way:?}");
                assert_eq!(database(&fixture, claimed), before, "{way:?}");
                // The comparison can fail: a claim written now is seen.
                database(&fixture, |connection| {
                    connection
                        .execute_batch("UPDATE tasks SET status = 'in_progress';")
                        .expect("write an invented claim");
                    assert_ne!(claimed(connection), before);
                });
            }
            assert!(
                !launched.try_exists().expect("the launch marker"),
                "{way:?}: a program was launched"
            );
        }
    }

    /// The real latch and its deadlines behind the intake, with a caller that
    /// is slow to read. A publication holds `Accepted` back until shortly before
    /// the storage bound, so it is still on the wire when the outcome is fixed
    /// there and the final reply waits behind it. That reply is not given past
    /// T0 + 20 s, and neither is a caller that connects after it.
    #[tokio::test(start_paused = true)]
    async fn a_slow_caller_gets_no_final_reply_past_the_cutoff_of_t0() {
        let fixture = Fixture::new();
        let config = fixture.config();
        let control = Arc::new(StopControl::new());
        let intake = Intake::new(config.clone(), control.clone(), None);
        control.hold(&intake);
        tokio::spawn(control.clone().expire_drain());
        tokio::spawn(control.clone().expire_storage());
        // As `publish_ready` marks a publication that is running.
        control.publishing.store(true, Ordering::SeqCst);
        let publication = Publishing(control.clone());
        let dial = |buffer| {
            let (client, daemon) = tokio::io::duplex(buffer);
            intake.admit(
                daemon,
                Peer {
                    uid: Some(config.euid),
                    pid: None,
                },
            );
            BufReader::new(client)
        };

        // Too small for a reply: the daemon writes as fast as this reads.
        let mut slow = dial(8);
        send_hello(&mut slow, stop_hello(&config)).await;
        sleep(POLL).await;
        let t0 = control.t0().expect("the Stop was admitted");
        sleep_until(t0 + STORAGE_BOUND - Duration::from_millis(500)).await;
        drop(publication);
        sleep_until(t0 + STORAGE_BOUND + Duration::from_millis(300)).await;
        assert_eq!(stop_state(&mut slow).await, Some(StopState::Accepted));

        sleep_until(t0 + STOP_BOUND + REPLY_BOUND + Duration::from_millis(100)).await;
        let sent = rest(&mut slow).await;
        assert!(
            !sent.contains(&b'\n'),
            "the final reply was completed past the cutoff: {}",
            String::from_utf8_lossy(&sent)
        );

        let mut late = dial(64 * 1024);
        send_hello(&mut late, stop_hello(&config)).await;
        assert!(rest(&mut late).await.is_empty(), "not one byte");
        intake.close().await;
    }

    /// An unwind of the built composition with the removal held: the connected
    /// caller is answered and both locks stay held until the removal has ended.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_unwind_with_a_held_removal_answers_the_caller_and_keeps_both_locks() {
        let fixture = Fixture::with_legacy_lock_file();
        let legacy_before = fixture.legacy_lock();
        let control = Arc::new(StopControl::new());
        let (arrived, release_removal) = held_removal(&control);
        let (entered, entry) = oneshot::channel();
        let (unwind, unwound) = std::sync::mpsc::channel::<()>();
        let mut front = fixture.front();
        front.serve = Box::new(move |_: &NativeRuntime, _| -> Option<Arc<Server>> {
            entered.send(()).expect("report the session layer");
            let _ = unwound.recv_timeout(PROOF_BOUND);
            panic!("invented session layer panic")
        });
        let project = fixture.project.clone();
        let mut startup = Startup::begin(
            control,
            fixture.locks(),
            fixture.listener(),
            front,
            injected().1,
            |_| Ok(()),
            move |data| build(project, data, false),
        );
        within(entry).await.expect("the session layer is asked for");
        let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));

        unwind.send(()).expect("the session layer waits");
        within(arrived).await.expect("the removal is held");
        assert_stop_failed(reply(&mut stop).await);
        fixture.assert_both_held(&legacy_before).await;
        assert!(fixture.socket().try_exists().expect("the socket path"));

        release_removal.send(()).expect("the removal is held");
        fixture.released().await;
        fixture.assert_no_socket();
        contend(&fixture.project, "legacy-free").await;
        contend(fixture.root(), "native-free").await;
        assert!(matches!(
            within(startup.wait_stopped()).await,
            Err(StopFailure::Supervisor(_))
        ));
    }

    /// A held build that fails with the removal held, on the only worker: the
    /// removal stalls a thread of its own, so the caller is answered while it
    /// runs, and both locks stay held until it has ended.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn a_held_removal_after_a_failed_held_build_does_not_stall_the_only_worker() {
        let fixture = Fixture::with_legacy_lock_file();
        let legacy_before = fixture.legacy_lock();
        let control = Arc::new(StopControl::new());
        let (arrived, release_removal) = held_removal(&control);
        let project = fixture.project.clone();
        let (reached, build_reached) = oneshot::channel();
        let (open, opened) = oneshot::channel::<()>();
        let mut startup = Startup::begin(
            control,
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            injected().1,
            |_| Ok(()),
            move |data| {
                build_checking(project, data, async move {
                    reached.send(()).expect("report the build");
                    opened.await.expect("the test lets the build end");
                    Err(Error::other("invented held-build refusal"))
                })
            },
        );
        within(build_reached).await.expect("the build began");
        let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));

        open.send(()).expect("the build is still owned");
        within(arrived).await.expect("the removal is held");
        assert_stop_failed(reply(&mut stop).await);
        // Still there: the answer did not wait for the removal to end.
        assert!(fixture.socket().try_exists().expect("the socket path"));
        fixture.assert_both_held(&legacy_before).await;

        release_removal.send(()).expect("the removal is held");
        fixture.released().await;
        fixture.assert_no_socket();
        contend(&fixture.project, "legacy-free").await;
        contend(fixture.root(), "native-free").await;
        within(startup.wait_stopped())
            .await
            .as_ref()
            .expect_err("the begun build failed");
    }

    /// A socket that cannot be unlinked is reported, to the caller and to the
    /// observer of the start, though the owner's own stop was clean.
    #[tokio::test]
    async fn a_socket_that_cannot_be_removed_is_not_a_clean_stop() {
        let fixture = Fixture::new();
        let mut startup = fixture.start();
        within(startup.wait_ready()).await.expect("READY");
        let mut stop = connect(&fixture, None).await;
        let socket = fixture.socket();
        let run = socket.parent().expect("the socket has a directory");
        // No entry of a directory without write access can be unlinked. It is
        // closed before the Stop is sent, so no removal can run ahead of this.
        std::fs::set_permissions(run, std::fs::Permissions::from_mode(0o500))
            .expect("close the run directory");
        let _reopen = Reopen(run);
        send_hello(&mut stop, stop_hello(&fixture.config())).await;

        assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
        let answer = reply(&mut stop).await;
        let outcome = within(startup.wait_stopped()).await;

        match answer {
            Reply::Reject(reject) => {
                assert_eq!(reject.code, RejectCode::StopFailed);
                assert_eq!(
                    reject.message.as_str(),
                    "daemon cleanup was incomplete; recovery evidence is kept; \
                     failed: composition"
                );
            }
            Reply::Welcome(welcome) => panic!("the socket is still there: {welcome:?}"),
        }
        assert!(
            matches!(outcome, Err(StopFailure::Endpoint(_))),
            "{outcome:?}"
        );
        assert!(socket.try_exists().expect("the socket path"));
        fixture.released().await;
    }

    #[tokio::test]
    async fn a_start_never_replaces_a_file_at_its_socket() {
        let fixture = Fixture::new();
        let socket = fixture.socket();
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(socket.parent().expect("the socket has a directory"))
            .expect("a private run directory");
        std::fs::write(&socket, b"invented").expect("occupy the socket path");
        let mut startup = begin(
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            |_| async {
                panic!("a refused socket admits no build");
            },
        );
        assert!(
            within(startup.wait_ready())
                .await
                .expect_err("the socket is not free")
                .to_string()
                .contains("is not free for the daemon socket")
        );
        startup.request_stop(Instant::now());
        assert!(matches!(
            within(startup.wait_stopped()).await,
            Err(StopFailure::Build(_))
        ));
        assert_eq!(
            std::fs::read(&socket).expect("the file is kept"),
            b"invented"
        );
        fixture.released().await;
    }

    /// One composed start with `--dispatch` as `requested`, stopped again.
    /// Answers what READY was published with, or why the start failed.
    async fn dispatch_start(
        fixture: &Fixture,
        owner: Caller,
        requested: Option<bool>,
    ) -> std::result::Result<StartupDispatch, String> {
        let project = fixture.project.clone();
        let mut front = fixture.front();
        front.dispatch = requested;
        let (sent, published) = std::sync::mpsc::channel();
        let mut startup = Startup::begin(
            Arc::new(StopControl::new()),
            fixture.locks(),
            fixture.listener(),
            front,
            injected().1,
            move |dispatch| {
                sent.send(dispatch).expect("the test holds the receiver");
                Ok(())
            },
            move |data| build_as(project, data, owner, async { Ok(()) }),
        );
        let ready = within(startup.wait_ready()).await;
        startup.request_stop(Instant::now());
        let stopped = within(startup.wait_stopped()).await;
        if ready.is_ok() {
            assert_clean(stopped);
        } else {
            assert!(matches!(stopped, Err(StopFailure::Build(_))), "{stopped:?}");
        }
        fixture.released().await;
        match ready {
            Ok(()) => Ok(published.try_recv().expect("READY was published")),
            Err(error) => {
                assert!(published.try_recv().is_err(), "READY despite {error}");
                Err(error.to_string())
            }
        }
    }

    /// Work on the database while no start holds its directory.
    fn database<T>(fixture: &Fixture, work: impl FnOnce(&ConnectionHandle<'_>) -> T) -> T {
        let data = DataDir::acquire(&fixture.data, &fixture.holder).expect("the directory is free");
        let connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("a connection");
        work(&connection)
    }

    /// The stored setting as `value:revision`, or `None` when none was saved.
    fn dispatch_row(connection: &ConnectionHandle<'_>) -> Option<String> {
        connection
            .query_row(
                "SELECT (SELECT value || ':' || revision FROM daemon_config \
                 WHERE key = 'dispatch')",
                [],
                |row| row.get::<_, Option<String>>(0),
            )
            .expect("read the saved dispatch state")
    }

    fn saved_row(fixture: &Fixture) -> Option<String> {
        database(fixture, dispatch_row)
    }

    const MAINTENANCE_DUE: i64 = 1_767_312_000_500;

    struct MaintenanceClock(i64);

    impl orch_core::clock::Clock for MaintenanceClock {
        fn now_ms(&self) -> i64 {
            self.0
        }

        fn now_iso(&self) -> String {
            orch_core::clock::iso_from_epoch_ms(self.0)
        }
    }

    struct MaintenanceDisk {
        data: PathBuf,
        sampled: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl DiskProbe for MaintenanceDisk {
        async fn space(&self, path: &Path) -> std::io::Result<FilesystemSpace> {
            if path == self.data {
                self.sampled.notify_one();
            }
            AmpleDisk.space(path).await
        }
    }

    async fn seed_maintenance(fixture: &Fixture) {
        use orch_core::storage::ContextEntry;
        use orch_core::store::{Entity, Lane, StorageExt};
        use orch_infra::sqlite::DueJob;

        let data =
            Arc::new(DataDir::acquire(&fixture.data, &fixture.holder).expect("fixture lock"));
        let storage =
            SqliteStorage::open(data, StorageOptions::default()).expect("fixture storage");
        storage
            .transaction(caller(), Lane::Entities, |unit| {
                let stamp = orch_core::clock::iso_from_epoch_ms(MAINTENANCE_DUE - 10_000);
                for (key, expires) in [
                    ("expired", Some(MAINTENANCE_DUE - 501)),
                    ("equal", Some(MAINTENANCE_DUE)),
                    ("renewed", Some(MAINTENANCE_DUE + 60_000)),
                    ("permanent", None),
                ] {
                    unit.create(Entity::Context(ContextEntry {
                        key: key.into(),
                        value: "synthetic note".into(),
                        created_at: stamp.clone(),
                        updated_at: stamp.clone(),
                        ttl_ms: None,
                        expires_at: expires.map(orch_core::clock::iso_from_epoch_ms),
                    }))?;
                }
                Ok(())
            })
            .await
            .expect("write the four context controls");
        storage
            .due_times(caller())
            .expect("owner can see the maintenance deadline")
            .save(DueJob::ExpireContext, MAINTENANCE_DUE)
            .await
            .expect("save the context expiry deadline before startup");
        storage.close().await.expect("close the fixture writer");
    }

    fn expired_note_is_stored(connection: &ConnectionHandle<'_>) -> bool {
        connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM context_entries \
                 WHERE project_id = 'synthetic-composer' AND key = 'expired')",
                [],
                |row| row.get(0),
            )
            .expect("read the unfiltered context table")
    }

    fn stored_context_due(connection: &ConnectionHandle<'_>) -> String {
        connection
            .query_row(
                "SELECT value FROM daemon_config \
                 WHERE key = 'maintenance/context.expire/project/synthetic-composer'",
                [],
                |row| row.get(0),
            )
            .expect("read the due time from disk")
    }

    #[tokio::test]
    async fn maintenance_after_recovery_resumes_saved_context_due_and_deletes_the_raw_row() {
        let fixture = Fixture::new();
        seed_maintenance(&fixture).await;

        for now in [MAINTENANCE_DUE - 500, MAINTENANCE_DUE] {
            let disk = Arc::new(MaintenanceDisk {
                data: fixture.data.clone(),
                sampled: tokio::sync::Notify::new(),
            });
            let (entered, entered_check) = oneshot::channel();
            let (release, released_check) = oneshot::channel();
            let (owned, owned_data) = oneshot::channel();
            let project = fixture.project.clone();
            let mut front = fixture.front();
            front.dispatch = Some(false);
            let mut startup = Startup::begin_with_disk(
                Arc::new(StopControl::new()),
                fixture.locks(),
                (fixture.listener(), front),
                disk.clone(),
                injected().1,
                |_| Ok(()),
                move |data, events| async move {
                    owned
                        .send(data.clone())
                        .expect("test receives the data lock");
                    NativeRuntime::build_checked_with_events(
                        project.clone(),
                        data,
                        caller(),
                        project.join("inert-image"),
                        EnvSnapshot {
                            base: vec![("HOME".into(), project.as_os_str().to_owned())],
                            forced: vec![],
                        },
                        EngineSeams {
                            clock: Arc::new(MaintenanceClock(now)),
                            global_config_path: Some(project.join("global.yml")),
                            claude_prompt_directory: Some(project.join("claude-prompts")),
                            ..Default::default()
                        },
                        events,
                        move |_| async move {
                            entered
                                .send(())
                                .expect("test observes the pre-recovery check");
                            released_check.await.expect("test permits recovery");
                            Ok(())
                        },
                    )
                    .await
                },
            );
            within(entered_check).await.expect("before recovery");
            let data = owned_data.await.expect("fixture data lock");
            let raw = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
                .expect("open the unfiltered fixture reader");
            assert!(expired_note_is_stored(&raw));
            pending(disk.sampled.notified()).await;
            release.send(()).expect("permit recovery");
            within(startup.wait_ready())
                .await
                .expect("ready after recovery");
            if now < MAINTENANCE_DUE {
                within(disk.sampled.notified()).await;
                // Optimize is last in the first ordinary round. Once it has
                // saved, context expiry would have run had its due been lost.
                within(async {
                    while !raw
                        .query_row(
                            "SELECT EXISTS(SELECT 1 FROM daemon_config \
                             WHERE key = 'maintenance/db.optimize')",
                            [],
                            |row| row.get::<_, bool>(0),
                        )
                        .expect("observe the first ordinary maintenance round")
                    {
                        sleep(POLL).await;
                    }
                })
                .await;
                assert!(expired_note_is_stored(&raw));
                assert_eq!(stored_context_due(&raw), MAINTENANCE_DUE.to_string());
            } else {
                within(async {
                    while expired_note_is_stored(&raw)
                        || stored_context_due(&raw) == MAINTENANCE_DUE.to_string()
                    {
                        sleep(POLL).await;
                    }
                })
                .await;
                assert_eq!(
                    stored_context_due(&raw),
                    (MAINTENANCE_DUE + 1_000).to_string()
                );
            }
            drop(raw);
            drop(data);
            startup.request_stop(Instant::now());
            assert_clean(within(startup.wait_stopped()).await);
            fixture.released().await;
        }
        database(&fixture, |connection| {
            let kept: String = connection
                .query_row(
                    "SELECT group_concat(key, ',') FROM (SELECT key FROM context_entries \
                     WHERE project_id = 'synthetic-composer' ORDER BY key)",
                    [],
                    |row| row.get(0),
                )
                .expect("read the stored context controls after Stop");
            assert_eq!(kept, "equal,permanent,renewed");
        });
    }

    #[tokio::test]
    async fn maintenance_start_failure_refuses_ready_and_releases_the_directory() {
        let fixture = Fixture::new();
        seed_maintenance(&fixture).await;
        database(&fixture, |connection| {
            assert_eq!(
                connection
                    .execute(
                        "UPDATE daemon_config SET value = 'bad due time' \
                         WHERE key = 'maintenance/context.expire/project/synthetic-composer'",
                        [],
                    )
                    .expect("damage just the fixture deadline"),
                1
            );
        });

        let project = fixture.project.clone();
        let start = watched(&fixture, move |data| build(project, data, false));
        let mut startup = start.startup;
        let error = within(startup.wait_ready())
            .await
            .expect_err("damaged due time must refuse READY");
        let error = error.to_string();
        assert!(error.contains("start native maintenance"), "{error}");
        assert!(error.contains("damaged maintenance due time"), "{error}");
        assert_eq!(start.published.load(Ordering::SeqCst), 0);
        assert!(matches!(
            within(startup.wait_stopped()).await,
            Err(StopFailure::Build(message)) if message.contains("start native maintenance")
        ));
        fixture.released().await;
        fixture.assert_no_socket();
        assert!(database(&fixture, expired_note_is_stored));
    }

    #[tokio::test]
    async fn joined_associations_read_served_storage_and_refuse_after_shared_stop() {
        let fixture = Fixture::new();
        let data = Arc::new(fixture.locks().data);
        let owner = within(build(fixture.project.clone(), Arc::clone(&data), false))
            .await
            .expect("build the invented runtime");
        let control = StopControl::new();
        control.hold_seal(&owner);
        let removal = owner.joined_peer_removal();
        // The edit touches no file: only the runtime's decision is under test.
        let lookup = |caller| {
            removal(
                caller,
                "fixture-peer".into(),
                false,
                Box::new(|_| Box::pin(std::future::ready(Ok(())))),
            )
        };
        assert!(matches!(
            within(lookup(caller())).await,
            Ok(RemoveAnswer::Removed)
        ));

        {
            let connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
                .expect("open invented storage for the fixture");
            let inserted = connection
                .execute(
                    "INSERT INTO peer_reservations
                        (project_id,task_id,agent_id,run_id,lineage,epoch,expires_at,session,
                         controller_id,alias,execution_key,state)
                     SELECT ?1,'fixture-task','fixture-agent','fixture-run',s.lineage,1,100,
                            s.sequence,'fixture-controller','fixture-peer','fixture-key','uncertain'
                     FROM restart_head AS h JOIN restart_sessions AS s ON s.sequence = h.session
                     WHERE h.singleton = 1",
                    [caller().project],
                )
                .expect("seed an association without any work to dispatch");
            assert_eq!(inserted, 1);
        }
        drop(data);
        assert!(matches!(
            within(lookup(caller())).await,
            Ok(RemoveAnswer::Unconfirmed(runs)) if runs == ["fixture-run"]
        ));
        assert!(matches!(
            within(lookup(Caller {
                project: "another-project".into(),
                ..caller()
            }))
            .await,
            Err(NativeReadError::NotPermitted)
        ));

        control.admit(Instant::now());
        assert!(matches!(
            within(lookup(caller())).await,
            Err(NativeReadError::Stopping)
        ));
        within(owner.shutdown()).await;
        drop(owner);
        fixture.released().await;
        assert!(matches!(
            within(lookup(caller())).await,
            Err(NativeReadError::Stopping)
        ));
    }

    fn row_while_held(data: &DataDir) -> Option<String> {
        let connection = open_connection(data, ConnectionRole::Reader, Synchronous::Normal)
            .expect("read the invented database under the held guard");
        dispatch_row(&connection)
    }

    /// R44 across reopens: a start takes the saved state, `--dispatch`
    /// overrides it both ways, and what a start decides is what the next one
    /// takes. The project holds no work, so nothing can be given out.
    #[tokio::test]
    async fn dispatch_resumes_as_it_was() {
        use DispatchReason::{NoSavedState, Override, Saved};
        let fixture = Fixture::new();
        for (requested, enabled, reason, stored) in [
            (None, false, NoSavedState, "off:1"),
            (Some(true), true, Override, "on:2"),
            (None, true, Saved, "on:2"),
            (Some(false), false, Override, "off:3"),
            (None, false, Saved, "off:3"),
        ] {
            assert_eq!(
                dispatch_start(&fixture, caller(), requested).await,
                Ok(StartupDispatch { enabled, reason }),
                "--dispatch {requested:?} leaving {stored}"
            );
            assert_eq!(saved_row(&fixture).as_deref(), Some(stored));
        }
    }

    /// An invented 1.0 project with one task and one idle agent, imported into a
    /// new data directory. The fixture then serves that project, as the caller
    /// beside it.
    async fn imported() -> (Fixture, Caller) {
        const TIME: &str = "2026-01-01T00:00:00.000Z";
        let temp = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .expect("invented project");
        let source = temp.path().join("source");
        let put = |path: &str, value: &serde_json::Value| {
            let path = source.join(".orchestry").join(path);
            std::fs::create_dir_all(path.parent().expect("a file below the state"))
                .expect("state directory");
            std::fs::write(path, value.to_string()).expect("state file");
        };
        let task = serde_json::json!({
            "id": "tsk_legacy", "title": "Invented task", "description": "synthetic",
            "status": "todo", "priority": 2, "labels": [], "depends_on": [],
            "attempts": 0, "max_attempts": 3, "created_at": TIME, "updated_at": TIME
        });
        let agent = serde_json::json!({
            "id": "agt_legacy", "name": "agt_legacy", "adapter": "shell", "status": "idle",
            "config": {"approval_policy": "manual"},
            "stats": {"tasks_completed": 0, "tasks_failed": 0, "total_runs": 0,
                      "total_runtime_ms": 0}
        });
        put("tasks/tsk_legacy.yml", &task);
        put("tasks/_index.json", &serde_json::json!([task]));
        put("agents/agt_legacy.yml", &agent);
        put("agents/_index.json", &serde_json::json!([agent]));
        for store in ["context", "goals", "messages"] {
            put(&format!("{store}/_index.json"), &serde_json::json!([]));
        }
        put(
            "state.json",
            &serde_json::json!({"version": 1, "running": {}}),
        );
        std::fs::create_dir(temp.path().join("tmp")).expect("import scratch");
        let data = temp.path().join("data");
        let outcome = Box::pin(crate::import_offline(
            crate::ImportRequest {
                source: source.clone(),
                data_home: temp.path().join("data-home"),
                data_dir: Some(data.clone()),
                tmp_dir: temp.path().join("tmp"),
                socket: None,
                dry_run: false,
                resume: false,
                confirm_preapproval: false,
                assume_stopped: Vec::new(),
                memory_limit: None,
            },
            Arc::default(),
        ))
        .await;
        assert_eq!(
            (outcome.exit_code, outcome.unfinished),
            (0, false),
            "{}: {}",
            outcome.detail,
            outcome.report_json
        );
        let project = source.canonicalize().expect("the invented source resolves");
        let image = project.join("inert-image");
        std::fs::write(&image, b"#!/bin/sh\nexit 97\n").expect("write inert image");
        std::fs::set_permissions(image, std::fs::Permissions::from_mode(0o700))
            .expect("make inert image executable");
        let id = std::fs::read_to_string(project.join(".orch-project"))
            .expect("the import published its pointer");
        let owner = Caller {
            project: id.trim().into(),
            principal: Principal::Owner {
                identity: "fixture-owner".into(),
            },
        };
        let fixture = Fixture {
            temp,
            project,
            data,
            holder: composer_holder(),
        };
        (fixture, owner)
    }

    /// R44: after an import, a restore or a migrating start, dispatch is off and
    /// stays off at the next start. The import and the restore save that off
    /// themselves; the upgrade is the start's own, so it gives its reason.
    #[tokio::test]
    async fn dispatch_is_off_after_import_restore_and_migration() {
        use DispatchReason::{Import, Migration, Override, Restore, Saved};
        let off = |reason| -> std::result::Result<StartupDispatch, String> {
            Ok(StartupDispatch {
                enabled: false,
                reason,
            })
        };

        // Import: it leaves a saved off where no state had been.
        let (fixture, owner) = imported().await;
        assert_eq!(saved_row(&fixture).as_deref(), Some("off:1"));
        assert_eq!(
            dispatch_start(&fixture, owner.clone(), None).await,
            off(Import)
        );
        assert_eq!(
            dispatch_start(&fixture, owner.clone(), None).await,
            off(Import)
        );
        assert_eq!(saved_row(&fixture).as_deref(), Some("off:1"));

        assert_eq!(
            dispatch_start(&fixture, owner.clone(), Some(false)).await,
            off(Override)
        );
        assert_eq!(dispatch_start(&fixture, owner, None).await, off(Saved));
        assert_eq!(saved_row(&fixture).as_deref(), Some("off:1"));

        // Restore: the backup holds on, and the restore turns it off.
        let (fixture, owner) = imported().await;
        let data = Arc::new(
            DataDir::acquire(&fixture.data, &fixture.holder).expect("the directory is free"),
        );
        let storage = Arc::new(
            SqliteStorage::open(data.clone(), StorageOptions::default()).expect("the storage"),
        );
        storage
            .saved_dispatch(owner.clone())
            .expect("an owner")
            .save(true)
            .await
            .expect("save dispatch on");
        let worker = storage.clone();
        let backup_owner = owner.clone();
        let backup = tokio::task::spawn_blocking(move || {
            worker.backup(
                backup_owner,
                &DeletionExclusion::default(),
                "synthetic-generation1",
            )
        })
        .await
        .expect("the backup's thread")
        .expect("a full backup");
        Arc::into_inner(storage)
            .expect("the only handle")
            .close()
            .await
            .expect("a closed storage");
        drop(data);
        assert_eq!(saved_row(&fixture).as_deref(), Some("on:2"));
        let restored = Box::pin(crate::restore_offline(
            crate::OfflinePlace {
                project: fixture.project.clone(),
                data_home: fixture.root().join("data-home"),
                data_dir: Some(fixture.data.clone()),
                tmp_dir: fixture.root().join("tmp"),
                socket: None,
            },
            crate::RestoreRequest::Restore {
                backup: fixture.data.join("backups").join(backup),
                yes: true,
                stop_runs: false,
                assume_stopped: Vec::new(),
            },
            &mut |_| Ok(true),
        ))
        .await;
        assert_eq!(restored.exit_code, 0, "{}", restored.detail);
        assert_eq!(saved_row(&fixture).as_deref(), Some("off:3"));
        assert_eq!(
            dispatch_start(&fixture, owner.clone(), None).await,
            off(Restore)
        );
        assert_eq!(
            dispatch_start(&fixture, owner.clone(), None).await,
            off(Restore)
        );
        assert_eq!(saved_row(&fixture).as_deref(), Some("off:3"));

        assert_eq!(
            dispatch_start(&fixture, owner.clone(), Some(true)).await,
            Ok(StartupDispatch {
                enabled: true,
                reason: Override
            })
        );
        assert_eq!(
            dispatch_start(&fixture, owner, None).await,
            Ok(StartupDispatch {
                enabled: true,
                reason: Saved
            })
        );
        assert_eq!(saved_row(&fixture).as_deref(), Some("on:4"));

        // Migration: a database of the previous schema that holds on. The flag
        // still wins over the upgrade's off.
        for (requested, first, stored) in [
            (None, off(Migration), "off:2"),
            (
                Some(true),
                Ok(StartupDispatch {
                    enabled: true,
                    reason: Override,
                }),
                "on:3",
            ),
        ] {
            let fixture = Fixture::new();
            let data = DataDir::acquire(&fixture.data, &fixture.holder).expect("the directory");
            let mut connection =
                open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
                    .expect("a writer");
            migrations::apply_migrations(
                &data,
                &mut connection,
                &migrations::SHIPPED_STEPS[..migrations::SCHEMA_VERSION - 1],
                migrations::DiskSpace {
                    available: 100 * 1024 * 1024 * 1024,
                    total: 200 * 1024 * 1024 * 1024,
                },
            )
            .expect("the previous schema");
            connection
                .execute(
                    "INSERT INTO daemon_config(key,value,revision) VALUES('dispatch','on',1)",
                    [],
                )
                .expect("saved on before the upgrade");
            drop(connection);
            drop(data);

            assert_eq!(dispatch_start(&fixture, caller(), requested).await, first);
            assert_eq!(saved_row(&fixture).as_deref(), Some(stored));
            // Nothing is left to upgrade: the next start takes what was saved.
            let next = dispatch_start(&fixture, caller(), None)
                .await
                .expect("an ordinary start");
            assert_eq!((next.enabled, next.reason), (requested.is_some(), Saved));
        }
    }

    /// A state that cannot be saved or read fails the start before READY, also
    /// with `--dispatch`, and leaves the row; a later start over the repaired
    /// database decides again. A fresh On cannot enter after Stop.
    #[tokio::test]
    async fn a_dispatch_state_that_cannot_be_kept_fails_the_start() {
        let fixture = Fixture::new();
        dispatch_start(&fixture, caller(), Some(true))
            .await
            .expect("a first start");

        database(&fixture, |connection| {
            connection
                .execute_batch(
                    "CREATE TRIGGER refuse_dispatch BEFORE INSERT ON daemon_config
                     WHEN NEW.key = 'dispatch'
                     BEGIN SELECT RAISE(ABORT, 'synthetic dispatch refusal'); END;",
                )
                .expect("refuse the save");
        });
        let error = dispatch_start(&fixture, caller(), Some(false))
            .await
            .expect_err("the save is refused");
        assert!(error.contains("the saved dispatch state"), "{error}");
        assert_eq!(saved_row(&fixture).as_deref(), Some("on:1"));

        database(&fixture, |connection| {
            connection
                .execute_batch(
                    "DROP TRIGGER refuse_dispatch;
                     UPDATE daemon_config SET value = 'bad' WHERE key = 'dispatch';",
                )
                .expect("damage the row");
        });
        for requested in [None, Some(false)] {
            let error = dispatch_start(&fixture, caller(), requested)
                .await
                .expect_err("a damaged row is read as neither on nor off");
            assert!(error.contains("the saved dispatch state"), "{error}");
        }
        assert_eq!(saved_row(&fixture).as_deref(), Some("bad:1"));

        database(&fixture, |connection| {
            connection
                .execute_batch("UPDATE daemon_config SET value = 'on' WHERE key = 'dispatch';")
                .expect("repair the row");
        });
        assert_eq!(
            dispatch_start(&fixture, caller(), None).await,
            Ok(StartupDispatch {
                enabled: true,
                reason: DispatchReason::Saved,
            })
        );

        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let mut front = fixture.front();
        front.dispatch = Some(true);
        let (reached, build_reached) = oneshot::channel();
        let (open, opened) = oneshot::channel::<()>();
        let mut startup = begin(fixture.locks(), fixture.listener(), front, move |data| {
            build_checking(project, data, async move {
                reached.send(()).expect("report the build");
                opened.await.expect("the test lets the build end");
                Ok(())
            })
        });
        within(build_reached).await.expect("the build is held");
        startup.request_stop(Instant::now());
        open.send(()).expect("let the build end");
        within(startup.wait_ready())
            .await
            .expect_err("the start was stopped");
        assert_clean(within(startup.wait_stopped()).await);
        fixture.released().await;
        assert_eq!(saved_row(&fixture), None);
    }

    /// Past the writer's cutoff, which is 11 s after T0 (R139).
    const PAST_CUT: Duration = DRAIN_BOUND.saturating_add(Duration::from_millis(500));
    /// The storage sweep has run by then, well before the exit guard.
    const PAST_SWEEP: Duration = Duration::from_millis(15_500);

    /// A project that an earlier start left with dispatch saved as off.
    async fn saved_off() -> Fixture {
        let fixture = Fixture::with_legacy_lock_file();
        dispatch_start(&fixture, caller(), Some(false))
            .await
            .expect("an earlier start");
        assert_eq!(saved_row(&fixture).as_deref(), Some("off:1"));
        fixture
    }

    /// The start's error for a save with no answer at the drain deadline.
    const NO_ANSWER: &str = "had no answer at the drain deadline";

    /// A start with `--dispatch` that pauses once its save has answered,
    /// before anything is installed.
    struct Saving {
        startup: Startup,
        answered: oneshot::Receiver<Option<std::net::SocketAddr>>,
        resume: oneshot::Sender<()>,
        published: Arc<AtomicUsize>,
    }

    /// `build` leaves whatever the save then has to wait for. `sealed` false
    /// keeps the runtime's seal out of the Stop.
    fn saving<B, F>(fixture: &Fixture, dispatch: bool, sealed: bool, build: B) -> Saving
    where
        B: FnOnce(Arc<DataDir>) -> F + Send + 'static,
        F: Future<Output = Result<NativeRuntime>> + Send + 'static,
    {
        let control = Arc::new(StopControl::new());
        control.hooks.unsealed.store(!sealed, Ordering::SeqCst);
        let (arrive, answered) = oneshot::channel();
        let (resume, resumed) = oneshot::channel();
        *control.hooks.before_install.lock().expect("install hook") = Some((arrive, resumed));
        let mut front = fixture.front();
        front.dispatch = Some(dispatch);
        let published = Arc::new(AtomicUsize::new(0));
        let count = published.clone();
        let publish = move |_: StartupDispatch| {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(())
        };
        let startup = Startup::begin(
            control,
            fixture.locks(),
            fixture.listener(),
            front,
            injected().1,
            publish,
            build,
        );
        Saving {
            startup,
            answered,
            resume,
            published,
        }
    }

    /// [`saving`], with the writer held by a write that the build entered, so
    /// the save cannot commit before that write ends. Answers the sender that
    /// lets it end.
    fn saving_behind_a_write(
        fixture: &Fixture,
        dispatch: bool,
        sealed: bool,
    ) -> (
        Saving,
        std::sync::mpsc::Sender<()>,
        oneshot::Receiver<Arc<DataDir>>,
    ) {
        let (held, end_write) = held_write();
        let (send_data, held_data) = oneshot::channel();
        let project = fixture.project.clone();
        let saving = saving(fixture, dispatch, sealed, move |data| async move {
            let owner = build(project, data.clone(), false).await?;
            until_entered(owner.write(caller(), held.work), held.entered).await;
            let _ = send_data.send(data);
            Ok(owner)
        });
        (saving, end_write, held_data)
    }

    /// The supervisor is at its startup save. The wait after the stage gives
    /// the save time to reach the writer. This helper observes the stage,
    /// without claiming that a save has queued or entered.
    async fn save_reached(control: &StopControl) {
        within(async {
            while *control.stage.lock().expect("stop stage") != "the saved dispatch state" {
                sleep(POLL).await;
            }
        })
        .await;
        sleep(QUIET).await;
    }

    /// Waits for the save's answer and, with the supervisor paused before the
    /// install, checks that it got no further than `stage` and prepared no
    /// transport. The preparation gate is reached only after a save that
    /// succeeded. Then lets the start go on. Answers why the start failed.
    async fn refused_start(mut saving: Saving, stage: &str) -> (Startup, String) {
        assert_eq!(
            within(saving.answered).await.expect("the save answered"),
            None,
            "a transport was prepared after Stop"
        );
        assert_eq!(
            *saving.startup.control.stage.lock().expect("stop stage"),
            stage
        );
        saving.resume.send(()).expect("resume the supervisor");
        let error = within(saving.startup.wait_ready())
            .await
            .expect_err("the start was stopped")
            .to_string();
        assert_eq!(
            saving.published.load(Ordering::SeqCst),
            0,
            "READY after Stop"
        );
        (saving.startup, error)
    }

    /// Another connection's write transaction on the start's database, on a
    /// thread of its own until the sender lets it go. That thread keeps the
    /// directory until it ends.
    async fn foreign_write_lock(
        data: Arc<DataDir>,
    ) -> (std::sync::mpsc::Sender<()>, std::thread::JoinHandle<()>) {
        let (taken, lock_taken) = oneshot::channel();
        let (end, ended) = std::sync::mpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            let connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
                .expect("a foreign writer");
            connection
                .execute_batch("BEGIN IMMEDIATE")
                .expect("take the write lock");
            taken.send(()).expect("the build waits for the lock");
            // A test that fails drops its sender, which ends the wait too.
            let _ = ended.recv_timeout(STOP_BOUND + PROOF_BOUND);
        });
        lock_taken.await.expect("the write lock is taken");
        (end, holder)
    }

    async fn assert_parked_start(startup: &mut Startup) {
        let Err(StopFailure::Owner(error)) = within(startup.wait_stopped()).await else {
            panic!("the late startup must use the engine's parking path");
        };
        assert!(error.settled.is_none(), "a parked build did not drain");
        assert!(!error.directory_free);
        assert!(
            error
                .storage
                .as_deref()
                .is_some_and(|text| text.contains("is parked"))
        );
    }

    /// The save cannot enter behind a held write, even without the runtime
    /// seal. A build that still has no save result at cut keeps both locks.
    #[tokio::test]
    async fn a_startup_save_begun_before_stop_is_refused_after_the_cut() {
        for sealed in [true, false] {
            let fixture = saved_off().await;
            let legacy_before = fixture.legacy_lock();
            let (saving, end_write, data) = saving_behind_a_write(&fixture, true, sealed);
            let mut startup = saving.startup;
            save_reached(&startup.control).await;
            let admitted = Instant::now();
            startup.request_stop(admitted);
            sleep_until(admitted + PAST_CUT).await;
            end_write.send(()).expect("the write is still held");
            let error = within(startup.wait_ready())
                .await
                .expect_err("the save missed cut");
            assert!(
                error.to_string().contains(NO_ANSWER),
                "sealed {sealed}: {error}"
            );
            assert_parked_start(&mut startup).await;
            let data = within(data).await.expect("the invented guard");
            assert_eq!(row_while_held(&data).as_deref(), Some("off:1"));
            drop(data);
            fixture.assert_both_held(&legacy_before).await;
            fixture.assert_no_socket();
            assert_eq!(saving.published.load(Ordering::SeqCst), 0);
        }

        // A foreign transaction can also keep the save from entering. At cut
        // either the storage refusal or the wait can answer first.
        let fixture = saved_off().await;
        let legacy_before = fixture.legacy_lock();
        let project = fixture.project.clone();
        let (keep, kept_lock) = oneshot::channel();
        let (send_data, held_data) = oneshot::channel();
        let saving = saving(&fixture, true, true, move |data| async move {
            let owner = build(project, data.clone(), false).await?;
            assert!(
                keep.send(foreign_write_lock(data.clone()).await).is_ok(),
                "the test keeps the lock"
            );
            assert!(send_data.send(data).is_ok(), "observe the invented guard");
            Ok(owner)
        });
        let mut startup = saving.startup;
        let (end_lock, holder) = within(kept_lock).await.expect("the foreign lock");
        save_reached(&startup.control).await;
        let admitted = Instant::now();
        startup.request_stop(admitted);
        sleep_until(admitted + PAST_CUT).await;
        let error = within(startup.wait_ready())
            .await
            .expect_err("the save missed cut");
        let text = error.to_string();
        assert!(
            text.contains(NO_ANSWER) || text.contains("SQLite writer is closed"),
            "{error}"
        );
        end_lock.send(()).expect("the foreign lock is still held");
        holder.join().expect("the foreign writer ends");
        assert_parked_start(&mut startup).await;
        let data = within(held_data).await.expect("the invented guard");
        assert_eq!(row_while_held(&data).as_deref(), Some("off:1"));
        drop(data);
        fixture.assert_both_held(&legacy_before).await;
        fixture.assert_no_socket();
    }

    /// R139: of the saves that could run before the cut, the owed `off` is
    /// still made and kept, and the fresh `on` loses to Stop and is not. Either
    /// start prepares no transport and publishes no READY.
    #[tokio::test]
    async fn a_startup_save_that_settles_before_the_cut_is_kept() {
        for (dispatch, stored) in [(false, "off:2"), (true, "off:1")] {
            let fixture = Fixture::with_legacy_lock_file();
            dispatch_start(&fixture, caller(), Some(!dispatch))
                .await
                .expect("an earlier start");
            let (saving, end_write, data) = saving_behind_a_write(&fixture, dispatch, true);
            drop(data);
            save_reached(&saving.startup.control).await;
            saving.startup.request_stop(Instant::now());
            end_write.send(()).expect("the write is still held");
            // The preparation gate is reached after Stop, and refuses.
            let (mut startup, error) = refused_start(saving, "peer transport preparation").await;
            assert!(error.contains("before transport preparation"), "{error}");
            assert_clean(within(startup.wait_stopped()).await);
            fixture.released().await;
            assert_eq!(saved_row(&fixture).as_deref(), Some(stored));
        }
    }

    #[tokio::test]
    async fn stop_before_the_startup_save_still_allows_owed_off() {
        let fixture = Fixture::with_legacy_lock_file();
        dispatch_start(&fixture, caller(), Some(true))
            .await
            .expect("seed a saved On");
        let project = fixture.project.clone();
        let control = Arc::new(StopControl::new());
        let (arrived, paused) = oneshot::channel();
        let (resume, resumed) = oneshot::channel();
        *control.hooks.before_save.lock().expect("save hook") = Some((arrived, resumed));
        let mut front = fixture.front();
        front.dispatch = Some(false);
        let mut startup = Startup::begin(
            control,
            fixture.locks(),
            fixture.listener(),
            front,
            injected().1,
            |_| panic!("Stop won before READY"),
            move |data| build(project, data, false),
        );
        within(paused)
            .await
            .expect("paused before the startup decision");
        startup.request_stop(Instant::now());
        resume.send(()).expect("allow the startup decision");
        let error = within(startup.wait_ready()).await.expect_err("Stop won");
        assert!(error.to_string().contains("before transport preparation"));
        assert_clean(within(startup.wait_stopped()).await);
        fixture.released().await;
        assert_eq!(saved_row(&fixture).as_deref(), Some("off:2"));
    }

    /// Ownership lost after construction and before the startup save: nothing
    /// is entered, the start is refused and its stop is clean.
    #[tokio::test]
    async fn a_loss_before_the_startup_save_saves_nothing_and_stops_cleanly() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let control = Arc::new(StopControl::new());
        let (arrived, paused) = oneshot::channel();
        let (resume, resumed) = oneshot::channel();
        *control.hooks.before_save.lock().expect("save hook") = Some((arrived, resumed));
        let mut front = fixture.front();
        front.dispatch = Some(true);
        let mut startup = Startup::begin(
            control.clone(),
            fixture.locks(),
            fixture.listener(),
            front,
            injected().1,
            |_| panic!("ownership was lost before READY"),
            move |data| build(project, data, false),
        );
        within(paused)
            .await
            .expect("paused before the startup decision");
        control.lose(Instant::now());
        resume.send(()).expect("allow the startup decision");
        let error = within(startup.wait_ready())
            .await
            .expect_err("the start was lost");
        assert!(
            error.to_string().contains("before saving dispatch"),
            "{error}"
        );
        assert_clean(within(startup.wait_stopped()).await);
        assert!(
            !fixture
                .status()
                .try_exists()
                .expect("no listener publication")
        );
        fixture.released().await;
        assert_eq!(saved_row(&fixture), None);
    }

    #[tokio::test]
    async fn only_composer_activation_opens_the_latch_after_install() {
        for stop_first in [true, false] {
            let fixture = Fixture::new();
            let project = fixture.project.clone();
            let (send_data, held_data) = oneshot::channel();
            let mut saving = saving(&fixture, true, true, move |data| async move {
                let owner = build(project, data.clone(), false).await?;
                assert!(send_data.send(data).is_ok(), "observe the invented guard");
                Ok(owner)
            });
            assert!(
                within(saving.answered)
                    .await
                    .expect("pre-install pause")
                    .is_some()
            );
            // The start still holds its directory, so the row is read under
            // that guard. The share goes at once: it would outlast the stop.
            fixture.assert_held();
            let data = within(held_data).await.expect("the invented guard");
            assert_eq!(row_while_held(&data).as_deref(), Some("on:1"));
            drop(data);
            let control = saving.startup.control.clone();
            let latch = || control.book_step(|_, book, seen| book.sample(seen).dispatch_on);
            assert!(!latch(), "the save alone must leave the latch closed");
            if stop_first {
                saving.startup.request_stop(Instant::now());
            }
            saving.resume.send(()).expect("resume installation");
            let ready = within(saving.startup.wait_ready()).await;
            if stop_first {
                ready.expect_err("Stop won before install");
                assert!(!latch());
            } else {
                ready.expect("installation and activation finished");
                assert!(latch());
                saving.startup.request_stop(Instant::now());
                assert!(!latch());
            }
            assert_eq!(
                saving.published.load(Ordering::SeqCst),
                usize::from(!stop_first)
            );
            assert_clean(within(saving.startup.wait_stopped()).await);
            fixture.released().await;
        }
    }

    /// Split W10 evidence: the held write belongs to the build fixture, and
    /// the startup save itself cannot enter while that write is held.
    #[tokio::test]
    async fn a_startup_save_unanswered_behind_an_entered_write_keeps_both_locks() {
        let fixture = saved_off().await;
        let legacy_before = fixture.legacy_lock();
        let (saving, end_write, data) = saving_behind_a_write(&fixture, true, true);
        let mut startup = saving.startup;
        save_reached(&startup.control).await;

        let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
        let t0 = startup.control.t0().expect("the Stop was admitted");
        let error = timeout(STOP_BOUND, startup.wait_ready())
            .await
            .expect("ready answer")
            .expect_err("the save missed cut");
        assert!(error.to_string().contains(NO_ANSWER), "{error}");
        assert_stop_failed(reply_within(&mut stop, STOP_BOUND + PROOF_BOUND).await);
        assert!(t0.elapsed() >= STORAGE_BOUND, "{:?}", t0.elapsed());
        assert_parked_start(&mut startup).await;
        end_write
            .send(())
            .expect("the separate write was still held");
        let data = within(data).await.expect("the invented guard");
        assert_eq!(row_while_held(&data).as_deref(), Some("off:1"));
        drop(data);
        fixture.assert_no_socket();
        fixture.assert_both_held(&legacy_before).await;
    }

    use orch_engine::joined_controls::SaveEnd;

    /// Hold the startup ticket's own storage result before its book can learn
    /// it. A read of the row can independently witness the commit.
    fn hold_startup_receipt(
        control: &StopControl,
    ) -> (oneshot::Receiver<SaveEnd>, oneshot::Sender<()>) {
        hold_startup_receipt_answering(control, None)
    }

    /// [`hold_startup_receipt`], whose release gives the book `instead` of the
    /// storage result.
    fn hold_startup_receipt_answering(
        control: &StopControl,
        instead: Option<SaveEnd>,
    ) -> (oneshot::Receiver<SaveEnd>, oneshot::Sender<()>) {
        let (answer, observed) = oneshot::channel();
        let (release, released) = oneshot::channel();
        *control.hooks.startup_receipt.lock().expect("receipt hook") = Some(Box::new(move |end| {
            Box::pin(async move {
                answer.send(end).expect("observe the ticket end");
                released.await.expect("release the receipt");
                instead.unwrap_or(end)
            })
        }));
        (observed, release)
    }

    #[tokio::test]
    async fn a_composed_startup_ticket_with_a_hidden_receipt_is_parked_at_cut() {
        let fixture = saved_off().await;
        let legacy_before = fixture.legacy_lock();
        let project = fixture.project.clone();
        let control = Arc::new(StopControl::new());
        let (receipt, release) = hold_startup_receipt(&control);
        let (opened, data) = oneshot::channel();
        let mut front = fixture.front();
        front.dispatch = Some(true);
        let mut startup = Startup::begin(
            control.clone(),
            fixture.locks(),
            fixture.listener(),
            front,
            injected().1,
            |_| panic!("the startup save never became known"),
            move |data| async move {
                let owner = build(project, data.clone(), false).await?;
                assert!(opened.send(data).is_ok(), "observe the invented database");
                Ok(owner)
            },
        );
        assert!(matches!(
            within(receipt).await.expect("the startup write committed"),
            SaveEnd::Durable { .. }
        ));
        let data = within(data).await.expect("the invented database opened");
        assert_eq!(row_while_held(&data).as_deref(), Some("on:2"));
        drop(data);
        let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
        let t0 = control.t0().expect("the Stop was admitted");
        let ticket = || {
            control.book_step(|_, book, _| {
                book.ticket()
                    .map(|ticket| (ticket.serial, ticket.number, ticket.entered))
            })
        };
        let entered = ticket();
        assert!(
            matches!(entered, Some((_, 0, true))),
            "the held answer is for the entered startup ticket"
        );
        assert_every_line_open(&control);

        sleep_until(t0 + PAST_CUT).await;
        let error = within(startup.wait_ready())
            .await
            .expect_err("the save missed cut");
        assert!(error.to_string().contains(NO_ANSWER), "{error}");
        assert_only_storage_lines_open(&control);
        assert_eq!(ticket(), entered);

        assert_stop_incomplete(reply_within(&mut stop, STORAGE_BOUND).await, PARKED_WIRE);
        assert_parked_start(&mut startup).await;
        fixture.assert_no_socket();
        fixture.assert_both_held(&legacy_before).await;
        assert!(t0.elapsed() >= STORAGE_BOUND);
        assert_eq!(control.ledger.outcome(), Some(parked_outcome()));

        release
            .send(())
            .expect("the parked runtime still owns the receipt waiter");
        // Nothing polls the parked writer, so the late durable answer is never
        // observed: the ticket stays as the cut left it.
        sleep(QUIET).await;
        assert_eq!(
            ticket(),
            entered,
            "a late answer cannot settle the parked ticket"
        );
        assert_eq!(control.ledger.outcome(), Some(parked_outcome()));
        fixture.assert_both_held(&legacy_before).await;
    }

    #[tokio::test]
    async fn a_timely_startup_receipt_reports_success_or_failure_and_drains() {
        for fails in [false, true] {
            let fixture = saved_off().await;
            if fails {
                database(&fixture, |db| {
                    db.execute_batch(
                        "CREATE TRIGGER refuse_dispatch BEFORE INSERT ON daemon_config
                         WHEN NEW.key = 'dispatch'
                         BEGIN SELECT RAISE(ABORT, 'synthetic dispatch refusal'); END;",
                    )
                    .expect("refuse the invented startup write");
                });
            }
            let control = Arc::new(StopControl::new());
            let (receipt, release) = hold_startup_receipt(&control);
            let project = fixture.project.clone();
            let mut front = fixture.front();
            front.dispatch = Some(true);
            let mut startup = Startup::begin(
                control.clone(),
                fixture.locks(),
                fixture.listener(),
                front,
                injected().1,
                |_| panic!("Stop won before transport installation"),
                move |data| build(project, data, false),
            );
            let end = within(receipt)
                .await
                .expect("the entered startup save ended");
            if fails {
                assert!(
                    matches!(end, SaveEnd::NotCommitted { .. } | SaveEnd::Refused { .. }),
                    "{end:?}"
                );
            } else {
                assert!(matches!(end, SaveEnd::Durable { .. }), "{end:?}");
            }
            let serial = || control.book_step(|_, book, _| book.ticket().map(|t| t.serial));
            let held = serial();
            assert!(held.is_some(), "the answer is held back from its ticket");
            startup.request_stop(Instant::now());
            assert!(control.ledger.line_is_open(Line::Build));
            assert!(control.ledger.line_is_open(Line::SaveInFlight));
            release.send(()).expect("deliver the timely result");
            let error = within(startup.wait_ready())
                .await
                .expect_err("Stop preceded READY");
            let outcome = within(startup.wait_stopped()).await;
            if fails {
                assert!(
                    error.to_string().contains("the saved dispatch state"),
                    "{error}"
                );
                assert!(matches!(outcome, Err(StopFailure::Build(_))), "{outcome:?}");
            } else {
                assert_clean(outcome);
            }
            if !fails {
                assert_eq!(serial(), None, "the delivered receipt closes its ticket");
            }
            fixture.released().await;
            assert_eq!(
                saved_row(&fixture).as_deref(),
                Some(if fails { "off:1" } else { "on:2" })
            );
            assert_eq!(
                control.ledger.outcome(),
                Some(Outcome {
                    failed: if fails { vec![Line::Build] } else { Vec::new() },
                    missed: Vec::new(),
                })
            );
        }
    }

    /// When the Stop of an undecided startup save is admitted.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Admitted {
        /// While construction is pending.
        BeforeTheBuild,
        /// While the entered save has not answered.
        BeforeTheAnswer,
        /// Not before the answer: the start admits its own.
        ByTheStart,
    }

    /// W10: an entered startup save whose answer does not establish the effect,
    /// before cut. The composer takes that answer before cut, the same ticket
    /// stays outstanding through cut, the build is parked with both locks,
    /// nothing is drained or closed, and the sweep misses the storage lines.
    async fn undecided_startup_save_is_parked_at_cut(admitted: Admitted) {
        // Only an owed Off can still enter once Stop is admitted.
        let dispatch = admitted != Admitted::BeforeTheBuild;
        let fixture = Fixture::with_legacy_lock_file();
        dispatch_start(&fixture, caller(), Some(!dispatch))
            .await
            .expect("an earlier start");
        let legacy_before = fixture.legacy_lock();
        let project = fixture.project.clone();
        let control = Arc::new(StopControl::new());
        let (receipt, release) = hold_startup_receipt_answering(&control, Some(SaveEnd::Undecided));
        let (taken, consumed) = oneshot::channel();
        *control
            .hooks
            .undecided_taken
            .lock()
            .expect("undecided hook") = Some(taken);
        let (arrived, swept) = oneshot::channel();
        let (finish, finishing) = oneshot::channel();
        *control
            .hooks
            .after_settlement
            .lock()
            .expect("settlement hook") = Some((arrived, finishing));
        let (opened, data) = oneshot::channel();
        let (open, held) = oneshot::channel::<()>();
        let mut front = fixture.front();
        front.dispatch = Some(dispatch);
        let mut startup = Startup::begin(
            control.clone(),
            fixture.locks(),
            fixture.listener(),
            front,
            injected().1,
            |_| panic!("the effect of the startup save never became known"),
            move |data| async move {
                assert!(opened.send(data.clone()).is_ok(), "observe the database");
                held.await.expect("the test lets the build run");
                build(project, data, false).await
            },
        );
        let data = within(data).await.expect("the build began");
        let mut stop = None;
        if admitted == Admitted::BeforeTheBuild {
            let mut owner = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
            assert_eq!(stop_state(&mut owner).await, Some(StopState::Accepted));
            stop = Some(owner);
        }
        open.send(()).expect("let the build run");
        assert!(matches!(
            within(receipt).await.expect("the startup write committed"),
            SaveEnd::Durable { .. }
        ));
        assert_eq!(
            row_while_held(&data).as_deref(),
            Some(if dispatch { "on:2" } else { "off:2" })
        );
        drop(data);
        if admitted == Admitted::BeforeTheAnswer {
            let mut owner = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
            assert_eq!(stop_state(&mut owner).await, Some(StopState::Accepted));
            stop = Some(owner);
        }
        assert_eq!(control.t0().is_none(), admitted == Admitted::ByTheStart);
        release.send(()).expect("deliver the undecided answer");
        let t0 = within(control.admitted()).await;
        // The composer's own branch for the typed answer. A receipt that is
        // still held at cut answers as outstanding and never reaches it.
        let consumed = within(consumed)
            .await
            .expect("the composer took the undecided answer");
        assert!(
            consumed < t0 + Line::Build.bound(),
            "{admitted:?}: taken at {:?}",
            consumed.duration_since(t0)
        );
        // Time for a report: a known failure would report the build and the
        // save here.
        sleep(QUIET).await;
        let ticket = || {
            control.book_step(|_, book, _| {
                book.ticket()
                    .map(|ticket| (ticket.serial, ticket.number, ticket.entered))
            })
        };
        let entered = ticket();
        assert!(matches!(entered, Some((_, 0, true))), "{admitted:?}");
        assert_every_line_open(&control);
        // A Stop during construction answers the start at once. Otherwise the
        // start is answered only once its build is decided.
        if admitted != Admitted::BeforeTheBuild {
            pending(startup.wait_ready()).await;
        }

        sleep_until(t0 + PAST_CUT).await;
        let error = within(startup.wait_ready())
            .await
            .expect_err("the effect stayed unknown")
            .to_string();
        let expected = if admitted == Admitted::BeforeTheBuild {
            "stopped during build"
        } else {
            "effect unknown"
        };
        assert!(error.contains(expected), "{admitted:?}: {error}");
        assert_only_storage_lines_open(&control);
        assert_eq!(ticket(), entered, "{admitted:?}: the same ticket after cut");

        // The supervisor is held after its sweep and before `finish`, whose
        // settlement would mark an open line missed too.
        within(swept)
            .await
            .expect("the supervisor passed its sweep");
        let at = t0.elapsed();
        assert!(
            (STORAGE_BOUND..PAST_SWEEP).contains(&at),
            "{admitted:?}: swept at {at:?}"
        );
        assert_eq!(
            control.ledger.outcome(),
            Some(parked_outcome()),
            "{admitted:?}: the sweep left no line open"
        );
        finish.send(()).expect("the supervisor is still held");

        if let Some(owner) = &mut stop {
            assert_stop_incomplete(reply_within(owner, STORAGE_BOUND).await, PARKED_WIRE);
        }
        assert_parked_start(&mut startup).await;
        assert!(t0.elapsed() >= STORAGE_BOUND, "{admitted:?}");
        fixture.assert_no_socket();
        fixture.assert_both_held(&legacy_before).await;
        assert_eq!(
            control.ledger.outcome(),
            Some(parked_outcome()),
            "{admitted:?}: nothing changes it later"
        );
        assert_eq!(ticket(), entered, "nothing settles the parked ticket");
    }

    #[tokio::test]
    async fn an_undecided_startup_save_after_stop_during_build_is_parked_at_cut() {
        undecided_startup_save_is_parked_at_cut(Admitted::BeforeTheBuild).await;
    }

    #[tokio::test]
    async fn an_undecided_startup_save_answered_after_stop_is_parked_at_cut() {
        undecided_startup_save_is_parked_at_cut(Admitted::BeforeTheAnswer).await;
    }

    #[tokio::test]
    async fn an_undecided_startup_save_without_a_stop_admits_one_and_is_parked_at_cut() {
        undecided_startup_save_is_parked_at_cut(Admitted::ByTheStart).await;
    }

    /// With its handle stored before T0, the runtime is sealed while the locked
    /// step is still to come and `Accepted` is undecided, once, whatever admits
    /// the Stop. A handle stored after T0 runs at once; there the locked step
    /// has already run.
    #[tokio::test]
    async fn the_seal_comes_before_the_locked_step_and_accepted() {
        // `None` is a caller through the intake.
        for source in SOURCES.map(Some).into_iter().chain([None]) {
            let fixture = Fixture::new();
            let project = fixture.project.clone();
            let start = watched(&fixture, move |data| build(project, data, false));
            let mut startup = start.startup;
            within(startup.wait_ready())
                .await
                .expect("READY was published");
            let control = startup.control.clone();
            assert!(control.hooks.seals.lock().expect("seal record").is_empty());
            match source {
                Some(source) => {
                    let (driver, _waiter) = raise(source, startup, &start.signal);
                    assert_clean(&joined(driver).await);
                }
                None => {
                    let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
                    assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
                    assert_eq!(stop_state(&mut stop).await, Some(StopState::Completed));
                    assert_clean(within(startup.wait_stopped()).await);
                }
            }
            // One, also where the drop of `_waiter` was a second Stop.
            assert_eq!(
                *control.hooks.seals.lock().expect("seal record"),
                [(ControlPhase::Ready, false)],
                "{source:?}"
            );
            fixture.released().await;
        }

        let fixture = Fixture::new();
        let data = Arc::new(fixture.locks().data);
        let owner = build(fixture.project.clone(), data, false)
            .await
            .expect("build fixture owner");
        let control = StopControl::new();
        control.admit(Instant::now());
        assert!(control.hooks.seals.lock().expect("seal record").is_empty());
        control.hold_seal(&owner);
        assert_eq!(control.hooks.seals.lock().expect("seal record").len(), 1);
        assert!(control.seal.lock().expect("seal slot").is_none());
    }

    /// The handle leaves its slot before the owner's stop: a Stop admitted
    /// while the owner settles finds no runtime to reach, so it cannot hold one
    /// over the stop's proof that the directory is free. The late caller's
    /// frame arrives before any Stop, and the intake is held between reading it
    /// and claiming it until the socket is gone. So its Stop is admitted late,
    /// and the intake's time limit on a first frame has been met by then.
    #[tokio::test]
    async fn a_late_stop_caller_leaves_the_directory_free() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let (entered, entry) = oneshot::channel();
        let (release, resume) = oneshot::channel();
        let start = watched(&fixture, move |data| async move {
            let owner = build(project, data, false).await?;
            // Holds the owner's settlement.
            drop(owner.read(caller(), move |_| {
                Box::pin(async move {
                    entered.send(()).expect("witness owner read");
                    resume.await.expect("release owner read");
                })
            }));
            Ok(owner)
        });
        let mut startup = start.startup;
        within(startup.wait_ready())
            .await
            .expect("READY was published");
        within(entry).await.expect("read callback entered");
        let (frame_read, claim) = startup
            .control
            .intake
            .get()
            .and_then(Weak::upgrade)
            .expect("the intake of this start")
            .pause_before_next_claim();
        let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
        within(frame_read).await.expect("the whole frame was read");
        assert!(
            startup.control.t0().is_none(),
            "the caller's Stop was admitted before the owner's"
        );
        startup.request_stop(Instant::now());
        pending(startup.wait_stopped()).await;
        settlement_reached(&startup.control).await;
        within(async {
            while fixture.socket().try_exists().expect("the socket path") {
                sleep(POLL).await;
            }
        })
        .await;

        assert!(
            startup.control.seal.lock().expect("seal slot").is_none(),
            "a late Stop can still reach the runtime"
        );
        startup.request_stop(Instant::now());
        assert_eq!(
            startup.control.observers.later.receiver_count(),
            0,
            "the caller was admitted while its frame was held"
        );
        claim.send(()).expect("the intake holds the frame");
        within(async {
            while startup.control.observers.later.receiver_count() == 0 {
                sleep(POLL).await;
            }
        })
        .await;
        assert_eq!(
            startup
                .control
                .hooks
                .seals
                .lock()
                .expect("seal record")
                .len(),
            1
        );

        release
            .send(())
            .expect("owner still holds the read callback");
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Completed));
        assert_clean(within(startup.wait_stopped()).await);
        fixture.released().await;
    }

    #[tokio::test]
    async fn bind_startup_discovery_uses_sanitized_snapshot_and_seals_on_stop() {
        use orch_infra::models::DiscoveryRuntime;
        use std::ffi::OsString;

        let root = tempfile::tempdir().expect("invented project root");
        let codex_dir = root.path().join("snapshot-codex");
        let socket = root.path().join("run/orch.sock");
        let snapshot = crate::env::capture([
            (OsString::from("HOME"), root.path().as_os_str().to_owned()),
            (
                OsString::from("CODEX_HOME"),
                codex_dir.as_os_str().to_owned(),
            ),
            (
                OsString::from("ORCH_SOCKET"),
                OsString::from("/foreign/socket"),
            ),
            (OsString::from("ORCH_AGENT_ID"), OsString::from("agt_leak")),
        ]);
        let control = StopControl::new();
        let discovery = bind_startup_discovery(&control, &snapshot, root.path(), Some(&socket));
        assert_eq!(discovery.codex_home(), codex_dir);
        assert!(!discovery.spawn_work().is_sealed());
        assert!(discovery.spawn_work().is_idle());

        control.admit(Instant::now());
        assert!(discovery.spawn_work().is_sealed());
        let err = discovery
            .run_command("nonexistent-synthetic-probe", &[])
            .await
            .expect_err("sealed spawn custody refuses new probes before spawn");
        let message = err.to_string();
        assert!(
            message.contains("diagnostic spawn admission closed")
                || message.contains("diagnostic cancelled"),
            "{message}"
        );

        // Late binding after Stop seals immediately.
        let late = bind_startup_discovery(&control, &snapshot, root.path(), Some(&socket));
        assert!(late.spawn_work().is_sealed());
    }

    #[tokio::test]
    async fn automatic_loop_starts_once_after_publication_and_before_serving() {
        let fixture = Fixture::new();
        let marker = fixture.mark_launches();
        let project = fixture.project.clone();
        let order = Arc::new(Mutex::new(Vec::<&'static str>::new()));

        let control = Arc::new(StopControl {
            automatic: true,
            ..StopControl::new()
        });
        let owner_order = order.clone();
        let owner_peers = control.clone();
        *control.hooks.with_owner.lock().expect("owner hook") = Some(Box::new(move |owner| {
            assert_eq!(
                *owner_peers.hooks.peers.lock().expect("peer record"),
                ["prepare", "install", "start"]
            );
            assert!(matches!(
                owner.install_launches(Arc::new(IdleDisk)),
                Err(LaunchError::Runtime(NativeReadError::NotPermitted))
            ));
            owner_order.lock().expect("order").push("before_publish");
        }));

        let automatic_order = order.clone();
        *control
            .hooks
            .before_automatic_start
            .lock()
            .expect("before automatic hook") = Some(Box::new(move |_| {
            automatic_order
                .lock()
                .expect("order")
                .push("before_automatic");
        }));

        let publish_order = order.clone();
        let publish_control = control.clone();
        let publish = move |dispatch: StartupDispatch| {
            assert!(!dispatch.enabled, "fresh project stays saved off");
            assert_eq!(
                *publish_control.hooks.peers.lock().expect("peer record"),
                ["prepare", "install", "start"]
            );
            publish_order.lock().expect("order").push("publish");
            Ok(())
        };

        let serve_order = order.clone();
        let disk = Arc::new(MaintenanceDisk {
            data: fixture.data.clone(),
            sampled: tokio::sync::Notify::new(),
        });
        let mut front = fixture.front();
        front.serve = Box::new(move |owner, stop| {
            assert_eq!(
                *stop.hooks.peers.lock().expect("peer record"),
                ["prepare", "install", "start", "automatic"]
            );
            assert!(
                matches!(
                    owner.start_automatic_dispatch(),
                    Err(LaunchError::Runtime(NativeReadError::NotPermitted))
                ),
                "composer already started the automatic loop once before serving"
            );
            serve_order.lock().expect("order").push("serve");
            None
        });

        let mut startup = Startup::begin_with_disk(
            control.clone(),
            fixture.locks(),
            (fixture.listener(), front),
            disk.clone(),
            injected().1,
            publish,
            move |data, _| build(project, data, false),
        );
        within(startup.wait_ready())
            .await
            .expect("automatic composition reaches READY");
        within(disk.sampled.notified()).await;
        assert_eq!(
            *order.lock().expect("order"),
            ["before_publish", "publish", "before_automatic", "serve"]
        );
        assert_eq!(
            *control.hooks.peers.lock().expect("peer record"),
            ["prepare", "install", "start", "automatic"]
        );
        assert!(
            !marker.try_exists().expect("check inert marker"),
            "saved-off automatic start must not launch"
        );

        startup.request_stop(Instant::now());
        assert_clean(within(startup.wait_stopped()).await);
        fixture.released().await;
        fixture.assert_no_socket();
        assert!(
            !fixture
                .status()
                .try_exists()
                .expect("peer status removed on stop")
        );
        assert!(!marker.try_exists().expect("check inert marker after stop"));
    }

    #[tokio::test]
    async fn default_composition_does_not_start_the_automatic_loop() {
        let fixture = Fixture::new();
        let marker = fixture.mark_launches();
        let project = fixture.project.clone();
        let control = Arc::new(StopControl::new());
        let served = Arc::new(AtomicBool::new(false));
        let served_flag = served.clone();
        let mut front = fixture.front();
        front.serve = Box::new(move |owner, stop| {
            assert_eq!(
                *stop.hooks.peers.lock().expect("peer record"),
                ["prepare", "install", "start"]
            );
            owner
                .start_automatic_dispatch()
                .expect("default composition leaves the automatic slot open");
            assert!(matches!(
                owner.start_automatic_dispatch(),
                Err(LaunchError::Runtime(NativeReadError::NotPermitted))
            ));
            served_flag.store(true, Ordering::SeqCst);
            None
        });

        let mut startup = Startup::begin(
            control.clone(),
            fixture.locks(),
            fixture.listener(),
            front,
            injected().1,
            |_| Ok(()),
            move |data| build(project, data, false),
        );
        within(startup.wait_ready())
            .await
            .expect("default composition reaches READY");
        assert!(served.load(Ordering::SeqCst));
        startup.request_stop(Instant::now());
        assert_clean(within(startup.wait_stopped()).await);
        fixture.released().await;
        assert!(!marker.try_exists().expect("inert marker absent"));
    }

    #[tokio::test]
    async fn pending_stop_or_loss_before_automatic_handoff_skips_loop_start() {
        for source in [Source::Signal, Source::Owner, Source::Loss] {
            let fixture = Fixture::new();
            let marker = fixture.mark_launches();
            let project = fixture.project.clone();
            let (signal, signals) = injected();
            let control = Arc::new(StopControl {
                automatic: true,
                ..StopControl::new()
            });
            let (arrived, paused) = oneshot::channel();
            let (resume, resumed) = oneshot::channel();
            *control
                .hooks
                .before_automatic
                .lock()
                .expect("before_automatic hook") = Some((arrived, resumed));
            *control
                .hooks
                .before_automatic_start
                .lock()
                .expect("before_automatic_start hook") = Some(Box::new(|_| {
                panic!("pending Stop or ownership loss must skip automatic start")
            }));

            let startup = Startup::begin(
                control.clone(),
                fixture.locks(),
                fixture.listener(),
                fixture.front(),
                signals,
                |_| Ok(()),
                move |data| build(project, data, false),
            );
            within(paused)
                .await
                .expect("paused right after publication");
            let (driver, _waiter) = raise(source, startup, &signal);
            resume.send(()).expect("resume after Stop or loss");
            assert_clean(&joined(driver).await);
            assert_eq!(
                *control.hooks.peers.lock().expect("peer record"),
                ["prepare", "install", "start"],
                "{source:?}"
            );
            fixture.released().await;
            fixture.assert_no_socket();
            assert!(!marker.try_exists().expect("inert marker absent"));
        }

        // E605: Stop arriving during a held READY publication waits for
        // publication to end before Accepted, and still prevents automatic start.
        let fixture = Fixture::new();
        let marker = fixture.mark_launches();
        let project = fixture.project.clone();
        let (entered, entry) = oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel::<()>();
        let control = Arc::new(StopControl {
            automatic: true,
            ..StopControl::new()
        });
        *control
            .hooks
            .before_automatic_start
            .lock()
            .expect("before_automatic_start hook") = Some(Box::new(|_| {
            panic!("Stop during held publication must prevent automatic start")
        }));
        let mut startup = Startup::begin(
            control.clone(),
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            injected().1,
            move |_| {
                entered.send(()).expect("report held publication");
                blocked
                    .recv_timeout(PROOF_BOUND)
                    .expect("release held publication");
                Ok(())
            },
            move |data| build(project, data, false),
        );
        within(entry).await.expect("publication began");
        let mut stop = connect(&fixture, Some(stop_hello(&fixture.config()))).await;
        within(startup.control.admitted()).await;
        assert!(
            quiet(&mut stop).await,
            "E605: no Accepted while READY publication runs"
        );
        release.send(()).expect("release publication");
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Accepted));
        assert_eq!(stop_state(&mut stop).await, Some(StopState::Completed));
        assert!(rest(&mut stop).await.is_empty());
        assert_clean(within(startup.wait_stopped()).await);
        assert_eq!(
            *control.hooks.peers.lock().expect("peer record"),
            ["prepare", "install", "start"]
        );
        fixture.released().await;
        fixture.assert_no_socket();
        assert!(!marker.try_exists().expect("inert marker absent"));
    }

    #[tokio::test]
    async fn automatic_start_failure_and_raced_stop_unwind_without_serving() {
        // Failing control 1: occupied automatic slot returns NotPermitted,
        // skips serving, and unwinds cleanly through the existing owner.
        {
            let fixture = Fixture::new();
            let marker = fixture.mark_launches();
            let project = fixture.project.clone();
            let control = Arc::new(StopControl {
                automatic: true,
                ..StopControl::new()
            });
            *control
                .hooks
                .before_automatic_start
                .lock()
                .expect("before_automatic_start hook") = Some(Box::new(|owner| {
                owner
                    .start_automatic_dispatch()
                    .expect("occupy the automatic loop slot as a failing control");
            }));
            let mut front = fixture.front();
            front.serve = Box::new(|_, _| panic!("failed automatic start must not serve"));
            let mut startup = Startup::begin(
                control,
                fixture.locks(),
                fixture.listener(),
                front,
                injected().1,
                |_| Ok(()),
                move |data| build(project, data, false),
            );
            let error = within(startup.wait_ready())
                .await
                .expect_err("duplicate automatic loop start fails");
            assert!(
                error
                    .to_string()
                    .contains("start native automatic dispatch"),
                "{error}"
            );
            assert_clean(within(startup.wait_stopped()).await);
            fixture.released().await;
            fixture.assert_no_socket();
            assert!(
                !fixture
                    .status()
                    .try_exists()
                    .expect("peer status removed on failure unwind")
            );
            assert!(!marker.try_exists().expect("inert marker absent"));
        }

        // Failing control 2: Stop races after seen.fresh() and seals the
        // runtime before start_automatic_dispatch enters the request gate.
        {
            let fixture = Fixture::new();
            let marker = fixture.mark_launches();
            let project = fixture.project.clone();
            let control = Arc::new(StopControl {
                automatic: true,
                ..StopControl::new()
            });
            let race_control = control.clone();
            *control
                .hooks
                .before_automatic_start
                .lock()
                .expect("before_automatic_start hook") = Some(Box::new(move |_| {
                race_control.admit(Instant::now());
            }));
            let mut front = fixture.front();
            front.serve = Box::new(|_, _| panic!("raced Stop at automatic start must not serve"));
            let mut startup = Startup::begin(
                control,
                fixture.locks(),
                fixture.listener(),
                front,
                injected().1,
                |_| Ok(()),
                move |data| build(project, data, false),
            );
            let error = within(startup.wait_ready())
                .await
                .expect_err("raced seal refuses automatic loop start");
            assert!(
                error
                    .to_string()
                    .contains("start native automatic dispatch"),
                "{error}"
            );
            assert_clean(within(startup.wait_stopped()).await);
            fixture.released().await;
            fixture.assert_no_socket();
            assert!(
                !fixture
                    .status()
                    .try_exists()
                    .expect("peer status removed after raced stop")
            );
            assert!(!marker.try_exists().expect("inert marker absent"));
        }

        // Direct seam controls: uninstalled and sealed runtimes refuse start.
        {
            let fixture = Fixture::new();
            let data = Arc::new(fixture.locks().data);
            let runtime = build(fixture.project.clone(), data, false)
                .await
                .expect("build inactive runtime");
            assert!(matches!(
                runtime.start_automatic_dispatch(),
                Err(LaunchError::NotInstalled)
            ));
            let controls = Arc::new(Controls::new(std::time::Instant::now));
            runtime
                .serve_dispatch(controls, false, Some(false), None)
                .await
                .expect("serve saved off");
            runtime
                .install_launches(Arc::new(IdleDisk))
                .expect("install launches");
            runtime.seal(Instant::now());
            assert!(matches!(
                runtime.start_automatic_dispatch(),
                Err(LaunchError::Runtime(NativeReadError::Stopping))
            ));
            runtime
                .stop()
                .wait()
                .await
                .as_ref()
                .expect("close runtime cleanly");
            fixture.released().await;
        }
    }

    #[tokio::test]
    async fn explicit_saved_off_and_default_off_keep_automatic_ticks_idle() {
        let fixture = saved_off().await;
        let marker = fixture.mark_launches();
        // Seed an import-origin saved off row so automatic start and explicit
        // `--dispatch off` stay observably distinct while both keep ticks idle.
        database(&fixture, |connection| {
            connection
                .execute(
                    "INSERT OR REPLACE INTO daemon_config (key, value, revision) \
                     VALUES ('dispatch-reason', 'import', 1)",
                    [],
                )
                .expect("seed import-origin saved off row");
        });

        for (requested, expected_reason, expected_origin) in [
            (None, DispatchReason::Import, Some("import")),
            (Some(false), DispatchReason::Override, None),
            (None, DispatchReason::Saved, None),
        ] {
            let project = fixture.project.clone();
            let control = Arc::new(StopControl {
                automatic: true,
                ..StopControl::new()
            });
            let mut front = fixture.front();
            front.dispatch = requested;
            let (sent, published) = std::sync::mpsc::channel();
            let mut startup = Startup::begin(
                control.clone(),
                fixture.locks(),
                fixture.listener(),
                front,
                injected().1,
                move |dispatch| {
                    sent.send(dispatch).expect("record published dispatch");
                    Ok(())
                },
                move |data| build(project, data, false),
            );
            within(startup.wait_ready())
                .await
                .expect("saved-off automatic start reaches READY");
            let seen = published
                .try_recv()
                .expect("published startup dispatch decision");
            assert!(!seen.enabled);
            assert_eq!(seen.reason, expected_reason);
            assert_eq!(
                *control.hooks.peers.lock().expect("peer record"),
                ["prepare", "install", "start", "automatic"]
            );
            sleep(QUIET).await;
            assert!(
                !marker.try_exists().expect("check inert marker"),
                "saved-off automatic loop must stay idle ({expected_reason:?})"
            );
            startup.request_stop(Instant::now());
            assert_clean(within(startup.wait_stopped()).await);
            fixture.released().await;
            assert_eq!(saved_row(&fixture).as_deref(), Some("off:1"));
            let origin: Option<String> = database(&fixture, |connection| {
                connection
                    .query_row(
                        "SELECT (SELECT value FROM daemon_config WHERE key = 'dispatch-reason')",
                        [],
                        |row| row.get(0),
                    )
                    .expect("read dispatch origin")
            });
            assert_eq!(origin.as_deref(), expected_origin);
            let counts: (i64, i64) = database(&fixture, |connection| {
                let runs: i64 = connection
                    .query_row("SELECT COUNT(*) FROM runs", [], |row| row.get(0))
                    .expect("count runs");
                let leases: i64 = connection
                    .query_row("SELECT COUNT(*) FROM leases", [], |row| row.get(0))
                    .expect("count leases");
                (runs, leases)
            });
            assert_eq!(counts, (0, 0), "no claims or leases on saved-off ticks");
        }
    }
}
