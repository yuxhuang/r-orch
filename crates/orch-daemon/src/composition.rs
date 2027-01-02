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
//! The lock witness compares the held data lock with its name until the
//! start's stop takes the data directory over, through an ordinary stop too,
//! and takes one last look as it is let go. A name that is missing, replaced
//! or cannot be checked is a loss: it withdraws permission at once, publishes
//! T0 through the same latch, and so ends the start in the ordinary controlled
//! stop, with exit code 1: a fault, not a request. Nothing is reacquired or
//! repaired, and custody stays where the stop keeps it. The notice goes out
//! once, from a thread of its own, to a descriptor fixed before T0 wakes the
//! stop; the end waits for that thread for [`NOTICE_BOUND`] and no longer.
//!
//! When opted in for automatic dispatch, the composer starts and wakes the
//! runtime's retained automatic loop once after READY publication succeeds
//! and before handing waiting sessions over, unless a Stop or ownership loss
//! is already visible. A failure there unwinds through the existing owner
//! without serving requests.

use std::future::{Future, poll_fn};
use std::os::fd::{AsFd, OwnedFd};
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use orch_core::{
    clock::{Clock, iso_from_epoch_ms},
    error::{Error, Result},
    ids::IdGenerator,
    store::{Caller, Principal, StoreError, attention::DiskSubject},
};
use orch_engine::attention::inputs::DiskProbe;
use orch_engine::container::{
    EngineSeams, NativeRuntime, NativeShutdown, NativeStopError, OperationBoundary, StartupReceipt,
    StartupSaveError, StopPart, StopReporter,
};
use orch_engine::disk_floor::FilesystemSpace;
use orch_engine::doctor_service::DoctorService;
use orch_engine::events::EventBus;
use orch_engine::joined_controls::{Book, Controls, DRAIN_BOUND, LineEnd, Seen};
use orch_engine::maintenance::dispatch::StartupDispatch;
use orch_infra::{
    adapters::build_registry_with_clock,
    clock::SystemClock,
    data_dir::{
        DataDir, DataDirError, Holder, ImportGuard, LegacyGuard, LockKind,
        confined::{ConfinedDir, ConfinedError},
    },
    disk_sampler::{BoundRoot, DiskSampler, SamplerRoles},
    ids::NanoIdGenerator,
    process::SnapshotEnvProcessManager,
    sqlite::SqliteStorage,
    storage::{
        global_config::{FileGlobalConfigStore, GLOBAL_CONFIG_PATH_ENV},
        paths::Paths,
        remote::FileRemoteStore,
    },
};
use orch_peer::NativePeerRuntime;
use orch_proto::discovery::{DISCOVERY_SCHEMA, DaemonRecord};
use orch_proto::ops::results::{DaemonStatus, DispatchState, OwnershipStatus};
use orch_proto::path::WirePath;
use tokio::net::UnixListener;
use tokio::runtime::Handle;
use tokio::sync::{Notify, oneshot, watch};
use tokio::task::{JoinError, JoinHandle};
use tokio::time::{Instant, sleep_until, timeout, timeout_at};

use crate::DaemonError;
use crate::discovery::native::{PublishedRecord, RecordStage};
use crate::discovery::relocation::{self, RecordedPointer};
use crate::discovery::{self, SocketState};
use crate::lifecycle::{DaemonExit, DraftStart, Signals};
use crate::ops::authorization::joined_controls::{
    ledger::{Ledger, Line, STORAGE_BOUND},
    stop::{Control, Install, Phase, Watch},
};
use crate::ops::authorization::{Composed, HostFacts, ProbeRun, joined_front};
use crate::peer::native::NativePeerSpec;
use crate::session::intake::{Attached, Intake, Settled, StopAdmission, StopProgress};
use crate::session::{JoinedSessions, Server, ServerConfig};
use crate::start_locks::{StartCustody, StartLocks};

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
/// How often a start compares its held data lock with its name (R30). orch
/// never deletes the name; one that is missing, replaced or cannot be checked
/// is noticed within this time, and from then on the start has no permission
/// left to give.
const LOCK_WITNESS: Duration = Duration::from_secs(1);
/// How long the end of a start waits for the notice of its lost data lock.
/// A standard error that can take the line takes it at once; one that nobody
/// reads must not hold the process up, so after this the line is lost with it.
const NOTICE_BOUND: Duration = Duration::from_secs(2);
/// The one line a start writes when it has lost its data lock. It is fixed,
/// so that a reader can tell it from a diagnostic; it says what happened and
/// what to do, and names no path.
const OWNERSHIP_LOST_NOTICE: &str = "  ⚠ ownership lost: the data directory lock is missing or belongs to something else; dispatch is off and this daemon is stopping. Check the data folder, then start it again with `orch daemon start`";
/// The exit code of a start that lost its data lock: a fault, not a request.
const LOST_LOCK_EXIT: i32 = 1;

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

enum PeerTransport {
    Listener(Listener),
    DialOnly,
}

/// Where a start's peer transport comes from.
enum Listen {
    /// Composed with its address.
    At(Listener),
    /// `--listen` over the stored `peer.listen`, which only the built owner
    /// reads.
    Configured {
        root: PathBuf,
        listen: Option<String>,
    },
}

impl Listen {
    /// A listener, or else the outbound manager. As in 1.0, a start with
    /// nothing to listen on still watches the registry, so the first remote
    /// added after READY is dialed without a restart. While none is
    /// registered the manager only reads the registry between its ticks and
    /// opens no socket. A standalone name goes through the same identity
    /// validation as a listener on this path.
    async fn resolve(self, owner: &NativeRuntime) -> Result<PeerTransport> {
        let (root, listen) = match self {
            Listen::At(listener) => return Ok(PeerTransport::Listener(listener)),
            Listen::Configured { root, listen } => (root, listen),
        };
        let stored = owner.settings_source().read().await?.peer.listen;
        let transport = match NativePeerSpec::resolve_listen(listen.as_deref(), stored.as_deref()) {
            Some(address) => {
                let paths = Paths::new(root);
                PeerTransport::Listener(Listener {
                    status: paths.remotes_dir().join("_listener.json"),
                    metadata: FileRemoteStore::new(paths),
                    address,
                })
            }
            None => PeerTransport::DialOnly,
        };
        Ok(transport)
    }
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

#[cfg(test)]
impl Front {
    /// Prepare the dormant joined front with the exact latch of the start
    /// that hands over its sessions.
    fn with_joined(
        mut self,
        compose: impl FnOnce(Arc<dyn StopAdmission>) -> Composed + Send + 'static,
    ) -> Self {
        let config = self.config.clone();
        self.serve = Box::new(move |owner, control| {
            let mut composed = compose(control.clone());
            composed.host.peer_removal = Arc::new(owner.joined_peer_removal());
            composed.host.peer_registration = Arc::new(owner.joined_peer_registration());
            control.hold_discovery_work(Arc::clone(&composed.host.discovery_work));
            Some(Server::joined(
                config,
                joined_front(owner.joined_request_handle(), composed),
            ))
        });
        self
    }
}

/// The socket file a start bound, the discovery record published for it, and
/// their one removal. Whoever takes the guard first unlinks the record and then
/// the socket, and keeps the guard until that has ended; every later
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
        staged: Option<RecordStage>,
        record: Option<PublishedRecord>,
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
                staged: None,
                record: None,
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

    /// Keep the name with endpoint cleanup. The blocking write and sync use
    /// only the descriptor, without holding the endpoint mutex.
    fn retain_stage(&mut self, stage: RecordStage) {
        let socket = self
            .socket
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        let Socket::Bound { staged, .. } = socket else {
            unreachable!("the endpoint has just been bound");
        };
        *staged = Some(stage);
    }

    /// Renames the written stage into place only while startup still owns it.
    fn publish_record(&self, control: &StopControl) -> Result<()> {
        let mut socket = self.socket.lock().unwrap_or_else(PoisonError::into_inner);
        let stopped =
            || Error::other("native startup stopped before the discovery record was published");
        let Socket::Bound { staged, record, .. } = &mut *socket else {
            return Err(stopped());
        };
        if control.t0().is_some() {
            return Err(stopped());
        }
        let stage = staged.as_mut().ok_or_else(stopped)?;
        *record = Some(
            stage
                .publish()
                .map_err(|error| Error::other(error.to_string()))?,
        );
        *staged = None;
        Ok(())
    }

    /// Blocks while another caller removes the socket.
    fn remove(&self) -> Removal {
        #[cfg(test)]
        if let Some(gate) = &self.gate {
            gate.asked.fetch_add(1, Ordering::SeqCst);
        }
        let mut socket = self.socket.lock().unwrap_or_else(PoisonError::into_inner);
        if let Socket::Bound {
            path,
            dev,
            ino,
            staged,
            record,
        } = &mut *socket
        {
            #[cfg(test)]
            if let Some(gate) = &self.gate {
                gate.hold();
            }
            // A writer held in sync can finish on its unlinked inode.
            let discarded = staged.take().map_or(Ok(()), RecordStage::discard);
            // Take back a published record before removing its socket. Try the
            // socket even when discovery cleanup fails.
            let record = record.take().map_or(Ok(()), PublishedRecord::remove);
            let unlinked = discovery::remove_if_same(path, *dev, *ino);
            let left: Vec<String> = [discarded, record, unlinked]
                .into_iter()
                .filter_map(|ended| ended.err().map(|error| error.to_string()))
                .collect();
            *socket = if left.is_empty() {
                Socket::Gone
            } else {
                let left = left.join("; ");
                tracing::warn!(error = %left, "the startup socket or record could not be removed");
                Socket::Left(left)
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
/// A refusal keeps the exit code 1.0's start gave it: an endpoint the owner
/// must change (a parent that is not private, a socket that is not free) is
/// invalid arguments, exit 2; anything else is a general failure.
async fn bind(path: &Path) -> Result<(UnixListener, Endpoint)> {
    let refused = |error: DaemonError| match error {
        DaemonError::InvalidArguments(why) => Error::invalid_arguments(why),
        other => Error::other(other.to_string()),
    };
    discovery::prepare_private_dir(path.parent().unwrap_or(Path::new("/"))).map_err(refused)?;
    match discovery::classify_socket(path).await.map_err(refused)? {
        SocketState::Absent => {}
        SocketState::Stale { dev, ino } => {
            discovery::remove_if_same(path, dev, ino).map_err(refused)?;
        }
        state => {
            return Err(Error::invalid_arguments(format!(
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
    /// The discovery record to write, and its worker's descriptor.
    record: Option<(Arc<std::fs::File>, DaemonRecord)>,
    serve: Option<Serve>,
    server: Option<Arc<Server>>,
    // The supervisor took the completed runtime out of build custody.
    runtime_handed_off: bool,
    /// The lock witness checks through drain and finishes before the composer
    /// settles the stop and releases the directory.
    witness: Witness,
    /// Declared last, so it goes after all the above.
    custody: Custody,
}

impl Bound {
    async fn open(front: Front, control: Arc<StopControl>, data: Arc<DataDir>) -> Result<Self> {
        let (listener, mut endpoint) = bind(&front.socket).await?;
        let record = control
            .record
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        #[cfg(test)]
        if let Some(fault) = control.hooks.record().before_stage.take() {
            fault();
        }
        let record = match record {
            Some(record) => match RecordStage::create(&data) {
                Ok(stage) => {
                    #[cfg(test)]
                    let stage = {
                        let mut stage = stage;
                        stage.at_rename = control.hooks.record().at_rename.take();
                        stage
                    };
                    let writer = stage.writer();
                    endpoint.retain_stage(stage);
                    Some((writer, record))
                }
                Err(error) => {
                    // The socket goes while `data` still holds the locks.
                    let left = endpoint.remove().err().map(|left| format!("; {left}"));
                    return Err(Error::other(format!("{error}{}", left.unwrap_or_default())));
                }
            },
            None => None,
        };
        #[cfg(test)]
        let endpoint = control.hooks.gated(endpoint);
        let identity = data.identity_witness();
        let custody = Custody::new(data);
        let intake = Intake::new(front.config, control.clone(), Some(custody.clone()));
        control.hold(&intake);
        intake.listen(listener);
        tokio::spawn(control.clone().expire_drain());
        tokio::spawn(control.clone().expire_storage());
        // From the locks to the Stop: the held data lock is compared with its
        // name. Started last, so a start that fails before here never reports
        // a loss of a directory it is about to release anyway.
        let witness = Witness::start(identity, &control);
        Ok(Self {
            control,
            intake: Some(intake),
            endpoint: Arc::new(endpoint),
            record,
            serve: Some(front.serve),
            server: None,
            runtime_handed_off: false,
            witness,
            custody,
        })
    }

    /// Builds the session layer. It comes before the publication, so that no
    /// READY is announced without what serves it.
    fn make_server(&mut self, owner: &NativeRuntime) {
        self.server = self
            .serve
            .take()
            .and_then(|serve| serve(owner, &self.control));
        if let Some(server) = &self.server {
            let _ = self.control.server.set(Arc::downgrade(server));
        }
    }

    /// The publication of READY: the discovery record, when this start has one,
    /// and then `announce`.
    fn publication(
        &mut self,
        announce: impl FnOnce() -> Result<()> + Send + 'static,
    ) -> impl FnOnce() -> Result<()> + Send + 'static {
        let record = self.record.take();
        let endpoint = self.endpoint.clone();
        let control = self.control.clone();
        #[cfg(test)]
        let faults = std::mem::take(&mut *self.control.hooks.record());
        move || {
            if let Some((writer, record)) = record {
                #[cfg(test)]
                let writer = faults.write_to.map_or(writer, Arc::new);
                let sync = |file: &std::fs::File| {
                    #[cfg(test)]
                    if let Some(hold) = faults.before_sync {
                        hold();
                    }
                    #[cfg(test)]
                    if faults.fail_sync {
                        return Err(std::io::Error::other("invented sync failure"));
                    }
                    file.sync_all()
                };
                discovery::write_stage(&writer, &record, sync)
                    .map_err(|error| Error::other(error.to_string()))?;
                #[cfg(test)]
                if let Some(hold) = faults.before_publish {
                    hold();
                }
                endpoint.publish_record(&control)?;
            }
            announce()
        }
    }

    /// The terminal frame and session handover are one fresh, locked step.
    /// Stop can publish T0 independently, but its locked step and teardown
    /// follow a confirmation that has already acquired this permit.
    fn hand_over(
        control: &StopControl,
        sessions: (Option<&Intake>, Option<&Arc<Server>>),
        dispatch: StartupDispatch,
        confirm: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        control.book_step(|_, book, seen| {
            let stopped = || Error::other("native startup stopped before session handover");
            if !seen.fresh() {
                return Err(stopped());
            }
            if book.sample(seen).dispatch_on != dispatch.enabled {
                return Err(Error::other(
                    "native startup dispatch setting did not take effect",
                ));
            }
            confirm()?;
            if let (Some(intake), Some(server)) = sessions
                && !intake.ready(server)
            {
                return Err(stopped());
            }
            Ok(())
        })
    }

    async fn confirm_ready(
        &mut self,
        signals: &mut impl StopSignals,
        dispatch: StartupDispatch,
        confirm: Option<Confirm>,
    ) -> Result<()> {
        let Some(confirm) = confirm else {
            return Self::hand_over(
                &self.control,
                (self.intake.as_deref(), self.server.as_ref()),
                dispatch,
                || Ok(()),
            );
        };
        // A queued worker can be revoked at the deadline. Once it claims the
        // permit under the book lock, only the bounded pipe write remains.
        let claimed = Arc::new(AtomicBool::new(false));
        let worker_claim = Arc::clone(&claimed);
        let deadline = Instant::now() + PUBLICATION_BOUND;
        let control = Arc::clone(&self.control);
        let intake = self.intake.clone();
        let server = self.server.clone();
        let custody = self.custody.clone();
        let expired = || Error::other("native startup confirmation expired");
        let permitted = control.step(|_, seen| {
            if seen.fresh() {
                control.publishing.store(true, Ordering::SeqCst);
            }
            seen.fresh()
        });
        if !permitted {
            return Err(Error::other("native startup stopped before confirmation"));
        }
        let running = Publishing(Arc::clone(&control));
        let mut worker = tokio::task::spawn_blocking(move || {
            let _custody = custody;
            let _running = running;
            Self::hand_over(
                &control,
                (intake.as_deref(), server.as_ref()),
                dispatch,
                || {
                    if Instant::now() >= deadline || worker_claim.swap(true, Ordering::SeqCst) {
                        return Err(expired());
                    }
                    confirm(dispatch)
                },
            )
        });
        self.control
            .watched(signals, async {
                match timeout_at(deadline, &mut worker).await {
                    Ok(result) => result.map_err(driver_error)?,
                    Err(_) if claimed.swap(true, Ordering::SeqCst) => {
                        worker.await.map_err(driver_error)?
                    }
                    Err(_) => {
                        worker.abort();
                        Err(expired())
                    }
                }
            })
            .await
    }

    /// An admitted Stop ends the sessions that were handed over.
    fn end_sessions(&self) {
        if let Some(server) = &self.server {
            server.begin_drain();
        }
    }

    /// The socket first, then the outcome to the callers that wait for it, then
    /// the intake, and this share of the locks last. The witness finishes
    /// before a normal outcome can be published. Answers how removal ended.
    async fn finish(mut self, stop_failed: bool) -> Removal {
        self.end_sessions();
        if let Some(admitted) = self.control.t0() {
            self.control.drain_discovery(admitted).await;
        }
        let first = RemoveFirst::new(&self.endpoint, Box::new(()));
        let removal = self.control.remove_endpoint(first).await;
        self.witness.finish(&self.control).await;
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
        self.witness.finish(&self.control).await;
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
        crate::peer::announce_exposure(&listener.address);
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

    async fn prepare_dial_only(&mut self) -> Result<()> {
        let owner = self.owner();
        self.transport =
            Some(NativePeerRuntime::prepare(owner.owner(), owner.take_issuer()?).await?);
        Ok(())
    }

    fn install(&mut self) -> Result<()> {
        let Some(transport) = self.transport.as_mut() else {
            // A start given no listener source composed no transport.
            return Ok(());
        };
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
        if let Some(transport) = self.transport.as_mut() {
            transport.start();
        }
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

    fn recv_reason(&mut self) -> impl Future<Output = &'static str> + Send {
        async {
            self.recv().await;
            "stop signal"
        }
    }

    fn try_recv_reason(&mut self) -> Option<&'static str> {
        self.try_recv().then_some("stop signal")
    }
}

impl StopSignals for Signals {
    async fn recv(&mut self) {
        Signals::recv(self).await;
    }

    fn try_recv(&mut self) -> bool {
        Signals::try_recv(self).is_some()
    }

    async fn recv_reason(&mut self) -> &'static str {
        Signals::recv(self).await
    }

    fn try_recv_reason(&mut self) -> Option<&'static str> {
        Signals::try_recv(self)
    }
}

/// A synchronous look for a delivered signal. The signal streams are Tokio
/// watches, which answer Pending once the task has spent its cooperative budget,
/// so the look is taken outside that budget.
fn visible(signals: &mut impl StopSignals) -> bool {
    pending_signal(signals).is_some()
}

fn pending_signal(signals: &mut impl StopSignals) -> Option<&'static str> {
    let look = pin!(tokio::task::coop::unconstrained(poll_fn(|_| {
        Poll::Ready(signals.try_recv_reason())
    })));
    let Poll::Ready(reason) = look.poll(&mut Context::from_waker(Waker::noop())) else {
        unreachable!("the synchronous signal look is ready");
    };
    reason
}

/// The callers of a Stop through the intake. Those on the list when `Accepted`
/// is decided share one channel; a later one gets only the final reply.
#[derive(Default)]
struct Observers {
    decided: AtomicBool,
    listed: watch::Sender<StopProgress>,
    later: watch::Sender<StopProgress>,
}

#[derive(Default)]
struct NoticeDelivery {
    // Either publisher (the witness or its timeout) can release the writer
    // once T0 is visible. A delayed publisher cannot strand the only sender.
    release: Option<std::sync::mpsc::Sender<()>>,
    done: Option<oneshot::Receiver<()>>,
}

/// The one latch of a start and its stop. T0 and the loss of ownership are
/// published without a lock (controls rule 2). A step then takes the control
/// mutex, the book below it, and reads both once.
pub(crate) struct StopControl {
    /// The production diagnostic entry starts the retained loop after publication.
    automatic: bool,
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
    /// The discovery record of this start, until the startup socket is bound.
    record: Mutex<Option<DaemonRecord>>,
    /// The start failed by itself: no Stop had been admitted when it did.
    start_failed: AtomicBool,
    /// The intake to tell about a Stop from any source.
    intake: OnceLock<Weak<Intake>>,
    server: OnceLock<Weak<Server>>,
    observers: Observers,
    /// From the use of the READY permit until the publication has ended.
    publishing: AtomicBool,
    /// Irreversible ordinary ownership, established before ordinary removal.
    ordinary: AtomicBool,
    /// The start lost its data lock, so however it ends it ends with a fault's
    /// exit code. Set once, before anything else happens at the loss.
    lock_fault: AtomicBool,
    /// How often the lock witness looks. Fixed before the locks are taken.
    lock_witness: Duration,
    /// Serializes the witness and a fail-closed shutdown as they set up the
    /// one notice. Its writer and the engine stop never run under this lock.
    notice: Mutex<NoticeDelivery>,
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
            automatic: false,
            controls: Arc::new(Controls::new(|| Instant::now().into_std())),
            control: Mutex::default(),
            seal: Mutex::default(),
            discovery_work: Mutex::default(),
            ledger: Ledger::default(),
            notified: Notify::new(),
            stage: Mutex::new("startup"),
            record: Mutex::default(),
            start_failed: AtomicBool::new(false),
            intake: OnceLock::new(),
            server: OnceLock::new(),
            observers: Observers::default(),
            publishing: AtomicBool::new(false),
            ordinary: AtomicBool::new(false),
            lock_fault: AtomicBool::new(false),
            lock_witness: LOCK_WITNESS,
            notice: Mutex::default(),
            source: OnceLock::new(),
            #[cfg(test)]
            reverse_shutdown: false.into(),
            #[cfg(test)]
            hooks: Hooks::default(),
        }
    }

    /// Notes a start step that failed with no Stop admitted, which tells it
    /// apart from a start that a Stop ended before READY.
    fn note_failed_start(&self) {
        if self.t0().is_none() {
            self.start_failed.store(true, Ordering::SeqCst);
        }
    }

    /// A test's witness period, in place before the locks are taken.
    #[cfg(test)]
    fn witnessing_every(mut self, period: Duration) -> Self {
        self.lock_witness = period;
        self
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
        // The first custody stays. A later one, which the drain would never
        // reach, may not spawn at all.
        let held = slot.get_or_insert_with(|| Arc::clone(&work));
        let seal_now = !Arc::ptr_eq(held, &work) || self.t0().is_some();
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
        #[cfg(test)]
        self.hooks.outcome_published_at.get_or_init(Instant::now);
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

    /// Publish loss before output and install the notice before waking a
    /// loss-initiated stop. A timeout racing the witness uses the same
    /// installation, and either caller may release the writer after T0.
    fn lock_lost(&self, reason: &DataDirError) {
        self.controls.fences().publish_loss();
        let mut notice = self.notice.lock().unwrap_or_else(PoisonError::into_inner);
        if !self.lock_fault.swap(true, Ordering::SeqCst) {
            #[cfg(test)]
            if let Some(counted) = self.hooks.notice.lock().expect("notice hook").take() {
                drop(notice);
                self.admit(Instant::now());
                counted();
                return;
            }
            let (release, until_t0) = std::sync::mpsc::channel();
            #[cfg(test)]
            let destination = self
                .hooks
                .notice_destination
                .lock()
                .expect("notice destination")
                .take();
            #[cfg(not(test))]
            let destination: Option<OwnedFd> = None;
            let destination =
                destination.or_else(|| std::io::stderr().as_fd().try_clone_to_owned().ok());
            notice.done = write_ownership_notice(destination, reason.to_string(), until_t0);
            if notice.done.is_some() {
                notice.release = Some(release);
            }
        } else if notice.release.is_none() {
            return;
        }
        drop(notice);
        self.publish_stop(Instant::now());
        {
            let mut notice = self.notice.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(release) = notice.release.take() {
                let _ = release.send(());
            }
        }
        self.lock_stop();
        self.after_stop();
    }

    /// Lets the end wait for the notice of a lost data lock, for at most
    /// [`NOTICE_BOUND`]: a standard error that can take the line takes it
    /// before the process goes, and one that nobody reads does not hold the
    /// process up. A notice a test counted, or one whose thread could not be
    /// made, has nothing to wait for.
    async fn await_notice(&self) {
        let finished = self
            .notice
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .done
            .take();
        if let Some(finished) = finished {
            let _ = timeout(NOTICE_BOUND, finished).await;
        }
    }

    /// Whether this start lost its data lock before it ended.
    fn lost_lock(&self) -> bool {
        self.lock_fault.load(Ordering::SeqCst)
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

/// What a test puts in place of the notice of a lost data lock.
#[cfg(test)]
type Notice = Box<dyn FnOnce() + Send>;

/// Holds the lock witness inside one of its looks, from `arrived` until
/// `resume`. `when_released` selects the last look, the one the let-go asks
/// for; otherwise the next look is held.
#[cfg(test)]
struct LookHold {
    when_released: bool,
    arrived: oneshot::Sender<()>,
    resume: std::sync::mpsc::Receiver<()>,
}

/// Faults and holds in the publication of the discovery record.
#[cfg(test)]
#[derive(Default)]
struct RecordFaults {
    /// Under the locks, before the stage is created.
    before_stage: Option<Box<dyn FnOnce() + Send>>,
    /// Is written instead of the stage.
    write_to: Option<std::fs::File>,
    before_sync: Option<Box<dyn FnOnce() + Send>>,
    fail_sync: bool,
    /// After the stage is written and synced, outside the endpoint mutex.
    before_publish: Option<Box<dyn FnOnce() + Send>>,
    /// Inside the publication, between its checks and its rename.
    at_rename: Option<Box<dyn FnOnce() + Send>>,
}

/// Points at which a test holds or uses the supervisor. Each is used once.
#[cfg(test)]
#[derive(Default)]
struct Hooks {
    /// Leaves the runtime's seal out of this start's Stop, as a control.
    unsealed: AtomicBool,
    /// At each seal that ran: the phase, and whether `Accepted` was decided.
    seals: Mutex<Vec<(Phase, bool)>>,
    before_save: Mutex<Option<Pause>>,
    record: Mutex<RecordFaults>,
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
    /// When confirmation and session handover have both succeeded.
    after_confirmation: Mutex<Option<UseOwner>>,
    /// Prove an enabled fixture planned before its periodic timer could fire.
    first_automatic_tick: Mutex<Option<oneshot::Sender<()>>>,
    /// After sealing admission, before draining the handed-over sessions.
    before_session_drain: Mutex<Option<Pause>>,
    /// A write to enter through the started runtime, before the ready receipt.
    after_start: Mutex<Option<StartWrite>>,
    /// After the owner takes over from the transport join and owns its stop.
    owner_stop_started: Mutex<Option<oneshot::Sender<Instant>>>,
    /// Between the engine's stop and the outcome to the intake's callers.
    after_settlement: Mutex<Option<Pause>>,
    before_storage_sweep: Mutex<Option<Pause>>,
    /// First publication of a settled outcome, for the reply cutoff proof.
    outcome_published_at: OnceLock<Instant>,
    /// Between that outcome and the close of the intake.
    after_outcome: Mutex<Option<Pause>>,
    /// Between the close of the intake and the release of the composer's share.
    after_close: Mutex<Option<Pause>>,
    /// Put on the socket this start binds.
    removal: Mutex<Option<Arc<RemovalGate>>>,
    /// Replaces the stderr notice of a lost data lock, once.
    notice: Mutex<Option<Notice>>,
    /// A private destination for a test that runs the real notice writer.
    notice_destination: Mutex<Option<OwnedFd>>,
    /// Holds the lock witness inside a look, once.
    look: Mutex<Option<LookHold>>,
    /// Delays notice publication after the witness has found and fenced loss.
    before_loss_notice: Mutex<Option<LookHold>>,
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

    /// Holds the witness's thread inside the look it is in, when the test
    /// asked for a look of that kind. Longer than any wait of a proof for what
    /// must come meanwhile; a test that fails drops its sender, which ends the
    /// hold too.
    fn hold_look(hook: &Mutex<Option<LookHold>>, released: bool) {
        let mut slot = hook.lock().expect("look hold");
        if slot
            .as_ref()
            .is_some_and(|hold| hold.when_released == released)
            && let Some(hold) = slot.take()
        {
            drop(slot);
            let _ = hold.arrived.send(());
            let _ = hold.resume.recv_timeout(STOP_BOUND + STOP_BOUND);
        }
    }

    fn record(&self) -> std::sync::MutexGuard<'_, RecordFaults> {
        self.record.lock().expect("record faults")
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

/// An optional terminal write using the detached child's nonblocking pipe.
pub(crate) type Confirm = Box<dyn FnOnce(StartupDispatch) -> Result<()> + Send>;

/// The foreground start of a SQLite project: the session front, the discovery
/// record and READY. `announce` tells the caller's terminal, after the record
/// is in place. `confirm` follows automatic-loop startup and precedes handover.
pub(crate) async fn run_draft(
    start: DraftStart,
    announce: impl FnOnce(StartupDispatch) -> Result<()> + Send + 'static,
    confirm: Option<Confirm>,
) -> std::result::Result<DaemonExit, DaemonError> {
    let mut signals = Signals::install()?;
    let front = async {
        tokio::task::spawn_blocking(move || {
            let parts = draft_front(
                &start,
                Arc::new(SystemClock),
                Arc::new(NanoIdGenerator::new()),
                StopControl {
                    automatic: true,
                    ..StopControl::new()
                },
                Server::joined,
            )?;
            Ok::<_, DaemonError>((start, parts))
        })
        .await
        .map_err(driver_error)?
    };
    let Some((start, parts)) = before_ready(&mut signals, front, || {}).await.transpose()? else {
        return Ok(DaemonExit::CLEAN);
    };
    run_draft_with(
        start,
        parts.config,
        parts.control,
        Some(parts.record),
        signals,
        parts.serve,
        (announce, confirm),
    )
    .await
}

/// What one start's session front is made of, before any lock is taken.
struct DraftFront<S> {
    config: ServerConfig,
    record: DaemonRecord,
    control: Arc<StopControl>,
    serve: S,
}

type DraftFrontResult<S, E> = std::result::Result<DraftFront<S>, E>;

fn draft_front<S>(
    start: &DraftStart,
    clock: Arc<dyn Clock>,
    task_ids: Arc<dyn IdGenerator>,
    control: StopControl,
    server: S,
) -> DraftFrontResult<
    impl FnOnce(&NativeRuntime, Arc<DraftDisk>) -> Arc<Server> + Send + 'static + use<S>,
    DaemonError,
>
where
    S: FnOnce(ServerConfig, Arc<dyn JoinedSessions>) -> Arc<Server> + Send + 'static,
{
    let (project_id, _) = discovery::project_identity(&start.project_root)?;
    let instance = NanoIdGenerator::new().generate("daemon");
    let started_at = clock.now_iso();
    let executable = start.image.clone();
    let wire = |path: &Path| {
        WirePath::new(path).map_err(|_| {
            DaemonError::InvalidArguments(format!("{} is not a valid path", path.display()))
        })
    };
    let config = ServerConfig {
        project_root: start.project_root.clone(),
        project_id,
        instance: instance.clone(),
        pid: std::process::id(),
        protocol: orch_proto::v3::PROTOCOL,
        binary: orch_proto::BINARY_VERSION.into(),
        euid: nix::unistd::geteuid().as_raw(),
    };
    let record = DaemonRecord {
        schema: DISCOVERY_SCHEMA,
        project_root: wire(&start.project_root)?,
        project_id,
        socket: wire(&start.socket)?,
        pid: config.pid,
        binary: orch_proto::bounded::BoundedString::new(&config.binary)
            .map_err(|_| DaemonError::InvalidArguments("the version is too long".into()))?,
        protocol: config.protocol,
        executable: wire(&executable)?,
        started_at: crate::lifecycle::bounded_id(&started_at)?,
        instance: crate::lifecycle::bounded_id(&instance)?,
    };
    let status = DaemonStatus {
        pid: config.pid,
        project_root: record.project_root.clone(),
        socket: record.socket.clone(),
        protocol: config.protocol,
        binary: config.binary.clone(),
        instance: instance.clone(),
        executable: record.executable.clone(),
        started_at,
        // Live dispatch state comes from the book after startup.
        dispatch: DispatchState {
            dispatch_on: false,
            batch_active: false,
        },
        running_tasks: Vec::new(),
        sessions: 0,
        session_cap: orch_proto::frame::limits::MAX_SESSIONS as u32,
        busy_rejections: 0,
        ownership: OwnershipStatus::Held,
        removed_env: start.removed_env.clone(),
    };
    let global_settings = global_settings_path(&start.environment)?;
    let control = Arc::new(control);
    let discovery = bind_startup_discovery(
        &control,
        &crate::env::Snapshot {
            base: start.environment.base.clone(),
            removed: start.removed_env.clone(),
        },
        &start.project_root,
        Some(&start.socket),
    );
    let project = start.project.clone();
    let environment = start.environment.clone();
    let welcome = config.clone();
    let stop = Arc::clone(&control);
    let serve = move |runtime: &NativeRuntime, disk: Arc<DraftDisk>| {
        let composed = Composed {
            project,
            instance,
            hub: Arc::default(),
            boundary: Arc::new(OperationBoundary::new()),
            clock: clock.clone(),
            host: HostFacts {
                task_ids,
                ..served_facts(
                    (runtime, stop),
                    status,
                    global_settings,
                    discovery,
                    disk,
                    environment,
                    clock,
                )
            },
        };
        server(
            welcome,
            joined_front(runtime.joined_request_handle(), composed),
        )
    };
    Ok(DraftFront {
        config,
        record,
        control,
        serve,
    })
}

/// The global settings file named to this start. The joined front never falls
/// back to the home directory: without an absolute name it does not start.
fn global_settings_path(
    environment: &orch_infra::process::EnvSnapshot,
) -> std::result::Result<PathBuf, DaemonError> {
    environment
        .base
        .iter()
        .find(|(name, _)| name == GLOBAL_CONFIG_PATH_ENV)
        .map(|(_, value)| PathBuf::from(value))
        .filter(|path| path.is_absolute())
        .ok_or_else(|| {
            DaemonError::InvalidArguments(format!(
                "SQLite startup requires an absolute {GLOBAL_CONFIG_PATH_ENV}"
            ))
        })
}

/// What the joined front asks of composition, all of it for the one project
/// that `status` names and `runtime` serves. It keeps no share of the runtime.
fn served_facts(
    (runtime, stop): (&NativeRuntime, Arc<StopControl>),
    status: DaemonStatus,
    global_settings: PathBuf,
    discovery: Arc<orch_infra::models::SnapshotDiscoveryRuntime>,
    disk: Arc<DraftDisk>,
    environment: orch_infra::process::EnvSnapshot,
    clock: Arc<dyn Clock>,
) -> HostFacts {
    let root = status.project_root.as_path().to_path_buf();
    HostFacts {
        remote_files: FileRemoteStore::new(Paths::new(&root)),
        global_config: FileGlobalConfigStore::at(global_settings).into(),
        discovery_work: Arc::clone(discovery.spawn_work()),
        discovery,
        probes: doctor_probes(root.clone(), environment, clock),
        disk: disk_measurements(disk, &root),
        task_ids: Arc::new(NanoIdGenerator::new()),
        peer_removal: Arc::new(runtime.joined_peer_removal()),
        peer_registration: Arc::new(runtime.joined_peer_registration()),
        requests: None,
        stop,
        status,
    }
}

/// The doctor probes of the session front. Dropping a run ends its children.
fn doctor_probes(
    root: PathBuf,
    environment: orch_infra::process::EnvSnapshot,
    clock: Arc<dyn Clock>,
) -> Box<dyn Fn() -> ProbeRun + Send + Sync> {
    let diagnostics = Arc::new(orch_infra::models::SnapshotDiscoveryRuntime::new(
        environment.clone(),
    ));
    let processes = Arc::new(
        SnapshotEnvProcessManager::new(environment)
            .with_spawn_work(Arc::clone(diagnostics.spawn_work())),
    );
    let runner: Arc<dyn orch_engine::review_runner::CommandRunner> =
        Arc::new(crate::ops::SnapshotCommandRunner(diagnostics));
    let doctor = Arc::new(DoctorService::with_runner(
        Arc::new(build_registry_with_clock(processes, clock)),
        root,
        runner,
    ));
    Box::new(move || {
        let doctor = Arc::clone(&doctor);
        Box::pin(async move { doctor.run_all().await })
    })
}

type Measurement = std::pin::Pin<
    Box<dyn Future<Output = std::result::Result<FilesystemSpace, StoreError>> + Send>,
>;

/// Share the bounded sampler across host reads and the launch admission gate.
struct DraftDisk {
    data: PathBuf,
    sampler: Option<DiskSampler>,
}

impl DraftDisk {
    fn bind(locked: &DataDir, root: &Path) -> Self {
        // Launch admission derives its key from the same locked database path.
        let database = locked.database_path();
        let data = database.parent().expect("the database has a directory");
        let state = root.join(".orchestry");
        let sampler = (|| {
            let held = BoundRoot::new(data.to_owned(), locked.root())?;
            let under =
                BoundRoot::under(state.clone(), "workspaces", &std::fs::File::open(&state)?)?;
            DiskSampler::new(&SamplerRoles::default(), held, under)
        })()
        .inspect_err(|error: &std::io::Error| {
            tracing::warn!(%error, "disk measurements are unavailable");
        })
        .ok();
        Self {
            data: data.to_owned(),
            sampler,
        }
    }
}

#[async_trait::async_trait]
impl DiskProbe for DraftDisk {
    async fn space(&self, path: &Path) -> std::io::Result<FilesystemSpace> {
        let sampler = self
            .sampler
            .as_ref()
            .ok_or_else(|| std::io::Error::other("disk measurement unavailable"))?;
        sampler.space(path).await
    }
}

fn disk_measurements(
    sampler: Arc<DraftDisk>,
    root: &Path,
) -> Arc<dyn Fn(DiskSubject) -> Measurement + Send + Sync> {
    let workspaces = root.join(".orchestry").join("workspaces");
    Arc::new(move |subject| {
        let sampler = sampler.clone();
        let path = match subject {
            DiskSubject::DataDirectory => sampler.data.clone(),
            DiskSubject::ProjectWorkspaces { .. } => workspaces.clone(),
        };
        Box::pin(async move {
            sampler
                .space(&path)
                .await
                .map_err(|_| StoreError::Backend(Error::other("disk measurement unavailable")))
        })
    })
}

/// The start itself: locks, binding check, build, READY and stop.
async fn run_draft_with(
    start: DraftStart,
    config: ServerConfig,
    control: Arc<StopControl>,
    record: Option<DaemonRecord>,
    signals: impl StopSignals,
    serve: impl FnOnce(&NativeRuntime, Arc<DraftDisk>) -> Arc<Server> + Send + 'static,
    output: (
        impl FnOnce(StartupDispatch) -> Result<()> + Send + 'static,
        Option<Confirm>,
    ),
) -> std::result::Result<DaemonExit, DaemonError> {
    let begun = begin_draft(
        start,
        config,
        control,
        record,
        EngineSeams::default(),
        signals,
        serve,
        output,
    )
    .await?;
    let Some(startup) = begun else {
        return Ok(DaemonExit::CLEAN);
    };
    finish_start(startup).await
}

/// Before READY the launcher sees a failed detached start, while the
/// foreground command reports the same clean stop as the file start.
async fn before_ready<T>(
    signals: &mut impl StopSignals,
    work: impl Future<Output = T>,
    stop: impl FnOnce(),
) -> Option<T> {
    let reason = match pending_signal(signals) {
        Some(reason) => reason,
        None => tokio::select! {
            biased;
            reason = signals.recv_reason() => reason,
            result = work => match pending_signal(signals) {
                Some(reason) => reason,
                None => return Some(result),
            },
        },
    };
    stop();
    report_start_signal(reason);
    None
}

fn report_start_signal(reason: &'static str) {
    tracing::info!(reason, at = ?crate::lifecycle::Checkpoint::Ownership, "stopped before ready");
}

fn admit_start_step(stopped: &AtomicBool) -> std::io::Result<()> {
    // The stop store and admission load order this step. An admitted syscall
    // may still be in flight; the signal path never waits for it. No later
    // step may use its completion as permission to mutate again.
    if stopped.load(Ordering::SeqCst) {
        return Err(std::io::Error::other(
            "native startup stopped during ownership",
        ));
    }
    Ok(())
}

async fn finish_start(mut startup: Startup) -> std::result::Result<DaemonExit, DaemonError> {
    let ready = startup.wait_ready().await.map(|_| ());
    if ready.is_err() {
        startup.request_stop(Instant::now());
    }
    let failed = startup.control.start_failed.load(Ordering::SeqCst);
    ended_start(&mut startup, ready, failed).await
}

/// How the start ended, read once each earlier thing is over: the stop, then
/// the notice of a lost lock, written or given up, so that the process does
/// not go before the notice had its time; then the verdict, which counts a
/// loss the witness found while an ordinary stop ran, its last look included.
async fn ended_start(
    startup: &mut Startup,
    ready: Result<()>,
    failed: bool,
) -> std::result::Result<DaemonExit, DaemonError> {
    let control = Arc::clone(&startup.control);
    let stopped = startup.wait_stopped().await;
    control.await_notice().await;
    draft_exit(ready, failed, stopped, control.lost_lock())
}

/// The admission checks and the locks, up to the running supervisor. `None`
/// when a signal ended the start before it.
#[allow(
    clippy::too_many_arguments,
    reason = "one start's whole input, split from its wait"
)]
async fn begin_draft(
    start: DraftStart,
    config: ServerConfig,
    control: Arc<StopControl>,
    record: Option<DaemonRecord>,
    seams: EngineSeams,
    mut signals: impl StopSignals,
    serve: impl FnOnce(&NativeRuntime, Arc<DraftDisk>) -> Arc<Server> + Send + 'static,
    output: (
        impl FnOnce(StartupDispatch) -> Result<()> + Send + 'static,
        Option<Confirm>,
    ),
) -> std::result::Result<Option<Startup>, DaemonError> {
    if start.accept_legacy_change {
        return Err(DaemonError::InvalidArguments(
            "--accept-legacy-change requires a durable baseline and dispatch reset".into(),
        ));
    }
    if !start.data_dir.is_absolute() {
        return Err(DaemonError::InvalidArguments(
            "ORCH_DATA_DIR must be absolute".into(),
        ));
    }
    if !start.image.is_absolute() {
        return Err(DaemonError::InvalidArguments(
            "SQLite startup requires an absolute bootstrap image".into(),
        ));
    }
    discovery::validate_socket_path(&start.socket)?;
    let project = start.project.clone();
    let root = start.project_root.clone();
    let session_root = config.project_root.clone();
    let session_project = config.project_id;
    let legacy_sockets = start.legacy_sockets;
    let handle = Handle::current();
    let caller = Caller {
        project: start.project,
        principal: Principal::Owner {
            identity: format!("uid:{}", config.euid),
        },
    };
    let check_caller = caller.clone();
    let locked_data = start.data_dir.clone();
    let custody = Arc::new(Mutex::new(AdmissionLocks::default()));
    let worker_custody = Arc::clone(&custody);
    let stopped = Arc::new(AtomicBool::new(false));
    let worker_stopped = Arc::clone(&stopped);
    let admission = async {
        tokio::task::spawn_blocking(move || {
            let (project_id, metadata) = discovery::project_identity(&root)?;
            discovery::check_state_dir_owner(&root, &metadata)?;
            if session_root != root || session_project != project_id {
                return Err(DaemonError::InvalidArguments(
                    "startup session identity differs from the selected project".into(),
                ));
            }
            let holder = draft_holder()?;
            let pointer = observe_draft_pointer(&root, &project)?;
            let admit = || admit_start_step(&worker_stopped);
            admit().map_err(|error| Error::other(error.to_string()))?;
            let legacy_probe = || {
                let answers = handle.block_on(legacy_answers(&legacy_sockets))?;
                admit()?;
                Ok(answers)
            };
            // The signal path never takes this mutex. Every acquired guard is
            // stored here even when a later validation or mutation fails.
            let mut locks = worker_custody
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            match pointer {
                DraftPointer::Matched => {}
                DraftPointer::Absent => {
                    return Err(missing_pointer_or_unfinished(
                        &root,
                        &locked_data,
                        &check_caller,
                        &mut locks,
                        legacy_probe,
                        admit,
                    ));
                }
            }
            locks
                .start
                .acquire(
                    &root.join(".orchestry"),
                    &locked_data,
                    &holder,
                    legacy_probe,
                    admit,
                )
                .map_err(|error| {
                    let mut refusal = orch_proto::error::ErrorBody::new(
                        orch_proto::error::ErrorCode::General,
                        &error.to_string(),
                        orch_proto::error::Execution::NotExecuted,
                    );
                    refusal.exit_code = error.exit_code();
                    DaemonError::Operation(Box::new(refusal))
                })?;
            let data = locks
                .start
                .data
                .as_ref()
                .expect("native startup acquired the data lock");
            admit().map_err(|error| Error::other(error.to_string()))?;
            check_backups_mount(data)?;
            admit().map_err(|error| Error::other(error.to_string()))?;
            // Bounded read-only admission under the held locks BEFORE startup
            // socket bind, upgrade_pending writer open, backup, migration or DB creation.
            NativeRuntime::check_start_binding(data, &check_caller).map_err(|error| {
                let mut refusal = orch_proto::error::ErrorBody::new(
                    orch_proto::error::ErrorCode::General,
                    &error.to_string(),
                    orch_proto::error::Execution::NotExecuted,
                );
                refusal.exit_code = error.exit_code();
                DaemonError::Operation(Box::new(refusal))
            })?;
            admit().map_err(|error| Error::other(error.to_string()))?;
            Ok::<_, DaemonError>(Arc::new(DraftDisk::bind(data, &root)))
        })
        .await
        .map_err(driver_error)?
    };
    let Some(disk) = before_ready(&mut signals, admission, || {
        stopped.store(true, Ordering::SeqCst);
    })
    .await
    else {
        // The worker may return during the CLI's bounded runtime shutdown.
        // Keep even partial or refused custody until the process exits.
        std::mem::forget(custody);
        return Ok(None);
    };
    let disk = disk?;
    let locks = Arc::into_inner(custody)
        .expect("the admission worker has ended")
        .into_inner()
        .unwrap_or_else(PoisonError::into_inner);
    let locks = StartLocks {
        data: locks
            .start
            .data
            .expect("successful admission took the start locks"),
    };
    let host_disk = Arc::clone(&disk);
    let front = Front {
        socket: start.socket,
        config,
        serve: Box::new(move |runtime, _| Some(serve(runtime, host_disk))),
        dispatch: start.dispatch,
    };
    *control
        .record
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = record;
    let startup = Startup::begin_with_disk(
        control,
        locks,
        (
            Some(Listen::Configured {
                root: start.project_root.clone(),
                listen: start.listen,
            }),
            front,
        ),
        disk,
        signals,
        output,
        move |data, events| async move {
            let root = start.project_root;
            let check_root = root.clone();
            let check_caller = caller.clone();
            // A caller that composes no front names no settings file.
            let seams = EngineSeams {
                global_config_path: global_settings_path(&start.environment).ok(),
                ..seams
            };
            NativeRuntime::build_draft_checked(
                root,
                data,
                caller,
                start.image,
                start.environment,
                seams,
                events,
                start.peer_name,
                move |storage, imported| async move {
                    crate::legacy_change::check(check_root.clone(), imported).await?;
                    relocation::record_relocation(&storage, check_caller, &check_root)
                        .await
                        .map_err(|error| Error::other(error.to_string()))?;
                    Ok(())
                },
            )
            .await
        },
    );
    Ok(Some(startup))
}

/// A test harness takes no process signal: it stops its own start by request.
#[cfg(all(feature = "testing", target_os = "linux"))]
struct NoSignals;

#[cfg(all(feature = "testing", target_os = "linux"))]
impl StopSignals for NoSignals {
    async fn recv(&mut self) {
        std::future::pending().await
    }

    fn try_recv(&mut self) -> bool {
        false
    }
}

/// The seams a test harness injects into one SQLite start.
#[cfg(all(feature = "testing", target_os = "linux"))]
pub(crate) struct TestSeams {
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) ids: Arc<dyn IdGenerator>,
    pub(crate) claude_prompt_directory: PathBuf,
    /// The protocol and binary announced instead of this build's.
    pub(crate) versions: Option<(u32, String)>,
    pub(crate) automatic_scheduling: bool,
}

/// A ready SQLite daemon that a test harness owns.
#[cfg(all(feature = "testing", target_os = "linux"))]
pub(crate) struct TestDraft {
    startup: Startup,
    pub(crate) server: Arc<Server>,
    pub(crate) access: Box<dyn crate::testing::OwnerAccess>,
}

#[cfg(all(feature = "testing", target_os = "linux"))]
impl TestDraft {
    /// Ask for the stop without waiting for it.
    pub(crate) fn request_stop(&self) {
        self.startup.request_stop(Instant::now());
    }

    pub(crate) async fn stop(&mut self) -> Result<()> {
        self.request_stop();
        match self.startup.wait_stopped().await {
            Ok(_) => Ok(()),
            Err(error) => Err(Error::other(error.to_string())),
        }
    }
}

/// The foreground start's daemon for a test harness: the same checks,
/// locks, build and supervisor, with injected seams and no process signals.
/// It answers once READY; a failed start is stopped and reported.
#[cfg(all(feature = "testing", target_os = "linux"))]
pub(crate) async fn start_for_tests(
    start: DraftStart,
    seams: TestSeams,
) -> std::result::Result<TestDraft, DaemonError> {
    // Without a named settings file the engine would look under the home
    // directory.
    global_settings_path(&start.environment)?;
    let versions = seams.versions;
    let control = StopControl {
        automatic: seams.automatic_scheduling,
        ..StopControl::new()
    };
    let parts = draft_front(
        &start,
        Arc::clone(&seams.clock),
        Arc::clone(&seams.ids),
        control,
        move |config, front| match versions {
            Some(versions) => Server::joined_announcing(config, front, versions),
            None => Server::joined(config, front),
        },
    )?;
    let caller = Caller {
        project: start.project.clone(),
        principal: Principal::Owner {
            identity: format!("uid:{}", parts.config.euid),
        },
    };
    let made = Arc::new(OnceLock::new());
    let publish_made = Arc::clone(&made);
    let inner = parts.serve;
    let serve = move |runtime: &NativeRuntime, disk: Arc<DraftDisk>| {
        let server = inner(runtime, disk);
        let access = Composed::owner_access(runtime.joined_request_handle(), caller);
        let _ = publish_made.set((Arc::clone(&server), access));
        server
    };
    let begun = begin_draft(
        start,
        parts.config,
        parts.control,
        Some(parts.record),
        EngineSeams {
            clock: seams.clock,
            ids: seams.ids,
            global_config_path: None,
            claude_prompt_directory: Some(seams.claude_prompt_directory),
        },
        NoSignals,
        serve,
        (|_| Ok(()), None),
    )
    .await?;
    let Some(mut startup) = begun else {
        return Err(Error::other("the test start ended before its supervisor").into());
    };
    if let Err(error) = startup.wait_ready().await {
        startup.request_stop(Instant::now());
        let _ = startup.wait_stopped().await;
        return Err(error.into());
    }
    match Arc::into_inner(made).and_then(OnceLock::into_inner) {
        Some((server, access)) => Ok(TestDraft {
            startup,
            server,
            access,
        }),
        None => {
            startup.request_stop(Instant::now());
            let _ = startup.wait_stopped().await;
            Err(Error::other("the test start is ready without a session front").into())
        }
    }
}

/// How a start ends, from its READY, whether it failed by itself, its stop and
/// whether it lost its data lock. A start that lost the lock exits 1, however
/// it was otherwise ending: a fault, not a request. A stop that was asked for
/// stays 0.
fn draft_exit(
    ready: Result<()>,
    failed: bool,
    stopped: &StopResult,
    lost_lock: bool,
) -> std::result::Result<DaemonExit, DaemonError> {
    match (ready, stopped) {
        (_, Ok(_)) if lost_lock => Ok(DaemonExit {
            code: LOST_LOCK_EXIT,
            clean: true,
        }),
        (Ok(()), Ok(_)) => Ok(DaemonExit::CLEAN),
        // A signal or a Stop ended the start before READY, and cleanly.
        (Err(_), Ok(_)) if !failed => Ok(DaemonExit::CLEAN),
        (Err(error), _) => Err(error.into()),
        (Ok(()), Err(error)) => Err(Error::other(error.to_string()).into()),
    }
}

fn draft_holder() -> Result<Holder> {
    use std::time::{SystemTime, UNIX_EPOCH};

    let image = std::env::current_exe().map_err(|error| Error::other(error.to_string()))?;
    let started = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|time| i64::try_from(time.as_millis()).ok())
        .ok_or_else(|| Error::other("cannot record the daemon start time"))?;
    Ok(Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: iso_from_epoch_ms(started),
        binary_version: orch_proto::BINARY_VERSION.into(),
        executable: image.to_string_lossy().into_owned(),
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DraftPointer {
    Matched,
    Absent,
}

fn observe_draft_pointer(
    root: &Path,
    project: &str,
) -> std::result::Result<DraftPointer, DaemonError> {
    let directory = ConfinedDir::open(root)
        .map_err(|error| DaemonError::InvalidArguments(error.to_string()))?;
    let path = root.join(".orch-project");
    match relocation::observe_recorded_pointer(&directory) {
        RecordedPointer::Project(held) if held == project => Ok(DraftPointer::Matched),
        RecordedPointer::Project(held) => Err(DaemonError::InvalidArguments(format!(
            "{} names project {held}, but startup selected {project}",
            path.display()
        ))),
        RecordedPointer::Absent => Ok(DraftPointer::Absent),
        RecordedPointer::Indeterminate(kind) => Err(DaemonError::InvalidArguments(format!(
            "cannot read {}: {kind}",
            path.display()
        ))),
    }
}

fn missing_pointer_refusal() -> DaemonError {
    let refusal = orch_proto::error::ErrorBody::new(
        orch_proto::error::ErrorCode::NotInitialized,
        "this 1.0 project has no .orch-project pointer; start with orch import --dry-run",
        orch_proto::error::Execution::NotExecuted,
    );
    DaemonError::Operation(Box::new(refusal))
}

#[derive(Default)]
struct AdmissionLocks {
    // An import diagnostic releases the native guard before legacy.
    import: Option<ImportGuard>,
    start: StartCustody,
}

/// Without `.orch-project`, startup always refuses and never guesses a
/// destination. Only when the caller-authorized `data_dir` already exists and,
/// under read-only locks (no holder write, no directory or database creation),
/// holds an unfinished import barrier whose recorded source matches `root`,
/// report the resume diagnostic instead of the initial dry-run hint.
fn missing_pointer_or_unfinished(
    root: &Path,
    data_dir: &Path,
    caller: &Caller,
    custody: &mut AdmissionLocks,
    legacy_daemon_answers: impl FnOnce() -> std::io::Result<bool>,
    admit: impl Fn() -> std::io::Result<()>,
) -> DaemonError {
    let legacy_root = root.join(".orchestry");
    let Ok(legacy) = LegacyGuard::acquire(&legacy_root) else {
        return missing_pointer_refusal();
    };
    custody.start.legacy = legacy;
    let without_legacy = custody.start.legacy.is_none();
    if without_legacy {
        if !matches!(legacy_daemon_answers(), Ok(false)) {
            return missing_pointer_refusal();
        }
        if !matches!(LegacyGuard::is_present(&legacy_root), Ok(false)) {
            return missing_pointer_refusal();
        }
    }
    if ImportGuard::acquire_for_start_diagnostic(
        data_dir,
        &mut custody.start.native,
        &mut custody.import,
        &admit,
    )
    .is_err()
    {
        return missing_pointer_refusal();
    }
    if without_legacy && !matches!(LegacyGuard::is_present(&legacy_root), Ok(false)) {
        return missing_pointer_refusal();
    }
    if admit().is_err() {
        return missing_pointer_refusal();
    }
    let native = custody
        .import
        .as_ref()
        .expect("the import diagnostic kept custody");
    let unfinished =
        SqliteStorage::has_unfinished_import_for_source(native, data_dir, caller, root)
            .unwrap_or(false);
    if unfinished {
        let mut refusal = orch_proto::error::ErrorBody::new(
            orch_proto::error::ErrorCode::General,
            &NativeRuntime::unfinished_import_refusal(&caller.project),
            orch_proto::error::Execution::NotExecuted,
        );
        refusal.exit_code = orch_proto::error::exit::GENERAL;
        DaemonError::Operation(Box::new(refusal))
    } else {
        missing_pointer_refusal()
    }
}

async fn legacy_answers(sockets: &[PathBuf; 3]) -> std::io::Result<bool> {
    for path in sockets {
        match discovery::classify_socket(path).await {
            Ok(SocketState::Live) => return Ok(true),
            Ok(SocketState::Absent | SocketState::Stale { .. }) => {}
            state => {
                return Err(std::io::Error::other(format!(
                    "cannot check legacy endpoint {}: {state:?}",
                    path.display()
                )));
            }
        }
    }
    Ok(false)
}

fn check_backups_mount(data: &DataDir) -> Result<()> {
    match data.root().open_dir_no_mount("backups") {
        Ok(_) => Ok(()),
        Err(ConfinedError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => {
            let cause = if matches!(&error, ConfinedError::Io(io) if io.raw_os_error() == Some(nix::libc::EXDEV))
            {
                "backups/ crosses the data directory's mount"
            } else {
                "cannot verify that backups/ shares the data directory's mount"
            };
            Err(Error::other(format!(
                "{cause}: {error}. Leave restore files intact, return backups/ to the data                  directory's mount while the daemon is stopped and the directory is idle, then use                  an export archive for a copy on another disk"
            )))
        }
    }
}

/// Observes the one startup supervisor. A cancelled wait leaves both the
/// receiver and the owned startup or drain in place.
struct Startup {
    control: Arc<StopControl>,
    ready: oneshot::Receiver<Result<StartupDispatch>>,
    driver: JoinHandle<StopResult>,
    timed_out: Option<&'static str>,
    stopped: Option<StopResult>,
}

impl Startup {
    #[cfg(test)]
    fn begin<B, F, P>(
        control: Arc<StopControl>,
        locks: StartLocks,
        listener: impl Into<Option<Listener>>,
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
            (listener.into().map(Listen::At), front),
            Arc::new(tests::AmpleDisk),
            signals,
            (publish, None),
            move |data, _events| build(data),
        )
    }

    /// `control` is made before the caller takes `locks`. `publish` is the one
    /// publication of READY; it may block. The builder uses the supplied event
    /// bus for the native runtime so diagnostics are installed before recovery.
    fn begin_with_disk<B, F, P>(
        control: Arc<StopControl>,
        locks: StartLocks,
        (listener, front): (Option<Listen>, Front),
        disk: Arc<dyn DiskProbe>,
        signals: impl StopSignals,
        output: (P, Option<Confirm>),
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
            output,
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

    async fn wait_ready(&mut self) -> Result<StartupDispatch> {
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
    mut ready: Option<oneshot::Sender<Result<StartupDispatch>>>,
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

fn answer_stopped_build(
    ready: Option<oneshot::Sender<Result<StartupDispatch>>>,
    decision: &BuildDecision,
) {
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
    (listener, front, disk): (Option<Listen>, Front, Arc<dyn DiskProbe>),
    build: B,
    (publish, confirm): (P, Option<Confirm>),
    mut signals: impl StopSignals,
    control: Arc<StopControl>,
    ready: oneshot::Sender<Result<StartupDispatch>>,
) -> StopResult
where
    B: FnOnce(Arc<DataDir>, Arc<EventBus>) -> F + Send + 'static,
    F: Future<Output = Result<NativeRuntime>> + Send + 'static,
    P: FnOnce(StartupDispatch) -> Result<()> + Send + 'static,
{
    control.reached("the startup socket");
    if let Some(reason) = pending_signal(&mut signals) {
        report_start_signal(reason);
        control.admit(Instant::now());
        if control.automatic {
            std::mem::forget(data);
        }
        let _ = ready.send(Err(Error::other("native startup stopped before binding")));
        return Ok(None);
    }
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
                    let transport = match listener {
                        Some(listen) => Some(listen.resolve(composition.owner()).await?),
                        None => None,
                    };
                    match transport {
                        Some(PeerTransport::Listener(listener)) => {
                            composition.prepare(listener).await
                        }
                        Some(PeerTransport::DialOnly) => composition.prepare_dial_only().await,
                        None => Ok(()),
                    }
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
            bound.make_server(composition.owner());
            control.look(&mut signals);
            if control.begin_publication() {
                let publish = bound.publication(move || publish(dispatch));
                let published =
                    publish_ready(&control, &bound.custody, &mut signals, publish).await;
                #[cfg(test)]
                if published.is_ok() {
                    Hooks::pause(&control.hooks.before_automatic, None).await;
                }
                #[cfg(test)]
                let automatic_start = Instant::now();
                let published = published.and_then(|()| {
                    control.look(&mut signals);
                    if control.automatic && control.step(|_, seen| seen.fresh()) {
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
                        composition.start_automatic()?;
                    }
                    Ok(())
                });
                let published = match published {
                    Ok(()) => bound.confirm_ready(&mut signals, dispatch, confirm).await,
                    Err(error) => Err(error),
                };
                match published {
                    Ok(()) => {
                        #[cfg(test)]
                        Hooks::use_owner(&control.hooks.after_confirmation, composition.owner());
                        let _ = ready.send(Ok(dispatch));
                        #[cfg(test)]
                        {
                            let first_tick = control
                                .hooks
                                .first_automatic_tick
                                .lock()
                                .expect("first automatic tick hook")
                                .take();
                            if let Some(first_tick) = first_tick {
                                tests::observe_first_tick(
                                    composition.owner(),
                                    automatic_start,
                                    first_tick,
                                )
                                .await;
                            }
                        }
                        control.watched(&mut signals, control.admitted()).await
                    }
                    Err(error) => {
                        control.note_failed_start();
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
            control.note_failed_start();
            let _ = ready.send(Err(error));
            control.admit(Instant::now())
        }
    };
    control.lock_stop();
    #[cfg(test)]
    Hooks::pause(&control.hooks.before_session_drain, None).await;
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
    // Let an in-flight look finish before the ordinary owner handoff when
    // possible. The witness continues through the native drain either way.
    bound.witness.checkpoint().await;
    let drained = Box::pin(composition.shutdown(admitted, &control, &bound.custody)).await;
    #[cfg(test)]
    Hooks::pause(&control.hooks.after_settlement, None).await;
    let outcome = drained.and_then(|report| {
        build_failure.map_or(Ok(report), |error| Err(StopFailure::Build(error)))
    });
    let removal = bound.finish(outcome.is_err()).await;
    certified(outcome, removal)
}

/// A checkpoint acknowledges any look already in progress. A finish
/// asks for a fresh look after the drain, while the directory is still held.
enum WitnessRequest {
    Checkpoint(oneshot::Sender<()>),
    Finish,
}

fn witness_lock(
    check: impl Fn() -> std::result::Result<(), DataDirError>,
    control: Arc<StopControl>,
    requests: std::sync::mpsc::Receiver<WitnessRequest>,
) {
    loop {
        let finishing = match requests.recv_timeout(control.lock_witness) {
            Ok(WitnessRequest::Checkpoint(done)) => {
                let _ = done.send(());
                continue;
            }
            Ok(WitnessRequest::Finish) => true,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => false,
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return,
        };
        #[cfg(test)]
        Hooks::hold_look(&control.hooks.look, finishing);
        if let Err(reason) = check() {
            // Stop granting work as soon as the check reports loss.
            control.controls.fences().publish_loss();
            #[cfg(test)]
            Hooks::hold_look(&control.hooks.before_loss_notice, finishing);
            control.lock_lost(&reason);
            return;
        }
        if finishing {
            return;
        }
    }
}

struct Witness {
    requests: Option<std::sync::mpsc::Sender<WitnessRequest>>,
    finished: Option<oneshot::Receiver<()>>,
}

impl Witness {
    fn start(
        identity: std::result::Result<
            impl Fn() -> std::result::Result<(), DataDirError> + Send + 'static,
            DataDirError,
        >,
        control: &Arc<StopControl>,
    ) -> Self {
        let (requests, incoming) = std::sync::mpsc::channel();
        let (done, finished) = oneshot::channel();
        let watched = Arc::clone(control);
        let thread = identity.and_then(|check| {
            std::thread::Builder::new()
                .name("lock-witness".into())
                .spawn(move || {
                    witness_lock(check, watched, incoming);
                    let _ = done.send(());
                })
                .map_err(DataDirError::Io)
        });
        match thread {
            Ok(_) => Self {
                requests: Some(requests),
                finished: Some(finished),
            },
            Err(error) => {
                control.lock_lost(&error);
                Self {
                    requests: None,
                    finished: None,
                }
            }
        }
    }

    /// The native stop can proceed independently of a delayed look. Its
    /// directory accounting cannot see the witness, which owns no lock share.
    async fn checkpoint(&self) {
        if let Some(requests) = &self.requests {
            let (done, finished) = oneshot::channel();
            if requests.send(WitnessRequest::Checkpoint(done)).is_ok() {
                let _ = timeout(REPLY_BOUND, finished).await;
            }
        }
    }

    /// Require explicit completion after the final check and any loss
    /// publication. Silence or a lost thread leaves ownership unverified.
    async fn finish(&mut self, control: &StopControl) {
        if let Some(requests) = self.requests.take() {
            let _ = requests.send(WitnessRequest::Finish);
        }
        if let Some(finished) = self.finished.take() {
            let reason = match timeout(REPLY_BOUND, finished).await {
                Ok(Ok(())) => return,
                Ok(Err(_)) => "the lock witness stopped without reporting its final check",
                Err(_) => "the lock witness did not complete its final check in time",
            };
            control.lock_lost(&DataDirError::InvalidLocation(reason.into()));
        }
    }
}

/// The notice of a lost data lock on this process's stderr, from a thread of
/// its own that first waits for T0: the notice says the daemon is stopping,
/// which must be so when it is read. The diagnostic line follows the notice
/// from the same thread, so a log writer blocked on a full stderr holds up
/// neither the loss nor the stop. `destination` is a duplicate of the
/// descriptor made before T0; without one the notice is absent and only the
/// diagnostic line is attempted. Answers what receives once the thread has
/// ended, or `None` when it cannot be made: then both are absent. A stderr
/// that is full blocks neither the stop nor a request: only the end waits,
/// for [`NOTICE_BOUND`], and a line still pending then is lost with the
/// process.
fn write_ownership_notice(
    destination: Option<OwnedFd>,
    reason: String,
    until_t0: std::sync::mpsc::Receiver<()>,
) -> Option<oneshot::Receiver<()>> {
    use std::io::Write as _;

    let (done, finished) = oneshot::channel();
    // The thread owns the possibly blocking write. It never holds the
    // process-wide stderr lock for the notice, and only the end waits for it.
    std::thread::Builder::new()
        .name("ownership-notice".into())
        .spawn(move || {
            let _ = until_t0.recv();
            if let Some(fd) = destination {
                let _ = writeln!(std::fs::File::from(fd), "{OWNERSHIP_LOST_NOTICE}");
            }
            tracing::error!(
                reason = %reason,
                "ownership_lost: the data directory lock is missing or belongs to something else"
            );
            let _ = done.send(());
        })
        .ok()
        .map(|_| finished)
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
mod front_proof;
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
    use orch_core::store::{
        Caller, ConfigEntry, Entity, EntityKind, Filter, Lane, PageRequest, Principal, Storage,
        StorageExt, StoreError, intents::IntentPayload, leases::NewLease,
    };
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

    #[tokio::test]
    async fn a_start_signal_stops_waiting_for_blocking_admission() {
        let (raise, mut signals) = injected();
        let (entered, waiting) = oneshot::channel();
        let (release, held) = std::sync::mpsc::channel();
        let mut worker = tokio::task::spawn_blocking(move || {
            entered.send(()).expect("report the held open");
            held.recv().expect("release the test worker");
        });
        waiting.await.expect("the blocking worker entered");
        let stopped = AtomicBool::new(false);
        let mut admission = Box::pin(before_ready(&mut signals, &mut worker, || {
            stopped.store(true, Ordering::SeqCst);
        }));
        poll_fn(|cx| {
            assert!(admission.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        raise.send(()).expect("ask the waiting start to stop");
        let result = timeout(PROOF_BOUND, admission).await;
        assert!(stopped.load(Ordering::SeqCst));
        release.send(()).expect("the blocking worker stayed held");
        worker.await.expect("the blocking worker ended");
        assert!(
            result
                .expect("the start stopped before the release")
                .is_none()
        );
    }

    #[tokio::test]
    async fn a_start_signal_wins_before_admission_work_is_polled() {
        let (raise, mut signals) = injected();
        raise.send(()).expect("ask the start to stop");
        let admitted = before_ready(
            &mut signals,
            async { panic!("admission must stay closed") },
            || {},
        )
        .await;
        assert_eq!(admitted, None::<()>);
    }

    #[tokio::test]
    async fn a_start_signal_wins_at_admission_result_handover() {
        let (raise, mut signals) = injected();
        let stopped = AtomicBool::new(false);
        let result = before_ready(
            &mut signals,
            async {
                raise.send(()).expect("signal at result handover");
                "ready to hand over"
            },
            || stopped.store(true, Ordering::SeqCst),
        )
        .await;
        assert!(result.is_none());
        assert!(admit_start_step(&stopped).is_err());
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

    #[tokio::test]
    async fn draft_refuses_a_missing_pointer_before_any_startup_work() {
        let fixture = Fixture::new();
        let start = DraftStart {
            project_root: fixture.project.clone(),
            project: caller().project,
            data_dir: fixture.data.clone(),
            socket: fixture.socket(),
            legacy_sockets: ["legacy-record", "legacy-default", "legacy-fallback"]
                .map(|name| fixture.root().join(name)),
            image: fixture.project.join("inert-image"),
            environment: EnvSnapshot {
                base: Vec::new(),
                forced: Vec::new(),
            },
            dispatch: None,
            accept_legacy_change: false,
            removed_env: Vec::new(),
            listen: None,
            peer_name: None,
        };
        let mut config = fixture.config();
        config.project_id = discovery::project_identity(&fixture.project)
            .expect("identify the invented project")
            .0;
        let refusal = start
            .run(
                config,
                |_| panic!("a refused start must never install sessions"),
                |_| panic!("a refused start must never publish READY"),
            )
            .await
            .expect_err("the missing pointer must refuse startup");
        assert_eq!(
            refusal.exit_code(),
            orch_proto::error::exit::NOT_INITIALIZED
        );
        assert!(refusal.to_string().contains("orch import --dry-run"));
        fixture.assert_no_socket();
        assert!(!fixture.data.join("orch.db").exists());
        drop(fixture.locks());
    }

    /// DRAFT, NOT TO BE MERGED: the test callers' one way into the composer.
    impl DraftStart {
        async fn run(
            self,
            config: ServerConfig,
            serve: impl FnOnce(&NativeRuntime) -> Arc<Server> + Send + 'static,
            publish: impl FnOnce(StartupDispatch) -> Result<()> + Send + 'static,
        ) -> std::result::Result<DaemonExit, DaemonError> {
            let control = Arc::new(StopControl::new());
            run_draft_with(
                self,
                config,
                control,
                None,
                Signals::install()?,
                move |runtime, _| serve(runtime),
                (publish, None),
            )
            .await
        }
    }

    fn draft_for(fixture: &Fixture, project: &str) -> (DraftStart, ServerConfig) {
        let start = DraftStart {
            project_root: fixture.project.clone(),
            project: project.into(),
            data_dir: fixture.data.clone(),
            socket: fixture.socket(),
            legacy_sockets: ["legacy-record", "legacy-default", "legacy-fallback"]
                .map(|name| fixture.root().join(name)),
            image: fixture.project.join("inert-image"),
            environment: EnvSnapshot {
                base: Vec::new(),
                forced: Vec::new(),
            },
            dispatch: None,
            accept_legacy_change: false,
            removed_env: Vec::new(),
            listen: None,
            peer_name: None,
        };
        let mut config = fixture.config();
        config.project_id = discovery::project_identity(&fixture.project)
            .expect("identify the invented project")
            .0;
        (start, config)
    }

    fn draft_backup_names(data_dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = match std::fs::read_dir(data_dir.join("backups")) {
            Ok(entries) => entries
                .map(|entry| {
                    entry
                        .expect("read backup entry")
                        .file_name()
                        .to_string_lossy()
                        .into_owned()
                })
                .collect(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => panic!("cannot read backups dir: {error}"),
        };
        names.sort();
        names
    }

    #[tokio::test]
    async fn draft_refuses_wrong_older_project_before_migration_or_backup() {
        let fixture = Fixture::new();
        let older = orch_infra::sqlite::migrations::SCHEMA_VERSION - 1;
        std::fs::write(fixture.project.join(".orch-project"), b"project-a\n")
            .expect("write pointer for project-a");
        {
            let data =
                DataDir::acquire(&fixture.data, &fixture.holder).expect("acquire fixture data dir");
            let mut writer = orch_infra::sqlite::open_connection(
                &data,
                orch_infra::sqlite::ConnectionRole::Writer,
                orch_infra::sqlite::Synchronous::Normal,
            )
            .expect("open writer for older project-b");
            orch_infra::sqlite::migrations::apply_migrations(
                &data,
                &mut writer,
                &orch_infra::sqlite::migrations::SHIPPED_STEPS[..older],
                orch_infra::sqlite::migrations::DiskSpace {
                    available: 100 * 1024 * 1024 * 1024,
                    total: 200 * 1024 * 1024 * 1024,
                },
            )
            .expect("apply predecessor migrations");
            writer
                .execute(
                    "INSERT INTO projects(project_id,id,name,status,created_at,revision) \
                     VALUES('project-b','project-b','project-b','active',1,1)",
                    [],
                )
                .expect("seed project-b identity");
            writer
                .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
                .expect("checkpoint older project-b");
        }
        let db_before = std::fs::read(fixture.data.join("orch.db")).expect("read db bytes");
        let backups_before = draft_backup_names(&fixture.data);
        assert!(backups_before.is_empty());

        let (start, config) = draft_for(&fixture, "project-a");
        let refusal = start
            .run(
                config,
                |_| panic!("a refused start must never install sessions"),
                |_| panic!("a refused start must never publish READY"),
            )
            .await
            .expect_err("wrong older project must refuse before migration");

        let text = refusal.to_string();
        assert!(text.contains("project-b"), "{text}");
        assert!(text.contains("project-a"), "{text}");
        fixture.assert_no_socket();
        assert_eq!(
            std::fs::read(fixture.data.join("orch.db")).expect("read db bytes after refusal"),
            db_before
        );
        assert_eq!(draft_backup_names(&fixture.data), backups_before);
        drop(fixture.locks());
    }

    #[tokio::test]
    async fn draft_refuses_absent_database_without_creating_it() {
        let fixture = Fixture::new();
        std::fs::write(fixture.project.join(".orch-project"), b"project-a\n")
            .expect("write pointer for project-a");
        assert!(!fixture.data.join("orch.db").exists());

        let (start, config) = draft_for(&fixture, "project-a");
        let refusal = start
            .run(
                config,
                |_| panic!("a refused start must never install sessions"),
                |_| panic!("a refused start must never publish READY"),
            )
            .await
            .expect_err("absent database must refuse");

        assert!(
            refusal.to_string().contains("has no database for project"),
            "{refusal}"
        );
        fixture.assert_no_socket();
        assert!(
            !fixture.data.join("orch.db").exists(),
            "absent database must stay absent"
        );
        drop(fixture.locks());
    }

    #[tokio::test]
    async fn draft_reports_unfinished_import_only_for_authorized_matching_destination() {
        let fixture = Fixture::new();
        let canonical = fixture
            .project
            .canonicalize()
            .expect("canonical project root");
        let progress = serde_json::json!({
            "source": canonical.to_str().expect("utf8 project root"),
            "status": "unfinished"
        })
        .to_string();
        {
            let data =
                DataDir::acquire(&fixture.data, &fixture.holder).expect("acquire fixture data dir");
            let mut writer = orch_infra::sqlite::open_connection(
                &data,
                orch_infra::sqlite::ConnectionRole::Writer,
                orch_infra::sqlite::Synchronous::Normal,
            )
            .expect("open writer for unfinished import");
            orch_infra::sqlite::migrations::migrate(&data, &mut writer)
                .expect("migrate synthetic unfinished db");
            writer
                .execute(
                    "INSERT INTO daemon_config(key,value,revision) \
                     VALUES('import:synthetic-composer',?1,1)",
                    [&progress],
                )
                .expect("insert unfinished import barrier");
            writer
                .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
                .expect("checkpoint unfinished barrier");
        }
        let lock_before = std::fs::read(fixture.data.join("orch.lock")).expect("read lock bytes");
        let db_before = std::fs::read(fixture.data.join("orch.db")).expect("read db bytes");

        // No .orch-project pointer, authorized matching destination -> resume text.
        let (start, config) = draft_for(&fixture, "synthetic-composer");
        let refusal = start
            .run(
                config,
                |_| panic!("a refused start must never install sessions"),
                |_| panic!("a refused start must never publish READY"),
            )
            .await
            .expect_err("unfinished import must refuse with resume guidance");

        assert_eq!(refusal.exit_code(), orch_proto::error::exit::GENERAL);
        assert!(
            refusal.to_string().contains("orch import --resume"),
            "{refusal}"
        );
        fixture.assert_no_socket();
        assert_eq!(
            std::fs::read(fixture.data.join("orch.lock")).expect("lock bytes unchanged"),
            lock_before
        );
        assert_eq!(
            std::fs::read(fixture.data.join("orch.db")).expect("db bytes unchanged"),
            db_before
        );

        // Selecting a different project ID preserves missing-pointer dry-run refusal.
        let (other_start, other_config) = draft_for(&fixture, "other-project");
        let other_refusal = other_start
            .run(
                other_config,
                |_| panic!("a refused start must never install sessions"),
                |_| panic!("a refused start must never publish READY"),
            )
            .await
            .expect_err("mismatched missing-pointer destination must keep dry-run refusal");
        assert_eq!(
            other_refusal.exit_code(),
            orch_proto::error::exit::NOT_INITIALIZED
        );
        assert!(
            other_refusal.to_string().contains("orch import --dry-run"),
            "{other_refusal}"
        );
        drop(fixture.locks());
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

    #[tokio::test]
    async fn a_listener_beyond_loopback_is_announced_before_its_bind() {
        #[cfg(not(feature = "testing"))]
        use crate::test_output::capture_test_output;
        #[cfg(feature = "testing")]
        use crate::testing::capture_test_output;
        use std::os::fd::AsFd;

        if capture_test_output(
            "composition::tests::a_listener_beyond_loopback_is_announced_before_its_bind",
        ) {
            return;
        }
        // TEST-NET-1 is never a local address: that bind fails, so nothing is
        // exposed, and a warning written for it was written before the bind.
        for (address, exposed) in [("192.0.2.1:7690", true), ("127.0.0.1:0", false)] {
            let fixture = Fixture::new();
            let locks = fixture.locks();
            let mut composition = Composition::new(
                build(fixture.project.clone(), Arc::new(locks.data), false)
                    .await
                    .expect("build fixture owner"),
            );
            let listener = Listener {
                address: address.to_owned(),
                ..fixture.listener()
            };
            let saved = std::io::stderr()
                .as_fd()
                .try_clone_to_owned()
                .expect("save capture descriptor");
            let path = fixture.root().join("prepare.stderr");
            let captured = std::fs::File::create(&path).expect("private stderr capture");
            nix::unistd::dup2_stderr(&captured).expect("capture stderr");
            let prepared = composition.prepare(listener).await;
            nix::unistd::dup2_stderr(&saved).expect("restore stderr");

            assert_eq!(prepared.is_err(), exposed, "{address}");
            let output = std::fs::read_to_string(path).expect("read the captured stderr");
            let expected: Vec<String> = orch_peer::exposure_warning(address)
                .map(|warning| format!("  ⚠ {warning}"))
                .into_iter()
                .collect();
            assert_eq!(expected.len(), usize::from(exposed), "{address}");
            assert_eq!(output.lines().collect::<Vec<_>>(), expected, "{address}");
            drop(composition);
            fixture.released().await;
        }
    }

    #[tokio::test]
    async fn a_start_listens_on_the_flag_then_on_the_stored_address() {
        // Nothing binds here: only the address a start would take is read.
        for stored in [Some("192.0.2.1:7690"), None] {
            let fixture = Fixture::new();
            let locks = fixture.locks();
            let data = Arc::new(locks.data);
            if let Some(address) = stored {
                let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
                    .expect("initialize invented storage");
                open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
                    .expect("open the invented database")
                    .execute(
                        "INSERT INTO projects (project_id, id, name, status, created_at, revision)
                         VALUES (?1, ?1, 'invented P5', 'active', 0, 1)",
                        [&caller().project],
                    )
                    .expect("seed the invented project");
                let value = format!("\"{address}\"");
                storage
                    .transaction(caller(), Lane::Entities, move |unit| {
                        unit.create(Entity::Config(ConfigEntry {
                            key: "peer.listen".into(),
                            value,
                        }))
                    })
                    .await
                    .expect("store the listen address");
                storage.close().await.expect("close the seeded storage");
            }
            let owner = build(fixture.project.clone(), data, false)
                .await
                .expect("build fixture owner");
            let taken = |flag: Option<&str>| Listen::Configured {
                root: fixture.project.clone(),
                listen: flag.map(str::to_owned),
            };
            // An empty registry, then one registered remote: neither changes
            // the answer. As in 1.0, a start with nothing to listen on keeps
            // the outbound manager, so a remote added later is still dialed.
            let registry = FileRemoteStore::new(Paths::new(&fixture.project));
            for registered in [false, true] {
                if registered {
                    registry
                        .add(orch_domain::RemoteConfig {
                            alias: "invented".into(),
                            addr: "127.0.0.1:1".into(),
                            added_at: "2020-01-01T00:00:00Z".into(),
                        })
                        .await
                        .expect("register the invented remote");
                }
                assert_eq!(
                    registry.list().await.expect("read the registry").len(),
                    usize::from(registered)
                );
                for (flag, expected) in [(None, stored), (Some("127.0.0.1:0"), Some("127.0.0.1:0"))]
                {
                    match (
                        taken(flag).resolve(&owner).await.expect("resolve"),
                        expected,
                    ) {
                        (PeerTransport::Listener(listener), Some(address)) => {
                            assert_eq!(listener.address, address);
                            assert_eq!(listener.status, fixture.status());
                        }
                        (PeerTransport::DialOnly, None) => {}
                        _ => panic!("unexpected transport for {flag:?}, {stored:?}"),
                    }
                }
            }
            owner
                .stop()
                .wait()
                .await
                .as_ref()
                .expect("close the inactive native runtime");
        }
    }

    // These DraftStart cases run only in hosted CI.
    async fn seed_peer_start(
        fixture: &Fixture,
        name: Option<&str>,
        listen: Option<&str>,
    ) -> (DraftStart, ServerConfig) {
        seed_peer_start_as(fixture, None, name, listen).await
    }

    /// As `seed_peer_start`, for a project whose imported `project.name`
    /// row is `project` (absent, so the default, when `None`).
    async fn seed_peer_start_as(
        fixture: &Fixture,
        project: Option<&str>,
        name: Option<&str>,
        listen: Option<&str>,
    ) -> (DraftStart, ServerConfig) {
        std::fs::write(
            fixture.project.join(".orch-project"),
            format!("{}\n", caller().project),
        )
        .expect("the invented pointer");
        let data = Arc::new(fixture.locks().data);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
            .expect("initialize invented storage");
        let database = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open the invented database");
        database
            .execute(
                "INSERT INTO projects (project_id, id, name, status, created_at, revision)
                 VALUES (?1, ?1, 'invented P5', 'active', 0, 1)",
                [&caller().project],
            )
            .expect("seed the invented project");
        // A start refuses a database that records no project directory.
        database
            .execute(
                "INSERT INTO daemon_config(key, value, revision)
                 VALUES ('project-directory', ?1, 1)",
                [fixture.project.to_str().expect("a text project path")],
            )
            .expect("record the invented project directory");
        drop(database);
        let settings = [
            ("project.name", project),
            ("peer.name", name),
            ("peer.listen", listen),
        ]
        .into_iter()
        .filter_map(|(key, value)| value.map(|value| (key, serde_json::json!(value).to_string())))
        .collect::<Vec<_>>();
        storage
            .transaction(caller(), Lane::Entities, move |unit| {
                for (key, value) in settings {
                    unit.create(Entity::Config(ConfigEntry {
                        key: key.into(),
                        value,
                    }))?;
                }
                Ok(())
            })
            .await
            .expect("store invented peer settings");
        storage.close().await.expect("close the seeded storage");

        let (mut start, config) = draft_for(fixture, &caller().project);
        start.dispatch = Some(false);
        start.environment.base = vec![
            ("HOME".into(), fixture.project.clone().into()),
            (
                GLOBAL_CONFIG_PATH_ENV.into(),
                fixture.project.join("global.yml").into(),
            ),
        ];
        (start, config)
    }

    fn stale_peer_start_transfer(fixture: &Fixture) -> PathBuf {
        let transfers = fixture.data.join("run").join("transfers");
        std::fs::DirBuilder::new()
            .mode(0o700)
            .recursive(true)
            .create(&transfers)
            .expect("create private transfer directory");
        let stale = transfers.join("before-start.part");
        std::fs::write(&stale, b"invented abandoned transfer").expect("seed recovery evidence");
        stale
    }

    async fn ready_peer_start(
        start: DraftStart,
        config: ServerConfig,
        before_ready: impl FnOnce(Option<std::net::SocketAddr>),
    ) -> Startup {
        let control = Arc::new(StopControl::new());
        let (arrive, arrived) = oneshot::channel();
        let (proceed, proceeded) = oneshot::channel();
        *control.hooks.before_ready.lock().expect("ready hook") = Some((arrive, proceeded));
        let server = Server::joined(
            config.clone(),
            Arc::new(StopSessions {
                latch: control.clone(),
                lingers: Duration::ZERO,
                ended: Arc::new(AtomicBool::new(false)),
                reply_padding: 0,
                callers: None,
            }),
        );
        let (published, receipt) = oneshot::channel();
        let mut startup = begin_draft(
            start,
            config,
            control,
            None,
            EngineSeams::default(),
            injected().1,
            move |_, _| server,
            (
                move |dispatch| {
                    published.send(dispatch).expect("observe READY publication");
                    Ok(())
                },
                None,
            ),
        )
        .await
        .expect("begin invented startup")
        .expect("the supervisor starts");
        before_ready(
            within(arrived)
                .await
                .expect("transport reached READY boundary"),
        );
        proceed.send(()).expect("continue to READY");
        within(startup.wait_ready()).await.expect("composed READY");
        assert_eq!(
            within(receipt).await.expect("READY receipt"),
            StartupDispatch {
                enabled: false,
                reason: DispatchReason::Override
            },
        );
        startup
    }

    #[tokio::test]
    async fn a_sqlite_start_with_only_a_peer_name_reaches_ready_after_recovery() {
        let fixture = Fixture::new();
        let (mut start, config) = seed_peer_start(&fixture, None, None).await;
        let stale = stale_peer_start_transfer(&fixture);
        assert!(saved_row(&fixture).is_none());
        start.peer_name = Some("standalone".into());
        let mut startup = ready_peer_start(start, config, |address| {
            assert!(
                address.is_none(),
                "standalone startup did not bind a peer listener"
            );
            assert!(
                !stale.exists(),
                "recovery removed stale scratch before READY"
            );
        })
        .await;
        assert!(
            !fixture.status().exists(),
            "there is no listener publication"
        );
        startup.request_stop(Instant::now());
        assert_clean(within(startup.wait_stopped()).await);
        fixture.released().await;
        assert_eq!(saved_row(&fixture).as_deref(), Some("off:1"));
    }

    #[tokio::test]
    async fn a_sqlite_dial_only_start_sends_the_effective_name_in_hello() {
        for (flag, expected) in [(Some("flag-name"), "flag-name"), (None, "stored-name")] {
            let fixture = Fixture::new();
            let (mut start, config) = seed_peer_start(&fixture, Some("stored-name"), None).await;
            let remote = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind only the invented remote");
            FileRemoteStore::new(Paths::new(&fixture.project))
                .add(orch_domain::RemoteConfig {
                    alias: "invented".into(),
                    addr: remote.local_addr().expect("remote address").to_string(),
                    added_at: "2020-01-01T00:00:00Z".into(),
                })
                .await
                .expect("register the invented remote");
            start.peer_name = flag.map(str::to_owned);
            let mut startup = ready_peer_start(start, config, |address| {
                assert!(address.is_none(), "the daemon has no peer listener");
            })
            .await;
            let (socket, _) = within(remote.accept())
                .await
                .expect("accept the outbound dial");
            let mut reader = BufReader::new(socket);
            let hello = within(orch_peer::codec::read_frame(&mut reader))
                .await
                .expect("decode the outgoing peer hello");
            assert!(
                matches!(&hello, Some(orch_peer::protocol::Frame::Hello { name, .. }) if name == expected),
                "{hello:?}"
            );
            assert!(!fixture.status().exists());
            startup.request_stop(Instant::now());
            assert_clean(within(startup.wait_stopped()).await);
            fixture.released().await;
        }
    }

    #[tokio::test]
    async fn a_sqlite_start_refuses_invalid_peer_names_and_stored_listeners() {
        for (name, listen, code, diagnostic) in [
            (
                Some("bad@name"),
                None,
                orch_proto::error::exit::INVALID_ARGUMENTS,
                "Invalid native peer identity",
            ),
            (
                Some(""),
                Some("127.0.0.1:0"),
                orch_proto::error::exit::INVALID_ARGUMENTS,
                "Invalid native peer identity",
            ),
            (
                Some("valid-name"),
                Some("127.0.0.1:bad-port"),
                orch_proto::error::exit::GENERAL,
                "Listen on 127.0.0.1:bad-port:",
            ),
        ] {
            let fixture = Fixture::new();
            let (mut start, config) = seed_peer_start(&fixture, None, listen).await;
            start.peer_name = name.map(str::to_owned);
            let refusal = within(start.run(
                config,
                |_| panic!("an invalid peer start must never install sessions"),
                |_| panic!("an invalid peer start must never publish READY"),
            ))
            .await
            .expect_err("invalid peer settings refuse startup");
            assert_eq!(refusal.exit_code(), code, "{refusal}");
            assert!(refusal.to_string().starts_with(diagnostic), "{refusal}");
            assert!(!fixture.status().exists());
            fixture.released().await;
        }
    }

    #[tokio::test]
    async fn a_sqlite_start_hands_its_listen_flag_to_the_transport() {
        #[cfg(not(feature = "testing"))]
        use crate::test_output::capture_test_output;
        #[cfg(feature = "testing")]
        use crate::testing::capture_test_output;
        use std::os::fd::AsFd;

        if capture_test_output(
            "composition::tests::a_sqlite_start_hands_its_listen_flag_to_the_transport",
        ) {
            return;
        }
        let fixture = Fixture::new();
        let (mut start, config) = seed_peer_start(&fixture, None, Some("127.0.0.1:0")).await;
        let stale = stale_peer_start_transfer(&fixture);
        assert!(saved_row(&fixture).is_none());
        // The explicit TEST-NET-1 address wins over the bindable stored address.
        let address = "192.0.2.1:7690";
        start.listen = Some(address.into());
        let saved = std::io::stderr()
            .as_fd()
            .try_clone_to_owned()
            .expect("save capture descriptor");
        let path = fixture.root().join("start.stderr");
        let captured = std::fs::File::create(&path).expect("private stderr capture");
        nix::unistd::dup2_stderr(&captured).expect("capture stderr");
        let ended = start
            .run(
                config,
                |_| panic!("a failed bind must never install sessions"),
                |_| panic!("a failed bind must never publish READY"),
            )
            .await;
        nix::unistd::dup2_stderr(&saved).expect("restore stderr");

        let refusal = ended.expect_err("an address that cannot be bound fails the start");
        let bind_error = std::io::Error::from_raw_os_error(nix::errno::Errno::EADDRNOTAVAIL as i32);
        assert_eq!(refusal.exit_code(), orch_proto::error::exit::GENERAL);
        assert_eq!(
            refusal.to_string(),
            format!("Listen on {address}: {bind_error}")
        );
        let output = std::fs::read_to_string(path).expect("read the captured stderr");
        let warning = orch_peer::exposure_warning(address).expect("exposed");
        assert_eq!(
            output
                .lines()
                .filter(|line| line.contains(&warning))
                .count(),
            1,
            "{output}"
        );
        fixture.released().await;
        assert!(!fixture.status().exists());
        assert!(
            !stale.exists(),
            "startup recovery persists after the bind refusal"
        );
        assert_eq!(saved_row(&fixture).as_deref(), Some("off:1"));
    }

    #[tokio::test]
    async fn a_sqlite_start_with_a_stored_loopback_listener_is_quiet() {
        #[cfg(not(feature = "testing"))]
        use crate::test_output::capture_test_output;
        #[cfg(feature = "testing")]
        use crate::testing::capture_test_output;
        use std::os::fd::AsFd;

        if capture_test_output(
            "composition::tests::a_sqlite_start_with_a_stored_loopback_listener_is_quiet",
        ) {
            return;
        }
        let fixture = Fixture::new();
        let (start, config) = seed_peer_start(&fixture, None, Some("127.0.0.1:0")).await;
        let saved = std::io::stderr()
            .as_fd()
            .try_clone_to_owned()
            .expect("save capture descriptor");
        let path = fixture.root().join("loopback.stderr");
        let captured = std::fs::File::create(&path).expect("private stderr capture");
        nix::unistd::dup2_stderr(&captured).expect("capture stderr");
        let mut startup = ready_peer_start(start, config, |address| {
            let address = address.expect("the stored listener was prepared");
            assert!(address.ip().is_loopback(), "{address}");
            assert_ne!(address.port(), 0);
        })
        .await;
        fixture.listener_published().await;
        nix::unistd::dup2_stderr(&saved).expect("restore stderr");
        let output = std::fs::read_to_string(path).expect("read the captured stderr");
        assert!(output.is_empty(), "{output}");
        startup.request_stop(Instant::now());
        assert_clean(within(startup.wait_stopped()).await);
        fixture.released().await;
        assert!(!fixture.status().exists());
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
            let start = watched(&fixture, move |_| {
                builder.store(true, Ordering::SeqCst);
                async { Err(Error::other("no build was admitted")) }
            });
            // The current-thread supervisor has not run yet.
            let (driver, waiter) = raise(source, start.startup, &start.signal);
            assert!(
                joined(driver).await.expect("nothing to settle").is_none(),
                "{source:?}"
            );
            assert!(!called.load(Ordering::SeqCst), "{source:?}");
            assert_eq!(start.published.load(Ordering::SeqCst), 0, "{source:?}");
            let reason = match source {
                Source::Signal => {
                    assert!(
                        !fixture
                            .root()
                            .join("run")
                            .try_exists()
                            .expect("inspect the socket directory"),
                        "an already pending signal must prevent even socket preparation"
                    );
                    "before binding"
                }
                Source::Owner | Source::Waiter | Source::Loss => "before build",
            };
            assert_refused(waiter, reason).await;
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
    async fn native_detach_does_not_confirm_after_automatic_start_fails() {
        use std::io::Write as _;
        use std::os::unix::net::UnixStream;
        use tokio::io::BufReader;

        let fixture = Fixture::with_legacy_lock_file();
        let socket = fixture.socket();
        let (reader, writer) = UnixStream::pair().expect("invented readiness channel");
        reader
            .set_nonblocking(true)
            .expect("async readiness reader");
        let reader = tokio::net::UnixStream::from_std(reader).expect("watch readiness");
        let mut announcement = writer.try_clone().expect("same readiness channel");
        let (announced, observed) = oneshot::channel();
        let startup = late_failure_start(
            &fixture,
            move |dispatch| {
                assert!(!dispatch.enabled, "the empty fixture starts off");
                writeln!(announcement, "listening {}", socket.display()).expect("write listening");
                writeln!(announcement, "dispatch off ({})", dispatch.reason.as_str())
                    .expect("write dispatch");
                announced.send(()).expect("observe both lines");
            },
            Box::new(move |dispatch| crate::detach::confirm_native(writer, dispatch.enabled)),
        );
        let result = tokio::spawn(finish_start(startup));
        within(observed)
            .await
            .expect("both announcement lines were written");
        let error = within(result)
            .await
            .expect("startup task returned")
            .expect_err("automatic startup failed after announcement");
        assert!(
            error
                .to_string()
                .contains("start native automatic dispatch"),
            "{error}"
        );
        assert_ne!(error.exit_code(), 0);
        let mut announced = false;
        assert!(
            within(crate::detach::native_ready(
                BufReader::new(reader),
                &mut announced
            ))
            .await
            .is_none()
        );
        assert!(announced, "the parent consumed both announcements");
        assert_start_cleaned_up(&fixture).await;
    }

    #[tokio::test]
    async fn stop_before_terminal_confirmation_prevents_the_write() {
        let fixture = Fixture::with_legacy_lock_file();
        let control = Arc::new(StopControl::new());
        let (announced, reached) = oneshot::channel();
        let (release, paused) = std::sync::mpsc::channel();
        let mut startup = confirmation_start(
            &fixture,
            Arc::clone(&control),
            move |_| {
                announced.send(()).expect("watch the open announcement");
                paused
                    .recv_timeout(PROOF_BOUND)
                    .expect("release announcement");
                Ok(())
            },
            Box::new(|_| panic!("Stop won before the terminal write")),
        );
        within(reached).await.expect("announcement began");
        assert!(fixture.data.join("run/daemon.json").exists());
        fixture.assert_held();
        assert!(matches!(
            LegacyGuard::acquire(&Paths::new(&fixture.project).root()),
            Err(DataDirError::LegacyHeld)
        ));
        startup.request_stop(Instant::now());
        release.send(()).expect("finish announcement");
        within(startup.wait_ready())
            .await
            .expect_err("no terminal success");
        assert_clean(within(startup.wait_stopped()).await);
        assert_start_cleaned_up(&fixture).await;
    }

    #[tokio::test]
    async fn terminal_confirmation_precedes_stop_and_holds_both_locks() {
        let fixture = Fixture::with_legacy_lock_file();
        let control = Arc::new(StopControl::new());
        let writing = Arc::clone(&control);
        let data = fixture.data.clone();
        let holder = fixture.holder.clone();
        let legacy = Paths::new(&fixture.project).root().to_owned();
        let (entered, confirming) = oneshot::channel();
        let (release, paused) = std::sync::mpsc::channel();
        let mut startup = confirmation_start(
            &fixture,
            Arc::clone(&control),
            |_| Ok(()),
            Box::new(move |_| {
                assert!(writing.publishing.load(Ordering::SeqCst));
                assert!(writing.t0().is_none());
                assert!(matches!(
                    DataDir::acquire(&data, &holder),
                    Err(DataDirError::Held(_))
                ));
                assert!(matches!(
                    LegacyGuard::acquire(&legacy),
                    Err(DataDirError::LegacyHeld)
                ));
                entered.send(()).expect("confirm while publication is held");
                paused
                    .recv_timeout(PROOF_BOUND)
                    .expect("finish the terminal write");
                Ok(())
            }),
        );
        within(confirming).await.expect("terminal writer entered");
        let stopping = Arc::clone(&control);
        let stop = tokio::task::spawn_blocking(move || stopping.admit(Instant::now()));
        within(control.admitted()).await;
        assert!(matches!(
            startup.ready.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert!(fixture.data.join("run/daemon.json").exists());
        fixture.assert_held();
        assert!(matches!(
            LegacyGuard::acquire(&Paths::new(&fixture.project).root()),
            Err(DataDirError::LegacyHeld)
        ));
        assert!(!stop.is_finished(), "locked Stop waits for confirmation");
        release.send(()).expect("finish terminal confirmation");
        within(startup.wait_ready())
            .await
            .expect("confirmation won before Stop");
        within(stop).await.expect("the Stop step finished");
        assert_clean(within(startup.wait_stopped()).await);
        assert_start_cleaned_up(&fixture).await;
    }

    #[test]
    fn terminal_confirmation_rejects_a_live_latch_mismatch() {
        let control = StopControl::new();
        let error = Bound::hand_over(
            &control,
            (None, None),
            StartupDispatch {
                enabled: true,
                reason: DispatchReason::Override,
            },
            || panic!("a mismatched latch must not write confirmation"),
        )
        .expect_err("the live latch is closed");
        assert!(
            error
                .to_string()
                .contains("dispatch setting did not take effect")
        );
    }

    #[tokio::test]
    async fn failed_terminal_write_shuts_down_before_ready() {
        let fixture = Fixture::with_legacy_lock_file();
        let (reader, writer) = std::io::pipe().expect("invented readiness pipe");
        drop(reader);
        let startup = confirmation_start(
            &fixture,
            Arc::new(StopControl::new()),
            |_| Ok(()),
            Box::new(move |dispatch| crate::detach::confirm_native(writer, dispatch.enabled)),
        );
        let error = within(finish_start(startup))
            .await
            .expect_err("a broken readiness pipe fails startup");
        assert_ne!(error.exit_code(), 0);
        assert!(
            error
                .to_string()
                .contains("write native dispatch confirmation")
        );
        assert_start_cleaned_up(&fixture).await;
    }

    // Re-execute the test harness as a parent and its owned detached child.
    // Only this cfg(test) fixture can occupy the second automatic-start slot.
    #[tokio::test]
    async fn detached_parent_exits_nonzero_after_announced_start_failure() {
        use std::io::Write as _;
        use std::process::Stdio;

        const ROLE: &str = "P15_READINESS_FIXTURE";
        const EXACT: &str =
            "composition::tests::detached_parent_exits_nonzero_after_announced_start_failure";
        fn process(role: &str, root: &Path) -> tokio::process::Command {
            let executable = std::env::current_exe().expect("locate test executable");
            let mut command = crate::detach::detached_command(executable);
            command
                .args(["--exact", EXACT, "--nocapture"])
                .env_clear()
                .env(ROLE, role)
                .env("HOME", root)
                .env("TMPDIR", root)
                .current_dir(root)
                .kill_on_drop(true);
            command
        }

        match std::env::var(ROLE).as_deref() {
            Ok("parent") => {
                let root = tempfile::tempdir().expect("private detached parent directory");
                std::fs::create_dir(root.path().join(".orchestry")).expect("private log directory");
                let log = crate::detach::open_log(root.path()).expect("open the parent's log");
                let child = process("child", root.path())
                    .stderr(Stdio::from(log.try_clone().expect("share the log")))
                    .spawn()
                    .expect("spawn the owned detached child");
                let exit = within(crate::detach::wait_detached(
                    child,
                    log,
                    0,
                    root.path(),
                    true,
                ))
                .await
                .expect("the detached parent translates the startup failure");
                assert!(!exit.clean);
                root.close().expect("remove the parent's private directory");
                std::process::exit(exit.code);
            }
            Ok("child") => {
                crate::detach::enter_own_session().expect("real detached session");
                let fixture = Fixture::with_legacy_lock_file();
                let log = crate::detach::DetachedLog::capture(&fixture.project)
                    .expect("capture child log");
                let socket = fixture.socket();
                let startup = late_failure_start(
                    &fixture,
                    move |dispatch| {
                        let mut out = std::io::stdout().lock();
                        writeln!(out, "\nlistening {}", socket.display()).expect("announce socket");
                        writeln!(out, "dispatch off ({})", dispatch.reason.as_str())
                            .expect("announce dispatch");
                        out.flush().expect("flush both announcements");
                    },
                    Box::new(|dispatch| {
                        crate::detach::confirm_native(std::io::stdout(), dispatch.enabled)
                    }),
                );
                let error = within(finish_start(startup))
                    .await
                    .expect_err("late start failure");
                assert!(
                    error
                        .to_string()
                        .contains("start native automatic dispatch")
                );
                assert_start_cleaned_up(&fixture).await;
                eprintln!(
                    "{}\n{error}\nlate failure cleanup observed",
                    "x".repeat(8 * 1024)
                );
                drop(log);
                drop(fixture);
                std::process::exit(error.exit_code());
            }
            _ => {}
        }

        let root = tempfile::tempdir().expect("private harness directory");
        let output = within(
            process("parent", root.path())
                .stderr(Stdio::piped())
                .output(),
        )
        .await
        .expect("collect the detached parent's actual process exit");
        assert_eq!(output.status.code(), Some(orch_proto::error::exit::GENERAL));
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            !stdout.lines().any(|line| {
                line.starts_with("listening ")
                    || line.starts_with("dispatch ")
                    || line.starts_with("log ")
            }),
            "{stdout}"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("missing or invalid native dispatch confirmation"),
            "{stderr}"
        );
        assert!(
            stderr.contains("start native automatic dispatch"),
            "{stderr}"
        );
        assert!(stderr.contains("late failure cleanup observed"), "{stderr}");
        assert!(
            output.stderr.len() < 4 * 1024 + 512,
            "bounded log tail and diagnostic"
        );
    }

    fn late_failure_start(
        fixture: &Fixture,
        announce: impl FnOnce(StartupDispatch) + Send + 'static,
        confirm: Confirm,
    ) -> Startup {
        let control = Arc::new(StopControl {
            automatic: true,
            ..StopControl::new()
        });
        let (installed, handle) = std::sync::mpsc::channel();
        *control.hooks.with_owner.lock().expect("owner hook") = Some(Box::new(move |owner| {
            assert!(installed.send(owner.joined_request_handle()).is_ok());
        }));
        let record = fixture.data.join("run/daemon.json");
        confirmation_start(
            fixture,
            control,
            move |dispatch| {
                assert!(record.exists(), "discovery published before announcement");
                announce(dispatch);
                // Occupy the loop's one start slot after both announcements.
                handle
                    .try_recv()
                    .expect("the installed runtime")
                    .start_automatic()
                    .expect("occupy the automatic loop");
                Ok(())
            },
            confirm,
        )
    }

    fn confirmation_start(
        fixture: &Fixture,
        control: Arc<StopControl>,
        announce: impl FnOnce(StartupDispatch) -> Result<()> + Send + 'static,
        confirm: Confirm,
    ) -> Startup {
        let project = fixture.project.clone();
        *control.record.lock().expect("record") = Some(fixture_record(fixture));
        Startup::begin_with_disk(
            control,
            fixture.locks(),
            (Some(Listen::At(fixture.listener())), fixture.front()),
            Arc::new(AmpleDisk),
            injected().1,
            (announce, Some(confirm)),
            move |data, _events| build(project, data, false),
        )
    }

    async fn assert_start_cleaned_up(fixture: &Fixture) {
        fixture.assert_no_socket();
        assert!(!fixture.data.join("run/daemon.json").exists());
        fixture.released().await;
        drop(fixture.locks()); // Reacquire both locks.
    }

    /// A start that publishes an invented discovery record.
    fn begin_recording(
        fixture: &Fixture,
        publish: impl FnOnce(StartupDispatch) -> Result<()> + Send + 'static,
    ) -> Startup {
        begin_faulted(fixture, RecordFaults::default(), publish)
    }

    fn fixture_record(fixture: &Fixture) -> DaemonRecord {
        let wire = |path: &Path| WirePath::new(path).expect("an invented path");
        let id = |text: &str| crate::lifecycle::bounded_id(text).expect("an invented id");
        DaemonRecord {
            schema: DISCOVERY_SCHEMA,
            project_root: wire(&fixture.project),
            project_id: ProjectId { dev: 7, ino: 11 },
            socket: wire(&fixture.socket()),
            pid: std::process::id(),
            binary: orch_proto::bounded::BoundedString::new("fixture").expect("short"),
            protocol: orch_proto::v3::PROTOCOL,
            executable: wire(&fixture.project.join("inert-image")),
            started_at: id("2026-01-01T00:00:00Z"),
            instance: id("daemon_fixture"),
        }
    }

    fn begin_faulted(
        fixture: &Fixture,
        faults: RecordFaults,
        publish: impl FnOnce(StartupDispatch) -> Result<()> + Send + 'static,
    ) -> Startup {
        let control = Arc::new(StopControl::new());
        *control.hooks.record() = faults;
        *control.record.lock().expect("record") = Some(fixture_record(fixture));
        let project = fixture.project.clone();
        Startup::begin(
            control,
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            injected().1,
            publish,
            move |data| build(project, data, false),
        )
    }

    #[tokio::test]
    async fn ready_follows_the_record_and_stop_takes_it_back() {
        let fixture = Fixture::new();
        let record = fixture.data.join("run/daemon.json");
        let seen = record.clone();
        let mut startup = begin_recording(&fixture, move |_| {
            assert!(seen.exists(), "announced before the record was published");
            Ok(())
        });
        within(startup.wait_ready()).await.expect("READY");
        assert!(record.exists());
        startup.request_stop(Instant::now());
        assert_clean(within(startup.wait_stopped()).await);
        assert!(!record.exists(), "a stop leaves no record");
        fixture.assert_no_socket();
        fixture.released().await;
    }

    #[tokio::test]
    async fn stop_against_a_held_publication_leaves_no_record() {
        let fixture = Fixture::new();
        let record = fixture.data.join("run/daemon.json");
        let (entered, entry) = oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel::<()>();
        let mut startup = begin_recording(&fixture, move |_| {
            entered.send(()).expect("report the publication");
            let _ = blocked.recv_timeout(STOP_BOUND + PROOF_BOUND);
            Ok(())
        });
        within(entry).await.expect("publication began");
        assert!(record.exists(), "the rename precedes the announcement");
        startup.request_stop(Instant::now());
        assert_clean(within(startup.wait_stopped()).await);
        assert!(!record.exists(), "removed while the announcement is held");
        fixture.assert_no_socket();
        fixture.assert_held();
        release.send(()).expect("the publication is still blocked");
        fixture.released().await;
    }

    /// The names in `run/` of the invented data directory.
    fn run_names(fixture: &Fixture) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(fixture.data.join("run"))
            .expect("list run/")
            .map(|entry| {
                let name = entry.expect("an entry of run/").file_name();
                name.to_string_lossy().into_owned()
            })
            .collect();
        names.sort();
        names
    }

    #[tokio::test]
    async fn bounded_stop_discards_only_its_stage_while_sync_is_held() {
        for replaced in [false, true] {
            let fixture = Fixture::new();
            let data = Arc::new(fixture.locks().data);
            let run = fixture.data.join("run");
            let visible = run.join("daemon.json");
            let mut previous = RecordStage::create(&data).expect("stage a prior record");
            let mut record = fixture_record(&fixture);
            record.instance = crate::lifecycle::bounded_id("daemon_prior").expect("fixture id");
            discovery::write_stage(&previous.writer(), &record, std::fs::File::sync_all)
                .expect("sync the prior record");
            let _previous = previous.publish().expect("publish the prior record");
            let prior = std::fs::read(&visible).expect("read the prior record");

            let stage = RecordStage::create(&data).expect("stage the new record");
            let path = run.join(
                run_names(&fixture)
                    .into_iter()
                    .find(|name| name.ends_with(".tmp"))
                    .expect("find the new stage"),
            );
            let writer = stage.writer();
            let mut endpoint = Endpoint::bound(&fixture.socket(), 0, 0);
            endpoint.retain_stage(stage);
            let control = Arc::new(StopControl::new());
            let (entered, entry) = oneshot::channel();
            let (release, blocked) = std::sync::mpsc::channel::<()>();
            control.hooks.record().before_sync = Some(Box::new(move || {
                entered.send(()).expect("the writer reached sync");
                let _ = blocked.recv_timeout(PROOF_BOUND);
            }));
            let mut bound = Bound {
                control: control.clone(),
                intake: None,
                endpoint: Arc::new(endpoint),
                record: Some((writer, fixture_record(&fixture))),
                serve: None,
                server: None,
                runtime_handed_off: false,
                witness: super::Witness::start(data.identity_witness(), &control),
                custody: Custody::new(data),
            };
            control.publishing.store(true, Ordering::SeqCst);
            let (signal, mut signals) = injected();
            let announced = Arc::new(AtomicBool::new(false));
            let announce = announced.clone();
            let publish = bound.publication(move || {
                announce.store(true, Ordering::SeqCst);
                Ok(())
            });
            let writing = control.clone();
            let stopped = tokio::spawn(async move {
                let result = publish_ready(&writing, &bound.custody, &mut signals, publish).await;
                (result, bound.finish(false).await)
            });
            within(entry).await.expect("sync is held");
            assert!(path.exists(), "the stage exists before Stop");
            if replaced {
                std::fs::remove_file(&path).expect("clear the original name");
                std::fs::write(&path, b"replacement").expect("place a different inode");
            }
            signal.send(()).expect("stop the publication");
            let (publication, removal) = within(stopped).await.expect("bounded stop ended");
            assert!(
                publication
                    .expect_err("publication did not finish")
                    .to_string()
                    .contains("stopped while publishing READY")
            );
            assert!(
                control.publishing.load(Ordering::SeqCst),
                "sync is still held"
            );
            if replaced {
                assert!(
                    removal
                        .expect_err("report cleanup failure")
                        .contains("stage was replaced")
                );
                assert_eq!(
                    std::fs::read(&path).expect("retain replacement"),
                    b"replacement"
                );
            } else {
                removal.expect("clean stop");
                assert!(
                    !path.exists(),
                    "stop unlinks the stage before the writer returns"
                );
            }
            assert_eq!(std::fs::read(&visible).expect("retain prior record"), prior);

            release.send(()).expect("release the held sync");
            within(async {
                while control.publishing.load(Ordering::SeqCst) {
                    sleep(POLL).await;
                }
            })
            .await;
            assert!(
                !announced.load(Ordering::SeqCst),
                "late writer cannot announce"
            );
            assert_eq!(path.exists(), replaced);
            assert_eq!(std::fs::read(&visible).expect("retain prior record"), prior);
        }
    }

    fn set_mode(path: &Path, mode: u32) {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
            .expect("set the mode of an invented directory");
    }

    /// A start whose publication fails: not READY, a failed start, a clean
    /// stop, nothing left and both locks free. Answers the READY error.
    async fn publication_failure(fixture: &Fixture, faults: RecordFaults) -> String {
        let mut startup = begin_faulted(fixture, faults, |_| panic!("nothing may be announced"));
        let error = within(startup.wait_ready())
            .await
            .expect_err("READY was not published")
            .to_string();
        assert!(startup.control.start_failed.load(Ordering::SeqCst));
        // No source of its own: the failure admits the stop.
        assert_clean(within(startup.wait_stopped()).await);
        fixture.assert_no_socket();
        fixture.released().await;
        error
    }

    #[tokio::test]
    async fn a_directory_at_the_record_is_not_ready() {
        let fixture = Fixture::new();
        // Refused by the check ahead of the rename.
        drop(fixture.locks());
        let record = fixture.data.join("run/daemon.json");
        std::fs::create_dir(&record).expect("block the record name");
        publication_failure(&fixture, RecordFaults::default()).await;
        assert!(record.is_dir(), "what is not ours is left alone");
        assert_eq!(run_names(&fixture), ["daemon.json"], "no stage is left");
    }

    #[tokio::test]
    async fn a_failed_stage_creation_is_not_ready() {
        let fixture = Fixture::new();
        drop(fixture.locks());
        let run = fixture.data.join("run");
        let closed = run.clone();
        let faults = RecordFaults {
            before_stage: Some(Box::new(move || set_mode(&closed, 0o500))),
            ..RecordFaults::default()
        };
        let mut startup = begin_faulted(&fixture, faults, |_| panic!("nothing may be announced"));
        let error = within(startup.wait_ready())
            .await
            .expect_err("no stage, no READY")
            .to_string();
        set_mode(&run, 0o700);
        assert!(error.contains("native run/daemon.json"), "{error}");
        startup.request_stop(Instant::now());
        let outcome = within(startup.wait_stopped()).await;
        assert!(matches!(outcome, Err(StopFailure::Build(_))), "{outcome:?}");
        fixture.assert_no_socket();
        assert!(run_names(&fixture).is_empty());
        fixture.released().await;
    }

    #[tokio::test]
    async fn a_failed_record_write_is_not_ready() {
        let fixture = Fixture::new();
        let full = std::fs::OpenOptions::new()
            .write(true)
            .open("/dev/full")
            .expect("open the full device");
        let faults = RecordFaults {
            write_to: Some(full),
            ..RecordFaults::default()
        };
        let error = publication_failure(&fixture, faults).await;
        assert!(error.contains("write discovery stage"), "{error}");
        assert!(run_names(&fixture).is_empty());
    }

    #[tokio::test]
    async fn a_failed_record_sync_is_not_ready() {
        let fixture = Fixture::new();
        let faults = RecordFaults {
            fail_sync: true,
            ..RecordFaults::default()
        };
        let error = publication_failure(&fixture, faults).await;
        assert!(error.contains("invented sync failure"), "{error}");
        assert!(run_names(&fixture).is_empty());
    }

    #[tokio::test]
    async fn a_failed_record_rename_is_not_ready() {
        let fixture = Fixture::new();
        let record = fixture.data.join("run/daemon.json");
        let blocked = record.clone();
        // The checks have passed: the rename itself meets the directory.
        let faults = RecordFaults {
            at_rename: Some(Box::new(move || {
                std::fs::create_dir(blocked).expect("block the record name");
            })),
            ..RecordFaults::default()
        };
        let error = publication_failure(&fixture, faults).await;
        assert!(error.contains("native run/daemon.json"), "{error}");
        assert!(record.is_dir());
        assert_eq!(run_names(&fixture), ["daemon.json"], "no stage is left");
    }

    #[tokio::test]
    async fn a_stop_ahead_of_the_rename_withholds_the_record() {
        let fixture = Fixture::with_legacy_lock_file();
        let legacy_before = fixture.legacy_lock();
        let (entered, entry) = oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel::<()>();
        let faults = RecordFaults {
            before_publish: Some(Box::new(move || {
                entered.send(()).expect("report the publication");
                let _ = blocked.recv_timeout(STOP_BOUND + PROOF_BOUND);
            })),
            ..RecordFaults::default()
        };
        let mut startup = begin_faulted(&fixture, faults, |_| panic!("nothing may be announced"));
        within(entry).await.expect("the stage is written");
        startup.request_stop(Instant::now());
        assert_clean(within(startup.wait_stopped()).await);
        fixture.assert_no_socket();
        fixture.assert_held();
        // The held worker keeps the 1.0 lock as well as the native one.
        fixture.assert_both_held(&legacy_before).await;
        release.send(()).expect("the publication is still blocked");
        fixture.released().await;
        assert_eq!(fixture.legacy_lock(), legacy_before);
        contend(&fixture.project, "legacy-free").await;
        contend(fixture.root(), "native-free").await;
        assert!(
            run_names(&fixture).is_empty(),
            "no record and no stage after the worker ended"
        );
    }

    #[tokio::test]
    async fn a_failed_record_removal_makes_the_stop_unclean() {
        let fixture = Fixture::new();
        let run = fixture.data.join("run");
        let mut startup = begin_recording(&fixture, |_| Ok(()));
        within(startup.wait_ready()).await.expect("READY");
        set_mode(&run, 0o500);
        startup.request_stop(Instant::now());
        let outcome = within(startup.wait_stopped()).await;
        set_mode(&run, 0o700);
        assert!(
            matches!(outcome, Err(StopFailure::Endpoint(left)) if left.contains("daemon.json")),
            "{outcome:?}"
        );
        // The socket is tried whatever becomes of the record.
        fixture.assert_no_socket();
        assert_eq!(run_names(&fixture), ["daemon.json"]);
        fixture.released().await;
    }

    #[test]
    fn only_a_failed_or_unclean_start_exits_with_an_error() {
        let clean: StopResult = Ok(None);
        let unclean: StopResult = Err(StopFailure::Endpoint("invented".into()));
        let not_ready = || Err(Error::other("invented"));
        assert_eq!(
            draft_exit(Ok(()), false, &clean, false).expect("an ordinary stop"),
            DaemonExit::CLEAN
        );
        assert_eq!(
            draft_exit(not_ready(), false, &clean, false).expect("a Stop"),
            DaemonExit::CLEAN
        );
        assert!(draft_exit(not_ready(), true, &clean, false).is_err());
        assert!(draft_exit(not_ready(), false, &unclean, false).is_err());
        assert!(draft_exit(Ok(()), false, &unclean, false).is_err());
    }

    /// A start that lost its data lock exits 1, however it was otherwise
    /// ending: after READY, before it, or stopped by a request meanwhile. An
    /// unclean stop is still an error, and the lock changes nothing there.
    #[test]
    fn a_start_that_lost_its_data_lock_exits_one_however_it_ends() {
        let clean: StopResult = Ok(None);
        let unclean: StopResult = Err(StopFailure::Endpoint("invented".into()));
        let not_ready = || Err(Error::other("invented"));
        let fault = DaemonExit {
            code: LOST_LOCK_EXIT,
            clean: true,
        };
        for (ready, failed) in [(Ok(()), false), (not_ready(), false), (not_ready(), true)] {
            assert_eq!(
                draft_exit(ready, failed, &clean, true).expect("a fault, not an error"),
                fault
            );
        }
        assert!(
            fault.code != DaemonExit::CLEAN.code,
            "a fault is not a request"
        );
        assert!(draft_exit(Ok(()), false, &unclean, true).is_err());
        assert!(draft_exit(not_ready(), true, &unclean, true).is_err());
    }

    /// Every run, lease and pending intent the project's database holds.
    async fn given_out(fixture: &Fixture) -> [String; 3] {
        let storage =
            SqliteStorage::open(Arc::new(fixture.locks().data), StorageOptions::default())
                .expect("open the invented database");
        let snapshot = storage.read(caller()).await.expect("read it");
        let every_run = Filter::Runs {
            task: None,
            agent: None,
            finished_since: None,
        };
        let runs = snapshot
            .list(&every_run, &PageRequest::default())
            .await
            .expect("list the runs")
            .items;
        let leases = snapshot.read_leases().await.expect("list the leases");
        let intents = snapshot
            .read_pending_intents(0, 1000)
            .await
            .expect("list the intents");
        drop(snapshot);
        storage.close().await.expect("close the invented database");
        [
            format!("{runs:?}"),
            format!("{leases:?}"),
            format!("{intents:?}"),
        ]
    }

    #[tokio::test]
    async fn a_start_and_its_stop_give_nothing_out() {
        let fixture = Fixture::new();
        let before = given_out(&fixture).await;
        fixture.released().await;
        let mut startup = begin_recording(&fixture, |_| Ok(()));
        within(startup.wait_ready()).await.expect("READY");
        startup.request_stop(Instant::now());
        assert_clean(within(startup.wait_stopped()).await);
        fixture.released().await;
        assert_eq!(given_out(&fixture).await, before);

        // The comparison sees a row of each kind, written through storage.
        fixture.released().await;
        let storage =
            SqliteStorage::open(Arc::new(fixture.locks().data), StorageOptions::default())
                .expect("open the invented database");
        storage
            .transaction(caller(), Lane::Claims, |unit| {
                unit.claim_lease(
                    &NewLease {
                        task: "tsk_invented".into(),
                        agent: "agt_invented".into(),
                        run: "run_invented".into(),
                    },
                    0,
                )?;
                unit.create(Entity::Run(Box::new(
                    serde_json::from_value(serde_json::json!({
                        "id": "run_invented", "task_id": "tsk_invented",
                        "agent_id": "agt_invented", "attempt": 1, "status": "preparing",
                        "started_at": "2026-01-01T00:00:00Z", "workspace_path": "",
                        "prompt": "invented"
                    }))
                    .expect("an invented run"),
                )))?;
                unit.add_intent(
                    &IntentPayload::WorkspaceRemove {
                        task: "tsk_invented".into(),
                    },
                    1,
                )?;
                Ok(())
            })
            .await
            .expect("write the invented rows");
        storage.close().await.expect("close the invented database");
        // `close` only borrows: the handle still keeps the directory.
        drop(storage);
        fixture.released().await;
        let after = given_out(&fixture).await;
        for (kind, (after, before)) in ["runs", "leases", "intents"]
            .into_iter()
            .zip(after.iter().zip(&before))
        {
            assert_ne!(after, before, "{kind}");
        }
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

    // These start the dormant composer over a synthetic project and exercise
    // the real JoinedHost. They are selected on hosted Linux only.
    mod joined_host {
        use super::*;
        use crate::ops::authorization::fixture_facts;
        use crate::session::intake::{CutoffTrace, trace_wait};
        use orch_core::store::{ConfigEntry, Entity};
        use orch_engine::container::OperationBoundary;
        use serde_json::{Value, json};

        struct RoomyDisk;

        #[async_trait::async_trait]
        impl DiskProbe for RoomyDisk {
            async fn space(&self, _: &Path) -> std::io::Result<FilesystemSpace> {
                Ok(FilesystemSpace {
                    available_bytes: 1 << 40,
                    total_bytes: 1 << 41,
                })
            }
        }

        fn wire_owner(fixture: &Fixture, uid: u32) -> Caller {
            Caller {
                project: fixture
                    .project
                    .to_str()
                    .expect("an invented UTF-8 root")
                    .into(),
                principal: Principal::Owner {
                    identity: format!("uid:{uid}"),
                },
            }
        }

        mod db_prune;
        mod db_query;
        mod db_reads;
        #[path = "../served_metrics.rs"]
        mod served_metrics;

        async fn start(
            fixture: &Fixture,
            control: Arc<StopControl>,
            requested: Option<bool>,
            caller_uid: u32,
        ) -> (Startup, Arc<OperationBoundary>) {
            start_with(fixture, control, requested, caller_uid, |_, _, _| {
                Box::pin(async {})
            })
            .await
        }

        /// [`start`] with one step on the built and seeded runtime, before the
        /// composer goes on to READY. The step keeps no share of the directory.
        async fn start_with(
            fixture: &Fixture,
            control: Arc<StopControl>,
            requested: Option<bool>,
            caller_uid: u32,
            setup: impl for<'a> FnOnce(
                &'a NativeRuntime,
                Arc<DataDir>,
                Caller,
            ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>
            + Send
            + 'static,
        ) -> (Startup, Arc<OperationBoundary>) {
            let boundary = Arc::new(OperationBoundary::new());
            // Make using a new or default boundary visible on the wire.
            let _ = boundary.run(true, async {}).await;
            let project = fixture.project.clone();
            let served = project.clone();
            let caller = wire_owner(fixture, caller_uid);
            let publish_boundary = Arc::clone(&boundary);
            let mut front = fixture.front().with_joined(move |stop| {
                let host =
                    fixture_facts(&served, Box::new(|| Box::pin(std::future::pending())), stop);
                Composed {
                    project: served.to_str().expect("an invented UTF-8 root").into(),
                    instance: "composer-test".into(),
                    hub: Arc::default(),
                    boundary: publish_boundary,
                    clock: Arc::new(orch_infra::clock::SystemClock),
                    host,
                }
            });
            front.dispatch = requested;
            let (published, startup_dispatch) = oneshot::channel();
            let mut startup = Startup::begin_with_disk(
                control,
                fixture.locks(),
                (Some(Listen::At(fixture.listener())), front),
                Arc::new(RoomyDisk),
                injected().1,
                (
                    move |receipt| {
                        published
                            .send(receipt)
                            .expect("the test owns the READY receipt");
                        Ok(())
                    },
                    None,
                ),
                move |data, _events| async move {
                    let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
                        .expect("initialize invented storage");
                    open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
                        .expect("open the invented database")
                        .execute(
                            "INSERT INTO projects (project_id, id, name, status, created_at, revision)
                             VALUES (?1, ?1, 'invented P6', 'active', 0, 1)",
                            [&caller.project],
                        )
                        .expect("install the invented project's row");
                    storage.close().await.expect("close fixture initialization");
                    drop(storage);
                    let step_data = Arc::clone(&data);
                    let native = build_as(project, data, caller.clone(), async { Ok(()) }).await?;
                    native
                        .write(
                            caller.clone(),
                            Box::new(|unit| {
                                unit.create(Entity::Config(ConfigEntry {
                                    key: "project.name".into(),
                                    value: json!("invented P6 project").to_string(),
                                }))?;
                                unit.create(Entity::Config(ConfigEntry {
                                    key: "defaults.agent.adapter".into(),
                                    value: json!("codex").to_string(),
                                }))?;
                                unit.create(Entity::Config(ConfigEntry {
                                    key: "defaults.agent.prompt_mode".into(),
                                    value: json!("eco").to_string(),
                                }))?;
                                Ok(())
                            }),
                        )
                        .await
                        .expect("the fixture writer answers")
                        .result
                        .expect("seed bootstrap data");
                    setup(&native, step_data, caller).await;
                    Ok(native)
                },
            );
            within(startup.wait_ready()).await.expect("composed READY");
            let receipt = within(startup_dispatch)
                .await
                .expect("the dispatch receipt");
            assert_eq!(receipt.enabled, requested.unwrap_or(true));
            (startup, boundary)
        }

        async fn ready(client: &mut (impl AsyncBufReadExt + Unpin)) {
            assert!(matches!(reply(client).await, Reply::Welcome(w) if w.compatible));
        }

        async fn send_request(
            client: &mut (impl AsyncWriteExt + Unpin),
            id: u64,
            operation: &str,
            args: Value,
        ) {
            let mut line = json!({"id": id, "req": {"op": operation, "args": args}}).to_string();
            line.push('\n');
            within(client.write_all(line.as_bytes()))
                .await
                .expect("send request");
        }

        async fn frame(client: &mut (impl AsyncBufReadExt + Unpin), id: u64) -> Value {
            let mut line = String::new();
            within(client.read_line(&mut line))
                .await
                .expect("read reply");
            let reply: Value = serde_json::from_str(&line).expect("a complete reply frame");
            assert_eq!(reply["id"], id, "{reply}");
            reply
        }

        async fn ask(
            client: &mut (impl AsyncBufReadExt + AsyncWriteExt + Unpin),
            id: u64,
            operation: &str,
            args: Value,
        ) -> Value {
            send_request(client, id, operation, args).await;
            frame(client, id).await
        }

        async fn session(fixture: &Fixture) -> Client {
            let mut session = connect(fixture, Some(joined_hello(&fixture.config()))).await;
            ready(&mut session).await;
            session
        }

        /// A composed SQLite start behind the front the production start
        /// composes, so a client's request takes the actual route. The hook
        /// observes the prepared listener address at the READY boundary.
        async fn served_peer_start(
            start: DraftStart,
            before_ready: impl FnOnce(Option<std::net::SocketAddr>),
        ) -> (Startup, ServerConfig) {
            let seams = EngineSeams::default();
            let parts = draft_front(
                &start,
                seams.clock.clone(),
                seams.ids.clone(),
                StopControl::new(),
                Server::joined,
            )
            .expect("compose the production front");
            let (arrive, arrived) = oneshot::channel();
            let (proceed, proceeded) = oneshot::channel();
            *parts.control.hooks.before_ready.lock().expect("ready hook") =
                Some((arrive, proceeded));
            let (published, receipt) = oneshot::channel();
            let mut startup = begin_draft(
                start,
                parts.config.clone(),
                parts.control,
                Some(parts.record),
                seams,
                injected().1,
                parts.serve,
                (
                    move |dispatch| {
                        published.send(dispatch).expect("observe READY publication");
                        Ok(())
                    },
                    None,
                ),
            )
            .await
            .expect("begin invented startup")
            .expect("the supervisor starts");
            before_ready(
                within(arrived)
                    .await
                    .expect("transport reached READY boundary"),
            );
            proceed.send(()).expect("continue to READY");
            within(startup.wait_ready()).await.expect("composed READY");
            assert_eq!(
                within(receipt).await.expect("READY receipt"),
                StartupDispatch {
                    enabled: false,
                    reason: DispatchReason::Override
                },
            );
            (startup, parts.config)
        }

        #[tokio::test]
        async fn owner_switch_off_and_reads_share_the_served_state() {
            let fixture = Fixture::new();
            let control = Arc::new(StopControl::new());
            let (mut startup, boundary) =
                start(&fixture, control, Some(true), fixture.config().euid).await;
            let mut client = session(&fixture).await;
            let before = ask(&mut client, 30, "daemon.status", json!({})).await;
            assert_eq!(before["ok"]["dispatch"]["dispatch_on"], true, "{before}");
            let before = ask(&mut client, 31, "ui.bootstrap", json!({})).await;
            assert_eq!(before["ok"]["dispatch_on"], true, "{before}");

            let config = fixture.config();
            let caller = WireCaller {
                kind: CallerKind::Cli,
                agent_id: None,
                pid: None,
            };
            let mut hello = Hello::session(
                root(&config),
                config.project_id,
                &caller,
                SessionMode::ReadOnly,
            );
            hello.protocol = orch_proto::v3::PROTOCOL;
            let mut read_only = connect(&fixture, Some(hello)).await;
            ready(&mut read_only).await;
            let denied = ask(
                &mut read_only,
                32,
                "dispatch.set",
                json!({"dispatch":"off"}),
            )
            .await;
            assert_eq!(denied["err"]["code"], "not_permitted", "{denied}");
            assert_eq!(denied["err"]["execution"], "not_executed", "{denied}");
            let status = ask(&mut client, 33, "daemon.status", json!({})).await;
            assert_eq!(status["ok"]["dispatch"]["dispatch_on"], true, "{status}");
            let reply = ask(&mut client, 4107, "dispatch.set", json!({"dispatch":"off"})).await;
            let idle = json!({"dispatch_on": false, "batch_active": false});
            assert_eq!(reply["ok"], idle, "{reply}");
            assert_eq!(
                reply["commit_seq"],
                boundary.current_commit_seq(),
                "{reply}"
            );
            let status = ask(&mut client, 35, "daemon.status", json!({})).await;
            let bootstrap = ask(&mut client, 36, "ui.bootstrap", json!({})).await;
            assert_eq!(status["ok"]["dispatch"], idle, "{status}");
            assert_eq!(bootstrap["ok"]["dispatch_on"], false, "{bootstrap}");
            assert_eq!(status["commit_seq"], reply["commit_seq"]);
            assert_eq!(bootstrap["commit_seq"], reply["commit_seq"]);

            drop((client, read_only));
            startup.request_stop(Instant::now());
            assert_clean(within(startup.wait_stopped()).await);
            fixture.released().await;
            assert_eq!(saved_row(&fixture).as_deref(), Some("off:2"));
        }

        /// Hosted Linux only: a composed SQLite start, a real session and one
        /// loopback dial. As in 1.0, a daemon that started with no listener,
        /// name or remote keeps its link manager, so the first remote added
        /// through `remote.add` is dialed by the same start, without a
        /// restart. The Hello carries the stored name, else the short host
        /// name as in 1.0: never the project name, which an import may bring
        /// with `@` and which is no peer name.
        #[tokio::test]
        async fn a_sqlite_start_without_peers_dials_the_first_remote_added_after_ready() {
            let fallback = orch_infra::storage::remote::default_peer_name();
            for (project, stored, expected) in [
                (None, None, fallback.clone()),
                (None, Some("stored-name"), "stored-name".to_owned()),
                (Some("team@east"), None, fallback),
            ] {
                let fixture = Fixture::new();
                let (start, _) = seed_peer_start_as(&fixture, project, stored, None).await;
                assert!(
                    !Paths::new(&fixture.project).remotes_path().exists(),
                    "no remote is registered before the start"
                );
                let remote = tokio::net::TcpListener::bind("127.0.0.1:0")
                    .await
                    .expect("bind only the invented remote");
                let (mut startup, config) = served_peer_start(start, |address| {
                    assert!(
                        address.is_none(),
                        "the unconfigured start bound no peer listener"
                    );
                })
                .await;
                assert!(!fixture.status().exists(), "no listener was published");
                let mut client = connect(&fixture, Some(joined_hello(&config))).await;
                ready(&mut client).await;
                let before = ask(&mut client, 7, "remote.list", json!({})).await;
                assert_eq!(before["ok"], json!([]), "{before}");
                // An empty registry opens nothing: the manager only reads it.
                assert!(
                    timeout(Duration::from_millis(600), remote.accept())
                        .await
                        .is_err(),
                    "a remote was dialed before one was registered"
                );
                let addr = remote
                    .local_addr()
                    .expect("invented remote address")
                    .to_string();
                let added = ask(
                    &mut client,
                    8,
                    "remote.add",
                    json!({"alias": "late", "addr": addr}),
                )
                .await;
                assert_eq!(added["ok"]["alias"], "late", "{added}");
                assert_eq!(added["ok"]["addr"], addr, "{added}");
                let listed = ask(&mut client, 9, "remote.list", json!({})).await;
                assert_eq!(listed["ok"].as_array().map(Vec::len), Some(1), "{listed}");
                // The same start dials it: no restart and still no listener.
                let (socket, _) = within(remote.accept())
                    .await
                    .expect("accept the outbound dial");
                let mut reader = BufReader::new(socket);
                let hello = within(orch_peer::codec::read_frame(&mut reader))
                    .await
                    .expect("decode the outgoing peer hello");
                // Not the frame: the fallback is the short host name, which
                // a failure message must not print.
                assert!(
                    matches!(&hello, Some(orch_peer::protocol::Frame::Hello { name, .. }) if *name == expected),
                    "the first Hello of the {project:?} round does not carry the start's name"
                );
                assert!(
                    !fixture.status().exists(),
                    "still no listener after the dial"
                );
                drop(client);
                startup.request_stop(Instant::now());
                assert_clean(within(startup.wait_stopped()).await);
                fixture.released().await;
                assert_eq!(saved_row(&fixture).as_deref(), Some("off:1"));
            }
        }

        #[tokio::test]
        async fn switch_rejects_a_session_caller_other_than_the_runtime_owner() {
            let fixture = Fixture::new();
            let control = Arc::new(StopControl::new());
            let (mut startup, _) = start(
                &fixture,
                control,
                Some(true),
                fixture.config().euid.wrapping_add(1),
            )
            .await;
            let mut client = session(&fixture).await;
            let denied = ask(&mut client, 51, "dispatch.set", json!({"dispatch":"off"})).await;
            assert_eq!(denied["err"]["code"], "not_permitted", "{denied}");
            assert_eq!(denied["err"]["execution"], "not_executed", "{denied}");
            drop(client);
            startup.request_stop(Instant::now());
            assert_clean(within(startup.wait_stopped()).await);
            fixture.released().await;
            assert_eq!(saved_row(&fixture).as_deref(), Some("on:1"));
        }

        #[tokio::test]
        async fn switch_off_reports_a_failed_save_from_the_real_host() {
            let fixture = saved_off().await;
            database(&fixture, |db| {
                db.execute(
                    "UPDATE daemon_config SET value = 'on', revision = 9223372036854775807
                     WHERE key = 'dispatch'",
                    [],
                )
                .expect("seed an exhausted dispatch revision on the invented database");
            });
            let (mut startup, _) = start(
                &fixture,
                Arc::new(StopControl::new()),
                None,
                fixture.config().euid,
            )
            .await;
            let mut client = session(&fixture).await;
            let reply = ask(&mut client, 61, "dispatch.set", json!({"dispatch":"off"})).await;
            assert_eq!(reply["err"]["code"], "general", "{reply}");
            assert_eq!(reply["err"]["execution"], "not_executed", "{reply}");
            assert_eq!(
                reply["err"]["message"],
                "Automatic starts are paused in this daemon only. The saved setting could not be changed.",
                "{reply}",
            );
            let status = ask(&mut client, 62, "daemon.status", json!({})).await;
            assert_eq!(status["ok"]["dispatch"]["dispatch_on"], false, "{status}");
            drop(client);
            startup.request_stop(Instant::now());
            let _ = within(startup.wait_stopped()).await;
            fixture.released().await;
            assert_eq!(
                saved_row(&fixture).as_deref(),
                Some("on:9223372036854775807")
            );
        }

        #[tokio::test]
        async fn disconnected_switch_caller_leaves_its_admitted_off_owed() {
            let fixture = Fixture::new();
            let control = Arc::new(StopControl::new());
            let (write, release) = held_write();
            let uid = fixture.config().euid;
            *control.hooks.after_start.lock().expect("writer hook") =
                Some((wire_owner(&fixture, uid), write));
            let (mut startup, _) = start(&fixture, control, Some(true), uid).await;
            let mut caller = session(&fixture).await;
            let mut observer = session(&fixture).await;
            let before = ask(&mut observer, 110, "daemon.status", json!({})).await;
            assert_eq!(before["ok"]["dispatch"]["dispatch_on"], true, "{before}");

            send_request(&mut caller, 111, "dispatch.set", json!({"dispatch":"off"})).await;
            within(async {
                // The live switch closes at admission while the independent
                // held transaction still prevents the saved row from changing.
                for id in 112.. {
                    let status = ask(&mut observer, id, "daemon.status", json!({})).await;
                    assert!(
                        status["ok"]["dispatch"]["dispatch_on"].is_boolean(),
                        "{status}"
                    );
                    if status["ok"]["dispatch"]["dispatch_on"] == false {
                        break;
                    }
                    sleep(POLL).await;
                }
            })
            .await;
            drop(caller);
            release
                .send(())
                .expect("let the retained save enter the writer");
            let stopped = ask(&mut observer, 112_000, "daemon.stop", json!({})).await;
            assert_eq!(stopped["ok"], json!({"clean": true}), "{stopped}");
            assert_clean(within(startup.wait_stopped()).await);
            fixture.released().await;
            assert_eq!(saved_row(&fixture).as_deref(), Some("off:2"));
        }

        #[tokio::test]
        async fn all_four_launch_routes_reach_the_served_runtime() {
            let fixture = Fixture::new();
            let launched = fixture.mark_launches();
            let (mut startup, _) = start(
                &fixture,
                Arc::new(StopControl::new()),
                Some(false),
                fixture.config().euid,
            )
            .await;
            let mut client = session(&fixture).await;
            let tick = ask(&mut client, 71, "dispatch.tick", json!({})).await;
            assert_eq!(tick["ok"], json!({"launched":[]}), "{tick}");
            let task = ask(
                &mut client,
                72,
                "dispatch.run_task",
                json!({"task_id":"tsk_fake"}),
            )
            .await;
            assert_eq!(task["err"]["code"], "conflict", "{task}");
            assert_eq!(
                task["err"]["message"], "task is not eligible for launch",
                "{task}"
            );
            let all = ask(&mut client, 73, "dispatch.run_all", json!({})).await;
            assert_eq!(all["ok"], json!({"tasks":[], "exit_code":0}), "{all}");
            let batch = ask(&mut client, 74, "dispatch.until_terminal", json!({})).await;
            assert_eq!(batch["ok"], "all_done", "{batch}");
            assert!(!launched.try_exists().expect("read the fake launch marker"));
            drop(client);
            startup.request_stop(Instant::now());
            assert_clean(within(startup.wait_stopped()).await);
            fixture.released().await;
        }

        #[tokio::test]
        async fn two_owner_sessions_get_one_stop_outcome_under_both_locks() {
            let fixture = Fixture::with_legacy_lock_file();
            let legacy_before = fixture.legacy_lock();
            let control = Arc::new(StopControl::new());
            let (draining, allow_drain) = arm(&control.hooks.before_session_drain);
            let (outcome, allow_finish) = arm(&control.hooks.after_outcome);
            let (mut startup, _) = start(
                &fixture,
                control.clone(),
                Some(false),
                fixture.config().euid,
            )
            .await;
            let mut first = session(&fixture).await;
            let mut second = session(&fixture).await;
            let mut lost = session(&fixture).await;
            let mut switch = session(&fixture).await;
            send_request(&mut lost, 81, "daemon.stop", json!({})).await;
            within(draining)
                .await
                .expect("Stop is sealed before session drain");
            drop(lost);
            send_request(&mut first, 82, "daemon.stop", json!({})).await;
            send_request(&mut second, 83, "daemon.stop", json!({})).await;
            within(async {
                while control.observers.later.receiver_count() < 2 {
                    sleep(POLL).await;
                }
            })
            .await;

            let refused = ask(&mut switch, 84, "dispatch.set", json!({"dispatch":"off"})).await;
            assert_eq!(refused["err"]["code"], "shutting_down", "{refused}");
            assert_eq!(refused["err"]["execution"], "not_executed", "{refused}");
            allow_drain.send(()).expect("allow the driver to drain");
            within(outcome).await.expect("the one outcome is published");
            assert_eq!(frame(&mut first, 82).await["ok"], json!({"clean": true}));
            assert_eq!(frame(&mut second, 83).await["ok"], json!({"clean": true}));
            fixture.assert_both_held(&legacy_before).await;
            assert_eq!(control.hooks.seals.lock().expect("seal record").len(), 1);
            allow_finish.send(()).expect("allow the driver to finish");
            assert_clean(within(startup.wait_stopped()).await);
            fixture.released().await;
        }

        #[tokio::test]
        async fn an_incomplete_stop_through_the_owner_session_is_unknown() {
            let fixture = Fixture::with_legacy_lock_file();
            let control = Arc::new(StopControl::new());
            let (blocked, release) = held_removal(&control);
            let (mut startup, _) =
                start(&fixture, control, Some(false), fixture.config().euid).await;
            let mut client = session(&fixture).await;
            send_request(&mut client, 91, "daemon.stop", json!({})).await;
            within(blocked).await.expect("socket removal is held");
            let reply = frame(&mut client, 91).await;
            assert_eq!(reply["err"]["code"], "general", "{reply}");
            assert_eq!(reply["err"]["execution"], "unknown", "{reply}");
            fixture.assert_held();
            release
                .send(())
                .expect("finish removing the fixture socket");
            let _ = within(startup.wait_stopped()).await;
            fixture.released().await;
        }

        struct BlockReply {
            stream: Option<DuplexStream>,
            trace: Arc<CutoffTrace>,
            destroyed: Option<oneshot::Sender<()>>,
            blocked: Arc<AtomicBool>,
            pending: Option<oneshot::Sender<()>>,
        }

        impl Drop for BlockReply {
            fn drop(&mut self) {
                drop(self.stream.take());
                self.trace.record("server duplex destroyed", None);
                if let Some(destroyed) = self.destroyed.take() {
                    let _ = destroyed.send(());
                }
            }
        }

        impl AsyncRead for BlockReply {
            fn poll_read(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                buf: &mut ReadBuf<'_>,
            ) -> Poll<std::io::Result<()>> {
                Pin::new(self.stream.as_mut().expect("live duplex stream")).poll_read(cx, buf)
            }
        }

        impl AsyncWrite for BlockReply {
            fn poll_write(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                bytes: &[u8],
            ) -> Poll<std::io::Result<usize>> {
                if self.blocked.load(Ordering::SeqCst) {
                    if let Some(pending) = self.pending.take() {
                        self.trace.record("first blocked write", None);
                        let _ = pending.send(());
                    }
                    return Poll::Pending;
                }
                Pin::new(self.stream.as_mut().expect("live duplex stream")).poll_write(cx, bytes)
            }

            fn poll_flush(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Pin::new(self.stream.as_mut().expect("live duplex stream")).poll_flush(cx)
            }

            fn poll_shutdown(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Pin::new(self.stream.as_mut().expect("live duplex stream")).poll_shutdown(cx)
            }
        }

        struct BackpressuredSession {
            client: BufReader<DuplexStream>,
            trace: Arc<CutoffTrace>,
            backpressured: oneshot::Receiver<()>,
            destruction: oneshot::Receiver<()>,
        }

        async fn backpressured_session(
            startup: &Startup,
            config: &ServerConfig,
        ) -> BackpressuredSession {
            let (client, stream) = tokio::io::duplex(4096);
            let blocked = Arc::new(AtomicBool::new(false));
            let (pending, backpressured) = oneshot::channel();
            let trace = Arc::new(CutoffTrace::new());
            let (destroyed, destruction) = oneshot::channel();
            intake_of(startup).admit_observed(
                BlockReply {
                    stream: Some(stream),
                    trace: Arc::clone(&trace),
                    destroyed: Some(destroyed),
                    blocked: blocked.clone(),
                    pending: Some(pending),
                },
                Peer {
                    uid: Some(config.euid),
                    pid: None,
                },
                Arc::clone(&trace),
            );
            let mut client = BufReader::new(client);
            send_hello(&mut client, joined_hello(config)).await;
            ready(&mut client).await;
            blocked.store(true, Ordering::SeqCst);
            BackpressuredSession {
                client,
                trace,
                backpressured,
                destruction,
            }
        }

        #[tokio::test]
        async fn early_stop_outcome_cuts_backpressure_before_teardown() {
            let fixture = Fixture::with_legacy_lock_file();
            let legacy_before = fixture.legacy_lock();
            let control = Arc::new(StopControl::new());
            let (outcome, finish) = arm(&control.hooks.after_outcome);
            let (mut startup, _) =
                start(&fixture, control, Some(false), fixture.config().euid).await;
            let BackpressuredSession {
                mut client,
                trace,
                backpressured,
                destruction,
            } = backpressured_session(&startup, &fixture.config()).await;
            send_request(&mut client, 101, "daemon.stop", json!({})).await;
            let outcome = timeout(PROOF_BOUND, outcome).await;
            let early = startup
                .control
                .t0()
                .map(|t0| t0.elapsed() < STOP_BOUND - REPLY_BOUND);
            let mut bytes = Vec::new();
            let mut reply = None;
            let mut ack = None;
            if matches!(outcome, Ok(Ok(_))) && early == Some(true) {
                let ack_deadline = Instant::now() + REPLY_BOUND;
                ack = Some(timeout_at(ack_deadline, backpressured).await);
                if matches!(ack, Some(Ok(Ok(())))) {
                    // EOF proves ordering under the teardown hold. The
                    // installed cutoff, checked below, proves the reply budget.
                    let deadline = Instant::now() + PROOF_BOUND;
                    trace.record("watchdog armed", Some(deadline));
                    let mut read = std::pin::pin!(client.read_to_end(&mut bytes));
                    let observed_read = std::future::poll_fn(|cx| {
                        let polled = read.as_mut().poll(cx);
                        trace.record(
                            match polled {
                                Poll::Pending => "read pending",
                                Poll::Ready(Ok(_)) => "read EOF",
                                Poll::Ready(Err(_)) => "read I/O error",
                            },
                            None,
                        );
                        polled
                    });
                    let result = trace_wait(
                        timeout_at(deadline, observed_read),
                        &trace,
                        "watchdog poll",
                        "watchdog task wake",
                        Some(deadline),
                    )
                    .await;
                    trace.record(
                        match result {
                            Ok(Ok(_)) => "watchdog returned EOF",
                            Ok(Err(_)) => "watchdog returned I/O error",
                            Err(_) => "watchdog elapsed",
                        },
                        Some(deadline),
                    );
                    reply = Some(result);
                } else {
                    trace.record("blocked write acknowledgement failed", Some(ack_deadline));
                }
            } else {
                trace.record("early outcome check failed", None);
            }
            // Capture late evidence under the same hold. Neither the
            // original outcome nor the original reply budget is retried.
            if !matches!(timeout(REPLY_BOUND, destruction).await, Ok(Ok(()))) {
                trace.record("destruction not observed under hold", None);
            }
            trace.report();
            outcome
                .expect("fixture proof timed out")
                .expect("early outcome published");
            assert!(early.expect("T0"));
            ack.expect("blocked write acknowledgement checked")
                .expect("the Stop reply reached the writer before its cutoff")
                .expect("the Stop reply was backpressured");
            let read = match reply.expect("original read checked") {
                Ok(read) => read,
                Err(error) => panic!(
                    "{}\nEOF within the proof bound with teardown held: {error:?}",
                    trace.format_report(" | ")
                ),
            };
            read.expect("the synthetic socket is readable");
            assert!(bytes.is_empty(), "the blocked reply must not be sent");
            let outcome_at = *startup
                .control
                .hooks
                .outcome_published_at
                .get()
                .expect("the settled outcome was published");
            let cutoff = trace.selected_installed_cutoff().unwrap_or_else(|| {
                panic!(
                    "{}\nexpected the installed cutoff to close the stream",
                    trace.format_report(" | ")
                )
            });
            assert!(
                cutoff <= outcome_at + REPLY_BOUND,
                "{}\ninstalled cutoff exceeds the outcome reply budget",
                trace.format_report(" | ")
            );
            fixture.assert_both_held(&legacy_before).await;
            finish.send(()).expect("allow teardown only after EOF");
            assert_clean(within(startup.wait_stopped()).await);
            fixture.released().await;
        }

        #[tokio::test]
        async fn held_stop_outcome_keeps_backpressure_on_the_general_cutoff() {
            let fixture = Fixture::with_legacy_lock_file();
            let legacy_before = fixture.legacy_lock();
            let control = Arc::new(StopControl::new());
            let (settled, publish) = arm(&control.hooks.after_settlement);
            let (outcome, finish) = arm(&control.hooks.after_outcome);
            let (mut startup, _) = start(
                &fixture,
                control.clone(),
                Some(false),
                fixture.config().euid,
            )
            .await;
            let BackpressuredSession {
                mut client,
                trace,
                backpressured,
                destruction,
            } = backpressured_session(&startup, &fixture.config()).await;

            // A reply unrelated to Stop gets the writer blocked before any
            // Stop outcome is available. The same session can still send Stop.
            send_request(&mut client, 101, "daemon.status", json!({})).await;
            within(backpressured)
                .await
                .expect("status reply is backpressured before Stop");
            send_request(&mut client, 102, "daemon.stop", json!({})).await;
            within(settled).await.expect("the outcome is held");

            let general = control.t0().expect("Stop admitted") + WIRE_BOUND;
            assert!(control.hooks.outcome_published_at.get().is_none());
            assert_eq!(
                trace.latest_installed_cutoff(),
                Some(general),
                "{}\nexpected the general cutoff while the outcome is held",
                trace.format_report(" | ")
            );
            assert!(
                timeout(QUIET, client.fill_buf()).await.is_err(),
                "{}\nthe blocked stream must stay open and empty",
                trace.format_report(" | ")
            );
            assert!(
                general > Instant::now() + REPLY_BOUND,
                "{}\nthe general cutoff must still be more than a reply budget away",
                trace.format_report(" | ")
            );
            trace.record("outcome hold released", Some(general));
            publish.send(()).expect("release the held outcome");

            within(outcome)
                .await
                .expect("teardown is held after outcome");
            let outcome_at = *control
                .hooks
                .outcome_published_at
                .get()
                .expect("the settled outcome was published");
            let cutoff = trace.latest_installed_cutoff().unwrap_or_else(|| {
                panic!(
                    "{}\nexpected an installed cutoff",
                    trace.format_report(" | ")
                )
            });
            assert!(
                cutoff < general && cutoff <= outcome_at + REPLY_BOUND,
                "{}\nexpected the outcome to shorten the installed cutoff",
                trace.format_report(" | ")
            );
            let mut bytes = Vec::new();
            let read = timeout(PROOF_BOUND, client.read_to_end(&mut bytes)).await;
            trace.report();
            read.unwrap_or_else(|error| {
                panic!(
                    "{}\nEOF within the proof bound with teardown held: {error:?}",
                    trace.format_report(" | ")
                )
            })
            .expect("the synthetic socket is readable");
            assert!(bytes.is_empty(), "no blocked reply bytes should escape");
            within(destruction)
                .await
                .expect("the server stream was destroyed");
            assert_eq!(
                trace.selected_installed_cutoff(),
                Some(cutoff),
                "{}\nexpected the shortened cutoff to close the stream",
                trace.format_report(" | ")
            );
            fixture.assert_both_held(&legacy_before).await;
            finish.send(()).expect("allow teardown only after EOF");
            assert_clean(within(startup.wait_stopped()).await);
            fixture.released().await;
        }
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

    /// 1.0's start contract for the endpoint: a missing parent is created
    /// private and the socket ends 0600; a parent the owner must change is
    /// refused with exit 2 and left as it was; a parent that cannot be made
    /// is a general failure.
    #[tokio::test]
    async fn the_startup_socket_keeps_the_start_refusals_and_their_exit_codes() {
        let temp = tempfile::tempdir().expect("invented endpoint directories");
        let mode = |path: &Path| {
            std::fs::symlink_metadata(path)
                .expect("mode")
                .permissions()
                .mode()
                & 0o777
        };
        async fn refused(path: &Path) -> Error {
            bind(path).await.err().expect("the endpoint is refused")
        }

        // A missing parent: created private, bound 0600, removed with its endpoint.
        let fresh = temp.path().join("fresh");
        let socket = fresh.join("s");
        let (listener, endpoint) = bind(&socket).await.expect("a missing parent is created");
        assert_eq!(mode(&fresh), 0o700, "the created parent");
        assert_eq!(mode(&socket), 0o600, "the socket");
        drop(listener);
        drop(endpoint);
        assert!(!socket.exists(), "the bound socket goes with its endpoint");

        // A parent that is not private: exit 2, unchanged, nothing bound.
        let open = temp.path().join("open");
        std::fs::create_dir(&open).expect("a directory the owner made");
        std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o755)).unwrap();
        let error = refused(&open.join("s")).await;
        assert_eq!(error.exit_code(), 2, "{error}");
        assert!(
            error.to_string().contains("must be owned by uid"),
            "{error}"
        );
        assert_eq!(mode(&open), 0o755, "the directory was chmodded");
        assert!(!open.join("s").exists(), "nothing is bound there");

        // A link where the parent should be: refused the same way.
        let link = temp.path().join("link");
        std::os::unix::fs::symlink(&open, &link).unwrap();
        let error = refused(&link.join("s")).await;
        assert_eq!(error.exit_code(), 2, "{error}");
        assert!(error.to_string().contains("symbolic link"), "{error}");
        assert!(
            !open.join("s").exists(),
            "the link's target gained a socket"
        );

        // A socket that is not free: exit 2, and it stays.
        let private = temp.path().join("private");
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&private)
            .expect("a private parent");
        std::fs::write(private.join("s"), b"invented").expect("occupy the endpoint");
        let error = refused(&private.join("s")).await;
        assert_eq!(error.exit_code(), 2, "{error}");
        assert!(
            error
                .to_string()
                .contains("is not free for the daemon socket"),
            "{error}"
        );
        assert_eq!(std::fs::read(private.join("s")).unwrap(), b"invented");

        // A parent that cannot be made in one step: a general failure that
        // creates nothing, as in 1.0.
        let deeper = temp.path().join("deeper/still");
        let error = refused(&deeper.join("s")).await;
        assert_eq!(error.exit_code(), 1, "{error}");
        assert!(
            !temp.path().join("deeper").exists(),
            "a step of the way was created"
        );
        let file = temp.path().join("file");
        std::fs::write(&file, b"not a directory").expect("a regular file");
        let error = refused(&file.join("below/s")).await;
        assert_eq!(error.exit_code(), 1, "{error}");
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
            Ok(dispatch) => {
                assert_eq!(dispatch, published.try_recv().expect("READY was published"));
                Ok(dispatch)
            }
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
                (Some(Listen::At(fixture.listener())), front),
                disk.clone(),
                injected().1,
                (|_| Ok(()), None),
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

    #[test]
    fn draft_settings_file_must_be_named_and_never_comes_from_home() {
        let root = tempfile::tempdir().expect("invented project root");
        let environment = |settings: Option<&Path>| {
            let mut base = vec![("HOME".into(), root.path().as_os_str().to_owned())];
            if let Some(settings) = settings {
                base.push((GLOBAL_CONFIG_PATH_ENV.into(), settings.as_os_str().into()));
            }
            EnvSnapshot {
                base,
                forced: Vec::new(),
            }
        };
        let named = root.path().join("global.yml");
        assert_eq!(
            global_settings_path(&environment(Some(&named))).expect("a named file"),
            named
        );
        for refused in [None, Some(Path::new("")), Some(Path::new("global.yml"))] {
            let error = global_settings_path(&environment(refused))
                .expect_err("no home directory fallback");
            assert!(
                error.to_string().contains(GLOBAL_CONFIG_PATH_ENV),
                "{refused:?}: {error}"
            );
        }
    }

    #[test]
    fn a_second_discovery_binding_does_not_displace_the_first() {
        let root = tempfile::tempdir().expect("invented project root");
        let snapshot = crate::env::Snapshot::default();
        let control = StopControl::new();
        let first = bind_startup_discovery(&control, &snapshot, root.path(), None);
        let second = bind_startup_discovery(&control, &snapshot, root.path(), None);
        assert!(!first.spawn_work().is_sealed());
        assert!(
            second.spawn_work().is_sealed(),
            "custody that Stop would not reach must not spawn"
        );

        control.admit(Instant::now());
        assert!(first.spawn_work().is_sealed());
    }

    #[tokio::test]
    async fn aliased_locked_data_directory_is_measured_by_host_and_launch() {
        let fixture = Fixture::new();
        let alias = fixture.project.join("../data");
        let locked = crate::start_locks::take(
            &Paths::new(&fixture.project).root(),
            &alias,
            &fixture.holder,
            || Ok(false),
        )
        .expect("lock the invented data directory through its alias");
        let database = locked.data.database_path();
        let launch_path = database.parent().expect("the database has a directory");
        assert_ne!(alias, launch_path);
        assert_eq!(
            launch_path,
            fixture.data.canonicalize().expect("canonical fixture data")
        );

        let disk = Arc::new(DraftDisk::bind(&locked.data, &fixture.project));
        let host = disk_measurements(Arc::clone(&disk), &fixture.project);
        let observed = within(host(DiskSubject::DataDirectory))
            .await
            .expect("the host measures the locked directory");
        let launch_sample = within(disk.space(launch_path))
            .await
            .expect("the launch probe measures the locked directory");
        assert!(observed.total_bytes > 0);
        assert_eq!(observed.total_bytes, launch_sample.total_bytes);
        within(disk.space(&Paths::new(&fixture.project).root().join("workspaces")))
            .await
            .expect("launch also measures where workspaces would be created");

        let sampler = disk.sampler.as_ref().expect("bound sampler");
        assert!(
            sampler
                .join_until(Instant::now() + Duration::from_secs(5))
                .await
                .is_empty()
        );
    }

    #[tokio::test]
    async fn unavailable_disk_sampler_refuses_host_and_launch_measurements() {
        let fixture = Fixture::new();
        let locked = fixture.locks();
        // A missing state directory prevents binding the pair of measurements.
        let absent_project = fixture.root().join("missing-project");
        let disk = Arc::new(DraftDisk::bind(&locked.data, &absent_project));
        let host = disk_measurements(Arc::clone(&disk), &absent_project);
        let database = locked.data.database_path();
        let launch_path = database.parent().expect("the database has a directory");

        assert!(matches!(
            within(host(DiskSubject::DataDirectory)).await,
            Err(StoreError::Backend(_))
        ));
        let error = within(disk.space(launch_path))
            .await
            .expect_err("launch admission must get a failed measurement");
        assert_eq!(error.to_string(), "disk measurement unavailable");
    }

    #[tokio::test]
    async fn served_host_facts_cover_one_project_and_keep_no_runtime() {
        let fixture = Fixture::new();
        let settings = fixture.root().join("settings.yml");
        let owner = within(build(
            fixture.project.clone(),
            Arc::new(fixture.locks().data),
            false,
        ))
        .await
        .expect("build the invented runtime");
        let control = Arc::new(StopControl::new());
        let discovery = bind_startup_discovery(
            &control,
            &crate::env::Snapshot::default(),
            &fixture.project,
            Some(&fixture.socket()),
        );
        let status = DaemonStatus {
            pid: std::process::id(),
            project_root: WirePath::new(&fixture.project).expect("project path"),
            socket: WirePath::new(fixture.socket()).expect("socket path"),
            protocol: orch_proto::v3::PROTOCOL,
            binary: "test".into(),
            instance: "daemon_invented".into(),
            executable: WirePath::new(fixture.project.join("inert-image")).expect("image path"),
            started_at: "2026-01-01T00:00:00.000Z".into(),
            dispatch: DispatchState {
                dispatch_on: false,
                batch_active: false,
            },
            running_tasks: Vec::new(),
            sessions: 0,
            session_cap: 1,
            busy_rejections: 0,
            ownership: OwnershipStatus::Held,
            removed_env: Vec::new(),
        };
        let facts = served_facts(
            (&owner, Arc::clone(&control)),
            status,
            settings.clone(),
            Arc::clone(&discovery),
            Arc::new(DraftDisk {
                data: fixture.data.clone(),
                sampler: None,
            }),
            EnvSnapshot {
                base: Vec::new(),
                forced: Vec::new(),
            },
            Arc::new(SystemClock),
        );

        assert!(Arc::ptr_eq(&facts.discovery_work, discovery.spawn_work()));
        control.admit(Instant::now());
        assert!(facts.discovery_work.is_sealed());

        facts
            .remote_files
            .add_bounded(
                orch_domain::RemoteConfig {
                    alias: "peer".into(),
                    addr: "example.invalid:7690".into(),
                    added_at: "synthetic".into(),
                },
                (facts.peer_registration)(),
            )
            .await
            .expect("add an invented remote");
        assert!(Paths::new(&fixture.project).remotes_path().is_file());

        // The edit touches no file: only the runtime's decision is under test.
        let answer = |caller: Caller| {
            (facts.peer_removal)(
                caller,
                "peer".into(),
                false,
                Box::new(|_| Box::pin(std::future::ready(Ok(())))),
            )
        };
        assert!(matches!(
            within(answer(caller())).await,
            Ok(RemoveAnswer::Removed)
        ));
        assert!(Paths::new(&fixture.project).remotes_path().is_file());
        let other = Caller {
            project: "another-project".into(),
            ..caller()
        };
        assert!(matches!(
            within(answer(other)).await,
            Err(orch_engine::NativeReadError::NotPermitted)
        ));

        within(owner.shutdown()).await;
        assert!(matches!(
            within(answer(caller())).await,
            Err(orch_engine::NativeReadError::Stopping)
        ));
        drop(owner);
        // The facts are still held, and the data directory is free.
        fixture.released().await;
        assert!(matches!(
            within(answer(caller())).await,
            Err(orch_engine::NativeReadError::Stopping)
        ));
    }

    /// Counts, in place of writing, the notices of a lost data lock.
    fn noticing(control: &Arc<StopControl>) -> Arc<AtomicUsize> {
        let notices = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&notices);
        *control.hooks.notice.lock().expect("notice hook") = Some(Box::new(move || {
            counted.fetch_add(1, Ordering::SeqCst);
        }));
        notices
    }

    /// A start nothing signals, whose lock witness looks every `period` and
    /// whose notice of a lost lock is counted instead of written.
    fn witnessing<B, F>(
        period: Duration,
        locks: StartLocks,
        listener: Listener,
        front: Front,
        build: B,
    ) -> (Startup, Arc<AtomicUsize>)
    where
        B: FnOnce(Arc<DataDir>) -> F + Send + 'static,
        F: Future<Output = Result<NativeRuntime>> + Send + 'static,
    {
        let control = Arc::new(StopControl::new().witnessing_every(period));
        let notices = noticing(&control);
        let startup = Startup::begin(
            control,
            locks,
            listener,
            front,
            injected().1,
            |_| Ok(()),
            build,
        );
        (startup, notices)
    }

    async fn awaited_notices(notices: &AtomicUsize) {
        within(async {
            while notices.load(Ordering::SeqCst) == 0 {
                sleep(POLL).await;
            }
        })
        .await;
    }

    /// A stop that ended with nothing failed: a built owner's clean report, or
    /// nothing left to settle.
    fn assert_nothing_failed(outcome: &StopResult) {
        match outcome {
            Ok(Some(_)) => assert_clean(outcome),
            Ok(None) => {}
            Err(error) => panic!("the stop after the loss failed: {error:?}"),
        }
    }

    /// What the end of a witnessed loss is: the loss and T0 through the one
    /// latch, no permission left, the ordinary clean stop that ends with the
    /// fault's exit code, one notice, and the socket gone.
    async fn assert_lost_lock_ends_cleanly(startup: &mut Startup, notices: &AtomicUsize) {
        let control = Arc::clone(&startup.control);
        awaited_notices(notices).await;
        assert_eq!(notices.load(Ordering::SeqCst), 1, "one notice");
        assert!(
            control.lost_lock(),
            "the start ends with the fault's exit code"
        );
        assert!(control.t0().is_some(), "the loss published T0");
        assert!(control.step(|_, seen| seen.lost()), "the loss is published");
        assert!(
            !control.may_decide_dispatch(),
            "no dispatch is decided after a loss"
        );
        assert!(
            !control.begin_publication(),
            "no READY is published after a loss"
        );
        assert_nothing_failed(within(startup.wait_stopped()).await);
        assert_eq!(
            notices.load(Ordering::SeqCst),
            1,
            "the stop writes no second notice"
        );
    }

    /// P14: a data lock whose name is removed while the daemon runs is a loss.
    /// An intact name ends nothing and keeps a second owner out; the lost one
    /// ends the start in the ordinary clean stop, with one notice, and is
    /// neither recreated nor reacquired.
    #[tokio::test]
    async fn a_removed_data_lock_name_ends_the_start_cleanly_with_one_notice() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let (mut startup, notices) = witnessing(
            POLL,
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            move |data| build(project, data, false),
        );
        within(startup.wait_ready())
            .await
            .expect("READY with an intact lock");
        sleep(20 * POLL).await;
        assert!(
            startup.control.t0().is_none(),
            "an intact lock ends nothing"
        );
        assert!(startup.control.may_decide_dispatch());
        fixture.assert_held();

        std::fs::remove_file(fixture.data.join("orch.lock")).expect("remove the held lock's name");
        assert_lost_lock_ends_cleanly(&mut startup, &notices).await;
        fixture.assert_no_socket();
        assert!(
            !fixture.data.join("orch.lock").exists(),
            "the lost name is not recreated"
        );
        // Custody went with the stop, and only with it.
        fixture.released().await;
    }

    /// P14: another inode at the name is a loss. The replacement is left as it
    /// was found.
    #[tokio::test]
    async fn a_replaced_data_lock_name_ends_the_start_cleanly_and_leaves_the_replacement() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let (mut startup, notices) = witnessing(
            POLL,
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            move |data| build(project, data, false),
        );
        within(startup.wait_ready())
            .await
            .expect("READY with an intact lock");
        let held = fixture.root().join("moved.lock");
        std::fs::rename(fixture.data.join("orch.lock"), &held).expect("move the held inode aside");
        let replacement = fixture.data.join("orch.lock");
        std::fs::write(&replacement, b"replacement").expect("put another inode at the name");
        std::fs::set_permissions(&replacement, std::fs::Permissions::from_mode(0o600))
            .expect("make the replacement private");

        assert_lost_lock_ends_cleanly(&mut startup, &notices).await;
        assert_eq!(
            std::fs::read(&replacement).expect("read the replacement"),
            b"replacement",
            "the replacement is neither rewritten nor removed"
        );
        assert!(held.exists(), "the held inode is not moved back");
        fixture.released().await;
    }

    /// P14: a name that cannot be checked, here a link, is a loss. The link is
    /// not followed and not replaced.
    #[tokio::test]
    async fn a_data_lock_name_that_cannot_be_checked_ends_the_start_cleanly() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let (mut startup, notices) = witnessing(
            POLL,
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            move |data| build(project, data, false),
        );
        within(startup.wait_ready())
            .await
            .expect("READY with an intact lock");
        let moved = fixture.root().join("moved.lock");
        std::fs::rename(fixture.data.join("orch.lock"), &moved).expect("move the held inode aside");
        std::os::unix::fs::symlink(&moved, fixture.data.join("orch.lock"))
            .expect("put a link at the name");

        assert_lost_lock_ends_cleanly(&mut startup, &notices).await;
        assert!(
            std::fs::symlink_metadata(fixture.data.join("orch.lock"))
                .expect("the link is still there")
                .file_type()
                .is_symlink(),
            "the link at the name is not replaced"
        );
        std::fs::remove_file(fixture.data.join("orch.lock")).expect("remove the link");
        fixture.released().await;
    }

    /// P14: a lock lost before READY refuses the start. Nothing of it is
    /// published, its stop is clean, and the notice is written once.
    #[tokio::test]
    async fn a_lock_lost_before_ready_refuses_the_start_and_stops_cleanly() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let (open, opened) = oneshot::channel::<()>();
        let (mut startup, notices) = witnessing(
            POLL,
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            move |data| async move {
                opened.await.expect("the test opens the gate");
                build(project, data, false).await
            },
        );
        // The build waits behind the gate; the name goes meanwhile.
        std::fs::remove_file(fixture.data.join("orch.lock")).expect("remove the held lock's name");
        awaited_notices(&notices).await;
        assert!(
            startup.control.t0().is_some(),
            "the loss stopped the start before READY"
        );
        open.send(()).expect("open the gate");
        let error = within(startup.wait_ready())
            .await
            .expect_err("the start was lost before READY");
        assert!(error.to_string().contains("stopped"), "{error}");
        assert!(startup.control.lost_lock(), "a fault, not a Stop");
        assert_nothing_failed(within(startup.wait_stopped()).await);
        assert_eq!(notices.load(Ordering::SeqCst), 1, "one notice");
        fixture.assert_no_socket();
        assert!(
            !fixture.data.join("orch.lock").exists(),
            "the lost name is not recreated"
        );
        drop(startup);
        fixture.released().await;
    }

    /// P14: a loss found while an ordinary stop already runs. The stop goes on
    /// as it was, clean; the loss is still noticed: one notice, and the fault's
    /// exit code rather than the 0 of a stop that was asked for.
    #[tokio::test]
    async fn a_lock_lost_during_an_ordinary_stop_ends_with_the_fault_and_one_notice() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let control = Arc::new(StopControl::new().witnessing_every(POLL));
        let notices = noticing(&control);
        let (tell, told) = oneshot::channel();
        let (resume, resumed) = oneshot::channel();
        *control
            .hooks
            .before_session_drain
            .lock()
            .expect("drain hook") = Some((tell, resumed));
        let mut startup = Startup::begin(
            control.clone(),
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            injected().1,
            |_| Ok(()),
            move |data| build(project, data, false),
        );
        within(startup.wait_ready())
            .await
            .expect("READY with an intact lock");
        assert!(!control.lost_lock(), "nothing is lost before the stop");
        startup.request_stop(Instant::now());
        // The asked-for stop is held before it drains the sessions.
        within(told).await.expect("the stop reached its drain");
        assert!(!control.lost_lock(), "an ordinary stop is no loss");

        std::fs::remove_file(fixture.data.join("orch.lock")).expect("remove the held lock's name");
        awaited_notices(&notices).await;
        assert_eq!(notices.load(Ordering::SeqCst), 1, "one notice");
        assert!(control.lost_lock(), "the fault is observed during the stop");
        resume.send(()).expect("the stop goes on");
        assert_nothing_failed(within(startup.wait_stopped()).await);
        assert_eq!(
            notices.load(Ordering::SeqCst),
            1,
            "the stop writes no second notice"
        );
        fixture.assert_no_socket();
        assert!(
            !fixture.data.join("orch.lock").exists(),
            "the lost name is not recreated"
        );
        drop(startup);
        fixture.released().await;
    }

    /// Arms a hold inside a look of the witness: `told` once the witness is in
    /// that look until `resume`. The last
    /// look, the one the let-go asks for, when `when_released`; else the next.
    fn holding_a_look(
        control: &Arc<StopControl>,
        when_released: bool,
    ) -> (oneshot::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (arrived, told) = oneshot::channel();
        let (resume, resumed) = std::sync::mpsc::channel();
        *control.hooks.look.lock().expect("look hold") = Some(LookHold {
            when_released,
            arrived,
            resume: resumed,
        });
        (told, resume)
    }

    /// SR-2: an asked-for stop that begins while the witness is inside a look
    /// takes the data directory over only once that look is over. The engine's
    /// stop then finds no other owner, and the start ends as a request does,
    /// with 0.
    #[tokio::test]
    async fn a_stop_during_a_witness_look_takes_the_directory_over_after_it_and_exits_zero() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let (mut startup, notices) = witnessing(
            POLL,
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            move |data| build(project, data, false),
        );
        within(startup.wait_ready())
            .await
            .expect("READY with an intact lock");
        let control = Arc::clone(&startup.control);
        let (begun_at, mut begun) = oneshot::channel();
        *control.hooks.owner_stop_started.lock().expect("owner hook") = Some(begun_at);
        let (in_look, resume) = holding_a_look(&control, false);
        within(in_look).await.expect("the witness is inside a look");

        startup.request_stop(Instant::now());
        // The look is under way, so the engine's stop has not been given the
        // directory meanwhile, though the stop had time to reach it.
        sleep(40 * POLL).await;
        assert!(
            matches!(begun.try_recv(), Err(oneshot::error::TryRecvError::Empty)),
            "the stop waits for the look before the engine takes the directory"
        );
        assert!(
            !control.lost_lock(),
            "an intact name, looked at during a stop, is no loss"
        );
        resume.send(()).expect("the look goes on");
        let exit = within(ended_start(&mut startup, Ok(()), false))
            .await
            .expect("an asked-for stop");
        assert_eq!(
            exit,
            DaemonExit::CLEAN,
            "0, as for a stop that was asked for"
        );
        assert_clean(
            startup
                .stopped
                .as_ref()
                .expect("the stop's outcome is recorded"),
        );
        assert!(
            begun.try_recv().is_ok(),
            "the engine's stop ran, after the look"
        );
        assert_eq!(notices.load(Ordering::SeqCst), 0, "no notice");
        fixture.assert_no_socket();
        drop(startup);
        fixture.released().await;
    }

    /// SR-2: a loss the witness's last look finds, just as an asked-for stop
    /// is about to take the data directory over, still ends the start with the
    /// fault's exit code and one notice: the verdict is read after that look.
    #[tokio::test]
    async fn a_loss_found_by_the_witness_s_last_look_as_a_stop_takes_over_exits_one() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let (mut startup, notices) = witnessing(
            POLL,
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            move |data| build(project, data, false),
        );
        within(startup.wait_ready())
            .await
            .expect("READY with an intact lock");
        let control = Arc::clone(&startup.control);
        let (last_look, resume) = holding_a_look(&control, true);
        startup.request_stop(Instant::now());
        within(last_look)
            .await
            .expect("the witness takes its last look as it is let go");
        assert!(
            !control.lost_lock(),
            "nothing is lost while the name is intact"
        );

        std::fs::remove_file(fixture.data.join("orch.lock")).expect("remove the held lock's name");
        resume.send(()).expect("the last look goes on");
        awaited_notices(&notices).await;
        assert_eq!(notices.load(Ordering::SeqCst), 1, "one notice");
        let exit = within(ended_start(&mut startup, Ok(()), false))
            .await
            .expect("a fault, not an error");
        assert_eq!(
            exit,
            DaemonExit {
                code: LOST_LOCK_EXIT,
                clean: true
            },
            "1, not the 0 of a stop that was asked for"
        );
        assert_nothing_failed(
            startup
                .stopped
                .as_ref()
                .expect("the stop's outcome is recorded"),
        );
        assert_eq!(
            notices.load(Ordering::SeqCst),
            1,
            "the stop writes no second notice"
        );
        fixture.assert_no_socket();
        assert!(
            !fixture.data.join("orch.lock").exists(),
            "the lost name is not recreated"
        );
        drop(startup);
        fixture.released().await;
    }

    async fn final_witness_timeout(remove_name: bool) {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let (mut startup, notices) = witnessing(
            STOP_BOUND,
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            move |data| build(project, data, false),
        );
        within(startup.wait_ready()).await.expect("READY");
        let control = Arc::clone(&startup.control);
        let (checking, resume) = holding_a_look(&control, true);
        let inode =
            std::fs::File::open(fixture.data.join("orch.lock")).expect("open the held inode");
        startup.request_stop(Instant::now());
        within(checking).await.expect("final look reached");
        fixture.assert_held();
        if remove_name {
            std::fs::remove_file(fixture.data.join("orch.lock")).expect("remove the lock name");
        }
        let exit = within(ended_start(&mut startup, Ok(()), false))
            .await
            .expect("the native drain completed");
        assert_eq!(
            exit.code, LOST_LOCK_EXIT,
            "an unverified lock cannot exit cleanly"
        );
        assert_nothing_failed(startup.stopped.as_ref().expect("recorded native stop"));
        assert_eq!(notices.load(Ordering::SeqCst), 1);
        fixture.assert_no_socket();
        assert!(
            nix::fcntl::Flock::lock(inode, nix::fcntl::FlockArg::LockExclusiveNonblock).is_ok(),
            "the original inode is free while the witness is still held"
        );
        resume.send(()).expect("let the late look return");
    }

    #[tokio::test]
    async fn an_intact_final_look_stalled_past_the_bound_fails_closed_without_retaining_custody() {
        final_witness_timeout(false).await;
    }

    #[tokio::test]
    async fn a_lost_final_look_stalled_past_the_bound_fails_closed_without_retaining_custody() {
        final_witness_timeout(true).await;
    }

    #[tokio::test]
    async fn an_intact_periodic_look_can_outlast_the_handoff_bound_and_still_exit_zero() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let (mut startup, notices) = witnessing(
            POLL,
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            move |data| build(project, data, false),
        );
        within(startup.wait_ready()).await.expect("READY");
        let control = Arc::clone(&startup.control);
        let (checking, resume) = holding_a_look(&control, false);
        let (started, draining) = oneshot::channel();
        *control.hooks.owner_stop_started.lock().expect("owner hook") = Some(started);
        let (settled, close) = arm(&control.hooks.after_settlement);
        within(checking).await.expect("periodic look reached");
        let t0 = Instant::now();
        startup.request_stop(t0);
        let started = within(draining).await.expect("handoff after its bound");
        assert!(started >= t0 + REPLY_BOUND);
        within(settled)
            .await
            .expect("the native stop returned custody");
        fixture.assert_held();
        resume.send(()).expect("allow the witness to finish");
        close.send(()).expect("allow composer settlement");
        let exit = within(ended_start(&mut startup, Ok(()), false))
            .await
            .expect("the native drain completed");
        assert_eq!(exit, DaemonExit::CLEAN);
        assert_nothing_failed(startup.stopped.as_ref().expect("recorded native stop"));
        assert_eq!(notices.load(Ordering::SeqCst), 0);
        fixture.released().await;
    }

    #[tokio::test]
    async fn a_fenced_loss_with_delayed_notice_publication_still_reports_once() {
        use std::io::Read;

        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let control = Arc::new(StopControl::new().witnessing_every(STOP_BOUND));
        let (reader, destination) = nix::unistd::pipe().expect("private notice pipe");
        *control
            .hooks
            .notice_destination
            .lock()
            .expect("notice destination") = Some(destination);
        let mut startup = Startup::begin(
            control.clone(),
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            injected().1,
            |_| Ok(()),
            move |data| build(project, data, false),
        );
        within(startup.wait_ready()).await.expect("READY");
        let (arrived, fenced) = oneshot::channel();
        let (resume, resumed) = std::sync::mpsc::channel();
        *control.hooks.before_loss_notice.lock().expect("loss hook") = Some(LookHold {
            when_released: true,
            arrived,
            resume: resumed,
        });
        let (checking, inspect) = holding_a_look(&control, true);
        startup.request_stop(Instant::now());
        within(checking).await.expect("final look reached");
        std::fs::remove_file(fixture.data.join("orch.lock")).expect("remove the lock name");
        inspect.send(()).expect("check the missing lock");
        within(fenced)
            .await
            .expect("loss fenced before notice publication");
        assert!(control.step(|_, seen| seen.lost()));
        assert!(!control.may_decide_dispatch());
        assert!(
            control
                .notice
                .lock()
                .expect("notice delivery")
                .done
                .is_none()
        );
        let exit = within(ended_start(&mut startup, Ok(()), false))
            .await
            .expect("the native drain completed");
        assert_eq!(exit.code, LOST_LOCK_EXIT);
        assert!(
            control
                .hooks
                .notice_destination
                .lock()
                .expect("notice destination")
                .is_none()
        );
        let captured = within(tokio::task::spawn_blocking(move || {
            let mut captured = String::new();
            std::fs::File::from(reader)
                .read_to_string(&mut captured)
                .expect("read the notice");
            captured
        }))
        .await
        .expect("notice reader completed");
        assert_eq!(captured, format!("{OWNERSHIP_LOST_NOTICE}\n"));
        resume.send(()).expect("let the late publisher proceed");
        fixture.released().await;
    }

    #[tokio::test]
    async fn a_witness_completion_channel_lost_before_settlement_fails_closed() {
        let control = Arc::new(StopControl::new());
        let notices = noticing(&control);
        let (done, finished) = oneshot::channel();
        drop(done);
        let mut witness = super::Witness {
            requests: None,
            finished: Some(finished),
        };
        witness.finish(&control).await;
        assert!(control.lost_lock());
        assert!(control.step(|_, seen| seen.lost()));
        assert!(control.t0().is_some());
        assert_eq!(notices.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_lock_lost_while_the_native_writer_drains_is_noticed_before_settlement() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let control = Arc::new(StopControl::new().witnessing_every(POLL));
        let notices = noticing(&control);
        let (write, commit) = held_write();
        *control.hooks.after_start.lock().expect("writer hook") = Some((caller(), write));
        let (started, draining) = oneshot::channel();
        *control.hooks.owner_stop_started.lock().expect("owner hook") = Some(started);
        let mut startup = Startup::begin(
            control.clone(),
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            injected().1,
            |_| Ok(()),
            move |data| build(project, data, false),
        );
        within(startup.wait_ready())
            .await
            .expect("READY with an admitted write");
        startup.request_stop(Instant::now());
        within(draining)
            .await
            .expect("the owner stop is waiting on the writer");
        std::fs::remove_file(fixture.data.join("orch.lock")).expect("remove the lock name");

        awaited_notices(&notices).await;
        assert!(control.ledger.line_is_open(Line::StorageClose));
        assert_eq!(control.ledger.outcome(), None);
        commit.send(()).expect("let the drained write finish");
        let exit = within(ended_start(&mut startup, Ok(()), false))
            .await
            .expect("the native drain completed");
        assert_eq!(exit.code, LOST_LOCK_EXIT);
        assert_nothing_failed(startup.stopped.as_ref().expect("recorded native stop"));
        assert_eq!(notices.load(Ordering::SeqCst), 1);
        fixture.released().await;
    }

    #[tokio::test]
    async fn a_lock_lost_after_a_stop_overtakes_the_build_is_noticed_while_it_waits() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let (started, building) = oneshot::channel();
        let (resume, resumed) = oneshot::channel();
        let (mut startup, notices) = witnessing(
            POLL,
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            move |data| async move {
                started.send(()).expect("tell that the build began");
                resumed.await.expect("let the build proceed");
                build(project, data, false).await
            },
        );
        within(building).await.expect("the build began");
        let control = startup.control.clone();
        let (waiting, stopping) = oneshot::channel();
        *control.hooks.handoff_waiting.lock().expect("handoff hook") = Some(waiting);
        startup.request_stop(Instant::now());
        within(stopping).await.expect("the stop took build custody");
        std::fs::remove_file(fixture.data.join("orch.lock")).expect("remove the lock name");

        awaited_notices(&notices).await;
        assert_eq!(control.ledger.outcome(), None);
        resume.send(()).expect("let the build finish");
        let ready = within(startup.wait_ready()).await;
        assert!(ready.is_err());
        let exit = within(ended_start(&mut startup, ready.map(|_| ()), false))
            .await
            .expect("the overtaken build drained");
        assert_eq!(exit.code, LOST_LOCK_EXIT);
        assert_eq!(notices.load(Ordering::SeqCst), 1);
        fixture.released().await;
    }

    #[tokio::test]
    async fn a_bound_start_ending_without_a_build_still_checks_the_lock() {
        let fixture = Fixture::new();
        let control = Arc::new(StopControl::new().witnessing_every(STOP_BOUND));
        let notices = noticing(&control);
        let bound = Bound::open(
            fixture.front(),
            control.clone(),
            Arc::new(fixture.locks().data),
        )
        .await
        .expect("bind without building an owner");
        let (checking, resume) = holding_a_look(&control, true);
        let finish = tokio::spawn(bound.finish(false));
        within(checking).await.expect("final look reached");
        fixture.assert_no_socket();
        fixture.assert_held();
        std::fs::remove_file(fixture.data.join("orch.lock")).expect("remove the lock name");
        resume.send(()).expect("complete the last look");

        within(finish)
            .await
            .expect("the bound start ended")
            .expect("remove the endpoint");
        assert!(control.lost_lock());
        assert_eq!(notices.load(Ordering::SeqCst), 1);
        fixture.released().await;
    }

    /// I1 and SR-1: what holds when the notice goes out. The fault, the loss
    /// and T0 are published first, so nothing that could wait on output, the
    /// notice included, comes before the fence; once it is up no dispatch is
    /// decided and no READY published.
    #[tokio::test]
    async fn the_loss_and_t0_are_published_before_the_notice_goes_out() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let control = Arc::new(StopControl::new().witnessing_every(POLL));
        let observed = Arc::clone(&control);
        let (seen, saw) = oneshot::channel();
        *control.hooks.notice.lock().expect("notice hook") = Some(Box::new(move || {
            let _ = seen.send((
                observed.lost_lock(),
                observed.step(|_, seen| seen.lost()),
                observed.t0().is_some(),
                observed.may_decide_dispatch(),
                observed.begin_publication(),
            ));
        }));
        let mut startup = Startup::begin(
            Arc::clone(&control),
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            injected().1,
            |_| Ok(()),
            move |data| build(project, data, false),
        );
        within(startup.wait_ready())
            .await
            .expect("READY with an intact lock");
        std::fs::remove_file(fixture.data.join("orch.lock")).expect("remove the held lock's name");

        let (fault, lost, t0, dispatch, ready) = within(saw).await.expect("one notice");
        assert!(fault, "the fault is set when the notice goes out");
        assert!(lost, "the loss is published when the notice goes out");
        assert!(t0, "T0 is published when the notice goes out");
        assert!(!dispatch, "no dispatch is decided when the notice goes out");
        assert!(!ready, "no READY is published when the notice goes out");
        assert_nothing_failed(within(startup.wait_stopped()).await);
        drop(startup);
        fixture.released().await;
    }

    /// A pipe filled until its write end would block, in blocking mode again:
    /// genuinely full from then on, holding `filled` bytes of filler.
    fn saturated_pipe() -> (std::io::PipeReader, OwnedFd, usize) {
        use nix::fcntl::{FcntlArg, OFlag, fcntl};
        use std::io::Write;

        let (reader, mut filler) = std::io::pipe().expect("a pipe");
        let flags = OFlag::from_bits_retain(
            fcntl(&filler, FcntlArg::F_GETFL).expect("read the pipe's descriptor flags"),
        );
        fcntl(&filler, FcntlArg::F_SETFL(flags | OFlag::O_NONBLOCK))
            .expect("make the write end nonblocking");
        let mut filled = 0;
        for size in [4096, 1] {
            let bytes = vec![b'x'; size];
            loop {
                match filler.write(&bytes) {
                    Ok(n) => filled += n,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                    Err(error) => panic!("fill the pipe: {error}"),
                }
            }
        }
        fcntl(&filler, FcntlArg::F_SETFL(flags)).expect("restore the write end's flags");
        (reader, OwnedFd::from(filler), filled)
    }

    /// I1: the notice's thread writes nothing before T0, then the line once,
    /// to the destination fixed before T0 rather than to whatever the standard
    /// error is by then, and nothing after the line.
    #[tokio::test]
    async fn the_notice_waits_for_t0_then_reaches_once_the_destination_secured_before_it() {
        use std::io::{BufRead, BufReader, Read};

        let (reader, filler) = std::io::pipe().expect("a pipe for the destination");
        let (released, until_t0) = std::sync::mpsc::channel::<()>();
        let mut finished =
            write_ownership_notice(Some(OwnedFd::from(filler)), "invented".into(), until_t0)
                .expect("the notice's thread");
        let (line_tx, line_rx) = std::sync::mpsc::channel();
        let (rest_tx, rest_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut buffered = BufReader::new(reader);
            let mut line = String::new();
            buffered.read_line(&mut line).expect("read the notice");
            let _ = line_tx.send(line);
            let mut rest = String::new();
            buffered
                .read_to_string(&mut rest)
                .expect("read to the pipe's end");
            let _ = rest_tx.send(rest);
        });
        assert!(
            matches!(
                line_rx.recv_timeout(20 * POLL),
                Err(RecvTimeoutError::Timeout)
            ),
            "nothing reaches the destination before T0"
        );
        assert!(
            timeout(20 * POLL, &mut finished).await.is_err(),
            "the thread waits for T0"
        );

        released.send(()).expect("T0");
        assert_eq!(
            line_rx
                .recv_timeout(PROOF_BOUND)
                .expect("the notice once T0 is published"),
            format!("{OWNERSHIP_LOST_NOTICE}\n")
        );
        // The thread ended, closing its end of the pipe with it.
        assert_eq!(
            rest_rx.recv_timeout(PROOF_BOUND).expect("the pipe's end"),
            "",
            "nothing follows the one notice"
        );
        timeout(PROOF_BOUND, finished)
            .await
            .expect("the thread ends")
            .expect("the thread's end is told");
    }

    /// I2: fill the pipe before releasing T0, then check delivery on drain:
    /// the filler, the notice once, and EOF. The completion timeout does
    /// not distinguish a pending write from a writer yet to be scheduled.
    #[tokio::test]
    async fn a_notice_blocked_behind_a_full_pipe_is_delivered_once_the_pipe_is_read() {
        use std::io::{BufRead, BufReader, Read};

        let (reader, destination, filled) = saturated_pipe();
        let (released, until_t0) = std::sync::mpsc::channel::<()>();
        let mut finished = write_ownership_notice(Some(destination), "invented".into(), until_t0)
            .expect("the notice's thread");
        released
            .send(())
            .expect("T0 at once: the pipe holds the line, not the wait for T0");
        assert!(
            timeout(20 * POLL, &mut finished).await.is_err(),
            "the notice waits behind the filler"
        );

        let read = tokio::task::spawn_blocking(move || {
            let mut reader = BufReader::new(reader);
            let mut captured = vec![0; filled];
            reader.read_exact(&mut captured).expect("read the filler");
            assert!(captured.iter().all(|byte| *byte == b'x'));
            let mut line = String::new();
            reader.read_line(&mut line).expect("read the notice");
            let mut rest = String::new();
            reader
                .read_to_string(&mut rest)
                .expect("read to the pipe's end");
            (line, rest)
        });
        let (line, rest) = within(read).await.expect("the reading ends");
        assert_eq!(line, format!("{OWNERSHIP_LOST_NOTICE}\n"));
        assert_eq!(rest, "", "nothing follows the one notice");
        // The notice completed by the time the reader reached EOF.
        timeout(PROOF_BOUND, finished)
            .await
            .expect("the thread ends with the reading")
            .expect("the thread's end is told");
    }

    /// A notice nobody can read holds the end only until its bound: then the
    /// start goes without the line, and the thread is left to the process's end.
    #[tokio::test]
    async fn the_end_waits_for_a_blocked_notice_only_until_its_bound() {
        let (_reader, destination, _filled) = saturated_pipe();
        let (released, until_t0) = std::sync::mpsc::channel::<()>();
        let control = StopControl::new();
        control.notice.lock().expect("notice done").done =
            write_ownership_notice(Some(destination), "invented".into(), until_t0);
        released.send(()).expect("T0");

        let begun = Instant::now();
        within(control.await_notice()).await;
        assert!(
            begun.elapsed() >= NOTICE_BOUND,
            "the end gave the notice its whole bound: {:?}",
            begun.elapsed()
        );
        let again = Instant::now();
        control.await_notice().await;
        assert!(
            again.elapsed() < NOTICE_BOUND,
            "nothing is left to wait for"
        );
    }

    /// Observe the scheduler's own sample on the fresh enabled fixture. The
    /// default poll interval is ten seconds, so only the publication wake can
    /// produce a sample before this deadline.
    pub(super) async fn observe_first_tick(
        owner: &NativeRuntime,
        started: Instant,
        first_tick: oneshot::Sender<()>,
    ) {
        timeout_at(started + Duration::from_secs(5), async {
            while owner
                .last_tick(&caller())
                .expect("read the scheduler sample")
                .is_none()
            {
                sleep(POLL).await;
            }
        })
        .await
        .expect("the first automatic round plans before the periodic timer");
        first_tick
            .send(())
            .expect("report the automatic scheduler sample");
    }

    #[tokio::test]
    async fn enabled_start_plans_an_automatic_round_before_the_periodic_timer() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let control = Arc::new(StopControl {
            automatic: true,
            ..StopControl::new()
        });
        let (first_tick, observed) = oneshot::channel();
        *control
            .hooks
            .first_automatic_tick
            .lock()
            .expect("first tick hook") = Some(first_tick);
        let mut front = fixture.front();
        front.dispatch = Some(true);
        let mut startup = Startup::begin(
            control,
            fixture.locks(),
            fixture.listener(),
            front,
            injected().1,
            |dispatch| {
                assert!(dispatch.enabled);
                Ok(())
            },
            move |data| build(project, data, false),
        );
        assert!(
            within(startup.wait_ready())
                .await
                .expect("publish enabled fixture")
                .enabled
        );
        within(observed)
            .await
            .expect("the startup wake produced a scheduler sample");
        startup.request_stop(Instant::now());
        assert_clean(within(startup.wait_stopped()).await);
        fixture.released().await;
        assert_eq!(saved_row(&fixture).as_deref(), Some("on:1"));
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
        *control
            .hooks
            .after_confirmation
            .lock()
            .expect("confirmation hook") = Some(Box::new(move |owner| {
            assert!(
                matches!(
                    owner.start_automatic_dispatch(),
                    Err(LaunchError::Runtime(NativeReadError::NotPermitted))
                ),
                "composer already started the automatic loop once before handing sessions over"
            );
            serve_order.lock().expect("order").push("handed_over");
        }));

        let mut startup = Startup::begin(
            control.clone(),
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
            injected().1,
            publish,
            move |data| build(project, data, false),
        );
        within(startup.wait_ready())
            .await
            .expect("automatic composition reaches READY");
        assert_eq!(
            *order.lock().expect("order"),
            [
                "before_publish",
                "publish",
                "before_automatic",
                "handed_over"
            ]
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
        let stopped = control.clone();
        *control
            .hooks
            .after_confirmation
            .lock()
            .expect("confirmation hook") = Some(Box::new(move |owner| {
            assert_eq!(
                *stopped.hooks.peers.lock().expect("peer record"),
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
        }));

        let mut startup = Startup::begin(
            control.clone(),
            fixture.locks(),
            fixture.listener(),
            fixture.front(),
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
            *control
                .hooks
                .after_confirmation
                .lock()
                .expect("confirmation hook") = Some(Box::new(|_| {
                panic!("failed automatic start must not serve")
            }));
            let mut startup = Startup::begin(
                control,
                fixture.locks(),
                fixture.listener(),
                fixture.front(),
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
            *control
                .hooks
                .after_confirmation
                .lock()
                .expect("confirmation hook") = Some(Box::new(|_| {
                panic!("raced Stop at automatic start must not serve")
            }));
            let mut startup = Startup::begin(
                control,
                fixture.locks(),
                fixture.listener(),
                fixture.front(),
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
