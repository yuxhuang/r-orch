//! Native-owner construction over the same outbound peer links and protocol.
use std::{collections::BTreeSet, sync::Arc};

use orch_core::{
    error::{Error, Result},
    remote::{RemoteBridge, RemoteExecuteHandle, RemoteExecutionAuthority, RemoteRecovery},
    store::leases::restart::{ExecutionIdentity, PeerAuthority},
};
use orch_engine::peer_facade::{
    PeerFacade, PeerListenerSnapshot, PeerWorker, PeerWorkerAdmission, PeerWorkerCleanup,
    PeerWorkerCleanupFailure,
};
use orch_infra::storage::remote::FileRemoteStore;

use crate::{Shutdown, link::LinkHub, transport::LinkContext};

/// Synthetic E723 P2 boundary counters for one invented runtime, armed before
/// startup and readable through teardown. Present only with `test-support`.
///
/// Counters never reset: one handle spans registration, preparation, start and
/// the stop window the fixture observes. See [`NativePeerRuntime::observe_test_boundaries`].
/// One-shot child and start observations establish presence only.
#[cfg(feature = "test-support")]
#[derive(Debug, Clone)]
pub struct PeerBoundaryObservation {
    inner: Arc<PeerBoundaryCounters>,
}

#[cfg(feature = "test-support")]
#[derive(Debug)]
struct PeerBoundaryCounters {
    peer_starts: std::sync::atomic::AtomicU64,
    accepted_submits: std::sync::atomic::AtomicU64,
    armed: std::sync::atomic::AtomicBool,
    consumed: std::sync::atomic::AtomicBool,
    runtime_bound: std::sync::atomic::AtomicBool,
    hub_bound: std::sync::atomic::AtomicBool,
    record_lock: std::sync::Mutex<()>,
}

// Test-only pause point inside every real recording critical section on this
// thread. Nothing is installed outside a test body.
#[cfg(all(test, feature = "test-support"))]
thread_local! {
    static RECORD_GATE: std::cell::RefCell<Option<Box<dyn Fn()>>> =
        const { std::cell::RefCell::new(None) };
}

/// Call from inside a record lock, before the armed check.
#[cfg(all(test, feature = "test-support"))]
fn pause_record_for_test() {
    RECORD_GATE.with(|gate| {
        if let Some(pause) = &*gate.borrow() {
            pause();
        }
    });
}

/// Run `body` with each real recording critical section entered on this thread
/// paused at `pause`, which runs under the record lock.
#[cfg(all(test, feature = "test-support"))]
fn with_record_gate_for_test<T>(pause: impl Fn() + 'static, body: impl FnOnce() -> T) -> T {
    struct Clear;
    impl Drop for Clear {
        fn drop(&mut self) {
            RECORD_GATE.with(|gate| *gate.borrow_mut() = None);
        }
    }
    RECORD_GATE.with(|gate| *gate.borrow_mut() = Some(Box::new(pause)));
    let _clear = Clear;
    body()
}

#[cfg(feature = "test-support")]
impl PeerBoundaryObservation {
    fn new() -> Self {
        Self {
            inner: Arc::new(PeerBoundaryCounters {
                peer_starts: std::sync::atomic::AtomicU64::new(0),
                accepted_submits: std::sync::atomic::AtomicU64::new(0),
                armed: std::sync::atomic::AtomicBool::new(true),
                consumed: std::sync::atomic::AtomicBool::new(false),
                runtime_bound: std::sync::atomic::AtomicBool::new(false),
                hub_bound: std::sync::atomic::AtomicBool::new(false),
                record_lock: std::sync::Mutex::new(()),
            }),
        }
    }

    fn with_record_lock<T>(&self, body: impl FnOnce() -> T) -> T {
        let _guard = self
            .inner
            .record_lock
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        body()
    }

    /// Actual `NativePeerRuntime::start` transitions observed, once each.
    pub fn peer_starts(&self) -> u64 {
        self.with_record_lock(|| {
            self.inner
                .peer_starts
                .load(std::sync::atomic::Ordering::SeqCst)
        })
    }

    /// Successful insertions of the actual `Frame::Submit` into a link queue,
    /// after the transport permit and the insertion, whether or not a receiver
    /// ever consumed it.
    pub fn accepted_submits(&self) -> u64 {
        self.with_record_lock(|| {
            self.inner
                .accepted_submits
                .load(std::sync::atomic::Ordering::SeqCst)
        })
    }

    /// Whether the observation is still armed for its one runtime.
    pub fn is_armed(&self) -> bool {
        self.with_record_lock(|| self.inner.armed.load(std::sync::atomic::Ordering::SeqCst))
    }

    /// Whether `prepare_with_worker` consumed this registration.
    pub fn is_consumed(&self) -> bool {
        self.inner
            .consumed
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Whether the exact prepared runtime received this handle.
    pub fn is_runtime_bound(&self) -> bool {
        self.inner
            .runtime_bound
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Whether the exact prepared hub received this handle.
    pub fn is_hub_bound(&self) -> bool {
        self.inner
            .hub_bound
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Stop counting; the values remain readable for the fixture's records.
    /// Releases this handle's reserved key. An entry of this handle's identity
    /// only is removed; a handle dropped without disarming releases its key
    /// as well.
    pub fn disarm(&self) {
        self.with_record_lock(|| {
            self.inner
                .armed
                .store(false, std::sync::atomic::Ordering::SeqCst);
        });
        unregister_peer_boundary(self);
    }

    fn mark_consumed(&self) {
        self.inner
            .consumed
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn mark_runtime_bound(&self) {
        self.inner
            .runtime_bound
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    pub(crate) fn mark_hub_bound(&self) {
        self.inner
            .hub_bound
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn record_start(&self) {
        self.with_record_lock(|| {
            #[cfg(all(test, feature = "test-support"))]
            pause_record_for_test();
            if self.inner.armed.load(std::sync::atomic::Ordering::SeqCst) {
                self.inner
                    .peer_starts
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        });
    }

    pub(crate) fn record_accepted_submit(&self) {
        self.with_record_lock(|| {
            #[cfg(all(test, feature = "test-support"))]
            pause_record_for_test();
            if self.inner.armed.load(std::sync::atomic::Ordering::SeqCst) {
                self.inner
                    .accepted_submits
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        });
    }
}

/// Registered observations by the exact listener status path of an invented
/// project. A key stays reserved from registration until its handle disarms or
/// every handle clone drops, so no second observer can overlap a live one. The
/// take is one-shot per registration: the next `prepare_with_worker` for that
/// path consumes it.
/// An observation entry: its listener key and the counters it reserves them for.
#[cfg(feature = "test-support")]
type PeerBoundaryHook = (std::path::PathBuf, std::sync::Weak<PeerBoundaryCounters>);

#[cfg(feature = "test-support")]
static PEER_BOUNDARY_HOOKS: std::sync::Mutex<Vec<PeerBoundaryHook>> =
    std::sync::Mutex::new(Vec::new());

/// Key the listener status path exactly as both sides construct it.
#[cfg(feature = "test-support")]
fn boundary_key(listener_status: &std::path::Path) -> std::path::PathBuf {
    let joined = if listener_status.is_absolute() {
        listener_status.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(listener_status))
            .unwrap_or_else(|_| listener_status.to_path_buf())
    };
    let mut key = std::path::PathBuf::new();
    for part in joined.components() {
        match part {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                key.pop();
            }
            other => key.push(other.as_os_str()),
        }
    }
    key
}

/// Drop entries whose handles are all gone, then return the live one for `key`.
#[cfg(feature = "test-support")]
fn live_boundary_hook(
    hooks: &mut Vec<PeerBoundaryHook>,
    key: &std::path::Path,
) -> Option<Arc<PeerBoundaryCounters>> {
    hooks.retain(|(_, hooked)| hooked.strong_count() > 0);
    hooks
        .iter()
        .find(|(hooked, _)| hooked == key)
        .and_then(|(_, hooked)| hooked.upgrade())
}

/// Take the live registration for `listener_status` if no preparation has
/// consumed it. The key stays reserved; the entry goes when its handle disarms
/// or drops.
#[cfg(feature = "test-support")]
fn take_boundary_hook(listener_status: &std::path::Path) -> Option<PeerBoundaryObservation> {
    let key = boundary_key(listener_status);
    let mut hooks = PEER_BOUNDARY_HOOKS
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let inner = live_boundary_hook(&mut hooks, &key)?;
    let observation = PeerBoundaryObservation { inner };
    if observation.is_consumed() {
        return None;
    }
    observation.mark_consumed();
    Some(observation)
}

#[cfg(feature = "test-support")]
fn unregister_peer_boundary(observation: &PeerBoundaryObservation) {
    let mut hooks = PEER_BOUNDARY_HOOKS
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    hooks.retain(|(_, hooked)| {
        hooked
            .upgrade()
            .is_none_or(|hooked| !Arc::ptr_eq(&hooked, &observation.inner))
    });
}

/// Bind a consumed registration to the exact prepared runtime and hub.
#[cfg(feature = "test-support")]
fn bind_prepared_boundary(
    hub: &LinkHub,
    listener_status: &std::path::Path,
) -> Option<PeerBoundaryObservation> {
    let boundary = take_boundary_hook(listener_status);
    if let Some(boundary) = &boundary {
        boundary.mark_runtime_bound();
        hub.bind_test_boundary(boundary.clone());
    }
    boundary
}

/// Transport held by the native runtime through shutdown. Native inbound
/// execution uses injected owner operations and existing peer metadata only;
/// it never constructs FullEngine or a file execution/rehydration adapter.
/// Legacy PeerRuntime constructors retain their existing worker.
///
/// Prepare before dispatch. The facade owns SQLite known-commit operations and
/// complete discovery, and the issuer must come from that same held owner.
/// Registering a stream is not settlement or execution custody. After taking
/// streams, retain and consume all of them through native finish/closure; call
/// ack_finished only after known durable settlement. Unknown is never a retry.
pub struct NativePeerRuntime {
    ctx: LinkContext,
    hub: Arc<LinkHub>,
    recovered: Vec<RemoteExecuteHandle>,
    manager: Option<LinkManager>,
    started: bool,
    admission: PeerWorkerAdmission,
    cleanup: Option<Arc<PeerWorkerCleanup>>,
    listener_start: Option<tokio::sync::oneshot::Sender<PreparedListener>>,
    listener: Option<PreparedListener>,
    listen_addr: Option<std::net::SocketAddr>,
    listener_status: Option<tokio::sync::watch::Receiver<Option<PeerListenerSnapshot>>>,
    #[cfg(feature = "test-support")]
    boundary: Option<PeerBoundaryObservation>,
}

impl NativePeerRuntime {
    /// Arm the E723 P2 boundary counters for the next runtime prepared with
    /// this exact `listener_status` path. One-shot; the handle is readable
    /// through teardown. Test-support only: a normal or release build has no
    /// registry and no counters. The key stays reserved until the handle
    /// disarms or drops; a second live registration for the same listener
    /// status is refused.
    #[cfg(feature = "test-support")]
    pub fn observe_test_boundaries(
        listener_status: &std::path::Path,
    ) -> Result<PeerBoundaryObservation> {
        let key = boundary_key(listener_status);
        let observation = PeerBoundaryObservation::new();
        let mut hooks = PEER_BOUNDARY_HOOKS
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if live_boundary_hook(&mut hooks, &key).is_some() {
            return Err(Error::invalid_arguments(
                "duplicate live peer boundary observation for this listener status",
            ));
        }
        hooks.push((key, Arc::downgrade(&observation.inner)));
        Ok(observation)
    }

    /// Install the issuer and the complete discovery set before any network
    /// task exists. Any invalid/duplicate row refuses the whole construction.
    /// No stream escapes on failure and no socket has been opened.
    pub async fn prepare(
        owner: Arc<dyn PeerFacade>,
        issuer: Box<dyn PeerAuthority>,
    ) -> Result<Self> {
        let startup = owner.prepare().await?;
        if !crate::protocol::valid_instance_id(&startup.instance_id)
            || startup.name.is_empty()
            || startup.name.contains('@')
        {
            return Err(Error::invalid_arguments("Invalid native peer identity"));
        }
        let ctx = LinkContext::native(
            owner.clone(),
            Shutdown::default(),
            startup.instance_id,
            startup.name,
        );
        // Read/validate registrations while still in the no-network phase.
        ctx.configs().await?;
        let hub = Arc::new(LinkHub::native(owner));
        hub.install_peer_authority(issuer)?;
        let mut keys = BTreeSet::new();
        let mut recovered = Vec::with_capacity(startup.recovered.len());
        for recovery in startup.recovered {
            let (alias, key) = match &recovery {
                RemoteRecovery::Bound(
                    ExecutionIdentity::PeerV2 {
                        alias,
                        execution_key,
                        ..
                    },
                    _,
                ) => (alias, execution_key),
                RemoteRecovery::Bound(..) => {
                    return Err(Error::invalid_arguments("Expected native peer binding"));
                }
                RemoteRecovery::Uncertain { alias, exec_key } => (alias, exec_key),
            };
            orch_infra::storage::remote::validate_alias(alias)?;
            // Native execution keys use exact UTF-8 bytes, including historical
            // control characters. Only the canonical byte bounds apply.
            if key.is_empty() || key.len() > 256 || !keys.insert((alias.clone(), key.clone())) {
                return Err(Error::invalid_arguments(
                    "Invalid or duplicate native peer execution key",
                ));
            }
            recovered.push(match recovery {
                RemoteRecovery::Bound(binding, after_seq) => {
                    hub.rehydrate_numbered(binding, after_seq)?
                }
                RemoteRecovery::Uncertain { alias, exec_key } => {
                    hub.rehydrate_uncertain(&alias, &exec_key)?
                }
            });
        }
        Ok(Self {
            ctx,
            hub,
            recovered,
            manager: None,
            started: false,
            admission: PeerWorkerAdmission::default(),
            cleanup: None,
            listener_start: None,
            listener: None,
            listen_addr: None,
            listener_status: None,
            #[cfg(feature = "test-support")]
            boundary: None,
        })
    }

    /// Prepare the existing listener with native operations and the project's
    /// existing FileRemoteStore. `listener_status` is its remotes/_listener.json
    /// path, supplied by trusted composition, never by a remote request.
    /// Both owners complete fallible preparation before bind/dial/accept. The
    /// same Arc supplies both operation ports; neither port is a file engine.
    pub async fn prepare_with_worker<T: PeerFacade + PeerWorker + 'static>(
        owner: Arc<T>,
        issuer: Box<dyn PeerAuthority>,
        metadata: FileRemoteStore,
        listener_status: std::path::PathBuf,
        listen: &str,
    ) -> Result<Self> {
        let worker: Arc<dyn PeerWorker> = owner.clone();
        let mut runtime = Self::prepare(owner, issuer).await?;
        #[cfg(feature = "test-support")]
        {
            // Bind before any fallible step can start the runtime: the armed
            // registration is consumed for this exact invented project.
            runtime.boundary = bind_prepared_boundary(&runtime.hub, &listener_status);
        }
        worker.prepare().await?;
        // Retain cleanup as soon as worker preparation succeeds, including
        // cancellation or failure of the remaining metadata/bind preparation.
        let (start, ready) = tokio::sync::oneshot::channel::<PreparedListener>();
        let cleanup_owner = worker.clone();
        let task = tokio::spawn(async move {
            let mut errors = vec![];
            let status = if let Ok(prepared) = ready.await {
                let result = prepared.worker.clone().listen(prepared.socket).await;
                errors.extend(prepared.worker.take_cleanup_errors());
                if let Err(error) = result {
                    errors.push(error.into());
                }
                Some((prepared.status, prepared.addr))
            } else {
                None
            };
            if let Err(error) = cleanup_owner.shutdown().await {
                errors.push(error.into());
            }
            if let Some((status, addr)) = status
                && let Err(error) = status.clear(&addr).await
            {
                errors.push(error.into());
            }
            errors
        });
        let cleanup = Arc::new(PeerWorkerCleanup::new(task));
        worker.retain_transport(cleanup.clone());
        runtime.cleanup = Some(cleanup);
        runtime.listener_start = Some(start);
        metadata.list().await?;
        if metadata.peer_id().await? != runtime.ctx.instance_id {
            return Err(Error::invalid_arguments(
                "Native peer metadata identity mismatch",
            ));
        }
        if let Some(inbound) = metadata.read_inbound().await? {
            metadata.write_inbound(&inbound).await?;
        }
        let status = NativeListenerStatus::prepare(listener_status).await?;
        let listener = tokio::net::TcpListener::bind(listen)
            .await
            .map_err(|error| Error::other(format!("Listen on {listen}: {error}")))?;
        let bound = listener
            .local_addr()
            .map_err(|error| Error::other(format!("peer listener: {error}")))?;
        runtime.listen_addr = Some(bound);
        let (publish, observe) = tokio::sync::watch::channel(Some(PeerListenerSnapshot {
            bound,
            controller: None,
        }));
        runtime.listener_status = Some(observe);
        runtime.listener = Some(PreparedListener {
            worker: Arc::new(crate::worker::Listener::native(
                runtime.ctx.clone(),
                worker,
                runtime.admission.clone(),
                metadata,
                status.clone(),
                publish,
            )),
            socket: listener,
            status,
            addr: bound.to_string(),
        });
        Ok(runtime)
    }

    /// Bound address is available during preparation; admission starts at start.
    pub fn listen_addr(&self) -> Option<std::net::SocketAddr> {
        self.listen_addr
    }

    /// Observe the live listener without retaining its socket or session owner.
    pub fn listener_observation(
        &self,
    ) -> Option<tokio::sync::watch::Receiver<Option<PeerListenerSnapshot>>> {
        self.listener_status.clone()
    }

    /// Transfer recovered streams once. Until then the transport retains them,
    /// including across start; discovery is never substituted for consumption.
    pub fn take_recovered(&mut self) -> Vec<RemoteExecuteHandle> {
        std::mem::take(&mut self.recovered)
    }

    /// Begin links only after the owner's fallible startup and custody setup.
    /// Repeated calls do not create duplicate links.
    pub fn start(&mut self) {
        if !self.started {
            self.started = true;
            if let Some(listener) = self.listener.take() {
                // The receiver cannot accept before successful preparation
                // has synchronously transferred cleanup ownership.
                let _ = self
                    .listener_start
                    .take()
                    .expect("prepared listener start")
                    .send(listener);
            }
            self.manager = Some(LinkManager(tokio::spawn(crate::link::manage_owner(
                self.ctx.clone(),
                self.hub.clone(),
            ))));
            #[cfg(feature = "test-support")]
            if let Some(boundary) = &self.boundary {
                boundary.record_start();
            }
            // The hub's boundary is armed from prepare; start is the actual
            // listener handoff and manager launch acknowledged above.
        }
    }

    pub fn execution_authority(&self) -> Arc<dyn RemoteExecutionAuthority> {
        self.hub.clone()
    }
    pub fn acceptance(&self) -> Arc<dyn orch_engine::joined_controls::Acceptance> {
        self.hub.clone()
    }

    pub fn bridge(&self) -> Arc<dyn RemoteBridge> {
        self.hub.clone()
    }

    /// Revoke native admission, then await every link/state phase outside the
    /// writer. Does not finish, release, or invent outcomes for durable rows.
    /// Returns whether all outbound joins and inbound cleanup succeeded.
    pub async fn shutdown(mut self) -> bool {
        revoke_admission(&self.ctx.stop, &self.admission);
        self.hub.stop_native();
        self.listener.take();
        self.listener_start.take();
        join_shutdown(self.manager.take(), self.cleanup.as_deref(), |error| {
            self.ctx.error(
                error.to_string(),
                "Native inbound worker shutdown failed".into(),
            );
        })
        .await
    }
}

impl Drop for NativePeerRuntime {
    fn drop(&mut self) {
        revoke_admission(&self.ctx.stop, &self.admission);
        self.hub.stop_native();
        self.manager.take();
        self.listener.take();
        self.listener_start.take();
    }
}

pub(crate) fn revoke_admission(stop: &Shutdown, admission: &PeerWorkerAdmission) {
    // Outbound spawns hold a read borrow of this watch. Revoke inbound
    // admission under the write lock so a spawn cannot pass it.
    stop.0.send_modify(|stopping| {
        admission.revoke();
        *stopping = true;
    });
}

struct LinkManager(tokio::task::JoinHandle<bool>);

impl Drop for LinkManager {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn join_shutdown(
    manager: Option<LinkManager>,
    cleanup: Option<&PeerWorkerCleanup>,
    report_cleanup_error: impl Fn(&PeerWorkerCleanupFailure),
) -> bool {
    let mut clean = match manager {
        Some(mut manager) => match (&mut manager.0).await {
            Ok(clean) => clean,
            Err(error) => {
                tracing::error!(
                    panicked = error.is_panic(),
                    "Native peer manager join failed"
                );
                false
            }
        },
        None => true,
    };
    if let Some(cleanup) = cleanup {
        for error in cleanup.drain().await {
            report_cleanup_error(&error);
            clean = false;
        }
    }
    clean
}

struct PreparedListener {
    worker: Arc<crate::worker::Listener>,
    socket: tokio::net::TcpListener,
    status: NativeListenerStatus,
    addr: String,
}

// Native listeners in this process serialize preparation, publication and
// check/unlink for a canonical status path. A replacement owns a fresh token;
// old sessions cannot republish or clear it, even when the address is reused.
// This is routing metadata, not a lock against external/legacy file writers.
#[derive(Clone)]
pub(crate) struct NativeListenerStatus {
    path: std::path::PathBuf,
    token: Arc<()>,
}
static STATUS_OWNERS: tokio::sync::Mutex<
    std::collections::BTreeMap<std::path::PathBuf, std::sync::Weak<()>>,
> = tokio::sync::Mutex::const_new(std::collections::BTreeMap::new());

impl NativeListenerStatus {
    async fn prepare(path: std::path::PathBuf) -> Result<Self> {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| std::path::Path::new("."));
        orch_infra::storage::fs_utils::ensure_dir(parent).await?;
        let parent = tokio::fs::canonicalize(parent)
            .await
            .map_err(|error| Error::io("Resolve native listener status", parent, error))?;
        let path =
            parent
                .join(path.file_name().ok_or_else(|| {
                    Error::invalid_arguments("Expected listener status filename")
                })?);
        let status = Self {
            path,
            token: Arc::new(()),
        };
        // These small metadata jobs retain the lock through I/O even if their
        // waiter is cancelled. No read/check/unlink or rename escapes the lock.
        tokio::spawn(async move {
            let mut owners = STATUS_OWNERS.lock().await;
            match tokio::fs::remove_file(&status.path).await {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(Error::io(
                        "Remove stale listener status",
                        &status.path,
                        error,
                    ));
                }
            }
            owners.retain(|_, token| token.strong_count() > 0);
            owners.insert(status.path.clone(), Arc::downgrade(&status.token));
            Ok(status)
        })
        .await
        .map_err(|error| Error::other(format!("Prepare native listener status: {error}")))?
    }

    fn owns(
        &self,
        owners: &std::collections::BTreeMap<std::path::PathBuf, std::sync::Weak<()>>,
    ) -> bool {
        owners
            .get(&self.path)
            .is_some_and(|token| token.ptr_eq(&Arc::downgrade(&self.token)))
    }

    pub(crate) async fn publish(&self, addr: &str, name: Option<&str>) -> Result<()> {
        let status = self.clone();
        let stamp = serde_json::json!({ "listen_addr": addr, "controller_name": name,
            "pid": std::process::id() });
        tokio::spawn(async move {
            let owners = STATUS_OWNERS.lock().await;
            if !status.owns(&owners) {
                return Ok(());
            }
            orch_infra::storage::fs_utils::write_json_with_mode(
                &status.path,
                &stamp,
                orch_infra::storage::fs_utils::owner_only(),
            )
            .await
        })
        .await
        .map_err(|error| Error::other(format!("Publish native listener status: {error}")))?
    }

    async fn clear(&self, addr: &str) -> Result<()> {
        let status = self.clone();
        let addr = addr.to_owned();
        tokio::spawn(async move {
            let owners = STATUS_OWNERS.lock().await;
            if !status.owns(&owners) {
                return Ok(());
            }
            clear_native_listener_status(&status.path, &addr).await
        })
        .await
        .map_err(|error| Error::other(format!("Clear native listener status: {error}")))?
    }
}

// Caller holds STATUS_OWNERS through this complete operation.
async fn clear_native_listener_status(path: &std::path::Path, addr: &str) -> Result<()> {
    let bytes = match tokio::fs::read(path).await {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(Error::io("Read native listener status", path, error)),
    };
    let stamp: serde_json::Value = serde_json::from_slice(&bytes)
        .map_err(|error| Error::serde("Read native listener status", path, error))?;
    if stamp["pid"].as_u64() != Some(u64::from(std::process::id()))
        || stamp["listen_addr"].as_str() != Some(addr)
    {
        return Ok(());
    }
    match tokio::fs::remove_file(path).await {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(Error::io("Clear native listener status", path, error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn shutdown_joins_inbound_cleanup_after_manager_failure() {
        let panicked = tokio::spawn(async { panic!("scripted manager panic") });
        let cancelled = tokio::spawn(std::future::pending());
        cancelled.abort();
        let failed_link = tokio::spawn(async { false });
        for manager in [panicked, cancelled, failed_link] {
            let (entered, waiting) = tokio::sync::oneshot::channel();
            let (release, held) = tokio::sync::oneshot::channel();
            let cleanup = PeerWorkerCleanup::new(tokio::spawn(async move {
                entered.send(()).expect("inbound cleanup entered");
                held.await.expect("release the inbound cleanup");
                Vec::new()
            }));
            waiting.await.expect("inbound cleanup is waiting");
            let shutdown = join_shutdown(Some(LinkManager(manager)), Some(&cleanup), |_| {});
            tokio::pin!(shutdown);
            tokio::select! {
                biased;
                result = &mut shutdown => panic!("stop returned before inbound cleanup: {result}"),
                () = tokio::task::yield_now() => {}
            }
            release.send(()).expect("inbound cleanup is held");
            assert!(!shutdown.await);
        }
    }

    #[tokio::test]
    async fn shutdown_reports_inbound_join_failure_without_outbound_work() {
        let task = tokio::spawn(std::future::pending());
        task.abort();
        let cleanup = PeerWorkerCleanup::new(task);
        assert!(!join_shutdown(None, Some(&cleanup), |_| {}).await);
        assert!(join_shutdown(None, None, |_| {}).await);
    }

    #[tokio::test]
    async fn dropping_shutdown_aborts_a_pending_manager() {
        let (held, released) = tokio::sync::oneshot::channel::<()>();
        let manager = LinkManager(tokio::spawn(async move {
            let _held = held;
            std::future::pending().await
        }));
        let mut shutdown = Box::pin(join_shutdown(Some(manager), None, |_| {}));
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(shutdown.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        drop(shutdown);
        released
            .await
            .expect_err("dropped manager released its sender");
    }

    #[tokio::test]
    async fn replacement_status_owns_same_address_through_canonical_parent() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("remotes");
        tokio::fs::create_dir(&dir).await.unwrap();
        let old = NativeListenerStatus::prepare(dir.join("_listener.json"))
            .await
            .unwrap();
        let addr = "127.0.0.1:12345";
        old.publish(addr, Some("old")).await.unwrap();
        // Lexical aliases of the same parent must use the same ownership gate.
        let replacement = NativeListenerStatus::prepare(dir.join("../remotes/_listener.json"))
            .await
            .unwrap();
        replacement.publish(addr, Some("new")).await.unwrap();
        let published = tokio::fs::read(&replacement.path).await.unwrap();
        old.publish(addr, None).await.unwrap();
        old.clear(addr).await.unwrap();
        assert_eq!(tokio::fs::read(&replacement.path).await.unwrap(), published);
        replacement.clear(addr).await.unwrap();
        assert!(!replacement.path.exists());
    }

    #[cfg(feature = "test-support")]
    #[test]
    fn boundary_observation_counts_starts_and_submits_and_disarms() {
        let observation = PeerBoundaryObservation::new();
        assert!(observation.is_armed());
        assert_eq!(observation.peer_starts(), 0);
        assert_eq!(observation.accepted_submits(), 0);
        observation.record_start();
        observation.record_accepted_submit();
        assert_eq!(observation.peer_starts(), 1);
        assert_eq!(observation.accepted_submits(), 1);
        observation.disarm();
        observation.record_start();
        observation.record_accepted_submit();
        assert_eq!(observation.peer_starts(), 1);
        assert_eq!(observation.accepted_submits(), 1);
        assert!(!observation.is_armed());
    }

    #[cfg(feature = "test-support")]
    #[test]
    fn boundary_registration_is_one_shot_and_isolated_by_listener_status() {
        let temp = tempfile::tempdir().expect("invented listener tempdir");
        let one = temp.path().join("one").join("_listener.json");
        let two = temp.path().join("two").join("_listener.json");
        let armed = NativePeerRuntime::observe_test_boundaries(&one)
            .expect("register exact listener status");
        assert_eq!(armed.peer_starts(), 0);
        assert!(take_boundary_hook(&one).is_some());
        assert!(take_boundary_hook(&one).is_none());
        assert!(take_boundary_hook(&two).is_none());
        armed.disarm();
    }

    #[cfg(feature = "test-support")]
    #[test]
    fn boundary_duplicate_live_listener_status_is_rejected() {
        let temp = tempfile::tempdir().expect("invented listener tempdir");
        let status = temp.path().join("dup").join("_listener.json");
        let armed = NativePeerRuntime::observe_test_boundaries(&status)
            .expect("first live listener registration");
        let duplicate = NativePeerRuntime::observe_test_boundaries(&status);
        assert!(
            duplicate.is_err(),
            "a second live registration for the same listener status must fail"
        );
        armed.disarm();
    }

    #[cfg(feature = "test-support")]
    #[test]
    fn boundary_zero_event_disarm_rearms_same_listener_and_old_handle_cannot_steal() {
        let temp = tempfile::tempdir().expect("invented listener tempdir");
        let status = temp.path().join("rearm").join("_listener.json");
        let first = NativePeerRuntime::observe_test_boundaries(&status)
            .expect("first listener registration");
        first.disarm();
        assert_eq!(first.peer_starts(), 0);
        let live = NativePeerRuntime::observe_test_boundaries(&status)
            .expect("same listener status rearms after zero-event disarm");
        first.disarm();
        drop(first);
        let taken = take_boundary_hook(&status).expect("live handle keeps the rearmed entry");
        taken.record_start();
        assert_eq!(live.peer_starts(), 1);
        live.disarm();
    }

    #[cfg(feature = "test-support")]
    #[test]
    fn boundary_consumption_is_independent_of_armed_state() {
        let temp = tempfile::tempdir().expect("invented listener tempdir");
        let status = temp.path().join("bind").join("_listener.json");
        let wrong = temp.path().join("other").join("_listener.json");
        let hub = crate::link::LinkHub::new(std::sync::Arc::new(
            orch_core::test_support::FakeMessageStore::new(),
        ));
        let armed = NativePeerRuntime::observe_test_boundaries(&status)
            .expect("register listener before preparation");
        assert!(armed.is_armed());
        assert!(!armed.is_consumed());
        assert!(!armed.is_runtime_bound());
        assert!(!armed.is_hub_bound());
        // Parked eligibility: preparation has not consumed the registration.
        assert!(armed.is_armed());
        assert!(!armed.is_consumed());
        assert!(
            bind_prepared_boundary(&hub, &wrong).is_none(),
            "a wrong listener key must not consume the live registration"
        );
        assert!(!armed.is_consumed());
        let bound = bind_prepared_boundary(&hub, &status)
            .expect("prepared runtime consumes the exact listener registration");
        assert!(armed.is_consumed());
        assert!(armed.is_runtime_bound());
        assert!(armed.is_hub_bound());
        assert!(armed.is_armed());
        bound.record_start();
        assert_eq!(armed.peer_starts(), 1);
        armed.disarm();
        assert!(!armed.is_armed());
        assert!(armed.is_consumed());
        assert!(armed.is_runtime_bound());
        assert!(armed.is_hub_bound());
    }

    #[cfg(feature = "test-support")]
    #[test]
    fn boundary_consumed_handle_reserves_its_key_until_disarm() {
        let temp = tempfile::tempdir().expect("invented listener tempdir");
        let status = temp.path().join("reserved").join("_listener.json");
        let first = NativePeerRuntime::observe_test_boundaries(&status)
            .expect("first listener registration");
        let taken = take_boundary_hook(&status).expect("first listener take");
        taken.record_start();
        assert_eq!(first.peer_starts(), 1);
        assert!(first.is_armed(), "a consumed handle stays armed");
        assert!(first.is_consumed());
        assert!(
            NativePeerRuntime::observe_test_boundaries(&status).is_err(),
            "a consumed handle that is still armed must keep its key reserved"
        );
        assert!(
            take_boundary_hook(&status).is_none(),
            "a consumed registration is not taken twice"
        );
        first.disarm();
        assert!(!first.is_armed());
        let live = NativePeerRuntime::observe_test_boundaries(&status)
            .expect("same listener status rearms after disarm");
        // The stale handles cannot take or release the replacement's entry.
        drop(first);
        drop(taken);
        let next = take_boundary_hook(&status).expect("replacement keeps the rearmed entry");
        assert!(
            std::sync::Arc::ptr_eq(&next.inner, &live.inner),
            "the next runtime binds the replacement"
        );
        next.record_start();
        assert_eq!(live.peer_starts(), 1);
        live.disarm();
    }

    #[cfg(feature = "test-support")]
    #[test]
    fn boundary_dropped_handle_releases_its_key() {
        let temp = tempfile::tempdir().expect("invented listener tempdir");
        let status = temp.path().join("dropped").join("_listener.json");
        let dropped = NativePeerRuntime::observe_test_boundaries(&status)
            .expect("first listener registration");
        drop(dropped);
        let live = NativePeerRuntime::observe_test_boundaries(&status)
            .expect("a dropped handle reserves nothing");
        let taken = take_boundary_hook(&status).expect("live handle owns the entry");
        assert!(std::sync::Arc::ptr_eq(&taken.inner, &live.inner));
        taken.record_start();
        assert_eq!(live.peer_starts(), 1);
        live.disarm();
    }

    #[cfg(feature = "test-support")]
    #[test]
    fn boundary_disarm_waits_for_in_flight_record() {
        let observation = PeerBoundaryObservation::new();
        let entered = std::sync::Arc::new(std::sync::Barrier::new(2));
        let attempting = std::sync::Arc::new(std::sync::Barrier::new(2));
        let release = std::sync::Arc::new(std::sync::Barrier::new(2));
        let writer = observation.clone();
        let writer_entered = entered.clone();
        let writer_attempting = attempting.clone();
        let writer_release = release.clone();
        // The real record call is paused inside its own critical section until
        // the disarmer has begun calling disarm, so disarm contends for the
        // lock the record already holds.
        let writer_thread = std::thread::spawn(move || {
            let recording = writer.clone();
            with_record_gate_for_test(
                move || {
                    writer_entered.wait();
                    writer_attempting.wait();
                    writer_release.wait();
                },
                move || recording.record_start(),
            );
        });
        entered.wait();
        let disarmer = observation.clone();
        let disarm_thread = std::thread::spawn(move || {
            attempting.wait();
            disarmer.disarm();
        });
        release.wait();
        writer_thread
            .join()
            .expect("in-flight peer record thread joins");
        disarm_thread.join().expect("peer disarm thread joins");
        assert_eq!(observation.peer_starts(), 1);
        observation.record_start();
        assert_eq!(observation.peer_starts(), 1);
        assert!(!observation.is_armed());
    }
}
