//! The in-process daemon harness (design D12, harness-design §1). Behind the
//! `testing` feature: a dev-dependency of `orch-cli` and this crate's tests,
//! never compiled into a release binary.
//!
//! The harness is the real daemon front end mounted on a byte stream. By
//! default each [`DaemonHarness::connect`] hands out a `tokio::io::duplex`
//! pair whose server half runs the production session code (handshake,
//! framing, validation, dispatch). [`HarnessBuilder::on_socket`] binds a real
//! Unix listener at a short path for the transport, credential and lifecycle
//! tests that need one. Seams map to existing engine injections.
//!
//! A pointed project (`.orch-project`) is served by the SQLite daemon on a
//! bound socket (Linux only), with dispatch off and no file engine: seed it
//! through a client or [`DaemonHarness::access`].
//!
//! Hermetic by construction: the project is a fresh temp dir (or the
//! caller's). Children and discovery get an immutable private HOME, TMPDIR,
//! global config path and empty executable directory on PATH. Tests may replace
//! that environment explicitly. The scratch directory, including a bound socket
//! under the process temp root (or `/tmp` when the socket would exceed its byte
//! limit), is retained until accepted work drains. Nothing
//! here dials a daemon the harness did not start.

mod output;
/// Capture this exact test in a private process before running its scenario.
/// Return from the caller when true; false means the isolated child should run
/// the unchanged body. The parent checks status, framing and private HOME, and
/// retains both child streams as labelled diagnostics on failure.
pub fn capture_test_output(name: &str) -> bool {
    output::capture_test_output(name)
}

use crate::DaemonError;
use crate::lifecycle::{BringUp, DaemonExit, DispatchMode, Running, internal_context};
use crate::ops::ServiceHandler;
use crate::session::{Peer, Server};
use orch_core::store::{Filter, StoreError};
#[cfg(target_os = "linux")]
use orch_core::store::{ReadSnapshot, UnitOfWork, WriteWork};
use orch_core::{Clock, IdGenerator, ProcessManager};
#[cfg(target_os = "linux")]
use orch_engine::{NativeReadError, SnapshotWork};
use orch_proto::ops::Request;
use orch_proto::ops::args::DispatchTickArgs;
use orch_proto::ops::results::TickResult;
use std::path::{Path, PathBuf};
#[cfg(target_os = "linux")]
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::watch;

/// Exercise the detached child's real capped stderr writer in a fresh test
/// process whose stderr already points at its private daemon.log.
pub fn with_detached_stderr<T>(root: &Path, run: impl FnOnce() -> T) -> Result<T, DaemonError> {
    let _log = crate::detach::DetachedLog::capture(root)?;
    Ok(run())
}

/// A client's byte stream to a harness daemon: a duplex half, or a connected
/// Unix stream when the harness runs [`HarnessBuilder::on_socket`]. The
/// handshake has **not** been sent; the client (or test) speaks first.
pub struct ClientEndpoint {
    stream: Box<dyn ClientStream>,
}

/// Any bidirectional async byte stream a client can use.
pub trait ClientStream: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> ClientStream for T {}

impl ClientEndpoint {
    pub fn into_stream(self) -> Box<dyn ClientStream> {
        self.stream
    }
}

/// What an access to a SQLite harness daemon answers with.
#[cfg(target_os = "linux")]
pub(crate) type Accessed<T> = Pin<Box<dyn Future<Output = T> + Send>>;

/// One snapshot read whose value leaves through the caller's own channel.
#[cfg(target_os = "linux")]
pub(crate) type AccessRead =
    Box<dyn for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, ()> + Send>;

/// What composition gives the harness of a SQLite daemon's storage.
#[cfg(target_os = "linux")]
pub(crate) trait OwnerAccess: Send + Sync {
    fn read(&self, work: AccessRead) -> Accessed<Result<(), NativeReadError>>;
    fn write(&self, work: WriteWork) -> Accessed<Result<(), NativeReadError>>;
}

/// Snapshot reads and units of work on a SQLite harness daemon's project, as
/// its owner, for **test code only**. Each is refused once a stop began.
#[cfg(target_os = "linux")]
#[derive(Clone, Copy)]
pub struct ProjectAccess<'a>(&'a dyn OwnerAccess);

#[cfg(target_os = "linux")]
impl ProjectAccess<'_> {
    /// Run `work` on one committed snapshot.
    pub async fn read<T, W>(&self, work: W) -> Result<T, NativeReadError>
    where
        T: Send + 'static,
        W: for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, T> + Send + 'static,
    {
        let (send, receive) = tokio::sync::oneshot::channel();
        self.0
            .read(Box::new(move |snapshot| {
                let pending = work(snapshot);
                Box::pin(async move {
                    let _ = send.send(pending.await);
                })
            }))
            .await?;
        receive.await.map_err(|_| NativeReadError::Stopping)
    }

    /// Commit `work` as one transaction; an error from it commits nothing.
    pub async fn write<T, W>(&self, work: W) -> Result<T, NativeReadError>
    where
        T: Send + 'static,
        W: FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<T> + Send + 'static,
    {
        let (send, receive) = tokio::sync::oneshot::channel();
        self.0
            .write(Box::new(move |unit| {
                let _ = send.send(work(unit)?);
                Ok(())
            }))
            .await?;
        receive.await.map_err(|_| NativeReadError::Stopping)
    }
}

/// What a pointed harness asks of its daemon. A test stands in one whose stop
/// does not complete.
#[cfg(target_os = "linux")]
trait DraftStop: Send + Sync {
    /// Storage access, where there is a daemon behind it.
    fn access(&self) -> Option<&dyn OwnerAccess>;
    /// Ask for the stop without waiting for it.
    fn request_stop(&self);
    /// Stop and wait; `true` only when the stop answered clean.
    fn stop(&mut self) -> Pin<Box<dyn Future<Output = bool> + Send + '_>>;
}

#[cfg(target_os = "linux")]
impl DraftStop for crate::composition::TestDraft {
    fn access(&self) -> Option<&dyn OwnerAccess> {
        Some(&*self.access)
    }

    fn request_stop(&self) {
        Self::request_stop(self);
    }

    fn stop(&mut self) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        Box::pin(async move { Self::stop(self).await.is_ok() })
    }
}

/// What a joined read of this process takes in place of the system's, for
/// **test code only**. Process-wide: one test per process may set them, which
/// is how nextest runs them.
static HELD_SAMPLE_MS: AtomicI64 = AtomicI64::new(NO_SAMPLE);
static RUN_READ_FAULT: AtomicBool = AtomicBool::new(false);
const NO_SAMPLE: i64 = i64::MIN;

/// `run.timings`' sample time, while a test holds one.
pub(crate) fn held_sample_ms() -> Option<i64> {
    let held = HELD_SAMPLE_MS.load(Ordering::SeqCst);
    (held != NO_SAMPLE).then_some(held)
}

/// The held `run.timings` sample. Released when dropped.
pub struct TimingSample(());

/// Hold this process's `run.timings` sample at `now_ms`, for **test code only**.
pub fn hold_timing_sample(now_ms: i64) -> TimingSample {
    let sample = TimingSample(());
    sample.set_ms(now_ms);
    sample
}

impl TimingSample {
    pub fn set_ms(&self, now_ms: i64) {
        HELD_SAMPLE_MS.store(now_ms, Ordering::SeqCst);
    }
}

impl Drop for TimingSample {
    fn drop(&mut self) {
        HELD_SAMPLE_MS.store(NO_SAMPLE, Ordering::SeqCst);
    }
}

/// The error a list of runs answers with, while [`fail_run_reads`] is held.
pub(crate) fn held_read_fault(filter: &Filter) -> Option<StoreError> {
    (matches!(filter, Filter::Runs { .. }) && RUN_READ_FAULT.load(Ordering::SeqCst)).then(|| {
        StoreError::Backend(orch_core::Error::other(
            "storage_unavailable: injected run read fault",
        ))
    })
}

/// Makes every run list of `run.timings` fail until dropped.
pub struct RunReadFault(());

/// Fail this process's run lists, for **test code only**.
pub fn fail_run_reads() -> RunReadFault {
    RUN_READ_FAULT.store(true, Ordering::SeqCst);
    RunReadFault(())
}

impl Drop for RunReadFault {
    fn drop(&mut self) {
        RUN_READ_FAULT.store(false, Ordering::SeqCst);
    }
}

/// The SQLite daemon of a pointed harness project.
#[cfg(target_os = "linux")]
struct Pointed {
    /// `None` once stopped.
    draft: Option<Box<dyn DraftStop>>,
    /// The stand-in program image writes this if anything ever runs it.
    image_launched: PathBuf,
    /// The directories the harness made: its scratch, and its project when it
    /// made that too. A stop that does not answer clean leaves them on disk,
    /// since the daemon's work may still use them. A drop with no runtime to
    /// drain on, or whose runtime ends before the drain does, removes them
    /// without having seen the stop complete.
    directories: Vec<Arc<tempfile::TempDir>>,
}

/// Never remove these: their daemon was not seen to stop.
#[cfg(target_os = "linux")]
fn keep_on_disk(directories: Vec<Arc<tempfile::TempDir>>) {
    std::mem::forget(directories);
}

#[cfg(target_os = "linux")]
impl Pointed {
    /// Stop and wait. A repeated call answers from the first stop.
    async fn stop(&mut self) -> Result<(), DaemonError> {
        let Some(draft) = self.draft.as_mut() else {
            return Ok(());
        };
        if !draft.stop().await {
            keep_on_disk(std::mem::take(&mut self.directories));
            return Err(DaemonError::StopIncomplete);
        }
        if self.image_launched.exists() {
            return Err(DaemonError::InvalidArguments(
                "the test daemon's stand-in image was launched".into(),
            ));
        }
        Ok(())
    }
}

/// A dropped harness asks for the stop at once and drains in the background.
#[cfg(target_os = "linux")]
impl Drop for Pointed {
    fn drop(&mut self) {
        let Some(mut draft) = self.draft.take() else {
            return;
        };
        draft.request_stop();
        let directories = std::mem::take(&mut self.directories);
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                if draft.stop().await {
                    drop(directories);
                } else {
                    keep_on_disk(directories);
                }
            });
        }
    }
}

/// A file of mode 0700 that records that it was run, and does nothing else.
#[cfg(target_os = "linux")]
fn write_stand_in_image(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::write(path, "#!/bin/sh\n: > \"$0.launched\"\nexit 97\n")?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
}

/// Seams for a harness daemon.
#[derive(Default)]
pub struct HarnessBuilder {
    clock: Option<Arc<dyn Clock>>,
    maintenance_timer: Option<bool>,
    automatic_scheduling: bool,
    ids: Option<Arc<dyn IdGenerator>>,
    processes: Option<Arc<dyn ProcessManager>>,
    isolated_fake_spawns: bool,
    global_config_path: Option<PathBuf>,
    environment: Option<crate::env::Snapshot>,
    agent_image: Option<PathBuf>,
    dispatch: DispatchMode,
    versions: Option<(u32, String)>,
    on_socket: bool,
    listen: Option<String>,
    peer_name: Option<String>,
    without_peer_runtime: bool,
}

/// The duplex buffer per direction: comfortably above one 1 MiB frame so a
/// test can write a whole maximal frame before the daemon reads it.
const DUPLEX_BYTES: usize = 2 * 1024 * 1024;

impl HarnessBuilder {
    /// Inject the clock (context expiry, retry timing).
    pub fn clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = Some(clock);
        self
    }

    /// Enable periodic context expiry and transfer sweeps (enabled by default).
    /// Disable with an injected clock to drive expiry explicitly via
    /// [`DaemonHarness::step_expiry`] or `maintenance.expire_context`.
    pub fn maintenance_timer(mut self, enabled: bool) -> Self {
        self.maintenance_timer = Some(enabled);
        self
    }

    /// Enable the SQLite scheduler loop for a fixture that drives the
    /// dispatch switch. The loop is off by default.
    pub fn with_automatic_scheduling(mut self) -> Self {
        self.automatic_scheduling = true;
        self
    }

    /// Drain peer writers before returning a snapshot-only fixture. Use on a
    /// fresh project before seeding remotes; normal startup recovery still runs.
    /// Incompatible with an explicit peer listener. Live peers remain the default.
    pub fn without_peer_runtime(mut self) -> Self {
        self.without_peer_runtime = true;
        self
    }

    /// Inject the id generator (deterministic output in snapshot tests).
    pub fn ids(mut self, ids: Arc<dyn IdGenerator>) -> Self {
        self.ids = Some(ids);
        self
    }

    /// Inject the process manager (scripted agents for dispatch/cancel).
    pub fn processes(mut self, processes: Arc<dyn ProcessManager>) -> Self {
        self.processes = Some(processes);
        self
    }

    /// Isolate launch, GitWorkspaceManager git/rsync (preparation, cleanup,
    /// changed-files listing) and OpenCode effort-wire probes within this harness.
    /// Requires a non-forking `.processes(...)` manager. Crate-internal real builders
    /// fail closed; external direct Command builders must never opt in. Doctor,
    /// merge, discovery and hostname stay process-wide. Linux admission is unchanged.
    pub fn isolated_fake_spawns(mut self) -> Self {
        self.isolated_fake_spawns = true;
        self
    }

    /// The `orch` binary a SQLite daemon launches agents through, in place of
    /// the stand-in that only records that it ran. A case that uses it starts
    /// real child processes: give it only test-owned agent commands.
    pub fn agent_image(mut self, image: impl Into<PathBuf>) -> Self {
        self.agent_image = Some(image.into());
        self
    }

    /// Where `global.yml` lives; tests must never use the real one.
    pub fn global_config_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.global_config_path = Some(path.into());
        self
    }

    /// Replace the private default environment for this daemon's child processes
    /// and diagnostics. The normal daemon sanitizer is still applied; neither
    /// ambient variables nor harness defaults are merged in. Supply private
    /// HOME/TMPDIR/global config paths and a PATH containing test-owned adapters
    /// when driving model discovery or launch.
    pub fn environment(
        mut self,
        vars: impl IntoIterator<Item = (std::ffi::OsString, std::ffi::OsString)>,
    ) -> Self {
        self.environment = Some(crate::env::capture(vars));
        self
    }

    /// Initial dispatch state; defaults to off, as the real daemon.
    pub fn dispatch(mut self, dispatch: DispatchMode) -> Self {
        self.dispatch = dispatch;
        self
    }

    /// Advertise these versions in the welcome instead of this build's, for
    /// the skew matrix. Affects the handshake only.
    pub fn versions(mut self, protocol: u32, binary: impl Into<String>) -> Self {
        self.versions = Some((protocol, binary.into()));
        self
    }

    /// Start the peer runtime listening on `addr` (`--listen`), e.g.
    /// `127.0.0.1:0`.
    pub fn listen(mut self, addr: impl Into<String>) -> Self {
        self.listen = Some(addr.into());
        self
    }

    /// The peer name (`--peer-name`).
    pub fn peer_name(mut self, name: impl Into<String>) -> Self {
        self.peer_name = Some(name.into());
        self
    }

    /// Also bind a real Unix listener at a short path (≤100 bytes) under a
    /// fresh 0700 temp dir.
    pub fn on_socket(mut self) -> Self {
        self.on_socket = true;
        self
    }

    /// Start on a fresh temp project (the `orch init` equivalent: an empty
    /// `.orchestry/`, which is all the engine requires).
    pub async fn start(self) -> Result<DaemonHarness, DaemonError> {
        let project = tempfile::Builder::new()
            .prefix("orch-harness-")
            .tempdir()
            .map_err(|source| crate::discovery::io_error("create the harness project", source))?;
        let root = project
            .path()
            .canonicalize()
            .map_err(|source| crate::discovery::io_error("resolve the harness project", source))?;
        {
            use std::os::unix::fs::DirBuilderExt;
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(root.join(".orchestry"))
                .map_err(|source| crate::discovery::io_error("create .orchestry", source))?;
        }
        self.launch(root, Some(project), &std::env::temp_dir())
            .await
    }

    /// Start on a project the test pre-seeded.
    pub async fn start_in(self, project_root: &Path) -> Result<DaemonHarness, DaemonError> {
        let root = project_root
            .canonicalize()
            .map_err(|_| DaemonError::NotInitialized)?;
        self.launch(root, None, &std::env::temp_dir()).await
    }

    /// The SQLite start of a pointed project. A failed one is the answer: it
    /// never falls back to the file daemon.
    #[cfg(target_os = "linux")]
    async fn launch_pointed(
        self,
        root: PathBuf,
        project: Option<tempfile::TempDir>,
        tmp: &Path,
    ) -> Result<DaemonHarness, DaemonError> {
        let refused = |why: &str| Err(DaemonError::InvalidArguments(why.into()));
        if self.dispatch == DispatchMode::On {
            return refused("a SQLite test daemon cannot start with dispatch on");
        }
        if self.listen.is_some() || self.peer_name.is_some() {
            return refused("a SQLite test daemon has no peer listener");
        }
        if self.processes.is_some() {
            return refused("a SQLite test daemon takes no process manager");
        }
        // The front is served on a socket, so one is always bound.
        let scratch = harness_scratch(tmp, true).map_err(|source| {
            crate::discovery::io_error("create the harness scratch dir", source)
        })?;
        let socket = scratch.path().join("s");
        let mut snapshot = match self.environment {
            Some(environment) => environment,
            None => default_environment(scratch.path(), &scratch.path().join("global.yml"))?,
        };
        if let Some(path) = self.global_config_path {
            let name = orch_infra::storage::global_config::GLOBAL_CONFIG_PATH_ENV;
            snapshot.base.retain(|(known, _)| known != name);
            snapshot.base.push((name.into(), path.into_os_string()));
        }
        let image = match self.agent_image {
            Some(image) => image,
            None => {
                let image = scratch.path().join("image");
                write_stand_in_image(&image).map_err(|source| {
                    crate::discovery::io_error("write the stand-in image", source)
                })?;
                image
            }
        };
        let image_launched = scratch.path().join("image.launched");
        let defaults = orch_engine::container::EngineSeams::default();
        let seams = crate::composition::TestSeams {
            clock: self.clock.unwrap_or(defaults.clock),
            ids: self.ids.unwrap_or(defaults.ids),
            claude_prompt_directory: scratch.path().join("claude-prompts"),
            versions: self.versions,
            automatic_scheduling: self.automatic_scheduling,
        };
        let start =
            crate::lifecycle::prepare_for_tests(root.clone(), socket.clone(), snapshot, image)?;
        let draft = crate::composition::start_for_tests(*start, seams).await?;
        let scratch = Arc::new(scratch);
        let project = project.map(Arc::new);
        let mut directories = vec![Arc::clone(&scratch)];
        directories.extend(project.clone());
        Ok(DaemonHarness {
            project_root: root,
            socket: self.on_socket.then_some(socket),
            engine: None,
            handler: None,
            server: Arc::clone(&draft.server),
            lifecycle: None,
            pointed: Some(Pointed {
                draft: Some(Box::new(draft)),
                image_launched,
                directories,
            }),
            _scratch: scratch,
            project,
        })
    }

    async fn launch(
        self,
        root: PathBuf,
        project: Option<tempfile::TempDir>,
        tmp: &Path,
    ) -> Result<DaemonHarness, DaemonError> {
        if self.without_peer_runtime && self.listen.is_some() {
            return Err(DaemonError::InvalidArguments(
                "a harness without the peer runtime cannot listen".into(),
            ));
        }
        if self.isolated_fake_spawns && self.processes.is_none() {
            return Err(DaemonError::InvalidArguments(
                "isolated fake spawns require a supplied process manager".into(),
            ));
        }
        #[cfg(target_os = "linux")]
        if crate::discovery::is_pointed(&root)? {
            return self.launch_pointed(root, project, tmp).await;
        }
        let spawn_domain = self
            .isolated_fake_spawns
            .then(orch_infra::process::gate::SpawnDomain::for_synthetic_processes);
        // Short, private and retained through the drain: the socket (when
        // bound), default global.yml and the child environment directories.
        let scratch = harness_scratch(tmp, self.on_socket).map_err(|source| {
            crate::discovery::io_error("create the harness scratch dir", source)
        })?;
        let socket = self.on_socket.then(|| scratch.path().join("s"));
        let global_config_path = self
            .global_config_path
            .unwrap_or_else(|| scratch.path().join("global.yml"));
        let snapshot = match self.environment {
            Some(environment) => environment,
            None => default_environment(scratch.path(), &global_config_path)?,
        };
        let defaults = orch_engine::container::EngineSeams::default();
        let seams = orch_engine::container::EngineSeams {
            clock: self.clock.unwrap_or(defaults.clock),
            ids: self.ids.unwrap_or(defaults.ids),
            global_config_path: Some(global_config_path),
            claude_prompt_directory: Some(scratch.path().join("claude-prompts")),
        };
        let mut running = Running::bring_up_with_spawn_domain(
            BringUp {
                project_root: root.clone(),
                socket: socket.clone(),
                dispatch: self.dispatch,
                listen: self.listen,
                peer_name: self.peer_name,
                seams,
                processes: self.processes,
                versions: self.versions,
                snapshot,
            },
            self.maintenance_timer.unwrap_or(true),
            spawn_domain,
        )
        .await?;
        let scratch = Arc::new(scratch);
        let project = project.map(Arc::new);
        running.test_directories.push(Arc::clone(&scratch));
        if let Some(project) = &project {
            running.test_directories.push(Arc::clone(project));
        }
        if self.without_peer_runtime {
            running.quiesce_peer_for_testing().await?;
        }
        Ok(DaemonHarness {
            project_root: root,
            socket,
            engine: Some(Arc::clone(&running.engine)),
            handler: Some(running.handler.clone()),
            server: Arc::clone(&running.server),
            lifecycle: Some(Lifecycle::spawn(running)),
            #[cfg(target_os = "linux")]
            pointed: None,
            _scratch: scratch,
            project,
        })
    }
}

/// The private child environment of a harness that was given none.
fn default_environment(
    scratch: &Path,
    global_config_path: &Path,
) -> Result<crate::env::Snapshot, DaemonError> {
    let home = scratch.join("home");
    let tmp = scratch.join("tmp");
    let bin = scratch.join("bin");
    for directory in [&home, &tmp, &bin] {
        std::fs::create_dir(directory).map_err(|source| {
            crate::discovery::io_error("create a harness environment directory", source)
        })?;
    }
    Ok(crate::env::capture([
        ("HOME".into(), home.into_os_string()),
        ("TMPDIR".into(), tmp.into_os_string()),
        // An existing empty directory prevents both ambient lookup
        // and the OS fallback search used when PATH is absent.
        ("PATH".into(), bin.into_os_string()),
        (
            "ORCHESTRY_GLOBAL_CONFIG_PATH".into(),
            global_config_path.as_os_str().to_owned(),
        ),
    ]))
}

#[allow(
    clippy::print_stderr,
    reason = "test runners may have no tracing subscriber"
)]
fn harness_scratch(tmp: &Path, on_socket: bool) -> std::io::Result<tempfile::TempDir> {
    use orch_proto::discovery::MAX_SOCKET_PATH_BYTES;
    use std::os::unix::fs::PermissionsExt;

    let tmp = std::path::absolute(tmp)?;
    // The probe includes the random characters and the socket basename.
    let bytes = tmp.join("od-XXXXXX").join("s").as_os_str().len();
    let root = if on_socket && bytes > MAX_SOCKET_PATH_BYTES {
        eprintln!(
            "harness socket under TMPDIR would use {bytes} bytes (limit {MAX_SOCKET_PATH_BYTES}); using a private directory under /tmp"
        );
        Path::new("/tmp")
    } else {
        &tmp
    };
    tempfile::Builder::new()
        .prefix("od-")
        .rand_bytes(6)
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir_in(root)
        .map_err(|error| std::io::Error::from(error.kind()))
}

/// The harness's stand-in for [`crate::start`]'s wait: one task owns the
/// daemon's stop, so a frozen stop intent, `daemon.stop` and
/// [`DaemonHarness::shutdown`] all take the one clean path
/// ([`Running::shutdown`]) exactly once, as in production.
struct Lifecycle {
    /// The daemon until a stop trigger takes it; `Drop` aborts what is left.
    running: Arc<Mutex<Option<Running>>>,
    shutdown: watch::Sender<bool>,
    exit: watch::Receiver<Option<DaemonExit>>,
    task: tokio::task::JoinHandle<()>,
}

impl Lifecycle {
    fn spawn(running: Running) -> Lifecycle {
        let mut requested = running.server.stop.requested();
        let mut stopped = running.handler.stopped();
        let (shutdown, mut shutdown_rx) = watch::channel(false);
        let (exit_tx, exit) = watch::channel(None);
        let running = Arc::new(Mutex::new(Some(running)));
        let slot = Arc::clone(&running);
        let task = tokio::spawn(async move {
            let reason = tokio::select! {
                () = crate::session::until_set(&mut requested) => "stop intent",
                _ = stopped.wait_for(Option::is_some) => "daemon.stop",
                () = crate::session::until_set(&mut shutdown_rx) => "harness shutdown",
            };
            let taken = slot.lock().unwrap_or_else(PoisonError::into_inner).take();
            if let Some(running) = taken {
                tracing::info!(reason, "stopping");
                exit_tx.send_replace(Some(running.shutdown().await));
            }
        });
        Lifecycle {
            running,
            shutdown,
            exit,
            task,
        }
    }

    /// Whether a stop trigger has begun (or finished) the teardown.
    fn stopping(&self) -> bool {
        self.running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_none()
    }

    /// Trigger the clean stop unless one already ran; idempotent.
    async fn finish(mut self) -> Option<DaemonExit> {
        self.shutdown.send_replace(true);
        match self.exit.wait_for(Option::is_some).await {
            Ok(exit) => *exit,
            // The task ended without an exit: it panicked mid-shutdown.
            Err(_) => None,
        }
    }
}

impl Drop for Lifecycle {
    fn drop(&mut self) {
        self.task.abort();
        let taken = self
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(mut running) = taken {
            running.abort();
        }
    }
}

/// A running in-process daemon. Drop schedules a drain that retains project
/// ownership; tests that need to await cleanup call [`DaemonHarness::shutdown`].
pub struct DaemonHarness {
    project_root: PathBuf,
    socket: Option<PathBuf>,
    /// The file daemon's engine and handler; a SQLite daemon has neither.
    engine: Option<Arc<orch_engine::FullEngine>>,
    handler: Option<ServiceHandler>,
    server: Arc<Server>,
    /// `None` once [`DaemonHarness::shutdown`] consumed it.
    lifecycle: Option<Lifecycle>,
    #[cfg(target_os = "linux")]
    pointed: Option<Pointed>,
    _scratch: Arc<tempfile::TempDir>,
    project: Option<Arc<tempfile::TempDir>>,
}

/// What one [`DaemonHarness::step_dispatch`] tick did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TickReport {
    /// Task ids launched by this tick.
    pub launched: Vec<String>,
}

/// A project after [`DaemonHarness::quiesce`]: the daemon has stopped
/// cleanly and released ownership, so a test may open the files offline.
pub struct QuiescedProject {
    project_root: PathBuf,
    _project: Option<Arc<tempfile::TempDir>>,
}

impl QuiescedProject {
    pub fn project_root(&self) -> &Path {
        &self.project_root
    }
}

impl DaemonHarness {
    pub fn builder() -> HarnessBuilder {
        HarnessBuilder::default()
    }

    /// Fresh temp project on the duplex transport with default seams.
    pub async fn start() -> Result<DaemonHarness, DaemonError> {
        HarnessBuilder::default().start().await
    }

    pub fn project_root(&self) -> &Path {
        &self.project_root
    }

    /// The bound socket when started [`HarnessBuilder::on_socket`].
    pub fn socket(&self) -> Option<&Path> {
        self.socket.as_deref()
    }

    /// The daemon's handler while it serves; an error once a stop began.
    fn running(&self) -> Result<&ServiceHandler, DaemonError> {
        let refused = |why: &str| Err(DaemonError::InvalidArguments(why.into()));
        match &self.lifecycle {
            Some(lifecycle) if !lifecycle.stopping() => match &self.handler {
                Some(handler) => Ok(handler),
                None => refused("the harness daemon has no file handler"),
            },
            #[cfg(target_os = "linux")]
            _ if self.pointed.is_some() => refused("a SQLite test daemon cannot be stepped"),
            _ => refused("the harness daemon has stopped"),
        }
    }

    /// Whether this harness may still be dialed.
    fn serving(&self) -> Result<(), DaemonError> {
        #[cfg(target_os = "linux")]
        if self.pointed.is_some() {
            // A stopped SQLite front refuses the session itself.
            return Ok(());
        }
        self.running().map(drop)
    }

    /// Stop a SQLite daemon and keep the harness, whose [`Self::access`] is
    /// refused from then on.
    #[cfg(target_os = "linux")]
    pub async fn stop_in_place(&mut self) -> Result<(), DaemonError> {
        match self.pointed.as_mut() {
            Some(pointed) => pointed.stop().await,
            None => Err(DaemonError::InvalidArguments(
                "only a SQLite test daemon stops in place".into(),
            )),
        }
    }

    /// Direct storage access of a SQLite harness daemon; `None` for a file
    /// daemon.
    #[cfg(target_os = "linux")]
    pub fn access(&self) -> Option<ProjectAccess<'_>> {
        let draft = self.pointed.as_ref()?.draft.as_ref()?;
        draft.access().map(ProjectAccess)
    }

    /// A new client connection (duplex, or the real socket when bound). The
    /// duplex peer is this process, as the kernel would report it.
    pub async fn connect(&self) -> Result<ClientEndpoint, DaemonError> {
        self.serving()?;
        if let Some(socket) = &self.socket {
            let stream = tokio::net::UnixStream::connect(socket)
                .await
                .map_err(|source| {
                    crate::discovery::io_error("connect to the harness socket", source)
                })?;
            return Ok(ClientEndpoint {
                stream: Box::new(stream),
            });
        }
        let (client, server) = tokio::io::duplex(DUPLEX_BYTES);
        self.server.admit(
            server,
            Peer {
                uid: Some(nix::unistd::geteuid().as_raw()),
                pid: Some(std::process::id()),
            },
        );
        Ok(ClientEndpoint {
            stream: Box::new(client),
        })
    }

    /// Observe real diagnostic admission/entry from an isolated test only.
    pub fn observe_spawns(&self, observer: Arc<dyn orch_infra::process::gate::SpawnObserver>) {
        self.file_handler().observe_spawns(observer);
    }

    /// Close request and spawn admission the way daemon shutdown does, without
    /// stopping execution, for isolated tests only.
    pub fn seal_admission(&self) {
        self.file_handler().seal_requests();
    }

    fn file_handler(&self) -> &ServiceHandler {
        self.handler
            .as_ref()
            .expect("a SQLite test daemon has no file handler")
    }

    /// The engine, for seeding and peeking from **test code only**. A SQLite
    /// daemon has none: this panics, and [`DaemonHarness::access`] or a client
    /// is the way in.
    pub fn engine(&self) -> &orch_engine::FullEngine {
        self.engine
            .as_ref()
            .expect("a SQLite project has no file engine: use access() or a client")
    }

    /// Run one coordinated context-expiry step against the injected clock;
    /// returns the number of keys removed.
    pub async fn step_expiry(&self) -> Result<usize, DaemonError> {
        let removed = self
            .running()?
            .expire_context()
            .await
            .map_err(|error| DaemonError::Operation(Box::new(error)))?;
        Ok(usize::try_from(removed).unwrap_or(usize::MAX))
    }

    /// Run one coordinated scheduling tick regardless of the dispatch switch.
    pub async fn step_dispatch(&self) -> Result<TickReport, DaemonError> {
        let committed = self
            .running()?
            .execute_request(
                &internal_context(),
                Request::DispatchTick(DispatchTickArgs {}),
            )
            .await
            .map_err(|error| DaemonError::Operation(Box::new(error)))?;
        let result: TickResult = serde_json::from_str(committed.value.get()).map_err(|_| {
            DaemonError::InvalidArguments("dispatch.tick returned an unexpected shape".into())
        })?;
        Ok(TickReport {
            launched: result.launched,
        })
    }

    /// The same clean path as SIGTERM: stop admission and dispatch, kill and
    /// reconcile agents, remove own endpoint/discovery, release ownership.
    /// After a stop intent or `daemon.stop` already ran that path, this
    /// reports its outcome instead of stopping twice.
    pub async fn shutdown(mut self) -> Result<(), DaemonError> {
        #[cfg(target_os = "linux")]
        if let Some(mut pointed) = self.pointed.take() {
            let stopped = pointed.stop().await;
            // Stopped already: nothing is left for its drop to ask.
            pointed.draft = None;
            return stopped;
        }
        let Some(lifecycle) = self.lifecycle.take() else {
            return Ok(());
        };
        match lifecycle.finish().await {
            Some(exit) if exit.clean => Ok(()),
            _ => Err(DaemonError::StopIncomplete),
        }
    }

    /// [`DaemonHarness::shutdown`], then hand back the project for offline
    /// inspection (entity files vs. index) with no daemon running.
    pub async fn quiesce(mut self) -> Result<QuiescedProject, DaemonError> {
        let project = self.project.take();
        let project_root = self.project_root.clone();
        self.shutdown().await?;
        Ok(QuiescedProject {
            project_root,
            _project: project,
        })
    }
}

/// Dropping stops admission and drains in the background via [`Lifecycle`].
/// Cancelling an in-progress shutdown also retains ownership until work ends.
impl Drop for DaemonHarness {
    fn drop(&mut self) {
        drop(self.lifecycle.take());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_proto::handshake::{
        Caller, CallerKind, HandshakeReply, Hello, HelloFrame, SessionMode, StopState,
    };
    use orch_proto::path::WirePath;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    /// A daemon whose stop answers as told, and says when it was asked.
    #[cfg(target_os = "linux")]
    struct StandIn {
        completes: bool,
        asked: Option<tokio::sync::oneshot::Sender<()>>,
    }

    #[cfg(target_os = "linux")]
    impl DraftStop for StandIn {
        fn access(&self) -> Option<&dyn OwnerAccess> {
            None
        }

        fn request_stop(&self) {}

        fn stop(&mut self) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
            Box::pin(async move {
                if let Some(asked) = self.asked.take() {
                    let _ = asked.send(());
                }
                self.completes
            })
        }
    }

    /// Waited for or only dropped, an unfinished stop keeps what the harness
    /// made. No daemon is started.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_incomplete_stop_keeps_the_harness_directories() {
        // Removes what the harness is meant to leave behind.
        let outer = tempfile::tempdir().expect("an outer directory");
        for (completes, waited) in [(true, true), (true, false), (false, true), (false, false)] {
            let directory = tempfile::tempdir_in(outer.path()).expect("a harness directory");
            let path = directory.path().to_path_buf();
            let (asked, answered) = tokio::sync::oneshot::channel();
            let mut pointed = Pointed {
                draft: Some(Box::new(StandIn {
                    completes,
                    asked: Some(asked),
                })),
                image_launched: path.join("image.launched"),
                directories: vec![Arc::new(directory)],
            };
            if waited {
                let stopped = pointed.stop().await;
                assert_eq!(stopped.is_ok(), completes, "{stopped:?}");
                assert!(completes || matches!(stopped, Err(DaemonError::StopIncomplete)));
                // As `shutdown` leaves it.
                pointed.draft = None;
                drop(pointed);
            } else {
                drop(pointed);
                // On this one-thread runtime the drain has ended by the time
                // its answer is received.
                answered.await.expect("the drain asked for the stop");
            }
            assert_eq!(
                path.exists(),
                !completes,
                "completes: {completes}, waited: {waited}"
            );
        }
    }

    async fn roundtrip(harness: &DaemonHarness) -> serde_json::Value {
        let stream = harness.connect().await.unwrap().into_stream();
        let mut stream = BufReader::new(stream);
        let (project_id, _) = crate::discovery::project_identity(harness.project_root()).unwrap();
        let hello = HelloFrame {
            hello: Hello::session(
                WirePath::new(harness.project_root()).unwrap(),
                project_id,
                &Caller {
                    kind: CallerKind::Cli,
                    agent_id: None,
                    pid: None,
                },
                SessionMode::Normal,
            ),
        };
        let mut frame = serde_json::to_vec(&hello).unwrap();
        frame.extend_from_slice(b"\n{\"id\":1,\"req\":{\"op\":\"daemon.status\",\"args\":{}}}\n");
        stream.get_mut().write_all(&frame).await.unwrap();
        let mut line = String::new();
        stream.read_line(&mut line).await.unwrap();
        let reply: HandshakeReply = serde_json::from_str(&line).unwrap();
        assert!(reply.welcome.unwrap().compatible);
        line.clear();
        stream.read_line(&mut line).await.unwrap();
        serde_json::from_str(&line).unwrap()
    }

    #[tokio::test]
    async fn peer_runtime_is_owned_by_default_and_opt_out_drains_before_return() {
        for without_peer in [false, true] {
            let builder = DaemonHarness::builder().maintenance_timer(false);
            let builder = if without_peer {
                builder.without_peer_runtime()
            } else {
                builder
            };
            let harness = builder.start().await.unwrap();
            {
                let slot = harness.lifecycle.as_ref().unwrap().running.lock().unwrap();
                assert_eq!(slot.as_ref().unwrap().has_peer_runtime(), !without_peer);
            }
            assert_eq!(roundtrip(&harness).await["id"], 1);
            let root = harness.project_root().to_path_buf();
            let held = harness.project.clone();
            harness.shutdown().await.unwrap();
            assert!(!root.join(".orchestry/orchestry.lock").exists());
            let successor = DaemonHarness::builder().start_in(&root).await.unwrap();
            successor.shutdown().await.unwrap();
            drop(held);
        }
    }

    #[tokio::test]
    async fn peer_runtime_opt_out_rejects_an_explicit_listener_in_either_order() {
        for builder in [
            DaemonHarness::builder()
                .without_peer_runtime()
                .listen("127.0.0.1:0"),
            DaemonHarness::builder()
                .listen("127.0.0.1:0")
                .without_peer_runtime(),
        ] {
            let error = builder
                .start()
                .await
                .err()
                .expect("contradictory peer options");
            assert!(
                matches!(error, DaemonError::InvalidArguments(ref message)
                if message == "a harness without the peer runtime cannot listen"),
                "{error:?}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn duplex_harness_serves_the_production_session_and_shuts_down_cleanly() {
        let harness = DaemonHarness::start().await.unwrap();
        assert!(harness.socket().is_none());
        let status = roundtrip(&harness).await;
        assert_eq!(status["id"], 1);
        assert_eq!(status["ok"]["dispatch"]["dispatch_on"], false);
        assert_eq!(
            harness.step_dispatch().await.unwrap(),
            TickReport::default()
        );
        assert_eq!(harness.step_expiry().await.unwrap(), 0);
        let root = harness.project_root().to_path_buf();
        let quiesced = harness.quiesce().await.unwrap();
        assert_eq!(quiesced.project_root(), root);
        assert!(!root.join(".orchestry/orchestry.lock").exists());
        // Offline inspection works once the daemon is gone.
        orch_engine::container::build_light(quiesced.project_root())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn socket_harness_uses_custom_root_until_full_path_exceeds_byte_limit() {
        use std::fs;
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

        let tmp = std::path::absolute(std::env::temp_dir()).unwrap();
        let root = if tmp.as_os_str().len() <= 60 {
            &tmp
        } else {
            Path::new("/tmp")
        };
        let test_root = tempfile::tempdir_in(root).unwrap();
        let root = test_root.path();
        let boundary_name_bytes = 100 - root.as_os_str().len() - "/".len() - "/od-XXXXXX/s".len();
        let boundary = "a".repeat(boundary_name_bytes);
        let project = root.join("project");
        fs::create_dir(&project).unwrap();
        fs::DirBuilder::new()
            .mode(0o700)
            .create(project.join(".orchestry"))
            .unwrap();
        for (name, in_custom_root) in [
            ("custom".into(), true),
            (boundary.clone(), true),
            (format!("{boundary}a"), false),
            (format!("{}é", &boundary[1..]), false),
        ] {
            let custom = root.join(name);
            fs::create_dir(&custom).unwrap();
            let harness = DaemonHarness::builder()
                .on_socket()
                .launch(project.clone(), None, &custom)
                .await
                .unwrap();
            let socket = harness.socket().unwrap();
            let scratch = socket.parent().unwrap().to_path_buf();
            let expected = if in_custom_root {
                &custom
            } else {
                Path::new("/tmp")
            };
            assert_eq!(scratch.parent(), Some(expected), "socket scratch placement");
            assert!(socket.as_os_str().len() <= 100);
            if custom.file_name().unwrap() == boundary.as_str() {
                assert_eq!(socket.as_os_str().len(), 100);
            }
            assert_eq!(
                scratch.metadata().unwrap().permissions().mode() & 0o777,
                0o700
            );
            assert_eq!(roundtrip(&harness).await["id"], 1);
            harness.shutdown().await.unwrap();
            assert!(!scratch.exists());
            assert!(custom.exists());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn socket_harness_binds_a_short_private_path_and_publishes_discovery() {
        let harness = DaemonHarness::builder().on_socket().start().await.unwrap();
        let socket = harness.socket().unwrap().to_path_buf();
        assert!(socket.as_os_str().len() <= 100);
        let record = crate::discovery::read_record(harness.project_root())
            .unwrap()
            .unwrap();
        assert_eq!(record.socket.as_path(), socket);
        assert_eq!(roundtrip(&harness).await["id"], 1);
        harness.shutdown().await.unwrap();
        assert!(!socket.exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropped_harness_releases_ownership_for_a_successor() {
        let mut first = DaemonHarness::start().await.unwrap();
        let root = first.project_root().to_path_buf();
        // A second owner of the same root loses the guard while the first runs.
        let error = DaemonHarness::builder()
            .start_in(&root)
            .await
            .err()
            .expect("one owner per project");
        assert!(matches!(error, DaemonError::AlreadyRunning(_)), "{error:?}");
        // Keep the temp project alive past the drop.
        let held = first.project.take();
        drop(first);
        let second = tokio::time::timeout(std::time::Duration::from_secs(20), async {
            loop {
                match DaemonHarness::builder().start_in(&root).await {
                    Ok(second) => break second,
                    Err(DaemonError::AlreadyRunning(_)) => tokio::task::yield_now().await,
                    Err(error) => panic!("successor start failed: {error}"),
                }
            }
        })
        .await
        .expect("the dropped owner releases its guard after draining");
        second.shutdown().await.unwrap();
        drop(held);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn harness_versions_only_change_the_handshake() {
        let harness = DaemonHarness::builder()
            .versions(7, "7.0.0")
            .start()
            .await
            .unwrap();
        let stream = harness.connect().await.unwrap().into_stream();
        let mut stream = BufReader::new(stream);
        let (project_id, _) = crate::discovery::project_identity(harness.project_root()).unwrap();
        let hello = HelloFrame {
            hello: Hello::stop(WirePath::new(harness.project_root()).unwrap(), project_id),
        };
        let mut frame = serde_json::to_vec(&hello).unwrap();
        frame.push(b'\n');
        // A stop intent is answered with the advertised versions, then
        // stops the engine; the harness's shutdown stays idempotent.
        stream.get_mut().write_all(&frame).await.unwrap();
        let mut line = String::new();
        stream.read_line(&mut line).await.unwrap();
        let welcome = serde_json::from_str::<HandshakeReply>(&line)
            .unwrap()
            .welcome
            .unwrap();
        assert_eq!((welcome.protocol, welcome.binary.as_str()), (7, "7.0.0"));
        harness.shutdown().await.unwrap();
    }

    async fn read_reply(stream: &mut BufReader<Box<dyn ClientStream>>) -> HandshakeReply {
        let mut line = String::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(20),
            stream.read_line(&mut line),
        )
        .await
        .expect("the daemon answers within the deadline")
        .unwrap();
        serde_json::from_str(&line).unwrap()
    }

    /// The live `orch daemon stop` against a harness socket: the stop intent
    /// completes on its own (no harness `shutdown` running) with the full
    /// production teardown, and the later `shutdown` is a clean no-op.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn frozen_stop_intent_tears_the_harness_down_and_shutdown_is_idempotent() {
        let mut harness = DaemonHarness::builder().on_socket().start().await.unwrap();
        let root = harness.project_root().to_path_buf();
        let socket = harness.socket().unwrap().to_path_buf();
        let stream = harness.connect().await.unwrap().into_stream();
        let mut stream = BufReader::new(stream);
        let (project_id, _) = crate::discovery::project_identity(&root).unwrap();
        let hello = HelloFrame {
            hello: Hello::stop(WirePath::new(&root).unwrap(), project_id),
        };
        let mut frame = serde_json::to_vec(&hello).unwrap();
        frame.push(b'\n');
        stream.get_mut().write_all(&frame).await.unwrap();
        let accepted = read_reply(&mut stream).await.welcome.unwrap();
        assert_eq!(accepted.stop_state, Some(StopState::Accepted));
        let completed = read_reply(&mut stream).await.welcome.unwrap();
        assert_eq!(completed.stop_state, Some(StopState::Completed));
        assert_eq!(completed.instance, accepted.instance);

        // Torn down before `shutdown` is called, as `start` would.
        let state = root.join(".orchestry");
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            while state.join("orchestry.lock").exists() {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("ownership is released after the stop");
        assert!(!socket.exists());
        assert!(!state.join("daemon.json").exists());
        assert!(harness.connect().await.is_err());
        assert!(harness.step_dispatch().await.is_err());

        let held = harness.project.take();
        harness.shutdown().await.unwrap();
        let successor = DaemonHarness::builder().start_in(&root).await.unwrap();
        successor.shutdown().await.unwrap();
        drop(held);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn daemon_stop_request_tears_the_harness_down() {
        let harness = DaemonHarness::start().await.unwrap();
        let root = harness.project_root().to_path_buf();
        let stream = harness.connect().await.unwrap().into_stream();
        let mut stream = BufReader::new(stream);
        let (project_id, _) = crate::discovery::project_identity(&root).unwrap();
        let hello = HelloFrame {
            hello: Hello::session(
                WirePath::new(&root).unwrap(),
                project_id,
                &Caller {
                    kind: CallerKind::Cli,
                    agent_id: None,
                    pid: None,
                },
                SessionMode::Normal,
            ),
        };
        let mut frame = serde_json::to_vec(&hello).unwrap();
        frame.extend_from_slice(b"\n{\"id\":1,\"req\":{\"op\":\"daemon.stop\",\"args\":{}}}\n");
        stream.get_mut().write_all(&frame).await.unwrap();
        assert!(read_reply(&mut stream).await.welcome.unwrap().compatible);
        let mut line = String::new();
        stream.read_line(&mut line).await.unwrap();
        let reply: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(reply["ok"]["clean"], true, "{reply}");

        let lock = root.join(".orchestry/orchestry.lock");
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            while lock.exists() {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("daemon.stop runs the full teardown");
        assert!(harness.connect().await.is_err());
        harness.shutdown().await.unwrap();
    }
}
