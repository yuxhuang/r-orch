//! Explicit owner start and bootstrap initialization (design D3, D8; spec
//! R4/R5/R14). Nothing a client runs may call into this module: only
//! `orch daemon start`, `serve`/`run --watch` (PR 2) and `orch init` do.
//!
//! ```text
//! explicit start → agent-context gate → root, euid, endpoint
//!  → owner guard → legacy PID lock → engine + recovery + index rebuild
//!  → context expiry → private run/ dir → stale-socket check → bind (0600)
//!  → [last look for a stop] → runtime .gitignore entries → daemon.json
//!  → accept, maintenance, heartbeat and dispatch loops, peer admission
//!  → `listening <socket>` → READY (dispatch OFF unless --dispatch on)
//! TERM / INT / HUP before READY (foreground; handlers are installed first):
//!  engine build abandoned, or recovery and preparation finished → none of
//!  the loops, no record, no `listening` → the same release as below
//! stop intent / daemon.stop / TERM / INT / HUP → STOPPING: admission and
//!  dispatch off, agents killed with grace and reconciled → sessions answer
//!  and close → own socket and daemon.json removed → PID lock → guard LAST
//! ```

use crate::DaemonError;
use crate::coordinator::ProjectCoordinator;
use crate::discovery::{self, SocketState};
use crate::guard::{OwnerGuard, PID_REFRESH, PidLock, PidLockState};
use crate::ops::{OpContext, ServiceHandler};
use crate::session::{Server, ServerConfig};
use orch_core::ProcessManager;
use orch_engine::container::{EngineSeams, FullEngine};
use orch_proto::handshake::{Caller, CallerKind, ProjectId, Session, SessionMode};
use orch_proto::ops::Request;
use orch_proto::ops::args::{DaemonStopArgs, DispatchSetArgs, DispatchSwitch};
use orch_proto::ops::results::{DaemonStatus, DispatchState, OwnershipStatus, StopOutcome};
use orch_proto::path::WirePath;
use std::fs::File;
use std::io::{self, Write};
use std::os::fd::AsFd;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

/// Whether automatic dispatch runs after READY. A fresh daemon defaults to
/// `Off` so the owner can queue work first (R5); `serve`/`run --watch` pass
/// `On`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DispatchMode {
    #[default]
    Off,
    On,
}

/// Options of an explicit daemon start.
#[derive(Debug, Clone, Default)]
pub struct StartOptions {
    /// The owning project root, already selected by the caller per D4
    /// (`ORCH_PROJECT_ROOT` over the cwd ancestor walk).
    pub project_root: PathBuf,
    /// An explicit endpoint (`ORCH_SOCKET`). `None` uses the default
    /// `.orchestry/run/orch.sock`, or the `$TMPDIR/orch-<hash>/orch.sock`
    /// fallback when that exceeds 100 bytes.
    pub socket: Option<PathBuf>,
    /// `--detach`: new session via setsid, stdin `/dev/null`, output to the
    /// private capped `.orchestry/daemon.log`; the parent returns only after
    /// the child is READY, and a child failure is the parent's failure.
    pub detach: bool,
    /// `--dispatch on|off`.
    pub dispatch: DispatchMode,
    /// `--from-agent`: the owner deliberately starts from an agent context
    /// (`ORCH_TASK_ID`/`ORCH_AGENT_ID` set). Without it such a start exits 2.
    pub from_agent: bool,
    /// `--listen <addr>`: accept remote peer connections on this address.
    /// A busy address fails the start, as it fails `serve` (R19).
    pub listen: Option<String>,
    /// `--peer-name <name>`: this instance's peer name, overriding
    /// `peer.name` in config.yml for this run only.
    pub peer_name: Option<String>,
}

/// How a daemon run ended. `code` is the process exit status for
/// `orch daemon start`: 0 after a clean stop, otherwise the failure's code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DaemonExit {
    pub code: i32,
    /// `false` when shutdown cleanup was incomplete (R14): the evidence is
    /// kept and the stop is not reported as clean.
    pub clean: bool,
}

impl DaemonExit {
    pub const CLEAN: DaemonExit = DaemonExit {
        code: 0,
        clean: true,
    };
}

/// How long shutdown waits for sessions to deliver terminal frames.
pub(crate) const SESSION_DRAIN: Duration = Duration::from_secs(10);
/// How long a stop already started by `daemon.stop` may take to report.
const STOP_WAIT: Duration = Duration::from_secs(300);

/// Run an explicitly started daemon until stop, SIGTERM, SIGINT or SIGHUP:
/// [`prepare_start`] then [`PreparedStart::run`].
///
/// In the foreground this prints exactly `listening <socket>` once recovery,
/// binding and discovery publication are done, then the dispatch state. With
/// `detach` it returns as soon as the detached child reports READY.
///
/// Fails with [`DaemonError::AlreadyRunning`] (exit 4) when another process
/// owns the project and [`DaemonError::RefusedInAgentContext`] (exit 2) from
/// an agent context without `from_agent`. Never called from a client path.
///
/// Called from inside a runtime, the environment snapshot is taken after
/// the runtime exists; `main` should call [`prepare_start`] first (D11).
pub async fn start(options: StartOptions) -> Result<DaemonExit, DaemonError> {
    prepare_start(options)?.run().await
}

/// The synchronous half of an explicit start (D11): call it before building
/// the tokio runtime. It captures the sanitized agent environment, enforces
/// the agent-context gate and resolves
/// the root, its ownership and the endpoint. The process environment is
/// read, never written. Nothing is locked, bound or spawned until
/// [`PreparedStart::run`].
pub fn prepare_start(options: StartOptions) -> Result<PreparedStart, DaemonError> {
    prepare(options, std::env::vars_os(), |name| std::env::var_os(name))
}

/// A start whose environment and gates were settled by [`prepare_start`].
#[derive(Debug)]
#[must_use = "a prepared start does nothing until run"]
pub struct PreparedStart {
    options: StartOptions,
    root: PathBuf,
    socket: PathBuf,
    snapshot: crate::env::Snapshot,
    /// The detached child's capped log; `None` in any other start.
    log: Option<crate::detach::DetachedLog>,
}

fn prepare(
    options: StartOptions,
    vars: impl IntoIterator<Item = (std::ffi::OsString, std::ffi::OsString)>,
    var: impl Fn(&str) -> Option<std::ffi::OsString>,
) -> Result<PreparedStart, DaemonError> {
    // R21: the agent environment is decided by what started the daemon, read
    // once and never written.
    let snapshot = crate::env::capture(vars);
    if in_agent_context(&var) && !options.from_agent {
        return Err(DaemonError::RefusedInAgentContext);
    }
    let log = if var(crate::detach::DETACHED_CHILD_ENV).is_some() {
        crate::detach::enter_own_session();
        Some(crate::detach::DetachedLog::capture(&options.project_root)?)
    } else {
        None
    };

    let root = options
        .project_root
        .canonicalize()
        .map_err(|_| DaemonError::NotInitialized)?;
    let (_, meta) = discovery::project_identity(&root)?;
    discovery::check_state_dir_owner(&root, &meta)?;
    let socket = discovery::endpoint(&root, options.socket.as_deref(), &std::env::temp_dir())?;
    Ok(PreparedStart {
        options,
        root,
        socket,
        snapshot,
        log,
    })
}

impl PreparedStart {
    /// Detach, or bring the daemon up in the foreground and serve until a
    /// stop trigger; see [`start`].
    pub async fn run(mut self) -> Result<DaemonExit, DaemonError> {
        #[cfg(target_os = "linux")]
        if let Some(data_home) = self.sandbox_data_home() {
            // This task holds the full composition even if the foreground
            // caller drops its waiter while peer preparation is suspended.
            let (custody, lost_custody) = watch::channel(false);
            let result = tokio::spawn(self.run_sandbox(data_home, lost_custody)).await;
            drop(custody);
            return result.map_err(|_| DaemonError::StopIncomplete)?;
        }
        if self.options.detach {
            return crate::detach::spawn_detached(&self.options, &self.root).await;
        }
        // Dropped last, on every path: drains the log before the exit.
        let mut log = self.log.take();
        let socket = self.socket.clone();
        // Before the first resource: bring-up takes the owner guard, the PID
        // lock and the socket, and a stop signal that arrives meanwhile meets
        // the default disposition, which ends the process with its PID file
        // (and, once bound, its socket) left on disk; the guard's lock goes
        // with the process, its file stays. Installed first, the signal is
        // held (a tokio signal stream sees every delivery after its creation)
        // and start-up decides what to do with it at its interruption points
        // (`StartInterrupt`).
        let mut signals = Signals::install()?;
        let started = Running::start(
            self.bring_up(),
            StartInterrupt::signals(&mut signals),
            |running| {
                // READY is the last step of activation.
                let mut out = std::io::stdout().lock();
                let _ = writeln!(out, "listening {}", socket.display());
                let _ = writeln!(
                    out,
                    "dispatch {}",
                    dispatch_word(running.handler.dispatch_state())
                );
                let _ = out.flush();
                if let Some(log) = log.as_mut() {
                    log.release_readiness_pipe();
                }
            },
        )
        .await?;
        let running = match started {
            Start::Ready(running) => *running,
            Start::Interrupted { reason, at, exit } => {
                // A detached parent sees no readiness line and reports the
                // failure; a foreground caller sees a plain stop.
                tracing::info!(reason, ?at, "stopped before ready");
                drop(log);
                return Ok(exit);
            }
        };

        let reason = running.wait_for_stop(Some(&mut signals)).await;
        tracing::info!(reason, "stopping");
        let exit = running.shutdown().await;
        drop(log);
        Ok(exit)
    }

    fn bring_up(self) -> BringUp {
        BringUp {
            project_root: self.root,
            socket: Some(self.socket),
            dispatch: self.options.dispatch,
            listen: self.options.listen,
            peer_name: self.options.peer_name,
            seams: EngineSeams::default(),
            processes: None,
            versions: None,
            snapshot: self.snapshot,
        }
    }
}

#[cfg(target_os = "linux")]
impl PreparedStart {
    /// The compile-only composition reuses the ordinary foreground command.
    /// Its explicit socket, imported project and data home are confined to a
    /// single private sandbox with a private process environment.
    fn sandbox_data_home(&self) -> Option<PathBuf> {
        use std::os::unix::fs::MetadataExt;
        let sandbox = self.options.socket.as_deref()?.parent()?;
        let home = PathBuf::from(std::env::var_os("HOME")?)
            .canonicalize()
            .ok()?;
        let tmp = PathBuf::from(std::env::var_os("TMPDIR")?)
            .canonicalize()
            .ok()?;
        let data_home = PathBuf::from(std::env::var_os("ORCH_DATA_HOME")?)
            .canonicalize()
            .ok()?;
        let meta = std::fs::symlink_metadata(sandbox).ok()?;
        (!self.options.detach
            && self.log.is_none()
            && sandbox.canonicalize().ok()?.as_path() == sandbox
            && meta.is_dir()
            && meta.uid() == nix::unistd::geteuid().as_raw()
            && meta.mode() & 0o777 == 0o700
            && self.root.parent() == Some(sandbox)
            && data_home.parent() == Some(sandbox)
            && home.starts_with(sandbox)
            && tmp.starts_with(sandbox)
            && std::fs::symlink_metadata(self.root.join(".orch-project")).is_ok())
        .then_some(data_home)
    }

    async fn run_sandbox(
        self,
        data_home: PathBuf,
        lost_custody: watch::Receiver<bool>,
    ) -> Result<DaemonExit, DaemonError> {
        use orch_core::store::{Caller, Principal};
        use orch_engine::container::NativeRuntime;
        use orch_infra::data_dir::confined::ConfinedDir;
        use orch_infra::data_dir::{DataDir, DataDirError, Holder, LockKind, paths};
        use orch_peer::NativePeerRuntime;

        let invalid = |message: &str| DaemonError::InvalidArguments(message.into());
        let substrate = |error: DataDirError| match error {
            DataDirError::Held(_) => {
                DaemonError::Operation(Box::new(orch_proto::error::ErrorBody::new(
                    orch_proto::error::ErrorCode::LockConflict,
                    &error.to_string(),
                    orch_proto::error::Execution::NotExecuted,
                )))
            }
            error => DaemonError::Core(orch_core::Error::other(error.to_string())),
        };
        if lost_custody.has_changed().is_err() {
            return Ok(DaemonExit::CLEAN);
        }
        if self.options.peer_name.is_some() {
            return Err(invalid("sandbox does not admit peer-name overrides"));
        }
        let listen = self
            .options
            .listen
            .as_deref()
            .map(|address| {
                address
                    .parse::<std::net::SocketAddr>()
                    .ok()
                    .filter(|addr| addr.ip().is_loopback())
                    .ok_or_else(|| invalid("sandbox peer listener must be loopback"))
            })
            .transpose()?;
        // From here a signal or a lost foreground waiter is latched, by a task
        // that waits for it, into the same gate an authenticated Stop latches
        // into. Activation runs under that gate, so it is ordered with every
        // interruption instead of sampling for one.
        let gate = crate::session::StartupGate::new();
        let _latch = LatchTask(tokio::spawn(latch_interrupts(
            Signals::install()?,
            lost_custody,
            gate.clone(),
        )));
        let (project_id, meta) = discovery::project_identity(&self.root)?;
        discovery::check_state_dir_owner(&self.root, &meta)?;
        let root = ConfinedDir::open(&self.root)
            .map_err(DataDirError::from)
            .map_err(substrate)?;
        let state = root
            .open_dir(".orchestry")
            .map_err(DataDirError::from)
            .map_err(substrate)?;
        let stat = nix::sys::stat::fstat(&state)
            .map_err(|err| discovery::io_error("identify sandbox project", err.into()))?;
        if (stat.st_dev, stat.st_ino) != (project_id.dev, project_id.ino) {
            return Err(invalid("sandbox project identity changed"));
        }
        let project = crate::import::read_pointer(&root)
            .map_err(|()| invalid("invalid sandbox imported-project pointer"))?
            .ok_or_else(|| invalid("sandbox imported-project pointer is missing"))?;
        let data_path = paths::resolve(None, &data_home, &project).map_err(substrate)?;
        if data_path.parent() != Some(data_home.as_path()) {
            return Err(invalid(
                "imported data directory is outside the sandbox data home",
            ));
        }

        let executable = std::env::current_exe()
            .map_err(|err| discovery::io_error("resolve the ordinary binary", err))?;
        let executable_text = executable
            .to_str()
            .ok_or_else(|| invalid("binary path is not UTF-8"))?;
        let seams = EngineSeams::default();
        let pid = std::process::id();
        let instance = seams.ids.generate("daemon");
        let holder = Holder {
            kind: LockKind::Daemon,
            pid,
            started_at: seams.clock.now_iso(),
            binary_version: orch_proto::BINARY_VERSION.into(),
            executable: executable_text.into(),
        };
        let data = Arc::new(DataDir::acquire(&data_path, &holder).map_err(substrate)?);
        let source_identity = nix::sys::stat::fstat(&root)
            .map_err(|err| discovery::io_error("identify imported project root", err.into()))?;
        let completion_key = project.clone();
        let completion = tokio::task::spawn_blocking({
            let held = Arc::clone(&data);
            move || sandbox_import_completion(&held, &completion_key)
        })
        .await
        .map_err(|_| invalid("sandbox import completion reader failed"))??;
        if (completion.project_dir_dev, completion.project_dir_ino)
            != (source_identity.st_dev, source_identity.st_ino)
        {
            return Err(invalid("sandbox data belongs to a different imported root"));
        }
        let (listener, endpoint) = SandboxEndpoint::bind(&self.socket).await?;
        let mut composition = NativeComposition {
            peer: None,
            expected_links: Vec::new(),
            selector: None,
            owner: Arc::new(
                NativeRuntime::build(
                    self.root.clone(),
                    data,
                    Caller {
                        principal: Principal::Owner {
                            identity: "local_owner".into(),
                        },
                        project,
                    },
                    executable,
                    orch_infra::process::EnvSnapshot {
                        base: self.snapshot.base,
                        forced: crate::env::forced(&self.root, Some(&self.socket)),
                    },
                    seams,
                )
                .await?,
            ),
        };
        let dispatch = self.options.dispatch == DispatchMode::On;
        let server = Server::sandbox(
            ServerConfig {
                project_root: self.root.clone(),
                project_id,
                instance,
                pid,
                protocol: orch_proto::LOCAL_PROTOCOL,
                binary: orch_proto::BINARY_VERSION.into(),
                euid: nix::unistd::geteuid().as_raw(),
            },
            &composition.owner,
            gate.clone(),
        );
        // The listener is served from here, while the peer is still preparing,
        // so a Stop already in flight is read and ordered with activation
        // instead of waiting in the backlog until after it. Only a Stop does
        // anything before activation: a session waits for the gate.
        let accepting = crate::listener::accept_loop(listener, server.clone());
        tokio::pin!(accepting);
        let mut listener_ended = false;
        let prepared = {
            let prepare = async {
                // The owner exists, so a latched interruption is joined, not
                // lost. Preparation is never dropped half-way: it runs to its
                // end, and the activation below decides what it was for.
                if gate.interrupted().is_some() {
                    return Ok(());
                }
                let metadata = composition.owner.remote_metadata();
                let remotes = metadata.list().await?;
                if remotes.iter().any(|remote| {
                    !remote
                        .addr
                        .parse::<std::net::SocketAddr>()
                        .is_ok_and(|addr| addr.ip().is_loopback())
                }) {
                    return Err(orch_core::Error::invalid_arguments(
                        "sandbox remotes must use loopback",
                    ));
                }
                composition.expected_links =
                    remotes.into_iter().map(|remote| remote.alias).collect();
                let issuer = composition.owner.take_issuer()?;
                let facade = composition.owner.owner();
                let mut peer = if let Some(address) = listen {
                    NativePeerRuntime::prepare_with_worker(
                        facade,
                        issuer,
                        metadata,
                        orch_infra::storage::Paths::new(&self.root)
                            .remotes_dir()
                            .join("_listener.json"),
                        &address.to_string(),
                    )
                    .await?
                } else {
                    NativePeerRuntime::prepare(facade, issuer).await?
                };
                let recovered = peer.take_recovered();
                let bridge = peer.bridge();
                let authority = peer.execution_authority();
                composition.peer = Some(peer);
                composition
                    .owner
                    .install_transport(bridge, authority, recovered)?;
                root.check_child_dir(".orchestry", &state)
                    .map_err(|e| orch_core::Error::other(e.to_string()))?;
                Ok::<_, orch_core::Error>(())
            };
            tokio::pin!(prepare);
            loop {
                tokio::select! {
                    result = &mut prepare => break result,
                    () = &mut accepting, if !listener_ended => listener_ended = true,
                }
            }
        };
        let mut failure = None;
        let mut activated = false;
        match prepared {
            Ok(()) => {
                // The one activation. Under the gate and with nothing awaited,
                // either every interruption latched so far (an authenticated
                // Stop, a signal, a lost foreground waiter) is seen and
                // nothing starts, or the transport, the selector and both
                // readiness lines all follow and any later interruption takes
                // the joined teardown below. The composition holds the
                // selector and its original phase, so the transport-first
                // drain joins them, and a drain that is lost or dropped
                // cannot detach either.
                let owner = &composition.owner;
                let selector = &mut composition.selector;
                let peer = &mut composition.peer;
                let socket = &self.socket;
                let interrupted = gate.activate(|| {
                    if let Some(peer) = peer.as_mut() {
                        peer.start();
                    }
                    *selector = dispatch.then(|| {
                        tokio::spawn(sandbox_dispatch(owner.clone(), server.drain_signal()))
                    });
                    let mut out = std::io::stdout().lock();
                    let _ = writeln!(out, "listening {}", socket.display());
                    let _ = writeln!(out, "dispatch {}", if dispatch { "on" } else { "off" });
                    let _ = out.flush();
                });
                match interrupted {
                    None => activated = true,
                    Some(reason) => tracing::info!(reason, "interrupted before readiness"),
                }
            }
            Err(error) => failure = Some(error),
        }
        if activated && !listener_ended {
            let mut stop = server.stop.requested();
            tokio::select! {
                biased;
                () = crate::session::until_set(&mut stop) => {},
                reason = gate.interruption() => tracing::info!(reason, "stopping"),
                () = &mut accepting => listener_ended = true,
            }
        }
        // Whatever ended the start, a Stop, a signal, the loss of the
        // foreground waiter or a failed preparation, it takes this one
        // teardown. First wake any session still waiting for activation, then
        // seal claim admission before anything else. A claim admitted earlier
        // is a joined phase, accounted below even when its caller is gone;
        // every later one is refused before a pin or a write.
        gate.interrupt("teardown");
        composition.owner.close_remote_claims();
        server.begin_drain();
        if !listener_ended {
            (&mut accepting).await;
        }
        server.drain_sandbox_requests().await;
        if !activated {
            // The transport never started, so no link is expected to join.
            composition.expected_links.clear();
        }
        let clean = composition.drain().await;
        let clean = endpoint.remove() && clean;
        server.stop.finish(clean && failure.is_none());
        let idle = server.wait_idle(SESSION_DRAIN).await;
        if let Some(error) = failure {
            return Err(error.into());
        }
        Ok(if clean && idle {
            DaemonExit::CLEAN
        } else {
            DaemonExit {
                code: 1,
                clean: false,
            }
        })
    }
}

#[cfg(target_os = "linux")]
fn sandbox_import_completion(
    data: &orch_infra::data_dir::DataDir,
    project: &str,
) -> Result<orch_infra::import::completion::ImportComplete, DaemonError> {
    use orch_infra::import::completion::ImportComplete;
    use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};

    let invalid =
        || DaemonError::InvalidArguments("sandbox import completion could not be validated".into());
    let read = open_connection(data, ConnectionRole::Reader, Synchronous::Normal)
        .map_err(|_| invalid())?;
    let raw: String = read
        .query_row(
            "SELECT value FROM daemon_config
         WHERE key = ?1 AND length(CAST(value AS BLOB)) <= 4096
         AND NOT EXISTS (SELECT 1 FROM daemon_config WHERE substr(key,1,7) = 'import:')
         AND (SELECT count(*) FROM daemon_config WHERE substr(key,1,16) = 'import-complete:') = 1",
            [ImportComplete::key(project)],
            |row| row.get(0),
        )
        .map_err(|_| invalid())?;
    let completion: ImportComplete = serde_json::from_str(&raw).map_err(|_| invalid())?;
    if completion.version != 1 || completion.project_id != project {
        return Err(invalid());
    }
    Ok(completion)
}

/// Owns both halves of the private composition and the selector that holds
/// an owner clone. Every destructor path drops transport first, then seals
/// claim admission and aborts the selector, so a lost or cancelled drain
/// cannot leave either holding the owner. Only the joined path can supply
/// clean Stop completion.
#[cfg(target_os = "linux")]
struct NativeComposition {
    peer: Option<orch_peer::NativePeerRuntime>,
    expected_links: Vec<String>,
    selector: Option<tokio::task::JoinHandle<Result<Option<String>, orch_core::Error>>>,
    owner: Arc<orch_engine::container::NativeRuntime>,
}

#[cfg(target_os = "linux")]
impl Drop for NativeComposition {
    fn drop(&mut self) {
        drop(self.peer.take());
        self.owner.close_remote_claims();
        if let Some(selector) = self.selector.take() {
            selector.abort();
        }
    }
}

#[cfg(target_os = "linux")]
impl NativeComposition {
    async fn drain(mut self) -> bool {
        let mut joins = None;
        let mut clean = true;
        if let Some(peer) = self.peer.take() {
            let (manager, cleanup) = peer.shutdown_joined().await;
            clean = cleanup.is_empty();
            match manager {
                Ok(joined) => {
                    for (alias, result) in &joined {
                        if let Err(error) = result {
                            tracing::error!(%alias, %error, "sandbox peer link failed to join");
                            clean = false;
                        }
                    }
                    for alias in &self.expected_links {
                        if !joined.iter().any(|(actual, _)| actual == alias) {
                            tracing::error!(%alias, "sandbox peer link join is unaccounted");
                            clean = false;
                        }
                    }
                    joins = Some(joined);
                }
                Err(error) => {
                    tracing::error!(%error, "sandbox peer manager was not joined");
                    clean = false;
                }
            }
        }
        let report = self.owner.shutdown().await;
        clean &= report.failed == 0;
        // The handle stays in `self` while awaited, so a dropped drain still
        // aborts the selector through `Drop` instead of detaching it.
        if let Some(selector) = self.selector.as_mut() {
            let joined = selector.await;
            self.selector = None;
            match joined {
                Ok(Ok(None)) => {}
                Ok(Ok(Some(alias))) => {
                    clean &=
                        joins.is_some_and(|rows| rows.iter().any(|(joined, _)| *joined == alias));
                }
                Ok(Err(error)) => {
                    tracing::error!(%error, "sandbox dispatch or Running/Bound phase failed");
                    clean = false;
                }
                Err(error) => {
                    tracing::error!(%error, "sandbox selector was not joined");
                    clean = false;
                }
            }
        }
        let writer = self.owner.sandbox_drain_writer().await;
        if let Err(error) = writer {
            tracing::error!(%error, "sandbox writer drain failed");
            clean = false;
        }
        clean
    }
}

#[cfg(target_os = "linux")]
async fn sandbox_dispatch(
    owner: Arc<orch_engine::container::NativeRuntime>,
    mut stop: watch::Receiver<bool>,
) -> Result<Option<String>, orch_core::Error> {
    use orch_core::store::{Entity, Filter, PageRequest};
    use orch_domain::TaskStatus;
    use orch_engine::container::{NativeRemoteDispatch, NativeRemoteOutcome};

    let storage_error =
        |error: orch_core::store::StoreError| orch_core::Error::other(error.to_string());
    let mut tick = tokio::time::interval(Duration::from_millis(50));
    loop {
        tokio::select! {
            biased;
            () = crate::session::until_set(&mut stop) => return Ok(None),
            _ = tick.tick() => {},
        }
        let view = owner.sandbox_snapshot().await.map_err(storage_error)?;
        let rows = view
            .list(
                &Filter::Tasks {
                    status: Some(TaskStatus::Todo),
                    goal: None,
                },
                &PageRequest {
                    limit: 2,
                    ..PageRequest::default()
                },
            )
            .await
            .map_err(storage_error)?;
        drop(view);
        let [row] = rows.items.as_slice() else {
            continue;
        };
        let Entity::Task(task) = &row.entity else {
            continue;
        };
        let Some(agent) = task.assignee.as_ref() else {
            continue;
        };
        if !agent.contains('@') || *stop.borrow() {
            continue;
        }
        // Only a live projection can commit. The outbound lane pins and
        // rechecks the worker before its one claim, then enqueues only after
        // that commit. A replay or held/unknown outcome never permits a send.
        // The watch above is only a shortcut: Stop's seal, taken with claim
        // admission in the peer runtime, decides across every await below.
        let refused = owner.remote_claims_refused();
        let outcome = match owner
            .dispatch_remote(NativeRemoteDispatch {
                task: task.id.clone(),
                agent: agent.clone(),
                key: selector_key(&task.id),
                explicit: false,
            })
            .await
        {
            Ok(outcome) => outcome,
            // Stop sealed claim admission while this dispatch awaited. The
            // refusal precedes every pin, write and send, so nothing exists
            // to account for. Any other error stays a failure.
            Err(_) if owner.remote_claims_refused() != refused => return Ok(None),
            Err(error) => return Err(orch_core::Error::other(error.to_string())),
        };
        match outcome {
            NativeRemoteOutcome::Submitted { alias, run, .. } => {
                owner.consume_remote_running(alias.clone(), run).await?;
                return Ok(Some(alias));
            }
            NativeRemoteOutcome::Replay(_) | NativeRemoteOutcome::Blocked("recovery") => {
                return Ok(None);
            }
            NativeRemoteOutcome::Blocked("unavailable" | "remote") => {}
            other => {
                return Err(orch_core::Error::other(format!(
                    "sandbox dispatch: {other:?}"
                )));
            }
        }
    }
}

/// The selector's request key for one task. Its fixed prefix scopes it to
/// this selector, and the SHA-256 of the task ID in lowercase hex is stable
/// and always 72 characters of `a-z 0-9 -`, inside the store's 16-to-128
/// `A-Z a-z 0-9 _ -` shape whatever characters or length a task ID has.
#[cfg(target_os = "linux")]
fn selector_key(task: &str) -> String {
    use sha2::{Digest, Sha256};
    format!("t24-sel-{:x}", Sha256::digest(task.as_bytes()))
}

#[cfg(target_os = "linux")]
struct SandboxEndpoint(Endpoint);

#[cfg(target_os = "linux")]
impl SandboxEndpoint {
    async fn bind(path: &Path) -> Result<(tokio::net::UnixListener, Self), DaemonError> {
        match discovery::classify_socket(path).await? {
            SocketState::Absent => {}
            SocketState::Stale { dev, ino } => discovery::remove_if_same(path, dev, ino)?,
            _ => {
                return Err(DaemonError::InvalidArguments(
                    "sandbox socket cannot be replaced".into(),
                ));
            }
        }
        let (listener, dev, ino) = discovery::bind_private(path)?;
        let endpoint = Self(Endpoint {
            path: path.into(),
            dev,
            ino,
        });
        let listener = tokio::net::UnixListener::from_std(listener)
            .map_err(|err| discovery::io_error("register the sandbox listener", err))?;
        Ok((listener, endpoint))
    }

    fn remove(&self) -> bool {
        discovery::remove_if_same(&self.0.path, self.0.dev, self.0.ino).is_ok()
    }
}

#[cfg(target_os = "linux")]
impl Drop for SandboxEndpoint {
    fn drop(&mut self) {
        self.remove();
    }
}

/// R31: `ORCH_TASK_ID` or `ORCH_AGENT_ID` set (non-empty) is an agent
/// context, where an explicit start needs `--from-agent`.
fn in_agent_context(var: impl Fn(&str) -> Option<std::ffi::OsString>) -> bool {
    ["ORCH_TASK_ID", "ORCH_AGENT_ID"]
        .iter()
        .any(|name| var(name).is_some_and(|value| !value.is_empty()))
}

async fn until_stopped(stopped: &mut watch::Receiver<Option<bool>>) {
    let _ = stopped.wait_for(Option::is_some).await;
}

fn dispatch_word(state: DispatchState) -> &'static str {
    if state.dispatch_on { "on" } else { "off" }
}

/// TERM, INT and HUP all mean a clean stop (D3: foreground SIGHUP included).
pub(crate) struct Signals {
    term: tokio::signal::unix::Signal,
    int: tokio::signal::unix::Signal,
    hup: tokio::signal::unix::Signal,
}

impl Signals {
    fn install() -> Result<Signals, DaemonError> {
        use tokio::signal::unix::{SignalKind, signal};
        let install = |kind| {
            signal(kind).map_err(|source| discovery::io_error("install signal handlers", source))
        };
        Ok(Signals {
            term: install(SignalKind::terminate())?,
            int: install(SignalKind::interrupt())?,
            hup: install(SignalKind::hangup())?,
        })
    }

    async fn recv(&mut self) -> &'static str {
        tokio::select! {
            _ = self.term.recv() => "SIGTERM",
            _ = self.int.recv() => "SIGINT",
            _ = self.hup.recv() => "SIGHUP",
        }
    }

    /// The signal already delivered since installation, if any, without
    /// waiting for one: a synchronous look at the same streams `recv` waits on.
    fn try_recv(&mut self) -> Option<&'static str> {
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        [
            (&mut self.term, "SIGTERM"),
            (&mut self.int, "SIGINT"),
            (&mut self.hup, "SIGHUP"),
        ]
        .into_iter()
        .find_map(|(stream, name)| match stream.poll_recv(&mut cx) {
            std::task::Poll::Ready(Some(())) => Some(name),
            _ => None,
        })
    }
}

/// Where start-up looks for a stop that was asked for while it ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Checkpoint {
    /// Before the first resource is taken.
    Ownership,
    /// Before and during the read-only engine build, so before recovery
    /// writes anything.
    Recovery,
    /// After recovery, before the peer runtime is prepared: its link and
    /// expiry tasks start the moment it is.
    Peer,
    /// Before and during staging of the private discovery record.
    Discovery,
    /// After everything is prepared, before publication, admission, dispatch and READY.
    Activation,
}

/// How a start ended.
pub(crate) enum Start {
    Ready(Box<Running>),
    /// A stop won before READY: nothing was admitted, dispatched or announced,
    /// and every resource taken is released (`exit` says whether cleanup was
    /// complete).
    Interrupted {
        reason: &'static str,
        at: Checkpoint,
        exit: DaemonExit,
    },
}

impl Start {
    /// For a start that nothing can interrupt (the harness).
    #[cfg_attr(
        not(feature = "testing"),
        allow(dead_code, reason = "used by the testing harness only")
    )]
    pub(crate) fn into_running(self) -> Running {
        match self {
            Start::Ready(running) => *running,
            Start::Interrupted { .. } => unreachable!("a start without an interrupt source"),
        }
    }
}

/// The stop signals a start can be interrupted by. The first stop seen is kept:
/// TERM, INT and HUP all ask for the same clean stop.
pub(crate) struct StartInterrupt<'a> {
    signals: Option<&'a mut Signals>,
    latched: Option<&'static str>,
    #[cfg(test)]
    fire_at: Option<Checkpoint>,
}

impl<'a> StartInterrupt<'a> {
    /// No source: the start can only end READY or failed.
    #[cfg_attr(
        not(feature = "testing"),
        allow(dead_code, reason = "used by the testing harness only")
    )]
    pub(crate) fn inert() -> StartInterrupt<'static> {
        StartInterrupt {
            signals: None,
            latched: None,
            #[cfg(test)]
            fire_at: None,
        }
    }

    fn signals(signals: &'a mut Signals) -> StartInterrupt<'a> {
        StartInterrupt {
            signals: Some(signals),
            latched: None,
            #[cfg(test)]
            fire_at: None,
        }
    }

    /// A stop that is pending when `at` is reached, so a test can place one at
    /// an exact boundary instead of racing a real signal to it.
    #[cfg(test)]
    pub(crate) fn firing_at(at: Checkpoint) -> StartInterrupt<'static> {
        StartInterrupt {
            fire_at: Some(at),
            ..StartInterrupt::inert()
        }
    }

    /// Whether a stop is pending, observed now and without waiting.
    fn pending(&mut self, at: Checkpoint) -> Option<&'static str> {
        #[cfg(test)]
        if self.fire_at == Some(at) {
            self.latched.get_or_insert("test stop");
        }
        let _ = at;
        if self.latched.is_none() {
            self.latched = self.signals.as_deref_mut().and_then(Signals::try_recv);
        }
        self.latched
    }

    /// Run `work`, giving it up for a stop that is pending or arrives first.
    /// Only for work that is safe to drop at an await point.
    async fn interruptible<T>(
        &mut self,
        at: Checkpoint,
        work: impl Future<Output = T>,
    ) -> Result<T, &'static str> {
        if let Some(reason) = self.pending(at) {
            return Err(reason);
        }
        let Some(signals) = self.signals.as_deref_mut() else {
            return Ok(work.await);
        };
        let outcome = tokio::select! {
            biased;
            reason = signals.recv() => Err(reason),
            output = work => Ok(output),
        };
        if let Err(reason) = outcome {
            self.latched = Some(reason);
        }
        outcome
    }
}

/// Waits for the first signal or for the foreground waiter that held custody
/// to be lost, and latches it into the start's gate. It is a task, not a
/// sample, so an interruption is ordered with activation by the gate's lock
/// whichever thread observes it.
#[cfg(target_os = "linux")]
async fn latch_interrupts(
    mut signals: Signals,
    mut custody: watch::Receiver<bool>,
    gate: Arc<crate::session::StartupGate>,
) {
    let reason = tokio::select! {
        biased;
        () = crate::session::until_set(&mut custody) => "custody",
        reason = signals.recv() => reason,
    };
    gate.interrupt(reason);
}

/// Aborts the latch task when the start ends on any path.
#[cfg(target_os = "linux")]
struct LatchTask(tokio::task::JoinHandle<()>);

#[cfg(target_os = "linux")]
impl Drop for LatchTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// What [`Running::bring_up`] needs; production and the harness differ only
/// in these values.
pub(crate) struct BringUp {
    pub(crate) project_root: PathBuf,
    /// `None`: no listener (the harness's duplex transport).
    pub(crate) socket: Option<PathBuf>,
    pub(crate) dispatch: DispatchMode,
    pub(crate) listen: Option<String>,
    pub(crate) peer_name: Option<String>,
    pub(crate) seams: EngineSeams,
    /// `None`: the system process manager over the environment snapshot.
    pub(crate) processes: Option<Arc<dyn ProcessManager>>,
    /// Advertised `(protocol, binary)`; `None` is this build's.
    pub(crate) versions: Option<(u32, String)>,
    pub(crate) snapshot: crate::env::Snapshot,
}

struct Endpoint {
    path: PathBuf,
    dev: u64,
    ino: u64,
}

/// What building the daemon produced.
enum Built {
    Ready(Box<Prepared>),
    /// A stop won before the daemon was fully prepared.
    Interrupted {
        reason: &'static str,
        at: Checkpoint,
    },
}

/// A daemon that is built and recovered but not yet visible: no discovery
/// record, no accept loop, no maintenance, heartbeat or dispatch loop, no peer
/// admission. [`Prepared::finish_start`] decides whether to activate it.
struct Prepared {
    running: Running,
    listener: Option<tokio::net::UnixListener>,
    record: Option<orch_proto::discovery::DaemonRecord>,
    maintenance_timer: bool,
}

impl Prepared {
    async fn finish_start(
        mut self,
        interrupt: &mut StartInterrupt<'_>,
        sync_discovery: impl FnOnce(&File) -> io::Result<()> + Send + 'static,
        announce: impl FnOnce(&Running),
    ) -> Result<Start, DaemonError> {
        let mut staged = None;
        if let Some(record) = self.record.take() {
            if let Some(reason) = interrupt.pending(Checkpoint::Discovery) {
                return self.interrupted(reason, Checkpoint::Discovery, None).await;
            }
            let stage = match discovery::StagedRecord::create(&self.running.project_root) {
                Ok(stage) => stage,
                Err(error) => {
                    let _ = self.shutdown().await;
                    return Err(error);
                }
            };
            let file = stage.writer();
            match interrupt
                .interruptible(Checkpoint::Discovery, async move {
                    tokio::task::spawn_blocking(move || {
                        discovery::write_stage(&file, &record, sync_discovery)
                    })
                    .await
                    .map_err(|error| {
                        discovery::io_error("stage discovery record", io::Error::other(error))
                    })?
                })
                .await
            {
                Ok(Ok(())) => staged = Some(stage),
                Ok(Err(error)) => {
                    let cleanup = stage.discard();
                    let _ = self.shutdown().await;
                    cleanup?;
                    return Err(error);
                }
                Err(reason) => {
                    return self
                        .interrupted(reason, Checkpoint::Discovery, Some(stage))
                        .await;
                }
            }
        }
        // A stop observed here skips publication, admission, dispatch and
        // READY. Activation can serve clients before it announces READY.
        if let Some(reason) = interrupt.pending(Checkpoint::Activation) {
            return self
                .interrupted(reason, Checkpoint::Activation, staged)
                .await;
        }
        if let Some(stage) = staged
            && let Err(error) = stage.publish()
        {
            let _ = self.shutdown().await;
            return Err(error);
        }
        Ok(Start::Ready(Box::new(self.activate(announce))))
    }

    async fn interrupted(
        self,
        reason: &'static str,
        at: Checkpoint,
        staged: Option<discovery::StagedRecord>,
    ) -> Result<Start, DaemonError> {
        let cleanup = staged.map_or(Ok(()), discovery::StagedRecord::discard);
        let exit = self.shutdown().await;
        cleanup?;
        Ok(Start::Interrupted { reason, at, exit })
    }

    async fn shutdown(self) -> DaemonExit {
        let Prepared {
            running, listener, ..
        } = self;
        drop(listener);
        running.shutdown().await
    }

    /// Start serving, dispatching and admitting peers, then announce READY.
    fn activate(self, announce: impl FnOnce(&Running)) -> Running {
        let Prepared {
            mut running,
            listener,
            maintenance_timer,
            ..
        } = self;
        let server = Arc::clone(&running.server);
        let handler = running.handler.clone();
        if let Some(listener) = listener {
            running
                .loops
                .push(tokio::spawn(crate::listener::accept_loop(
                    listener,
                    Arc::clone(&server),
                )));
        }
        // Maintenance (expiry, transfer sweeps) runs whatever the dispatch
        // switch says; it ends itself once admission stops.
        if maintenance_timer {
            let maintenance = handler.clone();
            running.loops.push(tokio::spawn(
                async move { maintenance.run_maintenance().await },
            ));
        }
        running.loops.push(tokio::spawn(heartbeat(
            Arc::clone(&running.pid_lock),
            handler.clone(),
            running.quit.subscribe(),
        )));
        running.loops.push(tokio::spawn(crate::dispatch::run_loop(
            handler,
            running.quit.subscribe(),
        )));
        if let Some(peer) = running.peer.as_mut() {
            peer.open();
        }
        announce(&running);
        running
    }
}

/// A READY daemon: everything shutdown must undo, in order.
pub(crate) struct Running {
    #[cfg_attr(
        not(feature = "testing"),
        allow(dead_code, reason = "used by the testing harness only")
    )]
    pub(crate) engine: Arc<FullEngine>,
    pub(crate) handler: ServiceHandler,
    pub(crate) server: Arc<Server>,
    project_root: PathBuf,
    instance: String,
    endpoint: Option<Endpoint>,
    quit: watch::Sender<bool>,
    loops: Vec<tokio::task::JoinHandle<()>>,
    runtime: tokio::runtime::Handle,
    /// Harness-owned directories must outlive even an asynchronous drop drain.
    #[cfg(feature = "testing")]
    pub(crate) test_directories: Vec<Arc<tempfile::TempDir>>,
    pid_lock: Arc<PidLock>,
    guard: Option<OwnerGuard>,
    /// Dropped after the engine stops, as `serve` drops its runtime.
    peer: Option<crate::peer::HostedPeer>,
}

impl Running {
    #[cfg(test)]
    pub(crate) async fn bring_up(spec: BringUp) -> Result<Running, DaemonError> {
        Self::bring_up_with_maintenance_timer(spec, true).await
    }

    /// The harness may disable periodic expiry and transfer sweeps.
    #[cfg(test)]
    pub(crate) async fn bring_up_with_maintenance_timer(
        spec: BringUp,
        maintenance_timer: bool,
    ) -> Result<Running, DaemonError> {
        Self::bring_up_with_spawn_domain(spec, maintenance_timer, None).await
    }

    /// Synthetic domains require a ProcessManager that never forks. The
    /// fail-closed check covers crate-internal real builders only; external
    /// direct Command builders must never opt in.
    #[cfg_attr(
        not(feature = "testing"),
        allow(dead_code, reason = "used by the testing harness only")
    )]
    pub(crate) async fn bring_up_with_spawn_domain(
        spec: BringUp,
        maintenance_timer: bool,
        spawn_domain: Option<orch_infra::process::gate::SpawnDomain>,
    ) -> Result<Running, DaemonError> {
        Self::start_with(
            spec,
            maintenance_timer,
            spawn_domain,
            StartInterrupt::inert(),
            File::sync_all,
            |_| {},
        )
        .await
        .map(Start::into_running)
    }

    /// The foreground start: [`Running::bring_up`] that a stop can win. A stop
    /// that is pending when start-up reaches a [`Checkpoint`] ends it there,
    /// with everything it took released and `announce` (READY) never called;
    /// otherwise `announce` runs as the last step of activation.
    pub(crate) async fn start(
        spec: BringUp,
        interrupt: StartInterrupt<'_>,
        announce: impl FnOnce(&Running),
    ) -> Result<Start, DaemonError> {
        Self::start_with(spec, true, None, interrupt, File::sync_all, announce).await
    }

    async fn start_with(
        spec: BringUp,
        maintenance_timer: bool,
        spawn_domain: Option<orch_infra::process::gate::SpawnDomain>,
        mut interrupt: StartInterrupt<'_>,
        sync_discovery: impl FnOnce(&File) -> io::Result<()> + Send + 'static,
        announce: impl FnOnce(&Running),
    ) -> Result<Start, DaemonError> {
        let root = spec.project_root.clone();
        let state_dir = root.join(".orchestry");
        let (project_id, meta) = discovery::project_identity(&root)?;
        discovery::check_state_dir_owner(&root, &meta)?;

        if let Some(reason) = interrupt.pending(Checkpoint::Ownership) {
            return Ok(Start::Interrupted {
                reason,
                at: Checkpoint::Ownership,
                exit: DaemonExit::CLEAN,
            });
        }
        // Ownership first: the kernel lock decides a start race, then the
        // legacy PID file keeps v0.13 orchestrators out.
        let guard = OwnerGuard::acquire(&state_dir).await?;
        let pid_lock = Arc::new(
            PidLock::acquire(orch_infra::storage::paths::Paths::new(&root).lock_path()).await?,
        );
        match Self::build(
            root,
            project_id,
            spec,
            Arc::clone(&pid_lock),
            maintenance_timer,
            spawn_domain,
            &mut interrupt,
        )
        .await
        {
            Ok(Built::Ready(mut prepared)) => {
                prepared.running.guard = Some(guard);
                prepared
                    .finish_start(&mut interrupt, sync_discovery, announce)
                    .await
            }
            Ok(Built::Interrupted { reason, at }) => {
                // Nothing is serving, dispatching or announced, and only
                // recovery (complete or not begun) has written: released as a
                // start that failed at this point is.
                pid_lock.release();
                drop(guard);
                Ok(Start::Interrupted {
                    reason,
                    at,
                    exit: DaemonExit::CLEAN,
                })
            }
            Err(error) => {
                pid_lock.release();
                drop(guard);
                Err(error)
            }
        }
    }

    async fn build(
        root: PathBuf,
        project_id: ProjectId,
        spec: BringUp,
        pid_lock: Arc<PidLock>,
        maintenance_timer: bool,
        spawn_domain: Option<orch_infra::process::gate::SpawnDomain>,
        interrupt: &mut StartInterrupt<'_>,
    ) -> Result<Built, DaemonError> {
        let state_dir = root.join(".orchestry");
        let child_env = orch_infra::process::EnvSnapshot {
            base: spec.snapshot.base.clone(),
            forced: crate::env::forced(&root, spec.socket.as_deref()),
        };
        let diagnostics = Arc::new(orch_infra::models::SnapshotDiscoveryRuntime::new(
            child_env.clone(),
        ));
        let command_runner = Arc::new(crate::ops::SnapshotCommandRunner(Arc::clone(&diagnostics)));
        let processes = spec.processes.unwrap_or_else(|| {
            Arc::new(
                orch_infra::process::SnapshotEnvProcessManager::new(child_env)
                    .with_spawn_work(Arc::clone(diagnostics.spawn_work())),
            )
        });
        let peer = orch_domain::PeerConfig {
            name: spec.peer_name,
            listen: spec.listen,
        };
        let spawn_domain = spawn_domain.unwrap_or_default();
        // The engine build reads configuration and constructs stores without
        // writing, so dropping it mid-read leaves nothing half-done.
        // Recovery below commits, so it is never dropped, and a stop that
        // arrives during it wins at the next checkpoint instead.
        let engine = interrupt
            .interruptible(
                Checkpoint::Recovery,
                orch_engine::container::build_full_with_children_and_spawn_domain(
                    root.clone(),
                    spec.seams,
                    peer,
                    processes,
                    command_runner,
                    spawn_domain.clone(),
                ),
            )
            .await;
        let engine = match engine {
            Ok(engine) => Arc::new(engine?),
            Err(reason) => {
                return Ok(Built::Interrupted {
                    reason,
                    at: Checkpoint::Recovery,
                });
            }
        };
        engine.orchestrator.set_spawn_admission(Arc::new(
            orch_infra::process::gate::TrackedSpawnAdmission::new(
                spawn_domain,
                Arc::clone(diagnostics.spawn_work()),
            ),
        ));
        let coordinator = Arc::new(ProjectCoordinator::new(engine.operation_boundary()));
        crate::diagnostics::attach(&engine.events);
        // Startup recovery (claims, running entries, orphan runs) and the
        // index read/rebuild, before anything is served. Fatal on error.
        engine.daemon_initialize().await?;
        let handler =
            ServiceHandler::with_diagnostics(Arc::clone(&engine), coordinator, diagnostics);
        // Explicit expiry after reconciliation; its failure is reported and
        // never blocks READY (B0d).
        if let Err(error) = handler.expire_context().await {
            tracing::warn!(code = ?error.code, "startup context expiry failed");
        }

        // The peer runtime starts its link and expiry tasks as it is prepared,
        // so a stop that is already pending is honoured before it, not after.
        if let Some(reason) = interrupt.pending(Checkpoint::Peer) {
            return Ok(Built::Interrupted {
                reason,
                at: Checkpoint::Peer,
            });
        }
        // Before anything is served and before the first link: the runtime
        // re-registers remote runs recovery left registered (R19).
        let peer = Some(crate::peer::HostedPeer::prepare(Arc::clone(&engine)).await?);

        // `.orchestry/run` is the private home of the default socket and of
        // transfer and discovery staging, whichever endpoint is used.
        discovery::prepare_private_dir(&state_dir.join(discovery::RUN_DIR))?;
        if let Err(error) = handler.cleanup_stale_transfers() {
            tracing::warn!(code = ?error.code, "stale transfer cleanup failed");
        }

        let instance = engine.ids.generate("daemon");
        let started_at = engine.clock.now_iso();
        let (protocol, binary) = spec.versions.unwrap_or_else(|| {
            (
                orch_proto::LOCAL_PROTOCOL,
                orch_proto::BINARY_VERSION.to_owned(),
            )
        });
        let executable = std::env::current_exe().unwrap_or_default();

        let mut endpoint = None;
        let mut listener = None;
        if let Some(path) = &spec.socket {
            let parent = path.parent().unwrap_or(Path::new("/"));
            discovery::prepare_private_dir(parent)?;
            match discovery::classify_socket(path).await? {
                SocketState::Absent => {}
                SocketState::Stale { dev, ino } => {
                    tracing::info!("replacing a stale socket");
                    discovery::remove_if_same(path, dev, ino)?;
                }
                SocketState::Live => {
                    return Err(DaemonError::InvalidArguments(format!(
                        "{} already has a live listener; another daemon or program uses it. \
                         Set ORCH_SOCKET to a different path",
                        path.display()
                    )));
                }
                SocketState::Indeterminate(kind) => {
                    return Err(DaemonError::InvalidArguments(format!(
                        "{} could not be probed ({kind}), so it may still have a live listener; \
                         it was left alone. Check its owner and mode, or set ORCH_SOCKET to a \
                         different path",
                        path.display()
                    )));
                }
                SocketState::Unsafe(what) => {
                    return Err(DaemonError::InvalidArguments(format!(
                        "{} is {what}; it is never removed automatically. Remove it yourself \
                         or set ORCH_SOCKET to a different path",
                        path.display()
                    )));
                }
            }
            let (std_listener, dev, ino) = discovery::bind_private(path)?;
            listener = Some(
                tokio::net::UnixListener::from_std(std_listener)
                    .map_err(|source| discovery::io_error("register the listener", source))?,
            );
            endpoint = Some(Endpoint {
                path: path.clone(),
                dev,
                ino,
            });
        }

        let config = ServerConfig {
            project_root: root.clone(),
            project_id,
            instance: instance.clone(),
            pid: std::process::id(),
            protocol,
            binary: binary.clone(),
            euid: nix::unistd::geteuid().as_raw(),
        };
        let wire = |path: &Path| {
            WirePath::new(path).map_err(|_| {
                DaemonError::InvalidArguments(format!("{} is not a valid path", path.display()))
            })
        };
        let socket_path = spec.socket.clone().unwrap_or_else(|| {
            state_dir
                .join(discovery::RUN_DIR)
                .join(discovery::SOCKET_NAME)
        });
        handler.configure_status(DaemonStatus {
            pid: config.pid,
            project_root: wire(&root)?,
            socket: wire(&socket_path)?,
            protocol,
            binary: binary.clone(),
            instance: instance.clone(),
            executable: wire(&executable)?,
            started_at: started_at.clone(),
            dispatch: handler.dispatch_state(),
            running_tasks: Vec::new(),
            sessions: 0,
            session_cap: orch_proto::frame::limits::MAX_SESSIONS as u32,
            busy_rejections: 0,
            ownership: OwnershipStatus::Held,
            removed_env: spec.snapshot.removed.clone(),
        });
        if spec.dispatch == DispatchMode::On {
            handler
                .execute_request(
                    &internal_context(),
                    Request::DispatchSet(DispatchSetArgs {
                        dispatch: DispatchSwitch::On,
                    }),
                )
                .await
                .map_err(|error| DaemonError::Operation(Box::new(error)))?;
        }

        let server = Server::new(config, handler.clone());
        let (quit, _) = watch::channel(false);
        let running = Running {
            engine,
            handler: handler.clone(),
            server: Arc::clone(&server),
            project_root: root.clone(),
            instance: instance.clone(),
            endpoint,
            quit,
            loops: Vec::new(),
            runtime: tokio::runtime::Handle::current(),
            #[cfg(feature = "testing")]
            test_directories: Vec::new(),
            pid_lock: Arc::clone(&pid_lock),
            guard: None,
            peer,
        };
        let record = match &spec.socket {
            Some(path) => Some(orch_proto::discovery::DaemonRecord {
                schema: orch_proto::discovery::DISCOVERY_SCHEMA,
                project_root: wire(&root)?,
                project_id,
                socket: wire(path)?,
                pid: std::process::id(),
                binary: bounded_id(&binary)?,
                protocol,
                executable: wire(&executable)?,
                started_at: bounded_id(&started_at)?,
                instance: bounded_id(&instance)?,
            }),
            None => None,
        };
        Ok(Built::Ready(Box::new(Prepared {
            running,
            listener,
            record,
            maintenance_timer,
        })))
    }

    /// Block until a stop intent, `daemon.stop`, or (foreground) a signal.
    pub(crate) async fn wait_for_stop(&self, signals: Option<&mut Signals>) -> &'static str {
        let mut requested = self.server.stop.requested();
        let mut stopped = self.handler.stopped();
        let signal = async {
            match signals {
                Some(signals) => signals.recv().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            () = crate::session::until_set(&mut requested) => "stop intent",
            () = until_stopped(&mut stopped) => "daemon.stop",
            name = signal => name,
        }
    }

    /// Stop peer writers before a snapshot-only harness seeds its remotes.
    /// Keep the drain owned by Running across cancellation, as shutdown does.
    /// Not retryable after cancellation; drop Running to retain drain ownership.
    #[cfg(feature = "testing")]
    pub(crate) async fn quiesce_peer_for_testing(&mut self) -> Result<(), DaemonError> {
        if let Some(peer) = self.peer.take() {
            self.loops.push(self.runtime.spawn(peer.shutdown()));
            let result = self
                .loops
                .last_mut()
                .expect("the peer drain was just added")
                .await;
            self.loops.pop();
            result.map_err(|source| {
                discovery::io_error(
                    "drain the harness peer runtime",
                    std::io::Error::other(source),
                )
            })?;
        }
        Ok(())
    }

    #[cfg(all(test, feature = "testing"))]
    pub(crate) fn has_peer_runtime(&self) -> bool {
        self.peer.is_some()
    }

    /// The one clean path for every stop trigger (R14). Returns a failure
    /// exit when agent cleanup was incomplete, never a false clean stop.
    pub(crate) async fn shutdown(mut self) -> DaemonExit {
        let mut clean = self.stop_engine().await;
        if let Some(peer) = self.peer.take() {
            // Keep the join handle in Running so cancelling shutdown transfers
            // the peer drain to the ownership-retaining Drop path too.
            self.loops.push(self.runtime.spawn(peer.shutdown()));
        }
        self.server.begin_drain();
        self.handler.seal_requests();
        self.quit.send_replace(true);
        // These loops can be inside external preparation or a partial commit.
        // Aborting or detaching them on a deadline cannot revoke that authority.
        while let Some(task) = self.loops.last_mut() {
            if let Err(error) = task.await {
                clean = false;
                tracing::warn!(%error, "daemon background task failed during drain");
            }
            self.loops.pop();
        }
        self.handler.drain_requests().await;
        self.engine.orchestrator.wait_for_collectors().await;
        // Stop-intent callers get completion only after accepted work is gone.
        self.server.stop.finish(clean);
        if !self.server.wait_idle(SESSION_DRAIN).await {
            tracing::warn!("sessions did not close within the drain deadline");
        }
        self.remove_endpoint();
        discovery::remove_own_record(&self.project_root, &self.instance);
        self.pid_lock.release();
        // The guard is released last, so a successor cannot start while this
        // process still holds any of the project.
        drop(self.guard.take());
        tracing::info!(clean, "stopped");
        DaemonExit {
            code: if clean {
                0
            } else {
                orch_proto::error::exit::GENERAL
            },
            clean,
        }
    }

    async fn stop_engine(&self) -> bool {
        if self.handler.coordinator().is_stopping() {
            // `daemon.stop` is already running the same handler.
            let mut stopped = self.handler.stopped();
            return match tokio::time::timeout(STOP_WAIT, stopped.wait_for(Option::is_some)).await {
                Ok(Ok(value)) => value.unwrap_or(false),
                _ => false,
            };
        }
        match self
            .handler
            .execute_request(&internal_context(), Request::DaemonStop(DaemonStopArgs {}))
            .await
        {
            Ok(committed) => serde_json::from_str::<StopOutcome>(committed.value.get())
                .map(|outcome| outcome.clean)
                .unwrap_or(false),
            Err(error) => {
                tracing::warn!(code = ?error.code, execution = ?error.execution, "shutdown cleanup failed");
                false
            }
        }
    }

    fn remove_endpoint(&mut self) {
        if let Some(endpoint) = self.endpoint.take()
            && let Err(error) =
                discovery::remove_if_same(&endpoint.path, endpoint.dev, endpoint.ino)
        {
            tracing::warn!(%error, "could not remove the socket");
        }
    }

    /// Best-effort teardown for a harness dropped without `shutdown`:
    /// ownership is retained by an asynchronous drain until accepted work ends.
    #[cfg_attr(
        not(feature = "testing"),
        allow(dead_code, reason = "used by the testing harness only")
    )]
    pub(crate) fn abort(&mut self) {
        self.server.begin_drain();
        self.handler.coordinator().stop_admission();
        self.handler.seal_requests();
        if let Some(peer) = self.peer.take() {
            self.loops.push(self.runtime.spawn(peer.shutdown()));
        }
        self.quit.send_replace(true);
        let loops = std::mem::take(&mut self.loops);
        let handler = self.handler.clone();
        self.remove_endpoint();
        discovery::remove_own_record(&self.project_root, &self.instance);
        let pid_lock = Arc::clone(&self.pid_lock);
        let guard = self.guard.take();
        #[cfg(feature = "testing")]
        let directories = std::mem::take(&mut self.test_directories);
        // A synchronous drop cannot join asynchronous work. Move the ownership
        // resources into the drain instead of making a successor race old writes.
        self.runtime.spawn(async move {
            #[cfg(feature = "testing")]
            let _directories = directories;
            let _ = handler.stop_execution().await;
            for task in loops {
                let _ = task.await;
            }
            handler.drain_requests().await;
            handler.engine.orchestrator.wait_for_collectors().await;
            pid_lock.release();
            drop(guard);
        });
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        // Includes cancellation of the shutdown future itself. Joined loop
        // handles stay in `self` until drain completes so this fallback owns them.
        if self.guard.is_some() {
            self.abort();
        }
    }
}

/// The daemon's own requests (stop on a signal, `--dispatch on`): an owner
/// CLI identity with the full mode.
pub(crate) fn internal_context() -> OpContext {
    OpContext::new(Session {
        caller: Caller {
            kind: CallerKind::Cli,
            agent_id: None,
            pid: Some(std::process::id()),
        },
        mode: SessionMode::AllowDestructive,
    })
}

fn bounded_id(text: &str) -> Result<orch_proto::bounded::Id, DaemonError> {
    orch_proto::bounded::Id::new(text)
        .map_err(|_| DaemonError::InvalidArguments(format!("{text:?} is too long")))
}

/// Refresh the legacy PID lock on its own timer, independent of dispatch
/// (SE-2). A missing or foreign lock is never recreated: ownership is lost,
/// dispatch goes off and status says so.
async fn heartbeat(lock: Arc<PidLock>, handler: ServiceHandler, mut quit: watch::Receiver<bool>) {
    loop {
        tokio::select! {
            () = crate::session::until_set(&mut quit) => return,
            () = tokio::time::sleep(PID_REFRESH) => {}
        }
        if handler.coordinator().is_stopping() {
            return;
        }
        if lock.refresh().await == PidLockState::Lost {
            tracing::error!(
                "ownership_lost: the project PID lock is missing or names another process"
            );
            let recorded = handler.set_ownership_lost().await;
            // The state operation has released its permit before reporting.
            report_ownership_loss(recorded, || {
                // One detached OS thread owns the potentially blocking write.
                // Runtime shutdown must not join it, and it must never hold the
                // process-wide stderr lock. A pending line is lost at exit.
                let _ = std::thread::Builder::new()
                    .name("ownership-notice".into())
                    .spawn(|| {
                        // Duplicate the descriptor: preserve daemon.log's open
                        // file/append position without changing shared fd flags.
                        if let Ok(fd) = std::io::stderr().as_fd().try_clone_to_owned() {
                            write_ownership_notice(std::fs::File::from(fd));
                        }
                    });
            });
            return;
        }
    }
}

fn report_ownership_loss(recorded: crate::coordinator::OpResult<()>, write_notice: impl FnOnce()) {
    if let Err(error) = recorded {
        tracing::error!(code = ?error.code, "could not record ownership loss");
    }
    write_notice();
}

fn write_ownership_notice(mut stderr: impl Write) {
    let _ = writeln!(
        stderr,
        "  ⚠ ownership lost: the project PID lock is missing or names another process; dispatch is off and this daemon is still running"
    );
}

pub use crate::bootstrap::{InitOptions, InitOutcome, initialize};

/// Test daemons for this crate's unit tests: a temp project, a private
/// scratch dir under `/tmp` (socket, `global.yml`), production code paths.
#[cfg(test)]
pub(crate) mod test_support {
    use super::*;

    pub(crate) struct TestDaemon {
        pub(crate) project: tempfile::TempDir,
        pub(crate) scratch: tempfile::TempDir,
        pub(crate) running: Running,
    }

    impl TestDaemon {
        pub(crate) fn root(&self) -> PathBuf {
            self.project.path().canonicalize().unwrap()
        }
    }

    pub(crate) fn project() -> tempfile::TempDir {
        let project = tempfile::tempdir().unwrap();
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(project.path().join(".orchestry"))
            .unwrap();
        project
    }

    pub(crate) fn spec(
        root: &Path,
        scratch: &Path,
        socket: bool,
        versions: Option<(u32, String)>,
    ) -> BringUp {
        BringUp {
            project_root: root.canonicalize().unwrap(),
            socket: socket.then(|| scratch.join("s")),
            dispatch: DispatchMode::Off,
            listen: None,
            peer_name: None,
            seams: EngineSeams {
                global_config_path: Some(scratch.join("global.yml")),
                ..EngineSeams::default()
            },
            processes: None,
            versions,
            snapshot: crate::env::Snapshot::default(),
        }
    }

    pub(crate) fn scratch() -> tempfile::TempDir {
        tempfile::Builder::new()
            .prefix("od-")
            .permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700))
            .tempdir_in("/tmp")
            .unwrap()
    }

    pub(crate) async fn start(socket: bool, versions: Option<(u32, String)>) -> TestDaemon {
        let project = project();
        let scratch = scratch();
        let running = Running::bring_up(spec(project.path(), scratch.path(), socket, versions))
            .await
            .unwrap();
        TestDaemon {
            project,
            scratch,
            running,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::{project, scratch, spec};
    use super::*;
    #[cfg(feature = "testing")]
    use std::future::Future;
    use std::os::unix::fs::MetadataExt;

    #[test]
    fn failed_ownership_recording_still_writes_the_constant_notice() {
        use orch_proto::error::{ErrorBody, ErrorCode, Execution};

        let mut stderr = Vec::new();
        report_ownership_loss(
            Err(ErrorBody::new(
                ErrorCode::General,
                "untrusted error\nforged line",
                Execution::Unknown,
            )),
            || write_ownership_notice(&mut stderr),
        );
        assert_eq!(
            String::from_utf8(stderr).unwrap(),
            "  ⚠ ownership lost: the project PID lock is missing or names another process; dispatch is off and this daemon is still running\n"
        );
    }

    #[cfg(feature = "testing")]
    #[tokio::test]
    async fn peer_quiescence_joins_the_owned_drain_before_returning() {
        let mut daemon = super::test_support::start(false, None).await;
        assert!(daemon.running.peer.is_some());
        let loops = daemon.running.loops.len();
        let boundary = daemon.running.engine.operation_boundary();
        let (release, released) = tokio::sync::oneshot::channel();
        let mut blocked = std::pin::pin!(boundary.run(true, async { released.await.unwrap() }));
        assert!(
            std::future::poll_fn(|cx| std::task::Poll::Ready(blocked.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        // A real peer shutdown must acquire this held boundary for its final
        // listener-state cleanup. Taking/dropping the peer is not a drain.
        {
            let mut drain = std::pin::pin!(daemon.running.quiesce_peer_for_testing());
            assert!(
                std::future::poll_fn(|cx| std::task::Poll::Ready(drain.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
            // Allow the spawned shutdown to run before checking the held
            // boundary again; the first poll alone cannot prove a join.
            for _ in 0..16 {
                tokio::task::yield_now().await;
            }
            assert!(
                std::future::poll_fn(|cx| std::task::Poll::Ready(drain.as_mut().poll(cx)))
                    .await
                    .is_pending(),
                "drain completed while the peer shutdown was still blocked"
            );
            release.send(()).unwrap();
            blocked.await;
            tokio::time::timeout(std::time::Duration::from_secs(20), drain)
                .await
                .expect("peer drain completes after the boundary is released")
                .unwrap();
        }
        assert!(daemon.running.peer.is_none());
        assert_eq!(daemon.running.loops.len(), loops);
        assert_eq!(daemon.running.shutdown().await, DaemonExit::CLEAN);
    }

    #[cfg(feature = "testing")]
    #[tokio::test]
    async fn cancelled_peer_quiescence_retains_drain_and_project_ownership() {
        let mut daemon = super::test_support::start(false, None).await;
        let root = daemon.root();
        let loops = daemon.running.loops.len();
        let boundary = daemon.running.engine.operation_boundary();
        let (release, released) = tokio::sync::oneshot::channel();
        let mut blocked = std::pin::pin!(boundary.run(true, async { released.await.unwrap() }));
        assert!(
            std::future::poll_fn(|cx| std::task::Poll::Ready(blocked.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        {
            let mut drain = std::pin::pin!(daemon.running.quiesce_peer_for_testing());
            assert!(
                std::future::poll_fn(|cx| std::task::Poll::Ready(drain.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
        }
        assert!(daemon.running.peer.is_none());
        assert_eq!(daemon.running.loops.len(), loops + 1);
        drop(daemon.running);
        // Running::Drop transfers the still-pending drain and guard together.
        let next = scratch();
        let error = Running::bring_up(spec(&root, next.path(), false, None))
            .await
            .err()
            .expect("pending peer drain retains ownership");
        assert!(matches!(error, DaemonError::AlreadyRunning(_)), "{error:?}");
        release.send(()).unwrap();
        blocked.await;
        let successor = tokio::time::timeout(std::time::Duration::from_secs(20), async {
            loop {
                match Running::bring_up(spec(&root, next.path(), false, None)).await {
                    Ok(running) => break running,
                    Err(DaemonError::AlreadyRunning(_)) => tokio::task::yield_now().await,
                    Err(error) => panic!("successor start failed: {error}"),
                }
            }
        })
        .await
        .expect("ownership releases after the peer drain");
        assert_eq!(successor.shutdown().await, DaemonExit::CLEAN);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bring_up_publishes_private_files_and_shutdown_releases_ownership_last() {
        let daemon = super::test_support::start(true, None).await;
        let root = daemon.root();
        let state = root.join(".orchestry");
        let socket = daemon.scratch.path().join("s");

        let record = discovery::read_record(&root).unwrap().expect("daemon.json");
        assert_eq!(record.socket.as_path(), socket);
        assert_eq!(record.pid, std::process::id());
        assert_eq!(record.instance.as_str(), daemon.running.instance);
        assert_eq!(record.project_root.as_path(), root);
        let mode = |path: &Path| std::fs::symlink_metadata(path).unwrap().mode() & 0o777;
        assert_eq!(mode(&state.join("daemon.json")), 0o600);
        assert_eq!(mode(&socket), 0o600);
        assert_eq!(mode(&state.join("run")), 0o700);
        assert_eq!(
            std::fs::read_to_string(state.join("orchestry.lock")).unwrap(),
            std::process::id().to_string()
        );

        // A second owner for the same project loses on the guard and names us.
        let scratch = scratch();
        let error = Running::bring_up(spec(&root, scratch.path(), true, None))
            .await
            .err()
            .expect("second start must fail");
        assert!(
            matches!(error, DaemonError::AlreadyRunning(Some(pid)) if pid == std::process::id()),
            "{error:?}"
        );
        assert!(
            socket.exists(),
            "the loser never touches the winner's socket"
        );

        let exit = daemon.running.shutdown().await;
        assert_eq!(exit, DaemonExit::CLEAN);
        assert!(!socket.exists());
        assert!(!state.join("daemon.json").exists());
        assert!(!state.join("orchestry.lock").exists());
        assert!(
            state.join(crate::guard::GUARD_FILE).exists(),
            "the guard inode is never unlinked"
        );
        // Ownership is free again.
        let again = Running::bring_up(spec(&root, scratch.path(), false, None))
            .await
            .unwrap();
        assert_eq!(again.shutdown().await, DaemonExit::CLEAN);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stale_socket_is_replaced_and_a_regular_file_is_refused() {
        let project = project();
        let scratch = scratch();
        let socket = scratch.path().join("s");
        // Stale: bound once, listener gone.
        drop(std::os::unix::net::UnixListener::bind(&socket).unwrap());
        let running = Running::bring_up(spec(project.path(), scratch.path(), true, None))
            .await
            .unwrap();
        assert!(tokio::net::UnixStream::connect(&socket).await.is_ok());
        assert_eq!(running.shutdown().await, DaemonExit::CLEAN);

        std::fs::write(&socket, b"not a socket").unwrap();
        let error = Running::bring_up(spec(project.path(), scratch.path(), true, None))
            .await
            .err()
            .expect("a regular file is never replaced");
        assert!(error.to_string().contains("a regular file"), "{error}");
        assert_eq!(std::fs::read(&socket).unwrap(), b"not a socket");
        // The failed start released ownership.
        std::fs::remove_file(&socket).unwrap();
        let running = Running::bring_up(spec(project.path(), scratch.path(), true, None))
            .await
            .unwrap();
        assert_eq!(running.shutdown().await, DaemonExit::CLEAN);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn live_foreign_listener_is_never_replaced() {
        let project = project();
        let scratch = scratch();
        let socket = scratch.path().join("s");
        let _other = std::os::unix::net::UnixListener::bind(&socket).unwrap();
        let error = Running::bring_up(spec(project.path(), scratch.path(), true, None))
            .await
            .err()
            .expect("a live listener is never replaced");
        assert!(error.to_string().contains("live listener"), "{error}");
        assert!(socket.exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn status_reports_provenance_and_removed_env_names() {
        let project = project();
        let scratch = scratch();
        let mut spec = spec(project.path(), scratch.path(), false, None);
        spec.snapshot = crate::env::capture([
            ("PATH".into(), "/bin".into()),
            ("ORCH_TASK_ID".into(), "tsk_x".into()),
        ]);
        let running = Running::bring_up(spec).await.unwrap();
        let status = running
            .handler
            .execute_request(
                &internal_context(),
                Request::DaemonStatus(orch_proto::ops::args::DaemonStatusArgs {}),
            )
            .await
            .unwrap();
        let status: DaemonStatus = serde_json::from_str(status.value.get()).unwrap();
        assert_eq!(status.pid, std::process::id());
        assert_eq!(status.instance, running.instance);
        assert_eq!(
            status.executable.as_path(),
            std::env::current_exe().unwrap()
        );
        assert_eq!(status.removed_env, ["ORCH_TASK_ID"]);
        assert!(
            !status.dispatch.dispatch_on,
            "a fresh daemon starts with dispatch off"
        );
        assert_eq!(status.ownership, OwnershipStatus::Held);
        assert_eq!(running.shutdown().await, DaemonExit::CLEAN);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dispatch_on_at_start_is_visible() {
        let project = project();
        let scratch = scratch();
        let mut spec = spec(project.path(), scratch.path(), false, None);
        spec.dispatch = DispatchMode::On;
        let running = Running::bring_up(spec).await.unwrap();
        assert!(running.handler.dispatch_state().dispatch_on);
        assert_eq!(running.shutdown().await, DaemonExit::CLEAN);
    }

    #[test]
    fn agent_context_is_either_identity_variable() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |name: &str| {
                pairs
                    .iter()
                    .find(|(key, _)| *key == name)
                    .map(|(_, value)| std::ffi::OsString::from(value))
            }
        };
        assert!(!in_agent_context(env(&[("PATH", "/bin")])));
        assert!(in_agent_context(env(&[("ORCH_TASK_ID", "tsk_1")])));
        assert!(in_agent_context(env(&[("ORCH_AGENT_ID", "agt_1")])));
        assert!(!in_agent_context(env(&[("ORCH_AGENT_ID", "")])));
    }

    #[test]
    fn agent_context_refusal_is_exit_2_and_no_gate_remains() {
        let refused = DaemonError::RefusedInAgentContext;
        assert_eq!(refused.exit_code(), 2);
        assert!(!refused.to_string().contains("DEVELOPMENTAL"));
    }

    fn vars(pairs: &[(&str, &str)]) -> Vec<(std::ffi::OsString, std::ffi::OsString)> {
        pairs
            .iter()
            .map(|(name, value)| ((*name).into(), (*value).into()))
            .collect()
    }

    fn lookup(
        pairs: Vec<(std::ffi::OsString, std::ffi::OsString)>,
    ) -> impl Fn(&str) -> Option<std::ffi::OsString> {
        move |name| {
            pairs
                .iter()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.clone())
        }
    }

    /// D11: preparation is synchronous (no runtime exists in this test) and
    /// fixes the agent environment and start options before `run`.
    #[test]
    fn prepare_captures_the_snapshot_and_options_before_any_runtime() {
        assert!(tokio::runtime::Handle::try_current().is_err());
        let project = project();
        let scratch = scratch();
        let env = vars(&[("PATH", "/bin"), ("DEBUG", "1"), ("ORCH_TASK_ID", "tsk_x")]);
        let prepared = prepare(
            StartOptions {
                project_root: project.path().to_path_buf(),
                socket: Some(scratch.path().join("s")),
                from_agent: true,
                listen: Some("127.0.0.1:0".into()),
                peer_name: Some("worker".into()),
                ..Default::default()
            },
            env.clone(),
            lookup(env),
        )
        .unwrap();
        assert!(prepared.log.is_none());
        let spec = prepared.bring_up();
        assert_eq!(spec.project_root, project.path().canonicalize().unwrap());
        assert_eq!(spec.socket, Some(scratch.path().join("s")));
        assert_eq!(spec.snapshot.removed, ["DEBUG", "ORCH_TASK_ID"]);
        assert_eq!(spec.snapshot.base, vars(&[("PATH", "/bin")]));
        assert_eq!(spec.peer_name.as_deref(), Some("worker"));
        assert_eq!(spec.listen.as_deref(), Some("127.0.0.1:0"));
        assert_eq!(spec.dispatch, DispatchMode::Off);
    }

    /// What a start that was interrupted must have left: no endpoint, no
    /// discovery record, no PID lock, and the owner guard free again.
    async fn assert_nothing_left(root: &Path, scratch: &Path) {
        let state = root.join(".orchestry");
        assert!(
            !scratch.join("s").try_exists().unwrap(),
            "the socket outlived the start"
        );
        assert!(
            !discovery::discovery_path(root).try_exists().unwrap(),
            "a discovery record was published"
        );
        assert!(
            !state.join("orchestry.lock").try_exists().unwrap(),
            "the PID lock outlived the start"
        );
        drop(
            OwnerGuard::acquire(&state)
                .await
                .expect("the owner guard is free"),
        );
    }

    /// An interrupted start never announces READY.
    async fn interrupted_start(at: Checkpoint) -> (tempfile::TempDir, tempfile::TempDir, Start) {
        let project = project();
        let scratch = scratch();
        let announced = std::cell::Cell::new(false);
        let started = Running::start(
            spec(project.path(), scratch.path(), true, None),
            StartInterrupt::firing_at(at),
            |_| announced.set(true),
        )
        .await
        .unwrap();
        assert!(!announced.get(), "READY was announced to a stopped start");
        (project, scratch, started)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stop_pending_at_the_first_checkpoint_takes_no_ownership() {
        let (project, scratch, started) = interrupted_start(Checkpoint::Ownership).await;
        let Start::Interrupted { at, exit, .. } = started else {
            panic!("the start went READY with a stop pending");
        };
        assert_eq!((at, exit), (Checkpoint::Ownership, DaemonExit::CLEAN));
        let root = project.path().canonicalize().unwrap();
        assert!(
            !root
                .join(".orchestry")
                .join(crate::guard::GUARD_FILE)
                .exists(),
            "the guard file was created before the stop was looked for"
        );
        assert_nothing_left(&root, scratch.path()).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stop_before_recovery_releases_ownership_and_writes_nothing() {
        let (project, scratch, started) = interrupted_start(Checkpoint::Recovery).await;
        let Start::Interrupted { at, exit, .. } = started else {
            panic!("the start went READY with a stop pending");
        };
        assert_eq!((at, exit), (Checkpoint::Recovery, DaemonExit::CLEAN));
        let root = project.path().canonicalize().unwrap();
        assert_nothing_left(&root, scratch.path()).await;
        assert!(
            !root.join(".orchestry/run").exists(),
            "recovery or the private run directory ran after the stop"
        );
    }

    /// The peer runtime's tasks start as it is prepared, and its preparation
    /// withdraws what a previous owner published (`_listener.json`). A stop
    /// pending after recovery must therefore end the start before it, while
    /// one pending at activation finds it prepared and tears it down.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stop_after_recovery_starts_no_peer_runtime() {
        for (at, peer_prepared) in [(Checkpoint::Peer, false), (Checkpoint::Activation, true)] {
            let project = project();
            let scratch = scratch();
            let remotes = project.path().join(".orchestry/remotes");
            std::fs::create_dir_all(&remotes).unwrap();
            let stale = remotes.join("_listener.json");
            std::fs::write(&stale, br#"{"pid":1}"#).unwrap();
            let started = Running::start(
                spec(project.path(), scratch.path(), true, None),
                StartInterrupt::firing_at(at),
                |_| panic!("READY was announced to a stopped start"),
            )
            .await
            .unwrap();
            let Start::Interrupted {
                at: ended, exit, ..
            } = started
            else {
                panic!("the start went READY with a stop pending");
            };
            assert_eq!((ended, exit), (at, DaemonExit::CLEAN));
            assert_eq!(
                !stale.exists(),
                peer_prepared,
                "the peer runtime was prepared at {at:?}: {peer_prepared}"
            );
            let root = project.path().canonicalize().unwrap();
            assert_nothing_left(&root, scratch.path()).await;
        }
    }

    /// The boundary between "prepared" and "serving": a stop pending there
    /// admits no session, runs no dispatch, opens no peer, publishes no record
    /// and announces nothing, and ownership is released through the one clean
    /// shutdown.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stop_at_the_activation_boundary_admits_and_announces_nothing() {
        let (project, scratch, started) = interrupted_start(Checkpoint::Activation).await;
        let Start::Interrupted { at, exit, .. } = started else {
            panic!("the start went READY with a stop pending");
        };
        assert_eq!((at, exit), (Checkpoint::Activation, DaemonExit::CLEAN));
        let root = project.path().canonicalize().unwrap();
        assert_nothing_left(&root, scratch.path()).await;
        assert!(staged_discovery_paths(&root).is_empty());
    }

    /// Control for the three tests above, and the invariant they rely on: until
    /// activation the daemon is built and recovered but invisible, and an
    /// uninterrupted start activates exactly once and announces READY.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_prepared_daemon_is_invisible_until_activation() {
        let project = project();
        let scratch = scratch();
        let root = project.path().canonicalize().unwrap();
        let state_dir = root.join(".orchestry");
        let (project_id, _) = discovery::project_identity(&root).unwrap();
        let guard = OwnerGuard::acquire(&state_dir).await.unwrap();
        let pid_lock = Arc::new(
            PidLock::acquire(orch_infra::storage::paths::Paths::new(&root).lock_path())
                .await
                .unwrap(),
        );
        let built = Running::build(
            root.clone(),
            project_id,
            spec(&root, scratch.path(), true, None),
            pid_lock,
            true,
            None,
            &mut StartInterrupt::inert(),
        )
        .await
        .unwrap();
        let Built::Ready(mut prepared) = built else {
            panic!("an uninterrupted build is ready");
        };
        prepared.running.guard = Some(guard);
        assert!(
            prepared.running.loops.is_empty(),
            "a loop runs before activation"
        );
        assert!(
            discovery::read_record(&root).unwrap().is_none(),
            "the daemon is discoverable before activation"
        );
        let announced = std::cell::Cell::new(0);
        let running = prepared
            .finish_start(&mut StartInterrupt::inert(), File::sync_all, |_| {
                announced.set(announced.get() + 1);
            })
            .await
            .unwrap()
            .into_running();
        assert_eq!(announced.get(), 1, "READY is announced exactly once");
        assert!(!running.loops.is_empty());
        assert!(discovery::read_record(&root).unwrap().is_some());
        assert_eq!(running.shutdown().await, DaemonExit::CLEAN);
    }

    /// Stall at the file sync after the private record has been written.
    struct DiscoveryGate {
        entered: tokio::sync::oneshot::Receiver<()>,
        release: std::sync::mpsc::Sender<()>,
        finished: tokio::sync::oneshot::Receiver<()>,
    }

    impl DiscoveryGate {
        fn new() -> (Self, impl FnOnce(&File) -> io::Result<()> + Send + 'static) {
            let (enter, entered) = tokio::sync::oneshot::channel();
            let (release, released) = std::sync::mpsc::channel();
            let (finish, finished) = tokio::sync::oneshot::channel();
            let sync = move |file: &File| {
                enter
                    .send(())
                    .map_err(|()| io::Error::other("discovery sync witness dropped"))?;
                released.recv().map_err(io::Error::other)?;
                let result = file.sync_all();
                let _ = finish.send(());
                result
            };
            (
                Self {
                    entered,
                    release,
                    finished,
                },
                sync,
            )
        }
    }

    async fn hello_to_stalled_daemon(root: &Path, socket: &Path) -> tokio::net::UnixStream {
        use orch_proto::handshake::{Hello, HelloFrame};
        use tokio::io::AsyncWriteExt;

        assert!(discovery::read_record(root).unwrap().is_none());
        let mut stream = tokio::net::UnixStream::connect(socket).await.unwrap();
        let hello = Hello::session(
            WirePath::new(root).unwrap(),
            discovery::project_identity(root).unwrap().0,
            &Caller {
                kind: CallerKind::Cli,
                agent_id: None,
                pid: None,
            },
            SessionMode::Normal,
        );
        let mut frame = serde_json::to_vec(&HelloFrame { hello }).unwrap();
        frame.push(b'\n');
        stream.write_all(&frame).await.unwrap();
        stream
    }

    fn staged_discovery_paths(root: &Path) -> Vec<PathBuf> {
        let state = root.join(".orchestry");
        [state.clone(), state.join(discovery::RUN_DIR)]
            .into_iter()
            .flat_map(|dir| std::fs::read_dir(dir).unwrap())
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                let name = path.file_name().unwrap().as_encoded_bytes();
                name.starts_with(b"daemon.json.") || name.starts_with(b".daemon.json.")
            })
            .collect()
    }

    // Run in the only test that raises a process-wide shutdown signal.
    async fn discovery_stop_wins_while_sync_is_still_held() {
        use tokio::io::AsyncReadExt;

        let project = project();
        let scratch = scratch();
        let root = project.path().canonicalize().unwrap();
        let state_path = root.join(".orchestry/state.json");
        let mut initial = orch_domain::default_state();
        initial.claimed.insert("tsk_stale".to_owned());
        initial.stats.total_runs = 3;
        std::fs::write(&state_path, serde_json::to_vec(&initial).unwrap()).unwrap();
        let assert_recovered = || {
            let recovered: orch_domain::OrchestratorState =
                serde_json::from_slice(&std::fs::read(&state_path).unwrap()).unwrap();
            assert!(
                recovered.claimed.is_empty(),
                "recovery did not clear the stale claim"
            );
            assert_eq!(recovered.stats, initial.stats);
        };

        let (gate, sync) = DiscoveryGate::new();
        let mut signals = Signals::install().unwrap();
        let start = Running::start_with(
            spec(&root, scratch.path(), true, None),
            true,
            None,
            StartInterrupt::signals(&mut signals),
            sync,
            |_| panic!("READY was announced to a stopped start"),
        );
        let mut start = std::pin::pin!(start);
        let mut client = tokio::time::timeout(Duration::from_secs(20), async {
            tokio::select! {
                biased;
                result = &mut start => {
                    panic!("discovery returned before its sync gate: {}", result.is_ok());
                }
                () = async { gate.entered.await.unwrap() } => {
                    assert_recovered();
                    hello_to_stalled_daemon(&root, &scratch.path().join("s")).await
                }
            }
        })
        .await
        .expect("startup reached discovery sync");
        let stages = staged_discovery_paths(&root);
        let run = root.join(".orchestry/run");
        assert_eq!(stages.len(), 1);
        assert_eq!(stages[0].parent(), Some(run.as_path()));
        assert_eq!(std::fs::metadata(run).unwrap().mode() & 0o777, 0o700);
        nix::sys::signal::raise(nix::sys::signal::Signal::SIGHUP).unwrap();
        let started = tokio::time::timeout(Duration::from_secs(2), start)
            .await
            .expect("lifecycle must return while the sync gate is still held");
        let Start::Interrupted { reason, at, exit } = started.unwrap() else {
            panic!("the daemon activated with a held stop");
        };
        assert_eq!(
            (reason, at, exit),
            ("SIGHUP", Checkpoint::Discovery, DaemonExit::CLEAN)
        );
        assert_nothing_left(&root, scratch.path()).await;
        assert_recovered();
        let mut byte = [0];
        match tokio::time::timeout(Duration::from_secs(2), client.read(&mut byte))
            .await
            .expect("the queued connection was closed")
        {
            Ok(0) => {}
            Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {}
            other => panic!("a queued hello received a reply: {other:?}"),
        }
        assert!(
            staged_discovery_paths(&root).is_empty(),
            "clean stop must unlink the stage before releasing the blocked worker"
        );

        // A successor can acquire the project while the retired worker still
        // holds the unlinked inode.
        let successor = Running::bring_up(spec(&root, scratch.path(), true, None))
            .await
            .unwrap();
        let path = discovery::discovery_path(&root);
        let successor_bytes = std::fs::read(&path).unwrap();
        gate.release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), gate.finished)
            .await
            .expect("the retired worker finished its sync")
            .unwrap();
        assert!(staged_discovery_paths(&root).is_empty());
        assert_eq!(std::fs::read(path).unwrap(), successor_bytes);
        assert_eq!(successor.shutdown().await, DaemonExit::CLEAN);
        assert_nothing_left(&root, scratch.path()).await;
        assert_recovered();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn releasing_discovery_sync_without_a_stop_publishes_and_admits() {
        use orch_proto::handshake::{HandshakeReply, Reply};
        use tokio::io::{AsyncBufReadExt, BufReader};

        let project = project();
        let scratch = scratch();
        let root = project.path().canonicalize().unwrap();
        let ignore = root.join(".orchestry/.gitignore");
        assert!(!ignore.exists());
        let (gate, sync) = DiscoveryGate::new();
        let announced = std::cell::Cell::new(0);
        let start = Running::start_with(
            spec(&root, scratch.path(), true, None),
            true,
            None,
            StartInterrupt::inert(),
            sync,
            |running| {
                let record = discovery::read_record(&root).unwrap().unwrap();
                assert_eq!(record.instance.as_str(), running.instance);
                announced.set(announced.get() + 1);
            },
        );
        let (started, reply) = tokio::time::timeout(Duration::from_secs(20), async {
            tokio::join!(start, async {
                gate.entered.await.unwrap();
                assert!(
                    std::fs::read_to_string(&ignore)
                        .unwrap()
                        .lines()
                        .any(|line| line == "run/")
                );
                assert_eq!(announced.get(), 0);
                let client = hello_to_stalled_daemon(&root, &scratch.path().join("s")).await;
                gate.release.send(()).unwrap();
                let mut line = String::new();
                BufReader::new(client).read_line(&mut line).await.unwrap();
                serde_json::from_str::<HandshakeReply>(&line)
                    .unwrap()
                    .into_reply()
            })
        })
        .await
        .expect("the released start announced and admitted the waiting hello");
        let running = started.unwrap().into_running();
        assert!(matches!(reply, Some(Reply::Welcome(_))));
        assert_eq!(announced.get(), 1);
        assert!(staged_discovery_paths(&root).is_empty());
        assert_eq!(running.shutdown().await, DaemonExit::CLEAN);
        assert_nothing_left(&root, scratch.path()).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_discovery_sync_error_releases_ownership_and_discards_the_stage() {
        let project = project();
        let scratch = scratch();
        let root = project.path().canonicalize().unwrap();
        let result = Running::start_with(
            spec(&root, scratch.path(), true, None),
            true,
            None,
            StartInterrupt::inert(),
            |_| Err(io::Error::other("injected discovery sync error")),
            |_| panic!("READY was announced after a failed sync"),
        )
        .await;
        let Err(error) = result else {
            panic!("discovery sync failure did not fail startup");
        };
        assert!(error.to_string().contains("injected discovery sync error"));
        assert!(staged_discovery_paths(&root).is_empty());
        assert_nothing_left(&root, scratch.path()).await;
    }

    /// A signal wins over a start that is stalled in work it can give up, and
    /// one the runtime has already observed is a pending stop that ends a start
    /// at its first look.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_signal_wins_over_a_stalled_start_whether_it_arrives_during_or_before() {
        let mut waiting = Signals::install().unwrap();
        let mut before_work = Signals::install().unwrap();
        let mut witness = Signals::install().unwrap();

        // The work announces its first poll, then stays stalled.
        let (entered, stalled_work) = tokio::sync::oneshot::channel();
        let mut interrupt = StartInterrupt::signals(&mut waiting);
        let (stalled, ()) = tokio::time::timeout(Duration::from_secs(20), async {
            tokio::join!(
                interrupt.interruptible(Checkpoint::Recovery, async {
                    entered.send(()).unwrap();
                    std::future::pending::<()>().await;
                }),
                async {
                    stalled_work.await.unwrap();
                    nix::sys::signal::raise(nix::sys::signal::Signal::SIGHUP).unwrap();
                }
            )
        })
        .await
        .expect("a stalled start gave up its stalled work when a stop arrived");
        assert_eq!(stalled, Err("SIGHUP"));
        assert_eq!(interrupt.pending(Checkpoint::Activation), Some("SIGHUP"));

        // Before: the runtime delivers a signal to every stream at once, so one
        // that has seen it proves the others hold it too.
        let seen = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Some(name) = witness.try_recv() {
                    break name;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the signal is delivered");
        assert_eq!(seen, "SIGHUP");
        let project = project();
        let scratch = scratch();
        let announced = std::cell::Cell::new(false);
        let started = Running::start(
            spec(project.path(), scratch.path(), true, None),
            StartInterrupt::signals(&mut before_work),
            |_| announced.set(true),
        )
        .await
        .unwrap();
        assert!(!announced.get());
        let Start::Interrupted { reason, at, exit } = started else {
            panic!("a start with a delivered stop went READY");
        };
        assert_eq!(
            (reason, at, exit),
            ("SIGHUP", Checkpoint::Ownership, DaemonExit::CLEAN)
        );
        let root = project.path().canonicalize().unwrap();
        assert_nothing_left(&root, scratch.path()).await;
        discovery_stop_wins_while_sync_is_still_held().await;
    }

    /// Control: nothing pending, the work is neither skipped nor cut short.
    #[tokio::test]
    async fn work_runs_to_its_end_when_no_stop_is_pending() {
        let mut interrupt = StartInterrupt::inert();
        assert_eq!(interrupt.pending(Checkpoint::Ownership), None);
        assert_eq!(
            interrupt
                .interruptible(Checkpoint::Recovery, async { 7 })
                .await,
            Ok(7)
        );
    }

    #[test]
    fn prepare_enforces_the_gates_from_the_given_environment() {
        let project = project();
        let options = || StartOptions {
            project_root: project.path().to_path_buf(),
            ..Default::default()
        };
        let agent = vars(&[("ORCH_AGENT_ID", "agt_1")]);
        assert!(matches!(
            prepare(options(), agent.clone(), lookup(agent)),
            Err(DaemonError::RefusedInAgentContext)
        ));
        assert!(matches!(
            prepare(
                StartOptions {
                    project_root: project.path().join("missing"),
                    ..options()
                },
                Vec::new(),
                lookup(Vec::new())
            ),
            Err(DaemonError::NotInitialized)
        ));
    }

    #[test]
    fn foreign_euid_owner_and_uninitialized_roots_are_refused() {
        let temp = tempfile::tempdir().unwrap();
        assert!(matches!(
            discovery::select_project_root(Some(temp.path()), Path::new("/")),
            Err(DaemonError::NotInitialized)
        ));
        assert!(matches!(
            discovery::select_project_root(Some(Path::new("relative")), Path::new("/")),
            Err(DaemonError::InvalidArguments(_))
        ));
        std::fs::create_dir(temp.path().join(".orchestry")).unwrap();
        let nested = temp.path().join("a/b");
        std::fs::create_dir_all(&nested).unwrap();
        assert_eq!(
            discovery::select_project_root(None, &nested).unwrap(),
            temp.path().canonicalize().unwrap()
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_selector_key_fits_the_store_shape_for_every_task_id() {
        let long = "t".repeat(4096);
        let ids = [
            "tsk_abc1234",
            "",
            "a",
            "task:with:colons and spaces/and\\slashes\n",
            "ünïcödé-タスク",
            long.as_str(),
        ];
        let mut keys = std::collections::BTreeSet::new();
        for id in ids {
            let key = selector_key(id);
            orch_core::store::request_keys::check_key(&key).unwrap();
            assert_eq!(key, selector_key(id), "the key is stable");
            assert!(keys.insert(key), "distinct IDs get distinct keys");
        }
    }

    /// The latch is a task that waits, so a loss of custody observed while a
    /// start is preparing is already latched when activation asks, and
    /// activation then starts nothing.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_lost_custody_is_latched_by_its_task_and_beats_activation() {
        let (custody, lost) = watch::channel(false);
        let gate = crate::session::StartupGate::new();
        let latch = tokio::spawn(latch_interrupts(
            Signals::install().unwrap(),
            lost,
            gate.clone(),
        ));
        assert_eq!(gate.interrupted(), None);
        drop(custody);
        latch.await.unwrap();
        assert_eq!(gate.interrupted(), Some("custody"));
        let mut started = false;
        assert_eq!(gate.activate(|| started = true), Some("custody"));
        assert!(!started, "an interrupted start must not activate");
        // Latched once: a later Stop does not replace the reason.
        gate.interrupt("stop");
        assert_eq!(gate.interrupted(), Some("custody"));
    }

    /// The other order: a start that activated first is not undone, the later
    /// interruption is latched and wakes the running loop.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_interruption_after_activation_is_latched_and_wakes_the_loop() {
        let (custody, lost) = watch::channel(false);
        let gate = crate::session::StartupGate::new();
        let latch = tokio::spawn(latch_interrupts(
            Signals::install().unwrap(),
            lost,
            gate.clone(),
        ));
        let mut started = false;
        assert_eq!(gate.activate(|| started = true), None);
        assert!(started);
        let waiting = tokio::spawn({
            let gate = gate.clone();
            async move { gate.interruption().await }
        });
        drop(custody);
        latch.await.unwrap();
        assert_eq!(waiting.await.unwrap(), "custody");
    }
}
