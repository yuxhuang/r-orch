//! Native peer host boundary over landed `orch-peer` and `orch-engine` ports
//! (T24 Slice 7, spec R89, AP1, AP6, E137).
//!
//! This module connects peer support to a native SQLite daemon strictly through
//! the landed generic `PeerFacade`, `PeerWorker`, `PeerAuthority`, and
//! `NativePeerRuntime` interfaces, without introducing any dependency on the
//! legacy file-backed engine or altering the peer wire protocol.
//!
//! # Lifecycle & safety invariants
//!
//! 1. **Explicit project binding**: [`NativePeerBinding::validate`] verifies
//!    absolute parent-traversal-free paths, a valid project id, bidirectional
//!    disjointness (lexical, symlink-resolved, and `(dev, ino)` identity)
//!    between `project_root` / `.orchestry/` and `data_dir`, and an exact
//!    `.orch-project` match via confined directory reads before any socket is
//!    bound or peer metadata is opened.
//! 2. **Admission off until explicit open**: [`PreparedNativePeer::prepare`]
//!    supports both outbound-only (`listen: None`) and inbound+outbound
//!    (`listen: Some(addr)`) modes. Outbound links are not started and an
//!    inbound listener admits zero connections until the typestate transitions
//!    `PreparedNativePeer -> InstalledNativePeer -> RunningNativePeer::open()`.
//! 3. **Installation before start**: [`PreparedNativePeer::install_with`] hands
//!    the bridge, execution authority, and recovered execution streams to the
//!    caller's owner installation callback once. If installation fails, the
//!    prepared transport is shut down before returning the error.
//! 4. **Transport-first bounded shutdown**: [`RunningNativePeer::shutdown`],
//!    [`RunningNativePeer::shutdown_until`], [`RunningNativePeer::shutdown_within`],
//!    and [`RunningNativePeer::shutdown_in_task`] tear down peer transport
//!    ahead of owner settlement, returning [`NativePeerShutdown`] so callers
//!    distinguish a clean drain, a failed drain (worker shutdown, listener
//!    cleanup, `_listener.json` clear failure, listener task join failure,
//!    shutdown-phase error report, or owner-callback panic), a bounded cut
//!    timeout (with synchronous admission revocation), and a lost owned
//!    shutdown task.
//!
//! # 1.1 compatibility & second-host gate
//!
//! Peer metadata (`remotes.yml`, `remotes/`, `peer-id`, and `_listener.json`)
//! remains under `<project_root>/.orchestry/` per AP6 while never creating or
//! mutating 1.0 state files. The TCP wire protocol is unchanged (R89). Single-
//! host synthetic proofs never discharge the separate R89 Linux second-host
//! interoperability gate.

use std::fs;
use std::io;
use std::net::SocketAddr;
use std::os::unix::fs::MetadataExt as _;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use orch_core::error::Error as CoreError;
use orch_core::remote::{RemoteBridge, RemoteExecuteHandle, RemoteExecutionAuthority};
use orch_core::store::leases::restart::{PeerAuthority, PeerReservationRecord};
use orch_domain::{Agent, Message, RemoteConfig, RemoteStatus};
use orch_engine::peer_facade::{
    LinkTicket, PeerController, PeerFacade, PeerStartup, PeerWorker, PeerWorkerCleanup,
    PeerWorkerReply, PeerWorkerRequest,
};
use orch_infra::data_dir::confined::ConfinedDir;
use orch_infra::data_dir::paths::validate_project_id;
use orch_infra::storage::paths::Paths;
use orch_infra::storage::remote::FileRemoteStore;
use orch_peer::NativePeerRuntime;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout_at};

use crate::DaemonError;
use crate::discovery::relocation::{self, RecordedPointer};

/// Maximum UTF-8 byte length of a peer display name, matching `orch-peer`.
const MAX_PEER_NAME_BYTES: usize = 64;

/// Prefix used by `orch_peer::NativePeerRuntime::shutdown` when mirroring
/// `PeerWorkerCleanup::drain` errors through `PeerFacade::report_error`.
const INBOUND_SHUTDOWN_ERROR_CONTEXT: &str = "Native inbound worker shutdown failed";

/// Failure while validating, preparing, or installing native peer support.
#[derive(Debug, thiserror::Error)]
pub enum NativePeerError {
    #[error("{0}")]
    InvalidBinding(String),
    #[error(
        "project directory has no .orch-project pointer at `{}`; explicit project binding is required",
        shown_path(.path)
    )]
    MissingProjectPointer { path: PathBuf },
    #[error(
        "`{}` names project `{found}`, but native peer binding selected `{expected}`",
        shown_path(.path)
    )]
    ProjectMismatch {
        path: PathBuf,
        expected: String,
        found: String,
    },
    #[error(
        "cannot read `.orch-project` at `{}` ({kind})",
        shown_path(.path)
    )]
    InvalidProjectPointer { path: PathBuf, kind: io::ErrorKind },
    #[error("invalid peer listen address: {0}")]
    InvalidListenAddress(String),
    #[error("invalid peer name: {0}")]
    InvalidPeerName(String),
    #[error("native peer preparation failed: {0}")]
    Prepare(#[source] CoreError),
    #[error("native peer transport installation failed: {0}")]
    Install(#[source] CoreError),
}

impl NativePeerError {
    pub fn into_daemon_error(self) -> DaemonError {
        match self {
            NativePeerError::MissingProjectPointer { .. } => {
                let refusal = ErrorBody::new(
                    ErrorCode::NotInitialized,
                    &self.to_string(),
                    Execution::NotExecuted,
                );
                DaemonError::Operation(Box::new(refusal))
            }
            NativePeerError::InvalidBinding(_)
            | NativePeerError::ProjectMismatch { .. }
            | NativePeerError::InvalidProjectPointer { .. }
            | NativePeerError::InvalidListenAddress(_)
            | NativePeerError::InvalidPeerName(_) => {
                DaemonError::InvalidArguments(self.to_string())
            }
            NativePeerError::Prepare(source) | NativePeerError::Install(source) => {
                let mut refusal = ErrorBody::new(
                    ErrorCode::General,
                    &source.to_string(),
                    Execution::NotExecuted,
                );
                refusal.exit_code = source.exit_code();
                DaemonError::Operation(Box::new(refusal))
            }
        }
    }
}

fn shown_path(path: &Path) -> String {
    orch_proto::path::escape_controls(&path.to_string_lossy())
}

fn has_parent_dir(path: &Path) -> bool {
    path.components()
        .any(|component| component == Component::ParentDir)
}

fn normalize_lexical(path: &Path) -> PathBuf {
    path.components().collect()
}

fn paths_overlap(left: &Path, right: &Path) -> bool {
    left.starts_with(right) || right.starts_with(left)
}

/// Resolve an absolute path without `..` by refusing a symlink at the final
/// path itself and canonicalizing its deepest existing ancestor, appending any
/// missing tail components verbatim.
fn resolve_non_symlink_location(path: &Path) -> Result<(PathBuf, bool), NativePeerError> {
    let normalized = normalize_lexical(path);
    let mut existing = normalized.as_path();
    let mut missing = Vec::new();
    loop {
        match fs::symlink_metadata(existing) {
            Ok(meta) => {
                if missing.is_empty() && meta.file_type().is_symlink() {
                    return Err(NativePeerError::InvalidBinding(format!(
                        "native data directory `{}` must not be a symbolic link",
                        shown_path(path)
                    )));
                }
                break;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let Some((parent, name)) = existing.parent().zip(existing.file_name()) else {
                    return Err(NativePeerError::InvalidBinding(format!(
                        "no existing ancestor for native data directory `{}`",
                        shown_path(path)
                    )));
                };
                missing.push(name);
                existing = parent;
            }
            Err(error) => {
                return Err(NativePeerError::InvalidBinding(format!(
                    "cannot inspect native data directory `{}`: {error}",
                    shown_path(path)
                )));
            }
        }
    }
    let mut resolved = fs::canonicalize(existing).map_err(|error| {
        NativePeerError::InvalidBinding(format!(
            "cannot resolve native data directory `{}`: {error}",
            shown_path(path)
        ))
    })?;
    let whole_exists = missing.is_empty();
    for component in missing.into_iter().rev() {
        resolved.push(component);
    }
    Ok((resolved, whole_exists))
}

fn dir_identity(path: &Path) -> Result<(u64, u64), NativePeerError> {
    let meta = fs::metadata(path).map_err(|error| {
        NativePeerError::InvalidBinding(format!("cannot stat `{}`: {error}", shown_path(path)))
    })?;
    Ok((meta.dev(), meta.ino()))
}

fn ancestor_matches_identity(path: &Path, target: (u64, u64)) -> Result<bool, NativePeerError> {
    for ancestor in path.ancestors() {
        match fs::metadata(ancestor) {
            Ok(meta) => {
                if (meta.dev(), meta.ino()) == target {
                    return Ok(true);
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => {
                return Err(NativePeerError::InvalidBinding(format!(
                    "cannot inspect ancestor `{}`: {error}",
                    shown_path(ancestor)
                )));
            }
        }
    }
    Ok(false)
}

/// Explicit binding between a native project root, its `.orch-project` ID, and
/// its native data directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativePeerBinding {
    project_root: PathBuf,
    project: String,
    data_dir: PathBuf,
}

impl NativePeerBinding {
    pub fn new(project_root: PathBuf, project: String, data_dir: PathBuf) -> Self {
        Self {
            project_root,
            project,
            data_dir,
        }
    }

    pub fn project_root(&self) -> &Path {
        &self.project_root
    }

    pub fn project(&self) -> &str {
        &self.project
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    /// 1.1 project paths (`<project_root>/.orchestry/` holds only AP6 peer
    /// metadata and workspaces, never 1.0 state stores).
    pub fn paths(&self) -> Paths {
        Paths::new(&self.project_root)
    }

    /// Trusted listener publication path (`<project_root>/.orchestry/remotes/_listener.json`).
    pub fn listener_status_path(&self) -> PathBuf {
        self.paths().remotes_dir().join("_listener.json")
    }

    /// File-backed peer registry metadata store (`remotes.yml`, `remotes/`, `peer-id`).
    pub fn metadata_store(&self) -> FileRemoteStore {
        FileRemoteStore::new(self.paths())
    }

    /// Verify explicit project binding without creating or mutating any file.
    ///
    /// Rejects relative paths, `..` traversal, symlink data directories,
    /// lexical or resolved/inode overlap in either direction between
    /// `project_root` / `.orchestry` and `data_dir`, and absent/mismatched/
    /// invalid `.orch-project` pointers.
    pub fn validate(&self) -> Result<(), NativePeerError> {
        if !self.project_root.is_absolute() || has_parent_dir(&self.project_root) {
            return Err(NativePeerError::InvalidBinding(
                "native peer binding requires an absolute project root without `..`".into(),
            ));
        }
        if !self.data_dir.is_absolute() || has_parent_dir(&self.data_dir) {
            return Err(NativePeerError::InvalidBinding(
                "native peer binding requires an absolute data directory without `..`".into(),
            ));
        }
        if validate_project_id(&self.project).is_err() {
            return Err(NativePeerError::InvalidBinding(
                "native peer binding requires a valid project id".into(),
            ));
        }

        let norm_root = normalize_lexical(&self.project_root);
        let norm_legacy = norm_root.join(".orchestry");
        let norm_data = normalize_lexical(&self.data_dir);
        if paths_overlap(&norm_data, &norm_root) || paths_overlap(&norm_data, &norm_legacy) {
            return Err(NativePeerError::InvalidBinding(
                "native data directory must be disjoint from the project root and `.orchestry`"
                    .into(),
            ));
        }

        let pointer_path = self.project_root.join(".orch-project");
        let root_dir = ConfinedDir::open(&self.project_root).map_err(|error| {
            NativePeerError::InvalidBinding(format!(
                "cannot open project root `{}`: {error}",
                shown_path(&self.project_root)
            ))
        })?;

        let canon_root = fs::canonicalize(&self.project_root).map_err(|error| {
            NativePeerError::InvalidBinding(format!(
                "cannot resolve project root `{}`: {error}",
                shown_path(&self.project_root)
            ))
        })?;
        let (resolved_data, data_exists) = resolve_non_symlink_location(&self.data_dir)?;
        let canon_legacy_path = canon_root.join(".orchestry");
        if paths_overlap(&resolved_data, &canon_root)
            || paths_overlap(&resolved_data, &canon_legacy_path)
        {
            return Err(NativePeerError::InvalidBinding(
                "resolved native data directory must be disjoint from the project root and `.orchestry`"
                    .into(),
            ));
        }

        let root_id = dir_identity(&canon_root)?;
        if ancestor_matches_identity(&resolved_data, root_id)? {
            return Err(NativePeerError::InvalidBinding(
                "native data directory lies within the project root".into(),
            ));
        }
        if data_exists {
            let data_id = dir_identity(&resolved_data)?;
            if ancestor_matches_identity(&canon_root, data_id)? {
                return Err(NativePeerError::InvalidBinding(
                    "project root lies within the native data directory".into(),
                ));
            }
            if root_dir
                .open_dir_if_present(".orchestry")
                .map_err(|error| {
                    NativePeerError::InvalidBinding(format!(
                        "cannot inspect `.orchestry` under `{}`: {error}",
                        shown_path(&self.project_root)
                    ))
                })?
                .is_some()
            {
                let legacy_id = dir_identity(&canon_legacy_path)?;
                if ancestor_matches_identity(&resolved_data, legacy_id)?
                    || ancestor_matches_identity(&canon_legacy_path, data_id)?
                {
                    return Err(NativePeerError::InvalidBinding(
                        "native data directory overlaps `.orchestry`".into(),
                    ));
                }
            }
        } else if root_dir
            .open_dir_if_present(".orchestry")
            .map_err(|error| {
                NativePeerError::InvalidBinding(format!(
                    "cannot inspect `.orchestry` under `{}`: {error}",
                    shown_path(&self.project_root)
                ))
            })?
            .is_some()
        {
            let legacy_id = dir_identity(&canon_legacy_path)?;
            if ancestor_matches_identity(&resolved_data, legacy_id)? {
                return Err(NativePeerError::InvalidBinding(
                    "native data directory lies within `.orchestry`".into(),
                ));
            }
        }

        match relocation::observe_recorded_pointer(&root_dir) {
            RecordedPointer::Project(held) if held == self.project => Ok(()),
            RecordedPointer::Project(found) => Err(NativePeerError::ProjectMismatch {
                path: pointer_path,
                expected: self.project.clone(),
                found,
            }),
            RecordedPointer::Absent => {
                Err(NativePeerError::MissingProjectPointer { path: pointer_path })
            }
            RecordedPointer::Indeterminate(kind) => Err(NativePeerError::InvalidProjectPointer {
                path: pointer_path,
                kind,
            }),
        }
    }
}

/// Complete native peer configuration supplied at daemon startup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativePeerSpec {
    pub binding: NativePeerBinding,
    /// Effective inbound TCP listen address (CLI `--listen` over stored
    /// `peer.listen`). `None` runs outbound links only without binding a port.
    pub listen: Option<String>,
    /// Optional validated peer display name (CLI `--peer-name` over stored
    /// `peer.name`).
    pub peer_name: Option<String>,
}

impl NativePeerSpec {
    pub fn outbound_only(binding: NativePeerBinding) -> Self {
        Self {
            binding,
            listen: None,
            peer_name: None,
        }
    }

    pub fn with_listener(binding: NativePeerBinding, listen: String) -> Self {
        Self {
            binding,
            listen: Some(listen),
            peer_name: None,
        }
    }

    /// CLI `--listen` overrides the stored `peer.listen` setting for this run.
    pub fn resolve_listen(cli_listen: Option<&str>, stored_listen: Option<&str>) -> Option<String> {
        cli_listen.or(stored_listen).map(str::to_owned)
    }

    /// CLI `--peer-name` overrides the stored `peer.name` setting for this run.
    pub fn resolve_peer_name(cli_name: Option<&str>, stored_name: Option<&str>) -> Option<String> {
        cli_name.or(stored_name).map(str::to_owned)
    }

    /// Unauthenticated non-loopback listener warning (security review F1).
    pub fn exposure_warning(&self) -> Option<String> {
        self.listen.as_deref().and_then(orch_peer::exposure_warning)
    }

    pub fn validate(&self) -> Result<(), NativePeerError> {
        self.binding.validate()?;
        if let Some(listen) = &self.listen {
            validate_listen_address(listen)?;
        }
        if let Some(name) = &self.peer_name {
            validate_peer_name(name)?;
        }
        Ok(())
    }
}

fn validate_listen_address(addr: &str) -> Result<(), NativePeerError> {
    if addr.is_empty() || addr.trim() != addr || addr.chars().any(char::is_control) {
        return Err(NativePeerError::InvalidListenAddress(
            "listen address must be nonempty and contain no whitespace or control characters"
                .into(),
        ));
    }
    addr.parse::<SocketAddr>().map_err(|_| {
        NativePeerError::InvalidListenAddress(
            "listen address must be an IP address and port".into(),
        )
    })?;
    Ok(())
}

fn validate_peer_name(name: &str) -> Result<(), NativePeerError> {
    if name.is_empty()
        || name.len() > MAX_PEER_NAME_BYTES
        || name.contains('@')
        || name.chars().any(char::is_control)
    {
        return Err(NativePeerError::InvalidPeerName(
            "peer name must be 1..=64 bytes and contain no `@` or control characters".into(),
        ));
    }
    Ok(())
}

/// Transport handles transferred once from a prepared peer runtime into the
/// native daemon owner ahead of opening links or inbound admission.
pub struct PeerInstall {
    pub bridge: Arc<dyn RemoteBridge>,
    pub authority: Arc<dyn RemoteExecutionAuthority>,
    pub recovered: Vec<RemoteExecuteHandle>,
}

/// Explicit outcome of shutting down native peer transport.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NativePeerShutdown {
    /// Lower-layer shutdown completed before the deadline with zero retained
    /// `PeerWorkerCleanup` failures (inbound worker shutdown, listener loop,
    /// listener cleanup, `_listener.json` removal, and listener task join),
    /// zero shutdown-phase `report_error` notifications, and zero observed
    /// owner-callback panics. Note: `orch_peer::NativePeerRuntime::shutdown`
    /// returns `()` and logs internal outbound task join errors via `tracing`.
    Clean,
    /// Lower-layer shutdown completed, but one or more cleanup or shutdown
    /// errors were recorded (worker shutdown failure, listener-status
    /// `_listener.json` cleanup failure, listener task join/panic failure,
    /// shutdown-phase error report, or owner-callback panic). Callers must not
    /// treat this as a clean drain or assume listener state was cleared.
    DrainFailed(Vec<String>),
    /// Shutdown hit the caller's deadline; dropping the runtime synchronously
    /// revoked inbound admission and stopped native peer authority. Uncertain
    /// durable rows remain with the owner.
    TimedOut,
    /// An owned shutdown task exited abnormally (panic or runtime cancellation)
    /// before reporting completion.
    DriverLost(String),
}

impl NativePeerShutdown {
    pub fn is_clean(&self) -> bool {
        matches!(self, Self::Clean)
    }
}

/// Tracks lower-layer cleanup handles, shutdown-phase error reports, and
/// owner-callback panics without retaining a strong reference to the owner.
#[derive(Default)]
struct DrainObserver {
    cleanup: Mutex<Option<Arc<PeerWorkerCleanup>>>,
    draining: AtomicBool,
    reported_errors: Mutex<Vec<(String, String)>>,
    callback_panics: Mutex<Vec<String>>,
}

impl DrainObserver {
    fn retain_cleanup(&self, cleanup: Arc<PeerWorkerCleanup>) {
        *self.cleanup.lock().unwrap_or_else(PoisonError::into_inner) = Some(cleanup);
    }

    fn take_cleanup(&self) -> Option<Arc<PeerWorkerCleanup>> {
        self.cleanup
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }

    fn begin_drain(&self) {
        self.draining.store(true, Ordering::SeqCst);
    }

    fn record_report_error(&self, context: &str, error: &str) {
        if self.draining.load(Ordering::SeqCst) {
            self.reported_errors
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((context.to_owned(), error.to_owned()));
        }
    }

    fn record_callback_panic(&self, method: &'static str) {
        self.callback_panics
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(format!("peer owner callback `{method}` panicked"));
    }

    async fn collect_failures(&self, cleanup: Option<Arc<PeerWorkerCleanup>>) -> Vec<String> {
        let mut errors = Vec::new();
        let mut had_cleanup_failures = false;
        if let Some(cleanup) = cleanup {
            for failure in cleanup.drain().await {
                had_cleanup_failures = true;
                errors.push(failure.to_string());
            }
        }
        let panics = std::mem::take(
            &mut *self
                .callback_panics
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        errors.extend(panics);
        let reported = std::mem::take(
            &mut *self
                .reported_errors
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        for (context, error) in reported {
            // `NativePeerRuntime::shutdown` echoes each `PeerWorkerCleanup`
            // failure to `report_error` under `INBOUND_SHUTDOWN_ERROR_CONTEXT`.
            // Keep non-duplicate reports and keep all reports if no cleanup
            // handle was captured.
            if had_cleanup_failures && context == INBOUND_SHUTDOWN_ERROR_CONTEXT {
                continue;
            }
            errors.push(format!("{context}: {error}"));
        }
        errors
    }
}

/// Records an unwind out of a delegated owner callback without classifying
/// ordinary async future cancellation (`!std::thread::panicking()`) as a panic.
struct PanicGuard<'a> {
    observer: &'a DrainObserver,
    method: &'static str,
    armed: bool,
}

impl<'a> PanicGuard<'a> {
    fn new(observer: &'a DrainObserver, method: &'static str) -> Self {
        Self {
            observer,
            method,
            armed: true,
        }
    }

    fn defuse(mut self) {
        self.armed = false;
    }
}

impl Drop for PanicGuard<'_> {
    fn drop(&mut self) {
        if self.armed && std::thread::panicking() {
            self.observer.record_callback_panic(self.method);
        }
    }
}

/// Transparent owner wrapper that captures `PeerWorkerCleanup` and shutdown
/// faults while delegating every `PeerFacade` and `PeerWorker` call untouched.
struct ObservedPeerOwner {
    facade: Arc<dyn PeerFacade>,
    worker: Arc<dyn PeerWorker>,
    drain: Arc<DrainObserver>,
}

#[async_trait]
impl PeerFacade for ObservedPeerOwner {
    async fn prepare(&self) -> orch_core::error::Result<PeerStartup> {
        let guard = PanicGuard::new(&self.drain, "PeerFacade::prepare");
        let result = self.facade.prepare().await;
        guard.defuse();
        result
    }

    async fn lookup_reservation(
        &self,
        controller_id: &str,
        alias: &str,
        key: &str,
    ) -> orch_core::error::Result<Option<PeerReservationRecord>> {
        let guard = PanicGuard::new(&self.drain, "PeerFacade::lookup_reservation");
        let result = self
            .facade
            .lookup_reservation(controller_id, alias, key)
            .await;
        guard.defuse();
        result
    }

    async fn remotes(&self) -> orch_core::error::Result<Vec<RemoteConfig>> {
        let guard = PanicGuard::new(&self.drain, "PeerFacade::remotes");
        let result = self.facade.remotes().await;
        guard.defuse();
        result
    }

    fn link_numbers(&self) -> std::collections::BTreeMap<String, u64> {
        let guard = PanicGuard::new(&self.drain, "PeerFacade::link_numbers");
        let result = self.facade.link_numbers();
        guard.defuse();
        result
    }

    fn link_begin(&self, expected: &RemoteConfig, number: u64) -> Option<LinkTicket> {
        let guard = PanicGuard::new(&self.drain, "PeerFacade::link_begin");
        let result = self.facade.link_begin(expected, number);
        guard.defuse();
        result
    }

    fn link_ready(&self, ticket: &LinkTicket, status: &RemoteStatus) {
        let guard = PanicGuard::new(&self.drain, "PeerFacade::link_ready");
        self.facade.link_ready(ticket, status);
        guard.defuse();
    }

    fn link_unsaved(&self, ticket: &LinkTicket) {
        let guard = PanicGuard::new(&self.drain, "PeerFacade::link_unsaved");
        self.facade.link_unsaved(ticket);
        guard.defuse();
    }

    fn link_gone(&self, ticket: &LinkTicket) {
        let guard = PanicGuard::new(&self.drain, "PeerFacade::link_gone");
        self.facade.link_gone(ticket);
        guard.defuse();
    }

    fn stop_acknowledged(&self, alias: &str, key: &str) {
        let guard = PanicGuard::new(&self.drain, "PeerFacade::stop_acknowledged");
        self.facade.stop_acknowledged(alias, key);
        guard.defuse();
    }

    async fn local_agents(&self) -> orch_core::error::Result<Vec<Agent>> {
        let guard = PanicGuard::new(&self.drain, "PeerFacade::local_agents");
        let result = self.facade.local_agents().await;
        guard.defuse();
        result
    }

    async fn read_status(&self, alias: &str) -> orch_core::error::Result<Option<RemoteStatus>> {
        let guard = PanicGuard::new(&self.drain, "PeerFacade::read_status");
        let result = self.facade.read_status(alias).await;
        guard.defuse();
        result
    }

    async fn publish_status(
        &self,
        expected: &RemoteConfig,
        status: &RemoteStatus,
    ) -> orch_core::error::Result<bool> {
        let guard = PanicGuard::new(&self.drain, "PeerFacade::publish_status");
        let result = self.facade.publish_status(expected, status).await;
        guard.defuse();
        result
    }

    fn offline(&self, alias: &str) {
        let guard = PanicGuard::new(&self.drain, "PeerFacade::offline");
        self.facade.offline(alias);
        guard.defuse();
    }

    fn now_ms(&self) -> i64 {
        let guard = PanicGuard::new(&self.drain, "PeerFacade::now_ms");
        let result = self.facade.now_ms();
        guard.defuse();
        result
    }

    fn report_error(&self, error: &str, context: &str) {
        self.drain.record_report_error(context, error);
        let guard = PanicGuard::new(&self.drain, "PeerFacade::report_error");
        self.facade.report_error(error, context);
        guard.defuse();
    }

    async fn outbox(&self, alias: &str) -> orch_core::error::Result<Vec<Message>> {
        let guard = PanicGuard::new(&self.drain, "PeerFacade::outbox");
        let result = self.facade.outbox(alias).await;
        guard.defuse();
        result
    }

    async fn ingest(
        &self,
        alias: &str,
        message: Message,
    ) -> orch_core::error::Result<Option<Option<String>>> {
        let guard = PanicGuard::new(&self.drain, "PeerFacade::ingest");
        let result = self.facade.ingest(alias, message).await;
        guard.defuse();
        result
    }

    async fn acknowledge_message(
        &self,
        alias: &str,
        id: &str,
        reason: Option<&str>,
    ) -> orch_core::error::Result<()> {
        let guard = PanicGuard::new(&self.drain, "PeerFacade::acknowledge_message");
        let result = self.facade.acknowledge_message(alias, id, reason).await;
        guard.defuse();
        result
    }

    async fn enqueue_message(&self, message: &Message) -> orch_core::error::Result<()> {
        let guard = PanicGuard::new(&self.drain, "PeerFacade::enqueue_message");
        let result = self.facade.enqueue_message(message).await;
        guard.defuse();
        result
    }

    async fn message_delivered(&self, id: &str) -> orch_core::error::Result<bool> {
        let guard = PanicGuard::new(&self.drain, "PeerFacade::message_delivered");
        let result = self.facade.message_delivered(id).await;
        guard.defuse();
        result
    }
}

#[async_trait]
impl PeerWorker for ObservedPeerOwner {
    fn retain_transport(&self, cleanup: Arc<PeerWorkerCleanup>) {
        self.drain.retain_cleanup(cleanup.clone());
        let guard = PanicGuard::new(&self.drain, "PeerWorker::retain_transport");
        self.worker.retain_transport(cleanup);
        guard.defuse();
    }

    async fn prepare(&self) -> orch_core::error::Result<()> {
        let guard = PanicGuard::new(&self.drain, "PeerWorker::prepare");
        let result = self.worker.prepare().await;
        guard.defuse();
        result
    }

    async fn connected(&self, controller: &PeerController) -> orch_core::error::Result<()> {
        let guard = PanicGuard::new(&self.drain, "PeerWorker::connected");
        let result = self.worker.connected(controller).await;
        guard.defuse();
        result
    }

    async fn disconnected(&self, controller: &PeerController) -> orch_core::error::Result<()> {
        let guard = PanicGuard::new(&self.drain, "PeerWorker::disconnected");
        let result = self.worker.disconnected(controller).await;
        guard.defuse();
        result
    }

    async fn handle(
        &self,
        controller: &PeerController,
        request: PeerWorkerRequest,
    ) -> orch_core::error::Result<Vec<PeerWorkerReply>> {
        let guard = PanicGuard::new(&self.drain, "PeerWorker::handle");
        let result = self.worker.handle(controller, request).await;
        guard.defuse();
        result
    }

    async fn updates(
        &self,
        controller: &PeerController,
    ) -> orch_core::error::Result<Vec<PeerWorkerReply>> {
        let guard = PanicGuard::new(&self.drain, "PeerWorker::updates");
        let result = self.worker.updates(controller).await;
        guard.defuse();
        result
    }

    async fn shutdown(&self) -> orch_core::error::Result<()> {
        let guard = PanicGuard::new(&self.drain, "PeerWorker::shutdown");
        let result = self.worker.shutdown().await;
        guard.defuse();
        result
    }
}

/// Aborts the spawned shutdown driver task if the caller cancels or drops the
/// outer `shutdown_in_task` future so cleanup cannot outlive custody detached.
struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn finish_shutdown(
    runtime: NativePeerRuntime,
    drain: Arc<DrainObserver>,
) -> NativePeerShutdown {
    drain.begin_drain();
    runtime.shutdown().await;
    let cleanup = drain.take_cleanup();
    let failures = drain.collect_failures(cleanup).await;
    if failures.is_empty() {
        NativePeerShutdown::Clean
    } else {
        NativePeerShutdown::DrainFailed(failures)
    }
}

/// Native peer transport after binding validation, discovery recovery, and
/// optional socket bind, but BEFORE owner installation or admission open.
#[must_use = "prepared native peer must be installed or aborted"]
pub struct PreparedNativePeer {
    binding: NativePeerBinding,
    exposure_warning: Option<String>,
    runtime: NativePeerRuntime,
    drain: Arc<DrainObserver>,
}

impl PreparedNativePeer {
    /// Validate explicit project binding, warn on non-loopback listeners, and
    /// prepare `NativePeerRuntime` with admission OFF.
    pub async fn prepare<T>(
        spec: NativePeerSpec,
        owner: Arc<T>,
        issuer: Box<dyn PeerAuthority>,
    ) -> Result<Self, NativePeerError>
    where
        T: PeerFacade + PeerWorker + 'static,
    {
        spec.validate()?;
        let exposure_warning = spec.exposure_warning();
        if let Some(warning) = &exposure_warning {
            // Security review F1: announce unauthenticated exposure beyond
            // loopback on stderr ahead of binding, not only via tracing.
            use std::io::Write as _;
            let _ = writeln!(std::io::stderr().lock(), "  ⚠ {warning}");
        }
        let drain = Arc::new(DrainObserver::default());
        let observed = Arc::new(ObservedPeerOwner {
            facade: owner.clone(),
            worker: owner,
            drain: drain.clone(),
        });
        let runtime = match spec.listen.as_deref() {
            Some(listen) => NativePeerRuntime::prepare_with_worker(
                observed,
                issuer,
                spec.binding.metadata_store(),
                spec.binding.listener_status_path(),
                listen,
            )
            .await
            .map_err(NativePeerError::Prepare)?,
            None => NativePeerRuntime::prepare(observed, issuer)
                .await
                .map_err(NativePeerError::Prepare)?,
        };
        Ok(Self {
            binding: spec.binding,
            exposure_warning,
            runtime,
            drain,
        })
    }

    pub fn binding(&self) -> &NativePeerBinding {
        &self.binding
    }

    pub fn listen_addr(&self) -> Option<SocketAddr> {
        self.runtime.listen_addr()
    }

    pub fn exposure_warning(&self) -> Option<&str> {
        self.exposure_warning.as_deref()
    }

    /// Hand the bridge, execution authority, and recovered execution streams to
    /// the owner's installer. If installation fails, shuts down the prepared
    /// transport so no socket or cleanup handle leaks.
    pub async fn install_with<F>(
        mut self,
        install: F,
    ) -> Result<InstalledNativePeer, NativePeerError>
    where
        F: FnOnce(PeerInstall) -> Result<(), CoreError>,
    {
        let payload = PeerInstall {
            bridge: self.runtime.bridge(),
            authority: self.runtime.execution_authority(),
            recovered: self.runtime.take_recovered(),
        };
        if let Err(error) = install(payload) {
            if let NativePeerShutdown::DrainFailed(failures) =
                finish_shutdown(self.runtime, self.drain).await
            {
                tracing::warn!(
                    count = failures.len(),
                    "native peer rollback drain recorded cleanup failures after install error"
                );
            }
            return Err(NativePeerError::Install(error));
        }
        Ok(InstalledNativePeer {
            binding: self.binding,
            runtime: self.runtime,
            drain: self.drain,
        })
    }

    /// Abort startup before installation without ever opening admission.
    pub async fn abort(self) -> NativePeerShutdown {
        finish_shutdown(self.runtime, self.drain).await
    }
}

/// Native peer transport whose bridge, authority, and recovered streams have
/// been accepted by the owner, while outbound links and inbound admission
/// remain OFF until [`InstalledNativePeer::open`].
#[must_use = "installed native peer must be opened or aborted"]
pub struct InstalledNativePeer {
    binding: NativePeerBinding,
    runtime: NativePeerRuntime,
    drain: Arc<DrainObserver>,
}

impl InstalledNativePeer {
    pub fn binding(&self) -> &NativePeerBinding {
        &self.binding
    }

    pub fn listen_addr(&self) -> Option<SocketAddr> {
        self.runtime.listen_addr()
    }

    /// Open outbound links and inbound peer admission once activation succeeds.
    pub fn open(mut self) -> RunningNativePeer {
        self.runtime.start();
        RunningNativePeer {
            binding: self.binding,
            runtime: self.runtime,
            drain: self.drain,
        }
    }

    /// Shut down if Stop arrives after installation and before READY.
    pub async fn abort_before_open(self) -> NativePeerShutdown {
        finish_shutdown(self.runtime, self.drain).await
    }
}

/// Active native peer transport hosted inside the daemon.
pub struct RunningNativePeer {
    binding: NativePeerBinding,
    runtime: NativePeerRuntime,
    drain: Arc<DrainObserver>,
}

impl RunningNativePeer {
    pub fn binding(&self) -> &NativePeerBinding {
        &self.binding
    }

    pub fn listen_addr(&self) -> Option<SocketAddr> {
        self.runtime.listen_addr()
    }

    pub fn bridge(&self) -> Arc<dyn RemoteBridge> {
        self.runtime.bridge()
    }

    pub fn execution_authority(&self) -> Arc<dyn RemoteExecutionAuthority> {
        self.runtime.execution_authority()
    }

    /// Unbounded transport-first shutdown ahead of owner settlement.
    pub async fn shutdown(self) -> NativePeerShutdown {
        finish_shutdown(self.runtime, self.drain).await
    }

    /// Bounded transport-first shutdown up to `deadline`. Dropping the timed-out
    /// future synchronously revokes inbound admission and native authority.
    pub async fn shutdown_until(self, deadline: Instant) -> NativePeerShutdown {
        match timeout_at(deadline, finish_shutdown(self.runtime, self.drain)).await {
            Ok(outcome) => outcome,
            Err(_) => NativePeerShutdown::TimedOut,
        }
    }

    /// Bounded transport-first shutdown for a relative `bound`.
    pub async fn shutdown_within(self, bound: Duration) -> NativePeerShutdown {
        self.shutdown_until(Instant::now() + bound).await
    }

    /// Run transport shutdown inside an owned task up to `deadline`, explicitly
    /// reporting to the caller if that task is lost (panic or cancellation) or
    /// if cleanup/drain failed. Dropping this future aborts the owned driver.
    pub async fn shutdown_in_task(self, deadline: Instant) -> NativePeerShutdown {
        let (done_tx, done_rx) = oneshot::channel();
        let mut driver = AbortOnDrop(tokio::spawn(async move {
            let outcome = finish_shutdown(self.runtime, self.drain).await;
            let _ = done_tx.send(outcome);
        }));
        match timeout_at(deadline, done_rx).await {
            Ok(Ok(outcome)) => {
                let _ = (&mut driver.0).await;
                outcome
            }
            Ok(Err(_)) => match (&mut driver.0).await {
                Ok(()) => NativePeerShutdown::DriverLost(
                    "native peer shutdown task ended without completion signal".into(),
                ),
                Err(error) => NativePeerShutdown::DriverLost(format!(
                    "native peer shutdown task lost: {error}"
                )),
            },
            Err(_) => {
                driver.0.abort();
                let _ = (&mut driver.0).await;
                NativePeerShutdown::TimedOut
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::symlink;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use async_trait::async_trait;
    use orch_core::store::StoreError;
    use orch_core::store::leases::restart::PeerLink;
    use orch_domain::{Agent, Message, RemoteConfig, RemoteStatus};
    use orch_engine::peer_facade::{
        PeerController, PeerStartup, PeerWorkerCleanup, PeerWorkerReply, PeerWorkerRequest,
    };

    struct InertIssuer;
    impl PeerAuthority for InertIssuer {
        fn link(&self, _: &str) -> Result<Box<dyn PeerLink>, StoreError> {
            Err(StoreError::StaleEpoch)
        }
    }

    #[derive(Clone, Copy)]
    enum ShutdownBehavior {
        Ok,
        Fail,
        Panic,
    }

    struct CountingOwner {
        peer_id: String,
        prepare_calls: AtomicUsize,
        worker_prepare_calls: AtomicUsize,
        worker_shutdown_calls: AtomicUsize,
        cleanup_retained: AtomicBool,
        shutdown_behavior: ShutdownBehavior,
    }

    impl CountingOwner {
        fn new(peer_id: impl Into<String>) -> Arc<Self> {
            Self::with_shutdown(peer_id, ShutdownBehavior::Ok)
        }

        fn with_shutdown(
            peer_id: impl Into<String>,
            shutdown_behavior: ShutdownBehavior,
        ) -> Arc<Self> {
            Arc::new(Self {
                peer_id: peer_id.into(),
                prepare_calls: AtomicUsize::new(0),
                worker_prepare_calls: AtomicUsize::new(0),
                worker_shutdown_calls: AtomicUsize::new(0),
                cleanup_retained: AtomicBool::new(false),
                shutdown_behavior,
            })
        }
    }

    #[async_trait]
    impl PeerFacade for CountingOwner {
        async fn prepare(&self) -> Result<PeerStartup, CoreError> {
            self.prepare_calls.fetch_add(1, Ordering::SeqCst);
            Ok(PeerStartup {
                instance_id: self.peer_id.clone(),
                name: "synthetic-peer".into(),
                recovered: vec![],
            })
        }

        async fn remotes(&self) -> Result<Vec<RemoteConfig>, CoreError> {
            Ok(vec![])
        }

        fn link_numbers(&self) -> std::collections::BTreeMap<String, u64> {
            Default::default()
        }

        fn link_begin(&self, _: &RemoteConfig, _: u64) -> Option<LinkTicket> {
            None
        }

        fn link_ready(&self, _: &LinkTicket, _: &RemoteStatus) {}

        fn link_unsaved(&self, _: &LinkTicket) {}

        fn link_gone(&self, _: &LinkTicket) {}

        fn stop_acknowledged(&self, _: &str, _: &str) {}

        async fn local_agents(&self) -> Result<Vec<Agent>, CoreError> {
            Ok(vec![])
        }

        async fn read_status(&self, _: &str) -> Result<Option<RemoteStatus>, CoreError> {
            Ok(None)
        }

        async fn publish_status(
            &self,
            _: &RemoteConfig,
            _: &RemoteStatus,
        ) -> Result<bool, CoreError> {
            Ok(false)
        }

        fn offline(&self, _: &str) {}

        fn now_ms(&self) -> i64 {
            0
        }

        fn report_error(&self, _: &str, _: &str) {}

        async fn outbox(&self, _: &str) -> Result<Vec<Message>, CoreError> {
            Ok(vec![])
        }

        async fn ingest(&self, _: &str, _: Message) -> Result<Option<Option<String>>, CoreError> {
            Ok(None)
        }

        async fn acknowledge_message(
            &self,
            _: &str,
            _: &str,
            _: Option<&str>,
        ) -> Result<(), CoreError> {
            Ok(())
        }

        async fn enqueue_message(&self, _: &Message) -> Result<(), CoreError> {
            Ok(())
        }

        async fn message_delivered(&self, _: &str) -> Result<bool, CoreError> {
            Ok(false)
        }
    }

    #[async_trait]
    impl PeerWorker for CountingOwner {
        fn retain_transport(&self, _cleanup: Arc<PeerWorkerCleanup>) {
            self.cleanup_retained.store(true, Ordering::SeqCst);
        }

        async fn prepare(&self) -> Result<(), CoreError> {
            self.worker_prepare_calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn connected(&self, _: &PeerController) -> Result<(), CoreError> {
            Ok(())
        }

        async fn disconnected(&self, _: &PeerController) -> Result<(), CoreError> {
            Ok(())
        }

        async fn handle(
            &self,
            _: &PeerController,
            _: PeerWorkerRequest,
        ) -> Result<Vec<PeerWorkerReply>, CoreError> {
            Ok(vec![])
        }

        async fn updates(&self, _: &PeerController) -> Result<Vec<PeerWorkerReply>, CoreError> {
            Ok(vec![])
        }

        async fn shutdown(&self) -> Result<(), CoreError> {
            self.worker_shutdown_calls.fetch_add(1, Ordering::SeqCst);
            match self.shutdown_behavior {
                ShutdownBehavior::Ok => Ok(()),
                ShutdownBehavior::Fail => Err(CoreError::other("synthetic worker drain failure")),
                ShutdownBehavior::Panic => panic!("synthetic worker drain panic"),
            }
        }
    }

    fn bound_fixture(project: &str) -> (tempfile::TempDir, NativePeerBinding) {
        let dir = tempfile::tempdir().expect("create synthetic peer fixture tempdir");
        let root = dir.path().join("project");
        let data = dir.path().join("data");
        fs::create_dir_all(root.join(".orchestry")).expect("create synthetic .orchestry");
        fs::create_dir_all(&data).expect("create synthetic data dir");
        fs::write(root.join(".orch-project"), format!("{project}\n"))
            .expect("write synthetic .orch-project pointer");
        let binding = NativePeerBinding::new(root, project.into(), data);
        (dir, binding)
    }

    #[test]
    fn explicit_project_binding_accepts_matching_pointer_and_refuses_violations() {
        let (dir, binding) = bound_fixture("prj_alpha");
        binding
            .validate()
            .expect("matching explicit pointer validates");

        // Disjoint non-existent sibling data dir is also valid.
        let future_data = NativePeerBinding::new(
            binding.project_root().to_path_buf(),
            "prj_alpha".into(),
            dir.path().join("future-data"),
        );
        future_data
            .validate()
            .expect("disjoint non-existent sibling data dir validates");

        // Mismatched project ID names both expected and found IDs.
        let wrong = NativePeerBinding::new(
            binding.project_root().to_path_buf(),
            "prj_beta".into(),
            binding.data_dir().to_path_buf(),
        );
        let mismatch = wrong
            .validate()
            .expect_err("mismatched pointer must refuse");
        assert!(matches!(
            &mismatch,
            NativePeerError::ProjectMismatch { expected, found, .. }
                if expected == "prj_beta" && found == "prj_alpha"
        ));
        let daemon_err = mismatch.into_daemon_error();
        assert_eq!(
            daemon_err.exit_code(),
            orch_proto::error::exit::INVALID_ARGUMENTS
        );

        // Data dir equal to `.orchestry` is refused.
        let equal_legacy = NativePeerBinding::new(
            binding.project_root().to_path_buf(),
            "prj_alpha".into(),
            binding.project_root().join(".orchestry"),
        );
        assert!(matches!(
            equal_legacy.validate(),
            Err(NativePeerError::InvalidBinding(_))
        ));

        // Data dir inside `.orchestry` (existing and non-existent) is refused.
        let existing_under_legacy = binding
            .project_root()
            .join(".orchestry")
            .join("nested-data");
        fs::create_dir_all(&existing_under_legacy).expect("create nested dir under .orchestry");
        for nested in [
            existing_under_legacy,
            binding
                .project_root()
                .join(".orchestry")
                .join("future-nested"),
            binding.project_root().to_path_buf(),
            binding.project_root().join("sub-data"),
        ] {
            let under = NativePeerBinding::new(
                binding.project_root().to_path_buf(),
                "prj_alpha".into(),
                nested.clone(),
            );
            assert!(
                matches!(under.validate(), Err(NativePeerError::InvalidBinding(_))),
                "data_dir inside project_root/.orchestry must be refused: {nested:?}"
            );
        }

        // Reverse direction: project_root (and `.orchestry`) inside data_dir is refused.
        let parent_data = NativePeerBinding::new(
            binding.project_root().to_path_buf(),
            "prj_alpha".into(),
            dir.path().to_path_buf(),
        );
        assert!(matches!(
            parent_data.validate(),
            Err(NativePeerError::InvalidBinding(_))
        ));

        // Parent traversal `..` is refused.
        let traversal = NativePeerBinding::new(
            binding.project_root().to_path_buf(),
            "prj_alpha".into(),
            binding
                .data_dir()
                .join("..")
                .join("project")
                .join(".orchestry"),
        );
        assert!(matches!(
            traversal.validate(),
            Err(NativePeerError::InvalidBinding(_))
        ));

        // Symlink data_dir pointing to `.orchestry` or an ancestor is refused.
        let symlink_to_legacy = dir.path().join("alias-legacy");
        symlink(
            binding.project_root().join(".orchestry"),
            &symlink_to_legacy,
        )
        .expect("create symlink to .orchestry");
        let aliased = NativePeerBinding::new(
            binding.project_root().to_path_buf(),
            "prj_alpha".into(),
            symlink_to_legacy.clone(),
        );
        assert!(matches!(
            aliased.validate(),
            Err(NativePeerError::InvalidBinding(_))
        ));

        // Symlink ancestor routing data_dir inside `.orchestry` is refused.
        let via_symlink_ancestor = NativePeerBinding::new(
            binding.project_root().to_path_buf(),
            "prj_alpha".into(),
            symlink_to_legacy.join("deep-child"),
        );
        assert!(matches!(
            via_symlink_ancestor.validate(),
            Err(NativePeerError::InvalidBinding(_))
        ));

        // Relative paths are refused.
        let relative = NativePeerBinding::new(
            PathBuf::from("relative/project"),
            "prj_alpha".into(),
            binding.data_dir().to_path_buf(),
        );
        assert!(matches!(
            relative.validate(),
            Err(NativePeerError::InvalidBinding(_))
        ));

        // Missing pointer refuses with exit 3 and NotExecuted.
        fs::remove_file(binding.project_root().join(".orch-project"))
            .expect("remove synthetic pointer");
        let absent = binding.validate().expect_err("absent pointer must refuse");
        assert!(matches!(
            absent,
            NativePeerError::MissingProjectPointer { .. }
        ));
        let daemon_err = absent.into_daemon_error();
        assert_eq!(
            daemon_err.exit_code(),
            orch_proto::error::exit::NOT_INITIALIZED
        );
        let wire = ErrorBody::from(&daemon_err);
        assert_eq!(wire.execution, Execution::NotExecuted);

        // Symlink pointer is refused as indeterminate, never treated as valid.
        let target = binding.project_root().join("decoy-pointer");
        fs::write(&target, b"prj_alpha\n").expect("write decoy pointer");
        symlink(&target, binding.project_root().join(".orch-project"))
            .expect("symlink pointer canary");
        assert!(matches!(
            binding.validate(),
            Err(NativePeerError::InvalidProjectPointer { .. })
        ));
    }

    #[test]
    fn spec_resolution_validates_listen_peer_name_and_exposure_warning() {
        let (_dir, binding) = bound_fixture("prj_listen");
        assert_eq!(
            NativePeerSpec::resolve_listen(Some("127.0.0.1:0"), Some("127.0.0.1:7690")),
            Some("127.0.0.1:0".into())
        );
        assert_eq!(
            NativePeerSpec::resolve_listen(None, Some("127.0.0.1:7690")),
            Some("127.0.0.1:7690".into())
        );
        assert_eq!(NativePeerSpec::resolve_listen(None, None), None);
        assert_eq!(
            NativePeerSpec::resolve_peer_name(Some("cli-name"), Some("stored-name")),
            Some("cli-name".into())
        );

        let loopback = NativePeerSpec::with_listener(binding.clone(), "127.0.0.1:0".into());
        loopback.validate().expect("loopback listen validates");
        assert!(loopback.exposure_warning().is_none());

        let exposed = NativePeerSpec::with_listener(binding.clone(), "0.0.0.0:7690".into());
        exposed.validate().expect("non-loopback listen validates");
        assert!(exposed.exposure_warning().is_some());

        for bad_addr in ["", " 127.0.0.1:0", "127.0.0.1:0\n", "not-an-addr"] {
            let spec = NativePeerSpec::with_listener(binding.clone(), bad_addr.into());
            assert!(
                matches!(
                    spec.validate(),
                    Err(NativePeerError::InvalidListenAddress(_))
                ),
                "bad listen address should fail: {bad_addr:?}"
            );
        }

        let too_long = "a".repeat(MAX_PEER_NAME_BYTES + 1);
        for bad_name in ["", "bad@peer", "bad\nname", too_long.as_str()] {
            let mut spec = NativePeerSpec::outbound_only(binding.clone());
            spec.peer_name = Some(bad_name.into());
            assert!(
                matches!(spec.validate(), Err(NativePeerError::InvalidPeerName(_))),
                "bad peer name should fail: {bad_name:?}"
            );
        }
    }

    #[tokio::test]
    async fn invalid_binding_refuses_before_touching_peer_owner() {
        let (_dir, binding) = bound_fixture("prj_refuse");
        fs::remove_file(binding.project_root().join(".orch-project"))
            .expect("remove synthetic pointer");
        let owner = CountingOwner::new("peer-id-refuse");
        let result = PreparedNativePeer::prepare(
            NativePeerSpec::outbound_only(binding),
            owner.clone(),
            Box::new(InertIssuer),
        )
        .await;
        assert!(matches!(
            result,
            Err(NativePeerError::MissingProjectPointer { .. })
        ));
        assert_eq!(owner.prepare_calls.load(Ordering::SeqCst), 0);
        assert_eq!(owner.worker_prepare_calls.load(Ordering::SeqCst), 0);
        assert!(!owner.cleanup_retained.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn failed_install_and_abort_before_open_drain_cleanly_without_opening_admission() {
        let (_dir, binding) = bound_fixture("prj_typestate");
        let peer_id = binding
            .metadata_store()
            .peer_id()
            .await
            .expect("create synthetic peer id");
        let owner = CountingOwner::new(peer_id.clone());

        // Outbound-only failed installation shuts down cleanly and returns Install error.
        let prepared = PreparedNativePeer::prepare(
            NativePeerSpec::outbound_only(binding.clone()),
            owner.clone(),
            Box::new(InertIssuer),
        )
        .await
        .expect("prepare outbound-only peer");
        assert!(prepared.listen_addr().is_none());
        let err = prepared
            .install_with(|_| Err(CoreError::other("synthetic install refusal")))
            .await
            .err()
            .expect("install error propagated");
        assert!(matches!(err, NativePeerError::Install(_)));
        assert_eq!(owner.prepare_calls.load(Ordering::SeqCst), 1);

        // Successful installation followed by abort_before_open shuts down cleanly.
        let prepared = PreparedNativePeer::prepare(
            NativePeerSpec::outbound_only(binding),
            owner.clone(),
            Box::new(InertIssuer),
        )
        .await
        .expect("prepare second outbound-only peer");
        let installed = prepared
            .install_with(|payload| {
                assert!(payload.recovered.is_empty());
                Ok(())
            })
            .await
            .expect("install succeeds");
        assert!(installed.listen_addr().is_none());
        assert_eq!(
            installed.abort_before_open().await,
            NativePeerShutdown::Clean
        );
    }

    #[tokio::test]
    async fn worker_drain_failure_and_panic_cannot_yield_clean() {
        let (_dir, binding) = bound_fixture("prj_drain_fail");
        let peer_id = binding
            .metadata_store()
            .peer_id()
            .await
            .expect("create synthetic peer id");

        // 1. Worker shutdown error on `shutdown`, `shutdown_until`, `shutdown_in_task`,
        //    and `abort_before_open` must always yield DrainFailed, never Clean.
        for mode in [
            "shutdown",
            "shutdown_until",
            "shutdown_in_task",
            "abort_before_open",
        ] {
            let owner = CountingOwner::with_shutdown(peer_id.clone(), ShutdownBehavior::Fail);
            let prepared = PreparedNativePeer::prepare(
                NativePeerSpec::with_listener(binding.clone(), "127.0.0.1:0".into()),
                owner.clone(),
                Box::new(InertIssuer),
            )
            .await
            .expect("prepare listener peer");
            let installed = prepared
                .install_with(|_| Ok(()))
                .await
                .expect("install listener peer");
            let outcome = match mode {
                "abort_before_open" => installed.abort_before_open().await,
                "shutdown" => installed.open().shutdown().await,
                "shutdown_until" => {
                    installed
                        .open()
                        .shutdown_until(Instant::now() + Duration::from_secs(5))
                        .await
                }
                "shutdown_in_task" => {
                    installed
                        .open()
                        .shutdown_in_task(Instant::now() + Duration::from_secs(5))
                        .await
                }
                _ => unreachable!("exhausted test modes"),
            };
            assert!(
                !outcome.is_clean(),
                "{mode} must not report Clean when PeerWorker::shutdown fails"
            );
            assert!(
                matches!(
                    &outcome,
                    NativePeerShutdown::DrainFailed(errors)
                        if errors.iter().any(|msg| msg.contains("synthetic worker drain failure"))
                ),
                "{mode} expected DrainFailed with worker error, got {outcome:?}"
            );
        }

        // 2. Panicking PeerWorker::shutdown yields DrainFailed (JoinError), never Clean.
        let panicking_owner =
            CountingOwner::with_shutdown(peer_id.clone(), ShutdownBehavior::Panic);
        let prepared = PreparedNativePeer::prepare(
            NativePeerSpec::with_listener(binding.clone(), "127.0.0.1:0".into()),
            panicking_owner,
            Box::new(InertIssuer),
        )
        .await
        .expect("prepare panicking listener peer");
        let running = prepared
            .install_with(|_| Ok(()))
            .await
            .expect("install panicking listener peer")
            .open();
        let panic_outcome = running
            .shutdown_in_task(Instant::now() + Duration::from_secs(5))
            .await;
        assert!(
            !panic_outcome.is_clean(),
            "panicking worker shutdown must never yield Clean"
        );
        assert!(
            matches!(panic_outcome, NativePeerShutdown::DrainFailed(ref errors) if !errors.is_empty()),
            "expected DrainFailed on worker shutdown panic, got {panic_outcome:?}"
        );

        // 3. Listener-status `_listener.json` cleanup failure yields DrainFailed, never Clean.
        let ok_owner = CountingOwner::new(peer_id);
        let prepared = PreparedNativePeer::prepare(
            NativePeerSpec::with_listener(binding.clone(), "127.0.0.1:0".into()),
            ok_owner,
            Box::new(InertIssuer),
        )
        .await
        .expect("prepare listener peer for status cleanup fault");
        let running = prepared
            .install_with(|_| Ok(()))
            .await
            .expect("install listener peer for status cleanup fault")
            .open();
        let status_path = binding.listener_status_path();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !status_path.exists() {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for _listener.json publication"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // Replace `_listener.json` with a directory so `clear_native_listener_status`
        // fails with EISDIR regardless of UID.
        fs::remove_file(&status_path).expect("remove published _listener.json");
        fs::create_dir(&status_path).expect("replace _listener.json with directory");
        let clear_outcome = running.shutdown().await;
        let _ = fs::remove_dir(&status_path);
        assert!(
            !clear_outcome.is_clean(),
            "listener status cleanup failure must never yield Clean"
        );
        assert!(
            matches!(clear_outcome, NativePeerShutdown::DrainFailed(ref errors) if !errors.is_empty()),
            "expected DrainFailed when _listener.json cleanup fails, got {clear_outcome:?}"
        );
    }
}
