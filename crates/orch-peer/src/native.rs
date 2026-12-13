//! Native-owner construction over the same outbound peer links and protocol.
use std::{collections::BTreeSet, sync::Arc};

use orch_core::{
    error::{Error, Result},
    remote::{RemoteBridge, RemoteExecuteHandle, RemoteExecutionAuthority, RemoteRecovery},
    store::leases::restart::{ExecutionIdentity, PeerAuthority},
};
use orch_engine::peer_facade::{
    PeerFacade, PeerWorker, PeerWorkerAdmission, PeerWorkerCleanup, PeerWorkerCleanupFailure,
};
use orch_infra::storage::remote::FileRemoteStore;

use crate::{
    Shutdown,
    link::{LinkHub, LinkJoins},
    transport::LinkContext,
};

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
    manager: Option<tokio::task::JoinHandle<LinkJoins>>,
    started: bool,
    admission: PeerWorkerAdmission,
    cleanup: Option<Arc<PeerWorkerCleanup>>,
    listener_start: Option<tokio::sync::oneshot::Sender<PreparedListener>>,
    listener: Option<PreparedListener>,
    listen_addr: Option<std::net::SocketAddr>,
}

impl NativePeerRuntime {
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
                RemoteRecovery::Bound(ExecutionIdentity::PeerV2 {
                    alias,
                    execution_key,
                    ..
                }) => (alias, execution_key),
                RemoteRecovery::Bound(_) => {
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
                RemoteRecovery::Bound(binding) => hub.rehydrate_original(binding)?,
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
        runtime.listen_addr = Some(
            listener
                .local_addr()
                .map_err(|error| Error::other(format!("peer listener: {error}")))?,
        );
        runtime.listener = Some(PreparedListener {
            worker: Arc::new(crate::worker::Listener::native(
                runtime.ctx.clone(),
                worker,
                runtime.admission.clone(),
                metadata,
                status.clone(),
            )),
            socket: listener,
            status,
            addr: runtime
                .listen_addr
                .expect("prepared listener address")
                .to_string(),
        });
        Ok(runtime)
    }

    /// Bound address is available during preparation; admission starts at start.
    pub fn listen_addr(&self) -> Option<std::net::SocketAddr> {
        self.listen_addr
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
            self.manager = Some(tokio::spawn(crate::link::manage_owner(
                self.ctx.clone(),
                self.hub.clone(),
            )));
        }
    }

    pub fn execution_authority(&self) -> Arc<dyn RemoteExecutionAuthority> {
        self.hub.clone()
    }
    pub fn bridge(&self) -> Arc<dyn RemoteBridge> {
        self.hub.clone()
    }

    /// Revoke native admission, then await every link/state phase outside the
    /// writer. Does not finish, release, or invent outcomes for durable rows.
    pub async fn shutdown(self) {
        let _ = self.shutdown_joined().await;
    }

    /// Drain the transport and return its join evidence to the stop owner.
    ///
    /// A manager failure leaves its links unaccounted. A successful manager
    /// join still requires checking each alias result and the inbound failures.
    pub async fn shutdown_joined(
        mut self,
    ) -> (
        std::result::Result<LinkJoins, PeerWorkerCleanupFailure>,
        Vec<Arc<PeerWorkerCleanupFailure>>,
    ) {
        self.admission.revoke();
        self.hub.stop_native();
        self.ctx.stop.stop();
        self.listener.take();
        self.listener_start.take();
        let links = match self.manager.as_mut() {
            Some(manager) => manager.await.map_err(PeerWorkerCleanupFailure::Join),
            None if self.started => Err(Error::other("Missing native peer manager join").into()),
            None => Ok(Vec::new()),
        };
        self.manager = None;
        if let Err(error) = &links {
            tracing::error!(%error, "Native peer service failed during shutdown");
        }
        let inbound = match &self.cleanup {
            Some(cleanup) => cleanup.drain().await,
            None => Vec::new(),
        };
        for error in &inbound {
            self.ctx.error(
                error.to_string(),
                "Native inbound worker shutdown failed".into(),
            );
        }
        (links, inbound)
    }
}

impl Drop for NativePeerRuntime {
    fn drop(&mut self) {
        self.admission.revoke();
        self.hub.stop_native();
        self.ctx.stop.stop();
        if let Some(manager) = self.manager.take() {
            manager.abort();
        }
        self.listener.take();
        self.listener_start.take();
    }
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
}
