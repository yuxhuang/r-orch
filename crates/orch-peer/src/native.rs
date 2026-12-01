//! Native-owner construction over the same outbound peer links and protocol.
use std::{collections::BTreeSet, sync::Arc};

use orch_core::{
    error::{Error, Result},
    remote::{RemoteBridge, RemoteExecuteHandle, RemoteExecutionAuthority, RemoteRecovery},
    store::leases::restart::{ExecutionIdentity, PeerAuthority},
};
use orch_engine::peer_facade::PeerFacade;

use crate::{AbortOnDrop, Shutdown, link::LinkHub, transport::LinkContext};

/// Outbound transport held by the native runtime through shutdown. This never
/// constructs FullEngine, FileRemoteStore or a file rehydration collector.
/// Inbound worker execution remains owned by its engine/runtime, not this link
/// transport. Legacy PeerRuntime constructors continue to supply that worker.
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
    tasks: Vec<AbortOnDrop>,
    started: bool,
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
            tasks: vec![],
            started: false,
        })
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
            self.tasks
                .push(AbortOnDrop(tokio::spawn(crate::link::manage_owner(
                    self.ctx.clone(),
                    self.hub.clone(),
                ))));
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
    pub async fn shutdown(mut self) {
        self.hub.stop_native();
        self.ctx.stop.stop();
        for task in &mut self.tasks {
            if let Err(error) = (&mut task.0).await {
                tracing::error!(%error, "Native peer service failed during shutdown");
            }
        }
        self.tasks.clear();
    }
}

impl Drop for NativePeerRuntime {
    fn drop(&mut self) {
        self.hub.stop_native();
        self.ctx.stop.stop();
        self.tasks.clear();
    }
}
