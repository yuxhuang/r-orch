//! The orch-peer TCP runtime hosted inside the daemon (design D10, spec R19).
//!
//! The daemon starts exactly what `orch serve` starts — link management to
//! configured remotes, inbound message expiry and, with `--listen`, the
//! inbound listener — with the same wire protocol, so mixed 0.5.x–0.14 peers
//! interoperate unchanged. Peer store writes enter the project's operation
//! boundary inside orch-peer; network I/O stays outside it.
//!
//! The runtime runs whatever the dispatch switch says (D3): submissions,
//! acknowledgements and messages are processed with dispatch OFF, and the
//! mirror tasks they create wait for dispatch like any other queued task.

use crate::DaemonError;
use orch_engine::container::FullEngine;
use orch_peer::PeerRuntime;
use std::sync::Arc;

/// Call before the bind. Writes to stderr and not through `tracing` (silent
/// unless RUST_LOG): an unauthenticated listener beyond loopback must always be
/// announced, whether `--listen` or config.yml chose it (security review F1).
/// Detached, the line lands in `.orchestry/daemon.log`.
pub(crate) fn announce_exposure(listen: &str) {
    if let Some(warning) = orch_peer::exposure_warning(listen) {
        use std::io::Write as _;
        let _ = writeln!(std::io::stderr().lock(), "  ⚠ {warning}");
    }
}

/// A prepared runtime. The listener (if any) is already bound, so a busy
/// `--listen` address fails the start, but it admits nobody until
/// [`HostedPeer::open`].
pub(crate) struct HostedPeer {
    runtime: PeerRuntime,
}

impl HostedPeer {
    /// After startup recovery: re-registers remote runs before the first
    /// link and resets stale peer status. `--listen` / `--peer-name` were
    /// applied to the engine's peer config at build.
    pub(crate) async fn prepare(engine: Arc<FullEngine>) -> Result<HostedPeer, DaemonError> {
        if let Some(listen) = engine.config.peer.listen.as_deref() {
            announce_exposure(listen);
        }
        Ok(HostedPeer {
            runtime: PeerRuntime::prepare(engine).await?,
        })
    }

    /// Drain peer state work while the daemon still owns the project.
    pub(crate) async fn shutdown(self) {
        self.runtime.shutdown().await;
    }

    /// Begin inbound admission. Called once the daemon is READY, so a
    /// connection flood cannot exhaust descriptors during startup.
    pub(crate) fn open(&mut self) {
        self.runtime.start_listener();
    }
}

#[cfg(target_os = "linux")]
#[allow(
    dead_code,
    reason = "inactive until Slice 5/7 startup integration wires native peers"
)]
pub(crate) mod native;

#[cfg(test)]
mod tests;
