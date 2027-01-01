//! State-owner boundary for the existing outbound peer transport.
//!
//! Implemented by the native runtime over its held SQLite owner, consumed by
//! `orch-peer` through the existing crate direction. No peer protocol types or
//! file-backed engine are needed here. Each async method is a complete state
//! phase: implementations own transactions, authorization and known-commit
//! classification; network waits occur after these methods return. Cancellation
//! of an awaiting transport task must not discard retained write work or turn
//! an unknown commit into permission to repeat an effect. Normal shutdown joins
//! complete state phases; dropping transport revokes authority and aborts tasks.

use std::collections::BTreeMap;
use std::net::SocketAddr;

use async_trait::async_trait;
use orch_core::{error::Result, remote::RemoteRecovery};
use orch_domain::{Agent, Message, RemoteConfig, RemoteStatus};

/// Display-only observation from the live inbound listener.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerListenerSnapshot {
    pub bound: SocketAddr,
    pub controller: Option<String>,
}

/// Complete startup discovery, never a partial page or a custody assertion.
/// Errors in any row must fail the whole preparation. The owner must exclude
/// concurrent dispatch until transport registration and stream custody succeed.
pub struct PeerStartup {
    pub instance_id: String,
    pub name: String,
    pub recovered: Vec<RemoteRecovery>,
}

/// Native services used by outbound links. Status and agent snapshots are
/// display/discovery only; neither grants execution authority. Implementations
/// must return only the public agent projection and validate local recipients.
///
/// The runtime supplies its own same-owner PeerAuthority to transport prepare.
/// It pins the live link's worker instance, commits reserve, then calls
/// submit_original, which only that pinned worker instance may receive; a
/// replaced link leaves the committed reservation held and never submitted. It
/// binds only the correlated original acknowledgement, and commits fenced finish/closure before ack_finished.
/// Unknown and lost acknowledgements retain their durable reservation and must
/// never cause resubmission. The runtime consumes every recovered event stream;
/// discovery does not replace stream supervision or durable closure.
#[async_trait]
pub trait PeerFacade: Send + Sync {
    /// Verify held ownership, reset stale publication and discover all durable
    /// Bound/Uncertain executions before the first dial/Sync. No network I/O.
    async fn prepare(&self) -> Result<PeerStartup>;
    /// Owner snapshot of the exact execution association. Absence and
    /// refusal are distinct, and a Held row by itself grants no custody.
    async fn lookup_reservation(
        &self,
        _controller_id: &str,
        _alias: &str,
        _key: &str,
    ) -> Result<Option<orch_core::store::leases::restart::PeerReservationRecord>> {
        Err(orch_core::Error::other(
            "Peer reservation lookup unavailable",
        ))
    }
    /// Drop transient tracking for a Closed snapshot that the current
    /// negotiated link has accepted. This confirms no worker process ended.
    fn retire_closed_reservation(
        &self,
        _record: &orch_core::store::leases::restart::PeerReservationRecord,
    ) {
    }
    async fn remotes(&self) -> Result<Vec<RemoteConfig>>;
    /// Registration numbers, taken before [`Self::remotes`] is called; an
    /// absent alias has 0. A link holds the number it was read under.
    fn link_numbers(&self) -> BTreeMap<String, u64>;
    /// Begin one link attempt, before it dials. `None` when the registration
    /// read under `number` was removed or changed, or is being removed. Online
    /// state is for display and selection only and grants no authority.
    fn link_begin(&self, expected: &RemoteConfig, number: u64) -> Option<LinkTicket>;
    /// The Pong fence passed and `status` is published.
    fn link_ready(&self, ticket: &LinkTicket, status: &RemoteStatus);
    /// Saving the fenced link's status failed. A revoked publication is no
    /// failure. The alias is not ready until the same link saves again.
    fn link_unsaved(&self, ticket: &LinkTicket);
    /// The attempt ended, however it ended.
    fn link_gone(&self, ticket: &LinkTicket);
    /// The peer acknowledged a Cancel. It says nothing about the process.
    fn stop_acknowledged(&self, alias: &str, key: &str);
    async fn local_agents(&self) -> Result<Vec<Agent>>;
    async fn read_status(&self, alias: &str) -> Result<Option<RemoteStatus>>;
    /// Publish only while the exact registration still exists. A removed or
    /// replaced registration must never regain health from an old link.
    /// `false` when the registration no longer matched and nothing was
    /// published; that is not an error.
    async fn publish_status(&self, expected: &RemoteConfig, status: &RemoteStatus) -> Result<bool>;
    /// Revoke this link's display health promptly, including task abort/drop.
    fn offline(&self, alias: &str);
    fn now_ms(&self) -> i64;
    fn report_error(&self, error: &str, context: &str);
    /// Expire and return pending messages addressed to this alias.
    async fn outbox(&self, alias: &str) -> Result<Vec<Message>>;
    /// None: storage outcome is uncertain/retryable, so do not acknowledge.
    /// Some(None): known committed. Some(Some(reason)): safe public refusal.
    /// Never return a local path or internal error chain as the reason.
    async fn ingest(&self, alias: &str, message: Message) -> Result<Option<Option<String>>>;
    /// Idempotently mark delivered/rejected, checking the destination alias.
    async fn acknowledge_message(&self, alias: &str, id: &str, reason: Option<&str>) -> Result<()>;
    /// Idempotently commit the outgoing message; conflicting same-id bodies
    /// must be refused. Delivery is polled outside the writer transaction.
    async fn enqueue_message(&self, message: &Message) -> Result<()>;
    async fn message_delivered(&self, id: &str) -> Result<bool>;
}

#[cfg(target_os = "linux")]
#[allow(
    dead_code,
    reason = "outbound native phases await the outbound dispatcher; admission is exact-head"
)]
#[path = "peer_facade_runtime.rs"]
pub(crate) mod runtime;

#[cfg(target_os = "linux")]
pub use runtime::{EditError, RegistrationNote, RegistryEdit, RemoveAnswer, StillSelected};

#[cfg(all(target_os = "linux", feature = "r39-test-barrier"))]
#[doc(hidden)]
pub use runtime::R39ClaimBarrier;

/// Inbound native state: the held owner serving one admitted controller.
#[path = "peer_facade_native.rs"]
pub(crate) mod inbound;

/// Which aliases have a live link in this process.
#[path = "peer_facade_alias.rs"]
pub(crate) mod alias;
pub use alias::LinkTicket;

#[path = "peer_facade_worker.rs"]
mod worker;
pub use worker::{
    PeerController, PeerObservation, PeerWorker, PeerWorkerAdmission, PeerWorkerCleanup,
    PeerWorkerCleanupFailure, PeerWorkerReply, PeerWorkerRequest,
};
