//! Fenced lease operations (R35, R40, R132; ADR 0017, AP11, AP12).
//!
//! A lease is the pair of a task and an agent for one run. It is fenced by the
//! daemon's restore lineage and the task's epoch: a call that carries either
//! value other than the lease's is refused as [`StoreError::StaleEpoch`] and
//! changes nothing. Epochs only grow, per project and task, and outlive the
//! lease and the task row, so a stale token never matches a later claim.
//!
//! Rules taken from the prototype (`prototypes/fenced-lease`): the claim is the
//! only arbiter, so a task holds at most one lease and an agent at most one;
//! a refused claim consumes no epoch; release keeps the epoch counter.
//!
//! Rules that differ from the prototype on purpose. The prototype's holder
//! stops itself at a deadline and its claim expires what is past it. Release 1.1
//! has no such holder (AP12): after a suspend the daemon renews the runs it
//! still supervises before it expires any, so neither renew nor claim reads the
//! deadline. `expires_at` is stored for the expiry job (T15), which ends a
//! lease through [`LeaseWrite::release_lease`]. Sessions, reattachment, restart
//! and restore recovery belong to the generation work (T13, T23).
//!
//! Like the rest of this port the operations do not authorize: the dispatcher
//! decides who may call. What they check is that a task principal is the
//! holder of the lease it touches. Leases are per project, so a lease of
//! another project is simply absent.

use async_trait::async_trait;

use super::{Result, StoreError, intents::MAX_ID_BYTES};
pub mod restart;
use restart::{
    ExecutionIdentity, PeerDiscovery, PeerReservation, ReservationClose, ReservationOutcome,
    RestartBinding, RestartSession,
};

#[cfg(feature = "test-support")]
pub mod fake;
#[cfg(all(test, feature = "test-support"))]
mod tests;

/// Milliseconds added to the caller's UTC clock by a claim or renewal.
pub const LEASE_MS: i64 = 120_000;
/// Largest page of [`LeaseRead::read_lease_page`].
pub const MAX_LEASE_PAGE: usize = 256;
/// Most leases one expiry pass nominates from a snapshot (OD-1). A pass that
/// finds more fails closed before any write.
pub const MAX_EXPIRY_ROSTER: usize = 4_096;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lease {
    pub task: String,
    pub agent: String,
    pub run: String,
    pub lineage: String,
    pub epoch: u64,
    /// UTC milliseconds, matching `Clock::now_ms()`; the port reads no clock.
    pub expires_at: i64,
}

/// The lineage and the epoch are given by the backend, never by the caller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewLease {
    pub task: String,
    pub agent: String,
    pub run: String,
}

impl NewLease {
    /// Check the byte limit on newly claimed IDs before mutating lease state.
    pub fn validate_ids(&self) -> Result<()> {
        for (kind, id) in [
            ("task", &self.task),
            ("agent", &self.agent),
            ("run", &self.run),
        ] {
            if id.len() > MAX_ID_BYTES {
                return Err(StoreError::LeaseIdTooLong {
                    kind,
                    limit: MAX_ID_BYTES,
                });
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaimOutcome {
    Granted(Lease),
    /// The lease in the way, found in this order: the task's, the agent's,
    /// the one already naming this run. Nothing was changed, no epoch used.
    Held(Lease),
}

/// The lease and Run created by one atomic allocation, or the conflicting lease.
#[derive(Debug, Clone, PartialEq)]
pub enum ClaimedRunOutcome {
    Granted { lease: Lease, record: super::Record },
    Held(Lease),
}

/// Leases as of the enclosing read snapshot.
#[async_trait]
pub trait LeaseRead: Send + Sync {
    /// Original immutable association, including retired records for late
    /// completion. Reading it grants no custody or Submit permission.
    async fn read_peer_reservation(
        &self,
        _alias: &str,
        _execution_key: &str,
    ) -> Result<Option<restart::PeerReservationRecord>> {
        Err(super::StoreError::StaleEpoch)
    }
    /// Entire validated project set in this snapshot, or refusal; never a prefix.
    async fn read_peer_discovery(&self) -> Result<Vec<PeerDiscovery>> {
        Err(super::StoreError::StaleEpoch)
    }
    async fn read_lease(&self, task: &str) -> Result<Option<Lease>>;
    async fn read_agent_lease(&self, agent: &str) -> Result<Option<Lease>>;
    /// Ordered by task id. Bounded by the number of agents, and returned whole.
    async fn read_leases(&self) -> Result<Vec<Lease>>;
    /// At most `limit` (1 to [`MAX_LEASE_PAGE`]) of this project's leases whose
    /// task id is strictly after `after`, ascending by the bytes of the task id,
    /// as of this snapshot. `after` is a position and need not name a lease; a
    /// page shorter than `limit` is the last one. Another limit, and a backend
    /// without paging, are refused as [`StoreError::Unrepresentable`].
    ///
    /// [`StoreError::Unrepresentable`]: super::StoreError::Unrepresentable
    async fn read_lease_page(&self, _after: Option<&str>, _limit: usize) -> Result<Vec<Lease>> {
        Err(super::StoreError::Unrepresentable)
    }
}

/// Operations share the enclosing unit of work, so a claim commits or rolls
/// back with the run row and the task status the engine writes beside it.
pub trait LeaseWrite {
    fn get_peer_reservation(
        &self,
        _alias: &str,
        _execution_key: &str,
    ) -> Result<Option<restart::PeerReservationRecord>> {
        Err(super::StoreError::StaleEpoch)
    }
    fn peer_discovery(&self) -> Result<Vec<PeerDiscovery>> {
        Err(super::StoreError::StaleEpoch)
    }
    /// Original association must be committed before the first Submit.
    fn reserve_peer(
        &mut self,
        _current: &RestartSession,
        _reservation: &PeerReservation,
    ) -> Result<ReservationOutcome> {
        Err(super::StoreError::StaleEpoch)
    }
    /// Requires the existing trusted current-link Reserve challenge. Matching
    /// stored strings or discovery alone cannot install a complete binding.
    fn bind_peer(
        &mut self,
        _current: &RestartSession,
        _reservation: &PeerReservation,
        _evidence: &ExecutionIdentity,
    ) -> Result<()> {
        Err(super::StoreError::StaleEpoch)
    }
    /// Compose with the existing owner-authorized supervisor finish path.
    fn close_peer(
        &mut self,
        _current: &RestartSession,
        _reservation: &PeerReservation,
        _finish: &super::finish::RunFinish,
        _now_ms: i64,
    ) -> Result<ReservationClose> {
        Err(super::StoreError::StaleEpoch)
    }

    /// Close only through the terminal proof for the exact original binding.
    fn close_peer_terminal(
        &mut self,
        _current: &RestartSession,
        _reservation: &PeerReservation,
        _evidence: &ExecutionIdentity,
        _proof: &std::sync::Arc<crate::remote::RemoteOutcome>,
        _finish: &super::finish::RunFinish,
        _now_ms: i64,
    ) -> Result<ReservationClose> {
        Err(super::StoreError::StaleEpoch)
    }

    /// One fresh incarnation per exclusive startup ownership. A failed startup
    /// may require releasing ownership; never replay to obtain a second session.
    fn begin_restart_session(&mut self) -> Result<RestartSession> {
        Err(super::StoreError::StaleEpoch)
    }
    fn get_restart_session(&self) -> Result<Option<RestartSession>> {
        Err(super::StoreError::StaleEpoch)
    }
    fn get_restart_binding(&self, _task: &str) -> Result<Option<RestartBinding>> {
        Err(super::StoreError::StaleEpoch)
    }
    /// Bind the original supervised identity beside the run transition in this
    /// transaction. Backend verifies current identity; runtime owns supervision.
    fn reserve_restart_binding(
        &mut self,
        _session: &RestartSession,
        _lease: &Lease,
        _evidence: &ExecutionIdentity,
    ) -> Result<()> {
        Err(super::StoreError::StaleEpoch)
    }
    fn reattach_restart_binding(
        &mut self,
        _prior: &RestartSession,
        _current: &RestartSession,
        _lease: &Lease,
        _evidence: &ExecutionIdentity,
        _now_ms: i64,
    ) -> Result<Lease> {
        Err(super::StoreError::StaleEpoch)
    }
    /// Use this for bound supervised runs, including wake before expiry work.
    fn renew_restart_binding(
        &mut self,
        _current: &RestartSession,
        _lease: &Lease,
        _evidence: &ExecutionIdentity,
        _now_ms: i64,
    ) -> Result<Lease> {
        Err(super::StoreError::StaleEpoch)
    }

    /// Claims the lease, allocates both durable task counters, and creates a
    /// bound Run as one operation. A caught error changes nothing; Held uses
    /// no epoch, counter or position. Ordinary claim/create remain unbound.
    fn allocate_claimed_run(
        &mut self,
        run: orch_domain::Run,
        now_ms: i64,
    ) -> Result<ClaimedRunOutcome>;
    /// Grants a lease only when the task has none and the agent has none.
    /// `now_ms` is from `Clock::now_ms()`; expiry is checked `now_ms + LEASE_MS`.
    fn claim_lease(&mut self, new: &NewLease, now_ms: i64) -> Result<ClaimOutcome>;
    /// Moves `expires_at` to `now_ms + LEASE_MS`, whether or not the old one has
    /// passed (AP12). Refused as stale unless `lineage` and `epoch` are the
    /// lease's and the backend's current lineage.
    fn renew_lease(&mut self, task: &str, lineage: &str, epoch: u64, now_ms: i64) -> Result<Lease>;
    /// Ends the lease and returns it. The task's epoch counter is kept.
    fn release_lease(&mut self, task: &str, lineage: &str, epoch: u64) -> Result<Lease>;
    fn get_lease(&self, task: &str) -> Result<Option<Lease>>;
    fn get_agent_lease(&self, agent: &str) -> Result<Option<Lease>>;
    fn list_leases(&self) -> Result<Vec<Lease>>;
}
