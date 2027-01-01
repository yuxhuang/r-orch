//! Restart records are discovery data. Only a verifying backend can authorize
//! their use. Defaults refuse rather than granting synthetic recovery authority.
use super::Lease;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestartSession {
    pub sequence: i64,
    pub identity: String,
    pub lineage: String,
    pub previous: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum ExecutionIdentity {
    #[serde(rename = "local")]
    Local {
        boot_id: String,
        pid: u32,
        start_ticks: u64,
    },
    /// Legacy discovery only; never authorizes a native mutation.
    #[serde(rename = "peer")]
    Peer {
        alias: String,
        execution_key: String,
        session: String,
    },
    /// Exact original negotiated Submit/Submitted binding, not custody proof.
    #[serde(rename = "peer_v2")]
    PeerV2 {
        controller_id: String,
        alias: String,
        execution_key: String,
        worker_task_id: String,
        session: String,
    },
}

impl ExecutionIdentity {
    /// ADR 0026 identifier bounds, without normalization or truncation.
    pub fn valid_peer_v2(&self) -> bool {
        let id = |s: &str, max| {
            !s.is_empty()
                && s.len() <= max
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
        };
        match self {
            Self::PeerV2 {
                controller_id,
                alias,
                execution_key,
                worker_task_id,
                session,
            } => {
                let Some((worker, nonce)) = session.split_once(':') else {
                    return false;
                };
                id(controller_id, 128)
                    && alias.len() <= 1024
                    && alias
                        .as_bytes()
                        .first()
                        .is_some_and(u8::is_ascii_alphanumeric)
                    && alias
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
                    && id(worker_task_id, 64)
                    && !execution_key.is_empty()
                    && execution_key.len() <= 256
                    && !execution_key.chars().any(char::is_control)
                    && id(worker, 128)
                    && (32..=128).contains(&nonce.len())
                    && nonce
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
            }
            _ => false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestartBinding {
    pub lease: Lease,
    pub session: i64,
    pub evidence: ExecutionIdentity,
}

/// The exact native transition being observed outside the writer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerAction {
    Reserve,
    Reattach,
    Renew,
    Terminal,
}

/// Data alone cannot authorize this request. Only the installed trusted
/// producer can confirm its private challenge after observing live custody.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerTransition {
    pub project: String,
    pub current: RestartSession,
    pub prior: Option<RestartSession>,
    pub lease: Lease,
    pub evidence: ExecutionIdentity,
    pub action: PeerAction,
}

/// Installed only through trusted held-storage-owner initialization. Clients
/// cannot install or supply their own implementation to a native transition.
pub trait PeerAuthority: Send + Sync {
    fn link(&self, alias: &str) -> super::super::Result<Box<dyn PeerLink>>;
}

/// Transport owner invalidates on disconnect, replacement or custody loss.
pub trait PeerLink: Send + Sync {
    fn invalidate(&self);
    fn invalidate_execution(&self, execution_key: &str);
    /// A terminal hint can revoke running evidence without confirming or
    /// revoking a separately issued terminal challenge.
    fn invalidate_running_execution(&self, execution_key: &str) {
        self.invalidate_execution(execution_key);
    }
    /// Capture before sending Attach. Supersedes the same key's old challenge.
    fn challenge(&self, request: PeerTransition) -> super::super::Result<Box<dyn PeerChallenge>>;
    /// Capture a terminal challenge whose exact identity was recorded by the
    /// trusted producer from the first reply to its own Submit in this process.
    /// A rehydrated binding cannot use this entry. The challenge still needs
    /// the fresh, correlated terminal reply before it can be consumed.
    fn challenge_original_terminal(
        &self,
        request: PeerTransition,
    ) -> super::super::Result<Box<dyn PeerChallenge>> {
        self.challenge(request)
    }
    /// `challenge` for a transition whose authorizing response the producer
    /// already holds. `age` gives the milliseconds since it arrived, by the
    /// producer's own clock. The issuer asks once its own clock has started and
    /// adds the two durations against its one deadline. No age is no proof.
    fn challenge_aged(
        &self,
        _request: PeerTransition,
        _age: &mut dyn FnMut() -> Option<u64>,
    ) -> super::super::Result<Box<dyn PeerChallenge>> {
        Err(super::super::StoreError::StaleEpoch)
    }
}

/// Only the trusted producer receives this opaque handle. Confirm after exact
/// nonce/binding/current-link validation and independently observed live custody.
/// Confirmation alone does not mutate storage; the matching fenced operation
/// consumes it once and rechecks native state and the original deadline.
pub trait PeerChallenge: Send {
    fn confirm(self: Box<Self>) -> super::super::Result<()>;
    /// Confirm an exact terminal Attach and bind its outcome to this challenge.
    fn confirm_terminal(
        self: Box<Self>,
        _outcome: crate::remote::RemoteOutcome,
    ) -> super::super::Result<std::sync::Arc<crate::remote::RemoteOutcome>> {
        Err(super::super::StoreError::StaleEpoch)
    }
}

/// One run the store ties to a registry alias.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AliasRun {
    pub run: String,
    /// A lease names the run, a reservation of it is not closed, or its run row
    /// is not in a final status. A restart binding alone holds nothing open.
    pub open: bool,
}

/// Original durable pre-ack association. Project scope comes from the caller.
/// These values are discovery data and never grant custody or another Submit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerReservation {
    pub lease: Lease,
    pub session: i64,
    pub controller_id: String,
    pub alias: String,
    pub execution_key: String,
}
impl PeerReservation {
    /// Same original-route grammar as PeerV2, without constructing a worker
    /// mirror/session that does not exist before acknowledgement.
    pub fn valid(&self) -> bool {
        !self.controller_id.is_empty()
            && self.controller_id.len() <= 128
            && self
                .controller_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
            && self.alias.len() <= 1024
            && self
                .alias
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_alphanumeric)
            && self
                .alias
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            && !self.execution_key.is_empty()
            && self.execution_key.len() <= 256
            && !self.execution_key.chars().any(char::is_control)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReservationOutcome {
    /// Staged, not committed: only a known commit can permit the first Submit.
    Created,
    /// Existing association, including retired state. Never permits Submit.
    Existing,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerDiscovery {
    Bound(RestartBinding),
    Uncertain(PeerReservation),
}

#[derive(Debug, Clone, PartialEq)]
pub enum ReservationClose {
    Settled(Box<super::super::finish::FinishOutcome>),
    /// Durable terminal arbitration already won; no effects repeated.
    AlreadyClosed,
}

/// Durable arbitration state, including tombstones excluded from active discovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerReservationState {
    Uncertain,
    Bound,
    Closed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerReservationRecord {
    pub reservation: PeerReservation,
    pub state: PeerReservationState,
}

/// Exact closure evidence for transport retirement. Only an Owner snapshot or
/// a known-committed transaction can produce it. It carries no worker outcome.
#[derive(Debug)]
pub struct KnownPeerClosure(PeerReservation);

impl KnownPeerClosure {
    pub fn reservation(&self) -> &PeerReservation {
        &self.0
    }

    pub async fn read(
        storage: &dyn crate::store::Storage,
        caller: crate::store::Caller,
        reservation: &PeerReservation,
    ) -> crate::store::Result<Option<Self>> {
        use crate::store::{Principal, StoreError};
        if !matches!(caller.principal, Principal::Owner { .. }) {
            return Err(StoreError::StaleEpoch);
        }
        let view = storage.read(caller).await?;
        let row = view
            .read_peer_reservation(&reservation.alias, &reservation.execution_key)
            .await?
            .filter(|row| row.reservation == *reservation)
            .ok_or(StoreError::StaleEpoch)?;
        Ok((row.state == PeerReservationState::Closed).then_some(Self(row.reservation)))
    }

    /// Carry a newly closed association out of the writer only after commit.
    /// Validate the postcondition in the same transaction as the close.
    pub async fn commit(
        storage: &dyn crate::store::Storage,
        caller: crate::store::Caller,
        reservation: PeerReservation,
        close: impl FnOnce(
            &mut dyn crate::store::UnitOfWork,
            &PeerReservation,
        ) -> crate::store::Result<ReservationClose>
        + Send
        + 'static,
    ) -> crate::store::Result<(Self, ReservationClose)> {
        use crate::store::{Lane, Principal, StorageExt, StoreError};
        if !matches!(caller.principal, Principal::Owner { .. }) {
            return Err(StoreError::StaleEpoch);
        }
        storage
            .transaction(caller, Lane::Entities, move |unit| {
                let result = close(unit, &reservation)?;
                let row =
                    unit.get_peer_reservation(&reservation.alias, &reservation.execution_key)?;
                if !row.is_some_and(|row| {
                    row.reservation == reservation && row.state == PeerReservationState::Closed
                }) {
                    return Err(StoreError::StaleEpoch);
                }
                Ok((Self(reservation), result))
            })
            .await
    }
}
