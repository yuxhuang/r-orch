//! Verified restart authority on the original writer transaction.
use super::super::leases::restart as sql;
use super::*;
use orch_core::remote::RemoteOutcome;
use orch_core::store::leases::{Lease, restart::*};
use std::{
    borrow::Borrow,
    sync::{OnceLock, Weak},
};

// Arc identity names a particular held exclusive lock, not its display path.
// Weak entries never prolong ownership and are removed after the guard drops.
static STARTED: OnceLock<Mutex<Vec<Weak<DataDir>>>> = OnceLock::new();

pub(super) fn begin(unit: &Unit<'_, '_>) -> store::Result<RestartSession> {
    port(unit.ensure_committable())?;
    if !matches!(unit.caller.principal, store::Principal::Owner { .. }) {
        return Err(StoreError::StaleEpoch);
    }
    let data = unit
        .shared
        .restart_owner
        .upgrade()
        .ok_or(StoreError::StaleEpoch)?;
    let mut started = STARTED
        .get_or_init(Default::default)
        .lock()
        .map_err(|_| StoreError::StaleEpoch)?;
    started.retain(|weak| weak.strong_count() > 0);
    if started
        .iter()
        .any(|weak| weak.ptr_eq(&Arc::downgrade(&data)))
    {
        return Err(StoreError::StaleEpoch);
    }
    // Burn admission even on rollback/unknown commit. Retrying startup requires
    // releasing this lock ownership, not issuing a second incarnation.
    started.push(Arc::downgrade(&data));
    drop(started);
    let result = (|| {
        let prior = sql::current_session(unit.tx)?;
        sql::begin_session(unit.tx, prior.as_ref())
    })()
    .map_err(SqliteError::from);
    let session = unit.observed(result)?;
    *unit.restart_issued.borrow_mut() = Some(session.clone());
    Ok(session)
}

pub(super) fn active(unit: &Unit<'_, '_>, session: &RestartSession) -> store::Result<()> {
    port(unit.ensure_committable())?;
    if !matches!(unit.caller.principal, store::Principal::Owner { .. })
        || (unit.restart_issued.borrow().as_ref() != Some(session)
            && unit
                .shared
                .restart_session
                .lock()
                .map_err(|_| StoreError::StaleEpoch)?
                .as_ref()
                != Some(session))
    {
        return Err(StoreError::StaleEpoch);
    }
    if unit.shared.restart_owner.upgrade().is_none()
        || unit
            .observed(sql::current_session(unit.tx).map_err(Into::into))?
            .as_ref()
            != Some(session)
    {
        return Err(StoreError::StaleEpoch);
    }
    Ok(())
}

pub(super) fn binding(unit: &Unit<'_, '_>, task: &str) -> store::Result<Option<RestartBinding>> {
    port(unit.ensure_committable())?;
    if !matches!(unit.caller.principal, store::Principal::Owner { .. }) {
        return Err(StoreError::StaleEpoch);
    }
    unit.observed(sql::read_binding(unit.tx, unit.caller, task).map_err(Into::into))
}

pub(super) fn reserve(
    unit: &Unit<'_, '_>,
    session: &RestartSession,
    lease: &Lease,
    evidence: &ExecutionIdentity,
) -> store::Result<()> {
    // Reservations must be promoted atomically through bind_peer, never by
    // inserting a complete binding alongside still-active uncertainty.
    let reservations = unit.observed(
        super::super::leases::reservation::rows(unit.tx, unit.caller).map_err(Into::into),
    )?;
    for (r, _) in reservations {
        let key_matches = matches!(evidence, ExecutionIdentity::PeerV2 { alias, execution_key, .. } | ExecutionIdentity::Peer { alias, execution_key, .. } if alias == &r.alias && execution_key == &r.execution_key);
        if super::super::leases::reservation::same_attempt(&r.lease, lease) || key_matches {
            return Err(StoreError::StaleEpoch);
        }
    }
    verified(
        unit,
        session,
        None,
        lease,
        evidence,
        Proof::Live(PeerAction::Reserve),
        |unit, _| {
            unit.observed(
                sql::reserve_binding(unit.tx, unit.caller, session, lease, evidence)
                    .map_err(Into::into),
            )
        },
    )
}

pub(super) fn reattach(
    unit: &Unit<'_, '_>,
    prior: &RestartSession,
    current: &RestartSession,
    lease: &Lease,
    evidence: &ExecutionIdentity,
    now_ms: i64,
) -> store::Result<Lease> {
    verified(
        unit,
        current,
        Some(prior),
        lease,
        evidence,
        Proof::Live(PeerAction::Reattach),
        |unit, _| {
            unit.observed(
                sql::reattach(
                    unit.tx,
                    unit.caller,
                    prior,
                    current,
                    lease,
                    evidence,
                    now_ms,
                )
                .map_err(Into::into),
            )
        },
    )
}

pub(super) fn renew(
    unit: &Unit<'_, '_>,
    current: &RestartSession,
    lease: &Lease,
    evidence: &ExecutionIdentity,
    now_ms: i64,
) -> store::Result<Lease> {
    verified(
        unit,
        current,
        None,
        lease,
        evidence,
        Proof::Live(PeerAction::Renew),
        |unit, _| {
            unit.observed(
                sql::renew_binding(unit.tx, unit.caller, current, lease, evidence, now_ms)
                    .map_err(Into::into),
            )
        },
    )
}

impl SqliteStorage {
    /// Order the COMMIT of the request whose callback is running with the
    /// publication of a latch (E155). Called from inside a write callback, on
    /// the writer thread, as its last act. Every COMMIT attempt of that request,
    /// each BUSY retry included, takes `publish`, re-reads `latch` under it and
    /// holds `publish` through COMMIT's return; a set latch refuses the attempt,
    /// sets `refused` and rolls the request back with its rows unchanged. The
    /// publisher stores `latch` only while holding `publish`, so it either wins
    /// before an attempt or waits for it and publishes after. Nothing outlives
    /// the request. A call from any other thread is inert.
    pub fn arm_commit_fence(
        publish: Arc<Mutex<()>>,
        latch: Arc<std::sync::atomic::AtomicBool>,
        refused: Arc<std::sync::atomic::AtomicBool>,
    ) {
        super::super::writer::arm_commit_fence(publish, latch, refused)
    }

    /// Construct an elapsed observation only for the known-active, committed
    /// incarnation held by this storage. Caller strings cannot mint an origin.
    pub async fn restart_elapsed(
        &self,
        caller: Caller,
        session: &RestartSession,
    ) -> store::Result<crate::clock::RestartElapsed> {
        self.elapsed_for(caller, session, crate::clock::RestartElapsed::new)
            .await
    }

    /// The same checks as `restart_elapsed`, over a scripted byte source below
    /// the real guard. Tests only: product crates never enable `test-support`.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn restart_elapsed_with_source(
        &self,
        caller: Caller,
        session: &RestartSession,
        source: Box<dyn crate::clock::ElapsedSource>,
    ) -> store::Result<crate::clock::RestartElapsed> {
        self.elapsed_for(caller, session, move |session| {
            crate::clock::RestartElapsed::with_source(session, source)
        })
        .await
    }

    async fn elapsed_for(
        &self,
        caller: Caller,
        session: &RestartSession,
        build: impl FnOnce(&RestartSession) -> std::io::Result<crate::clock::RestartElapsed>
        + Send
        + 'static,
    ) -> store::Result<crate::clock::RestartElapsed> {
        use orch_core::store::StorageExt;
        let expected = session.clone();
        let shared = self.owner.shared.clone();
        self.transaction(caller, store::Lane::Entities, move |unit| {
            if shared
                .restart_session
                .lock()
                .map_err(|_| StoreError::StaleEpoch)?
                .as_ref()
                != Some(&expected)
                || unit.get_restart_session()?.as_ref() != Some(&expected)
            {
                return Err(StoreError::StaleEpoch);
            }
            build(&expected).map_err(|_| StoreError::StaleEpoch)
        })
        .await
    }
}

struct Pending {
    token: u64,
    link: u64,
    request: PeerTransition,
    started: u64,
    /// What the producer had already waited when this challenge started.
    carried: u64,
    confirmed: bool,
    outcome: Option<Arc<RemoteOutcome>>,
    original_submission: bool,
}

/// A proof lives for less than 5,000 ms in all. The producer's wait and the
/// writer's own are added as durations: timestamps of the two clocks are never
/// compared. A sum that overflows, or a clock behind its start, has expired.
fn expired(carried: u64, started: u64, now: u64) -> bool {
    now.checked_sub(started)
        .and_then(|own| own.checked_add(carried))
        .is_none_or(|age| age >= 5000)
}

pub(super) struct PeerState {
    owner: Weak<DataDir>,
    storage: Weak<Shared>,
    elapsed: crate::clock::SuspendElapsed,
    #[cfg(test)]
    fail_sample: bool,
    alive: bool,
    next: u64,
    links: Vec<(String, u64)>,
    pending: Vec<Pending>,
}
impl PeerState {
    fn available(&self) -> store::Result<()> {
        let shared = self.storage.upgrade().ok_or(StoreError::StaleEpoch)?;
        if !self.alive || self.owner.upgrade().is_none() || shared.available().is_err() {
            return Err(StoreError::StaleEpoch);
        }
        Ok(())
    }
    fn sample(&mut self) -> store::Result<u64> {
        self.available()?;
        let observation = self.elapsed.sample();
        #[cfg(test)]
        let observation = if self.fail_sample {
            Err(std::io::Error::other("synthetic elapsed read failure"))
        } else {
            observation
        };
        observation.map_err(|_| {
            self.alive = false;
            self.pending.clear();
            StoreError::StaleEpoch
        })
    }
    fn token(&mut self) -> store::Result<u64> {
        self.next = self.next.checked_add(1).ok_or(StoreError::StaleEpoch)?;
        Ok(self.next)
    }
}

/// Trusted process-local installation handle. Keep it in the peer producer,
/// never expose it through the storage port or an untrusted request dispatcher.
/// Dropping it permanently disables this installation, including issued links.
struct PeerAuthorityHandle {
    state: Arc<Mutex<PeerState>>,
}
impl Drop for PeerAuthorityHandle {
    fn drop(&mut self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.alive = false;
        state.pending.clear();
        state.links.clear();
    }
}
impl PeerAuthority for PeerAuthorityHandle {
    /// Establish a negotiated live link. Replacing an alias invalidates every
    /// old challenge on that alias. Only the trusted transport owner calls this.
    fn link(&self, alias: &str) -> store::Result<Box<dyn PeerLink>> {
        let mut state = self.state.lock().map_err(|_| StoreError::StaleEpoch)?;
        state.available()?;
        if alias.len() > 1024 || crate::storage::remote::validate_alias(alias).is_err() {
            return Err(StoreError::StaleEpoch);
        }
        if let Some(index) = state.links.iter().position(|(a, _)| a == alias) {
            let (_, old) = state.links.remove(index);
            state.pending.retain(|p| p.link != old);
        } else if state.links.len() >= 1024 {
            return Err(StoreError::StaleEpoch);
        }
        let generation = state.token()?;
        state.links.push((alias.to_owned(), generation));
        Ok(Box::new(PeerLinkHandle {
            state: self.state.clone(),
            generation,
        }))
    }
}

/// Owned current-link generation. Drop/invalidate on disconnect, takeover or
/// collector dependency loss. Invalidation serializes with native consumption.
struct PeerLinkHandle {
    state: Arc<Mutex<PeerState>>,
    generation: u64,
}
impl Drop for PeerLinkHandle {
    fn drop(&mut self) {
        self.invalidate();
    }
}
impl PeerLink for PeerLinkHandle {
    fn invalidate(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.links.retain(|(_, g)| *g != self.generation);
        state.pending.retain(|p| p.link != self.generation);
    }

    /// Invalidate a key on completion, cancellation, or loss of owned custody.
    fn invalidate_execution(&self, execution_key: &str) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.pending.retain(|p| {
            p.link != self.generation || peer_key(&p.request.evidence) != Some(execution_key)
        });
    }

    fn invalidate_running_execution(&self, execution_key: &str) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.pending.retain(|p| {
            p.link != self.generation
                || p.request.action == PeerAction::Terminal
                || peer_key(&p.request.evidence) != Some(execution_key)
        });
    }

    /// Start before sending the correlated observation Attach. The producer
    /// owns nonce generation/response validation and all network I/O. One key's
    /// next challenge supersedes its previous one, with at most 1024 per link.
    fn challenge(&self, request: PeerTransition) -> store::Result<Box<dyn PeerChallenge>> {
        self.challenge_aged(request, &mut || Some(0))
    }

    fn challenge_original_terminal(
        &self,
        request: PeerTransition,
    ) -> store::Result<Box<dyn PeerChallenge>> {
        if request.action != PeerAction::Terminal {
            return Err(StoreError::StaleEpoch);
        }
        self.issue(request, &mut || Some(0), true)
    }

    fn challenge_aged(
        &self,
        request: PeerTransition,
        age: &mut dyn FnMut() -> Option<u64>,
    ) -> store::Result<Box<dyn PeerChallenge>> {
        self.issue(request, age, false)
    }
}

impl PeerLinkHandle {
    fn issue(
        &self,
        request: PeerTransition,
        age: &mut dyn FnMut() -> Option<u64>,
        original_submission: bool,
    ) -> store::Result<Box<dyn PeerChallenge>> {
        let mut state = self.state.lock().map_err(|_| StoreError::StaleEpoch)?;
        let started = state.sample()?;
        // Asked only now, so no wait falls between the two durations.
        let carried = age().ok_or(StoreError::StaleEpoch)?;
        let alias = state
            .links
            .iter()
            .find(|(_, g)| *g == self.generation)
            .map(|(a, _)| a)
            .ok_or(StoreError::StaleEpoch)?;
        let ExecutionIdentity::PeerV2 {
            alias: expected,
            execution_key,
            ..
        } = &request.evidence
        else {
            return Err(StoreError::StaleEpoch);
        };
        if expected != alias
            || !request.evidence.valid_peer_v2()
            || request.project.is_empty()
            || (request.action == PeerAction::Reattach) != request.prior.is_some()
        {
            return Err(StoreError::StaleEpoch);
        }
        state.pending.retain(|p| {
            p.link != self.generation || peer_key(&p.request.evidence) != Some(execution_key)
        });
        if state
            .pending
            .iter()
            .filter(|p| p.link == self.generation)
            .count()
            >= 1024
        {
            return Err(StoreError::StaleEpoch);
        }
        let token = state.token()?;
        state.pending.push(Pending {
            token,
            link: self.generation,
            request,
            started,
            carried,
            confirmed: false,
            outcome: None,
            original_submission,
        });
        Ok(Box::new(PeerChallengeHandle {
            state: Arc::downgrade(&self.state),
            token,
            confirmed: false,
        }))
    }
}
fn peer_key(evidence: &ExecutionIdentity) -> Option<&str> {
    match evidence {
        ExecutionIdentity::PeerV2 { execution_key, .. } => Some(execution_key),
        _ => None,
    }
}

/// Opaque one-use challenge, tied to its issuer, request and link. No public
/// constructor exists. A dropped unconfirmed challenge grants nothing.
struct PeerChallengeHandle {
    state: Weak<Mutex<PeerState>>,
    token: u64,
    confirmed: bool,
}
impl Drop for PeerChallengeHandle {
    fn drop(&mut self) {
        if !self.confirmed
            && let Some(state) = self.state.upgrade()
        {
            state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .pending
                .retain(|p| p.token != self.token);
        }
    }
}
impl PeerChallenge for PeerChallengeHandle {
    /// Trusted producer only: call after validating the negotiated response's
    /// nonce, exact original tuple and actual current owned worker custody on
    /// the issuing link. Stored strings, running labels and PIDs cannot qualify.
    fn confirm(mut self: Box<Self>) -> store::Result<()> {
        self.confirm_outcome(None)
    }
    fn confirm_terminal(
        mut self: Box<Self>,
        outcome: RemoteOutcome,
    ) -> store::Result<Arc<RemoteOutcome>> {
        // A fresh allocation identifies this confirmation even when two
        // worker replies have the same outcome and transition.
        let proof = Arc::new(outcome);
        self.confirm_outcome(Some(proof.clone()))?;
        Ok(proof)
    }
}
impl PeerChallengeHandle {
    fn confirm_outcome(&mut self, outcome: Option<Arc<RemoteOutcome>>) -> store::Result<()> {
        let state = self.state.upgrade().ok_or(StoreError::StaleEpoch)?;
        let mut state = state.lock().map_err(|_| StoreError::StaleEpoch)?;
        let now = state.sample()?;
        let pending = state
            .pending
            .iter_mut()
            .find(|p| p.token == self.token)
            .ok_or(StoreError::StaleEpoch)?;
        if pending.confirmed
            || (pending.request.action == PeerAction::Terminal) != outcome.is_some()
            || expired(pending.carried, pending.started, now)
        {
            return Err(StoreError::StaleEpoch);
        }
        pending.confirmed = true;
        pending.outcome = outcome;
        self.confirmed = true;
        Ok(())
    }
}

impl SqliteStorage {
    /// Install once from trusted held-storage-owner initialization. Equality of
    /// paths, caller identities or reconstructed DataDir values is insufficient.
    /// Ordinary open leaves authority unavailable. There is no replacement API.
    pub fn install_peer_authority(
        &self,
        data: &Arc<DataDir>,
    ) -> store::Result<Box<dyn PeerAuthority>> {
        self.owner
            .shared
            .available()
            .map_err(|_| StoreError::StaleEpoch)?;
        let mut installed = self
            .owner
            .shared
            .peer_authority
            .lock()
            .map_err(|_| StoreError::StaleEpoch)?;
        let held = self.owner.data.lock().map_err(|_| StoreError::StaleEpoch)?;
        if installed.is_some() || !held.as_ref().is_some_and(|owner| Arc::ptr_eq(owner, data)) {
            return Err(StoreError::StaleEpoch);
        }
        let state = Arc::new(Mutex::new(PeerState {
            owner: Arc::downgrade(data),
            storage: Arc::downgrade(&self.owner.shared),
            elapsed: crate::clock::SuspendElapsed::new().map_err(|_| StoreError::StaleEpoch)?,
            #[cfg(test)]
            fail_sample: false,
            alive: true,
            next: 0,
            links: Vec::new(),
            pending: Vec::new(),
        }));
        *installed = Some(state.clone());
        Ok(Box::new(PeerAuthorityHandle { state }))
    }
}

pub(super) enum Proof<'a> {
    Live(PeerAction),
    Terminal(&'a Arc<RemoteOutcome>),
}

// No external callback runs on this boundary. The mutex linearizes revocation
// against proof consumption and the SQL transition; every attempted consumption
// burns its proof, even if SQL/commit later refuses or has an unknown outcome.
pub(super) fn verified<'a, 'b: 'a, T, U: Borrow<Unit<'a, 'b>>>(
    access: U,
    current: &RestartSession,
    prior: Option<&RestartSession>,
    lease: &Lease,
    evidence: &ExecutionIdentity,
    proof: Proof<'_>,
    operation: impl FnOnce(U, orch_domain::TaskStatus) -> store::Result<T>,
) -> store::Result<T> {
    verified_origin(
        access,
        current,
        prior,
        lease,
        evidence,
        proof,
        |unit, status, _| operation(unit, status),
    )
}

pub(super) fn verified_origin<'a, 'b: 'a, T, U: Borrow<Unit<'a, 'b>>>(
    access: U,
    current: &RestartSession,
    prior: Option<&RestartSession>,
    lease: &Lease,
    evidence: &ExecutionIdentity,
    proof: Proof<'_>,
    operation: impl FnOnce(U, orch_domain::TaskStatus, bool) -> store::Result<T>,
) -> store::Result<T> {
    let unit = access.borrow();
    active(unit, current)?;
    let action = match proof {
        Proof::Live(PeerAction::Terminal) => return Err(StoreError::StaleEpoch),
        Proof::Live(action) => action,
        Proof::Terminal(_) => PeerAction::Terminal,
    };
    if !matches!(evidence, ExecutionIdentity::PeerV2 { .. }) {
        if action == PeerAction::Terminal {
            return Err(StoreError::StaleEpoch);
        }
        crate::clock::verify_execution(evidence).map_err(|_| StoreError::StaleEpoch)?;
        return operation(access, orch_domain::TaskStatus::InProgress, false);
    }
    let state = unit
        .shared
        .peer_authority
        .lock()
        .map_err(|_| StoreError::StaleEpoch)?
        .clone()
        .ok_or(StoreError::StaleEpoch)?;
    let mut state = state.lock().map_err(|_| StoreError::StaleEpoch)?;
    let now = state.sample()?;
    if !state.owner.ptr_eq(&unit.shared.restart_owner) {
        return Err(StoreError::StaleEpoch);
    }
    let request = PeerTransition {
        project: unit.caller.project.clone(),
        current: current.clone(),
        prior: prior.cloned(),
        lease: lease.clone(),
        evidence: evidence.clone(),
        action,
    };
    let index = state
        .pending
        .iter()
        .position(|p| {
            p.confirmed
                && p.request == request
                && match proof {
                    Proof::Live(_) => p.outcome.is_none(),
                    Proof::Terminal(exact) => p
                        .outcome
                        .as_ref()
                        .is_some_and(|confirmed| Arc::ptr_eq(confirmed, exact)),
                }
        })
        .ok_or(StoreError::StaleEpoch)?;
    let pending = state.pending.remove(index);
    if !state
        .links
        .iter()
        .any(|(_, generation)| *generation == pending.link)
        || expired(pending.carried, pending.started, now)
    {
        return Err(StoreError::StaleEpoch);
    }
    use orch_core::store::UnitOfWork;
    let Some(Record {
        entity: Entity::Task(task),
        ..
    }) = unit.get(EntityKind::Task, &lease.task)?
    else {
        return Err(StoreError::StaleEpoch);
    };
    let Some(Record {
        entity: Entity::Run(run),
        ..
    }) = unit.get(EntityKind::Run, &lease.run)?
    else {
        return Err(StoreError::StaleEpoch);
    };
    if (action != PeerAction::Terminal
        && (task.status != orch_domain::TaskStatus::InProgress || task.awaits_approval()))
        || !matches!(
            run.status,
            orch_domain::RunStatus::Preparing | orch_domain::RunStatus::Running
        )
        || run.task_id != lease.task
        || run.agent_id != lease.agent
    {
        return Err(StoreError::StaleEpoch);
    }
    // Native entity decoding may read large stored fields. Recheck immediately
    // before mutation so that work cannot extend the original challenge window.
    if expired(pending.carried, pending.started, state.sample()?) {
        return Err(StoreError::StaleEpoch);
    }
    let result = operation(access, task.status, pending.original_submission);
    drop(state);
    result
}

#[cfg(test)]
impl PeerState {
    pub(super) fn expire_for_test(&mut self, future: bool) {
        let now = self.elapsed.sample().unwrap();
        self.pending[0].started = if future { now + 1_000_000 } else { now - 5000 };
    }
    pub(super) fn fail_sample_for_test(&mut self, fail: bool) {
        self.fail_sample = fail;
    }
}

#[cfg(test)]
mod deadline_tests {
    use super::expired;

    #[test]
    fn v17_a_carried_age_counts_against_the_one_5000_ms_bound() {
        for (carried, started, now, over) in [
            (0, 100, 5099, false),
            (0, 100, 5100, true),
            (4999, 100, 100, false),
            (4999, 100, 101, true),
            (4000, 100, 1099, false),
            (4000, 100, 1100, true),
            (5000, 100, 100, true),
            (u64::MAX, 100, 101, true),
            (0, 101, 100, true),
        ] {
            assert_eq!(
                expired(carried, started, now),
                over,
                "{carried} {started} {now}"
            );
        }
    }
}
