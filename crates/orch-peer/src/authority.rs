//! Process-local continuity state. Durable identities remain discovery data.
// Library-first exemption: ADR 0031's protocol-1 Attach correlation and opaque
// native capabilities are project-specific; Tokio owns transport and waiting.
use crate::protocol::{ExecutionObservation, Frame, SyncItem};
use orch_core::{
    error::{Error, Result},
    remote::RemoteOutcome,
    store::leases::restart::{
        ExecutionIdentity, PeerAction, PeerAuthority, PeerChallenge, PeerLink, PeerTransition,
    },
};
use orch_infra::clock::SuspendElapsed;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use tokio::sync::oneshot;

struct Original {
    controller: String,
    worker: String,
    binding: Option<ExecutionIdentity>,
    captured: bool,
    /// The ready link generation that carried the Submit.
    generation: u64,
    /// When the matching `Submitted` arrived, until the one `Reserve` it may
    /// allow has been taken or withdrawn.
    acknowledged: Option<u64>,
    /// The first Submitted answered this process's Submit on its own link.
    /// Revoking running permission does not forget that identity.
    submitted_here: bool,
}
/// A `Submitted` is strong enough for its one `Reserve` only this long.
const ACKNOWLEDGED_MS: u64 = 5000;
type ObservationReply = Result<Option<Arc<RemoteOutcome>>>;

/// The worker instance a reservation was made for, captured before it commits.
/// A `selected` pin was made against the instance the dispatch was selected
/// under; a legacy pin took whichever instance held the link.
struct Pin {
    controller: String,
    worker: String,
    selected: bool,
}
struct Pending {
    binding: ExecutionIdentity,
    nonce: String,
    started: u64,
    native: Box<dyn PeerChallenge>,
    action: PeerAction,
    reply: oneshot::Sender<ObservationReply>,
}
struct Live {
    controller: String,
    worker: String,
    ready: bool,
    native: Box<dyn PeerLink>,
    elapsed: SuspendElapsed,
    pending: BTreeMap<String, Pending>,
    delivered: BTreeMap<String, String>,
    /// Keys whose native proof was made from `Submitted`, not an observation.
    from_submitted: BTreeSet<String>,
}
#[derive(Default)]
pub(crate) struct Authority {
    issuer: Option<Box<dyn PeerAuthority>>,
    next_generation: u64,
    generations: BTreeMap<String, u64>,
    links: BTreeMap<String, Live>,
    originals: BTreeMap<(String, String), Original>,
    pins: BTreeMap<(String, String), Pin>,
}
fn unavailable() -> Error {
    Error::other("Peer execution authority unavailable: missing current negotiated custody")
}
impl Authority {
    pub(crate) fn install(&mut self, issuer: Box<dyn PeerAuthority>) -> Result<()> {
        if self.issuer.is_some() || !self.links.is_empty() {
            return Err(unavailable());
        }
        self.issuer = Some(issuer);
        Ok(())
    }
    pub(crate) fn stop(&mut self) {
        let aliases: Vec<_> = self.links.keys().cloned().collect();
        for alias in aliases {
            self.disconnect(&alias);
        }
        self.generations.clear();
        self.pins.clear();
        self.issuer = None;
    }
    pub(crate) fn offered(&self) -> Option<u32> {
        self.issuer.as_ref().map(|_| 1)
    }
    pub(crate) fn connect(
        &mut self,
        alias: &str,
        controller: &str,
        worker: &str,
        negotiated: bool,
    ) -> Result<u64> {
        self.disconnect(alias);
        self.next_generation = self
            .next_generation
            .checked_add(1)
            .ok_or_else(unavailable)?;
        let generation = self.next_generation;
        self.generations.insert(alias.into(), generation);
        if !negotiated {
            return Ok(generation);
        }
        let native = self
            .issuer
            .as_ref()
            .ok_or_else(unavailable)?
            .link(alias)
            .map_err(|_| unavailable())?;
        self.links.insert(
            alias.into(),
            Live {
                controller: controller.into(),
                worker: worker.into(),
                ready: false,
                native,
                elapsed: SuspendElapsed::new().map_err(|_| unavailable())?,
                pending: BTreeMap::new(),
                delivered: BTreeMap::new(),
                from_submitted: BTreeSet::new(),
            },
        );
        Ok(generation)
    }
    pub(crate) fn ready(&mut self, alias: &str) {
        if let Some(link) = self.links.get_mut(alias) {
            link.ready = true;
        }
    }
    pub(crate) fn generation(&self, alias: &str) -> Option<u64> {
        self.generations.get(alias).copied()
    }
    pub(crate) fn disconnect_if_current(&mut self, alias: &str, generation: u64) -> bool {
        if self.generation(alias) != Some(generation) {
            return false;
        }
        self.disconnect(alias);
        true
    }
    pub(crate) fn admit_response(&mut self, alias: &str, generation: u64, item: &SyncItem) -> bool {
        self.generation(alias) == Some(generation)
            && (self.binding(alias, &item.exec_key).is_err()
                || self.matches_original_link(alias, &item.exec_key, generation))
            && self.response(alias, item)
    }
    pub(crate) fn disconnect(&mut self, alias: &str) {
        self.generations.remove(alias);
        if let Some(link) = self.links.remove(alias) {
            link.native.invalidate();
        }
    }
    /// Drop the observation proofs of a key. The one made from `Submitted`
    /// stays: the worker reports `queued` right behind that frame, and the
    /// storage writer refuses it once a cancel has closed the row.
    pub(crate) fn revoke(&mut self, alias: &str, key: &str) {
        if let Some(link) = self.links.get_mut(alias) {
            link.pending.remove(key);
            if !link.from_submitted.contains(key) {
                link.native.invalidate_execution(key);
                link.delivered.remove(key);
            }
        }
    }
    /// Withdraw everything for a key, what `Submitted` allowed included.
    fn withdraw(&mut self, alias: &str, key: &str) {
        if let Some(original) = self.originals.get_mut(&(alias.into(), key.into())) {
            original.acknowledged = None;
        }
        if let Some(link) = self.links.get_mut(alias) {
            link.from_submitted.remove(key);
        }
        self.revoke(alias, key);
    }
    pub(crate) fn revoke_running(&mut self, alias: &str, key: &str) {
        if let Some(original) = self.originals.get_mut(&(alias.into(), key.into())) {
            original.acknowledged = None;
        }
        if let Some(link) = self.links.get_mut(alias) {
            link.from_submitted.remove(key);
            link.native.invalidate_running_execution(key);
            if link
                .pending
                .get(key)
                .is_some_and(|p| p.action != PeerAction::Terminal)
            {
                link.pending.remove(key);
            }
        }
    }

    pub(crate) fn abandon(&mut self, alias: &str, key: &str, nonce: &str) {
        if self.links.get(alias).is_some_and(|l| {
            l.pending.get(key).is_some_and(|p| p.nonce == nonce)
                || l.delivered.get(key).is_some_and(|n| n == nonce)
        }) {
            self.withdraw(alias, key);
        }
    }
    pub(crate) fn accept_delivery(&mut self, alias: &str, key: &str, nonce: &str) {
        if let Some(link) = self.links.get_mut(alias)
            && link.delivered.get(key).is_some_and(|n| n == nonce)
        {
            link.delivered.remove(key);
        }
    }
    pub(crate) fn can_submit(&self, alias: &str, key: &str) -> bool {
        self.links.get(alias).is_some_and(|l| {
            l.ready
                && self
                    .originals
                    .get(&(alias.into(), key.into()))
                    .is_some_and(|o| {
                        o.captured && l.controller == o.controller && l.worker == o.worker
                    })
        })
    }
    pub(crate) fn closed_ack_generation(&self, alias: &str, controller: &str) -> Option<u64> {
        self.links
            .get(alias)
            .filter(|link| link.ready && link.controller == controller)?;
        self.generation(alias)
    }
    pub(crate) fn negotiated(&self, alias: &str) -> bool {
        self.links.contains_key(alias)
    }
    /// Forget a key whose reservation is durably closed. Storage never admits
    /// a second reservation under it, so a pin of the same controller can no
    /// longer lead to a Submit. Another controller's pin is not this closure's.
    pub(crate) fn evict(&mut self, alias: &str, controller: &str, key: &str) {
        self.withdraw(alias, key);
        let id = (alias.into(), key.into());
        self.originals.remove(&id);
        if self
            .pins
            .get(&id)
            .is_some_and(|pin| pin.controller == controller)
        {
            self.pins.remove(&id);
        }
    }
    pub(crate) fn tracked(&self, alias: &str, key: &str) -> bool {
        self.originals.contains_key(&(alias.into(), key.into()))
    }
    /// The pin precedes the durable claim and survives until the original
    /// Submit takes its place. An absent snapshot may have raced that claim.
    pub(crate) fn tracks_reservation(&self, alias: &str, key: &str) -> bool {
        let key = (alias.into(), key.into());
        self.pins.contains_key(&key) || self.originals.contains_key(&key)
    }
    /// Capture the worker instance on the ready link before the reservation
    /// commits, so the committed reservation can only ever be submitted to it.
    pub(crate) fn pin_original(&mut self, alias: &str, key: &str) -> Result<()> {
        let link = self
            .links
            .get(alias)
            .filter(|l| l.ready)
            .ok_or_else(unavailable)?;
        let id = (alias.into(), key.into());
        if self.originals.contains_key(&id) {
            return Err(Error::other(
                "Original peer submission already attempted or rehydrated",
            ));
        }
        if self.pins.get(&id).is_some_and(|pin| pin.selected) {
            return Err(Error::other(
                "Original peer reservation is already pinned to its selected worker",
            ));
        }
        self.pins.insert(
            id,
            Pin {
                controller: link.controller.clone(),
                worker: link.worker.clone(),
                selected: false,
            },
        );
        Ok(())
    }
    /// Capture the ready link for the key only if it holds `worker`, the
    /// instance the dispatch was selected under, so that selection and pin are
    /// one atomic comparison. A refusal stores nothing: no pin, no tombstone.
    /// A selected pin is single-assignment and is never replaced.
    pub(crate) fn pin_selected(&mut self, alias: &str, key: &str, worker: &str) -> Result<()> {
        let link = self
            .links
            .get(alias)
            .filter(|l| l.ready)
            .ok_or_else(unavailable)?;
        let id = (alias.into(), key.into());
        if self.originals.contains_key(&id) || self.pins.contains_key(&id) {
            return Err(Error::other(
                "Original peer submission already attempted, rehydrated or pinned",
            ));
        }
        if link.worker != worker {
            return Err(Error::other(
                "Peer worker instance differs from the one selected for this dispatch",
            ));
        }
        self.pins.insert(
            id,
            Pin {
                controller: link.controller.clone(),
                worker: link.worker.clone(),
                selected: true,
            },
        );
        Ok(())
    }
    /// Release a selected pin after a claims transaction proved that nothing
    /// was created under `(alias, key)`. Only removes a `selected` pin whose
    /// pinned worker matches `worker`; leaves missing pins, legacy
    /// `pin_original` pins, another worker's pin, a replacement worker's pin
    /// and any submitted or rehydrated original untouched.
    pub(crate) fn release_selected_pin(&mut self, alias: &str, key: &str, worker: &str) -> bool {
        let id = (alias.into(), key.into());
        let matches = self
            .pins
            .get(&id)
            .is_some_and(|pin| pin.selected && pin.worker == worker);
        if matches {
            self.pins.remove(&id);
        }
        matches
    }
    /// Consume the pin. A link that is not ready is a transient refusal that
    /// keeps the pin; a different controller or worker instance than the one
    /// the reservation was committed for is permanent, so the pin is dropped
    /// and the committed reservation stays held, never submitted.
    pub(crate) fn original_submit(&mut self, alias: &str, key: &str) -> Result<()> {
        let id: (String, String) = (alias.into(), key.into());
        if self.originals.contains_key(&id) {
            return Err(Error::other(
                "Original peer submission already attempted or rehydrated",
            ));
        }
        let pin = self.pins.get(&id).ok_or_else(unavailable)?;
        let link = self
            .links
            .get(alias)
            .filter(|l| l.ready)
            .ok_or_else(unavailable)?;
        if link.controller != pin.controller || link.worker != pin.worker {
            self.pins.remove(&id);
            return Err(Error::other(
                "Peer link was replaced after the original reservation committed",
            ));
        }
        let generation = self.generation(alias).ok_or_else(unavailable)?;
        let Pin {
            controller, worker, ..
        } = self.pins.remove(&id).ok_or_else(unavailable)?;
        self.originals.insert(
            id,
            Original {
                controller,
                worker,
                binding: None,
                captured: true,
                generation,
                acknowledged: None,
                submitted_here: false,
            },
        );
        Ok(())
    }
    pub(crate) fn rehydrate(&mut self, binding: ExecutionIdentity) -> Result<()> {
        let ExecutionIdentity::PeerV2 {
            controller_id,
            alias,
            execution_key,
            session,
            ..
        } = &binding
        else {
            return Err(unavailable());
        };
        if !binding.valid_peer_v2() {
            return Err(unavailable());
        }
        let id = (alias.clone(), execution_key.clone());
        if self.originals.contains_key(&id) {
            return Err(unavailable());
        }
        self.originals.insert(
            id,
            Original {
                controller: controller_id.clone(),
                worker: session.split_once(':').ok_or_else(unavailable)?.0.into(),
                binding: Some(binding),
                captured: false,
                generation: 0,
                acknowledged: None,
                submitted_here: false,
            },
        );
        Ok(())
    }
    pub(crate) fn submitted(
        &mut self,
        alias: &str,
        key: &str,
        mirror: &str,
        session: Option<&str>,
        attempted: bool,
    ) -> Result<()> {
        let Some(original) = self.originals.get_mut(&(alias.into(), key.into())) else {
            return Ok(());
        };
        if !attempted || !original.captured {
            return Err(unavailable());
        }
        let link = self
            .links
            .get_mut(alias)
            .filter(|l| {
                l.ready && l.controller == original.controller && l.worker == original.worker
            })
            .ok_or_else(unavailable)?;
        let binding = ExecutionIdentity::PeerV2 {
            controller_id: original.controller.clone(),
            alias: alias.into(),
            execution_key: key.into(),
            worker_task_id: mirror.into(),
            session: session.ok_or_else(unavailable)?.into(),
        };
        if !binding.valid_peer_v2()
            || !session.is_some_and(|s| s.split_once(':').is_some_and(|(w, _)| w == link.worker))
        {
            return Err(unavailable());
        }
        if original.binding.as_ref().is_some_and(|b| b != &binding) {
            return Err(Error::other("Conflicting original peer acknowledgement"));
        }
        // Only the first acknowledgement, on the Submit's own link, can allow
        // a `Reserve`; a repeat never refreshes it. A failed clock allows none.
        if original.binding.is_none() && self.generations.get(alias) == Some(&original.generation) {
            original.acknowledged = link.elapsed.sample().ok();
            original.submitted_here = true;
        }
        original.binding = Some(binding);
        Ok(())
    }
    pub(crate) fn matches_original_link(&self, alias: &str, key: &str, generation: u64) -> bool {
        self.generation(alias) == Some(generation)
            && self.links.get(alias).is_some_and(|link| {
                self.originals
                    .get(&(alias.into(), key.into()))
                    .is_some_and(|original| {
                        link.controller == original.controller && link.worker == original.worker
                    })
            })
    }

    pub(crate) fn admits_progress(
        &self,
        alias: &str,
        key: &str,
        generation: u64,
        mirror: Option<&str>,
    ) -> bool {
        self.matches_original_link(alias, key, generation)
            && self.originals.get(&(alias.into(), key.into())).is_some_and(|original| {
                (original.submitted_here || !original.captured)
                    && matches!(&original.binding, Some(ExecutionIdentity::PeerV2 { worker_task_id, .. })
                        if mirror.is_none_or(|mirror| mirror == worker_task_id))
            })
    }

    pub(crate) fn terminal_ready(&self, alias: &str, key: &str) -> bool {
        self.generation(alias).is_some_and(|generation| {
            self.matches_original_link(alias, key, generation)
                && self.links.get(alias).is_some_and(|link| link.ready)
        })
    }

    pub(crate) fn binding(&self, alias: &str, key: &str) -> Result<ExecutionIdentity> {
        self.originals
            .get(&(alias.into(), key.into()))
            .and_then(|o| o.binding.clone())
            .ok_or_else(unavailable)
    }
    pub(crate) fn request(
        &mut self,
        transition: PeerTransition,
        nonce: String,
        after_seq: u64,
    ) -> Result<(Frame, oneshot::Receiver<ObservationReply>)> {
        let ExecutionIdentity::PeerV2 {
            alias,
            execution_key,
            controller_id,
            session,
            ..
        } = &transition.evidence
        else {
            return Err(unavailable());
        };
        if self.binding(alias, execution_key)? != transition.evidence {
            return Err(unavailable());
        }
        if transition.action == orch_core::store::leases::restart::PeerAction::Reserve
            && !self
                .originals
                .get(&(alias.clone(), execution_key.clone()))
                .is_some_and(|o| o.captured)
        {
            return Err(unavailable());
        }
        let link = self
            .links
            .get_mut(alias)
            .filter(|l| {
                l.ready
                    && l.controller == *controller_id
                    && session.split_once(':').is_some_and(|(w, _)| w == l.worker)
            })
            .ok_or_else(unavailable)?;
        if link.pending.len() + link.delivered.len() >= 1024
            && !link.pending.contains_key(execution_key)
            && !link.delivered.contains_key(execution_key)
        {
            return Err(Error::other("Peer authority challenge limit reached"));
        }
        let started = link.elapsed.sample().map_err(|_| {
            link.ready = false;
            link.native.invalidate();
            unavailable()
        })?;
        link.delivered.remove(execution_key);
        link.from_submitted.remove(execution_key);
        // Taken before it is tried, so a refusal cannot be retried.
        let acknowledged = (transition.action == PeerAction::Reserve)
            .then(|| {
                let original = self
                    .originals
                    .get_mut(&(alias.clone(), execution_key.clone()))?;
                let at = original.acknowledged.take()?;
                (self.generations.get(alias) == Some(&original.generation)).then_some(at)
            })
            .flatten();
        if let Some(at) = acknowledged.filter(|at| {
            started
                .checked_sub(*at)
                .is_some_and(|age| age < ACKNOWLEDGED_MS)
        }) {
            link.pending.remove(execution_key);
            // The writer bounds the same use: it is told how old it is when it
            // asks, so a wait to reach it counts too.
            link.native
                .challenge_aged(transition.clone(), &mut || {
                    link.elapsed.sample().ok()?.checked_sub(at)
                })
                .and_then(PeerChallenge::confirm)
                .map_err(|_| unavailable())?;
            link.delivered.insert(execution_key.clone(), nonce.clone());
            link.from_submitted.insert(execution_key.clone());
            let (tx, rx) = oneshot::channel();
            tx.send(Ok(None)).map_err(|_| unavailable())?;
            // A plain Attach: nothing the worker answers is needed here.
            return Ok((
                Frame::Attach {
                    exec_key: execution_key.clone(),
                    after_seq,
                    authority_challenge: None,
                },
                rx,
            ));
        }
        let native = if transition.action == PeerAction::Terminal
            && self
                .originals
                .get(&(alias.clone(), execution_key.clone()))
                .is_some_and(|original| original.submitted_here)
        {
            link.native.challenge_original_terminal(transition.clone())
        } else {
            link.native.challenge(transition.clone())
        }
        .map_err(|_| unavailable())?;
        let (tx, rx) = oneshot::channel();
        link.pending.insert(
            execution_key.clone(),
            Pending {
                binding: transition.evidence.clone(),
                nonce: nonce.clone(),
                started,
                native,
                action: transition.action,
                reply: tx,
            },
        );
        Ok((
            Frame::Attach {
                exec_key: execution_key.clone(),
                after_seq,
                authority_challenge: Some(ExecutionObservation {
                    session: session.clone(),
                    nonce,
                }),
            },
            rx,
        ))
    }
    /// Called on raw exact item bytes, before display metadata is sanitized.
    pub(crate) fn response(&mut self, alias: &str, item: &SyncItem) -> bool {
        // A worker that no longer shows the mirror queued or running withdraws
        // what its `Submitted` allowed. A terminal hint is handled elsewhere.
        if item.execution_observation.is_none()
            && !matches!(item.state.as_str(), "queued" | "running" | "finished")
        {
            self.withdraw(alias, &item.exec_key);
        }
        let Some(link) = self.links.get_mut(alias) else {
            return false;
        };
        let Some(observation) = &item.execution_observation else {
            // Unsolicited terminal hints cannot consume a pending Attach.
            if item.state != "finished" {
                link.pending.remove(&item.exec_key);
                if !link.from_submitted.contains(&item.exec_key) {
                    link.native.invalidate_execution(&item.exec_key);
                    link.delivered.remove(&item.exec_key);
                }
            }
            return false;
        };
        if link
            .pending
            .get(&item.exec_key)
            .is_none_or(|p| p.nonce != observation.nonce)
        {
            return false;
        }
        let Some(pending) = link.pending.remove(&item.exec_key) else {
            return false;
        };
        let ExecutionIdentity::PeerV2 {
            worker_task_id,
            session,
            ..
        } = &pending.binding
        else {
            return false;
        };
        let fresh = link
            .elapsed
            .sample()
            .ok()
            .and_then(|now| now.checked_sub(pending.started))
            .is_some_and(|age| age <= 5000);
        let exact =
            item.worker_task_id.as_ref() == Some(worker_task_id) && observation.session == *session;
        let result = if fresh && exact && !pending.reply.is_closed() {
            match (pending.action, item.state.as_str(), item.outcome.as_ref()) {
                (PeerAction::Terminal, "finished", Some(outcome)) => pending
                    .native
                    .confirm_terminal(outcome.clone())
                    .map(Some)
                    .map_err(|_| unavailable()),
                (action, "running", None) if action != PeerAction::Terminal => pending
                    .native
                    .confirm()
                    .map(|()| None)
                    .map_err(|_| unavailable()),
                _ => Err(unavailable()),
            }
        } else {
            Err(unavailable())
        };
        if result.is_err() {
            link.native.invalidate_execution(&item.exec_key);
        }
        if !fresh {
            link.ready = false;
            link.native.invalidate();
        }
        if result.is_ok() {
            link.delivered.insert(item.exec_key.clone(), pending.nonce);
        }
        let terminal = matches!(result, Ok(Some(_)));
        if pending.reply.send(result).is_err() {
            link.native.invalidate_execution(&item.exec_key);
            link.delivered.remove(&item.exec_key);
            return false;
        }
        terminal
    }
}

#[cfg(test)]
#[cfg(target_os = "linux")]
mod tests {
    use super::*;
    use orch_core::store::leases::{Lease, restart::RestartSession};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    struct Issuer(Arc<AtomicUsize>);
    struct Link(Arc<AtomicUsize>);
    struct Challenge(Arc<AtomicUsize>);
    impl PeerAuthority for Issuer {
        fn link(&self, _: &str) -> orch_core::store::Result<Box<dyn PeerLink>> {
            Ok(Box::new(Link(self.0.clone())))
        }
    }
    impl PeerLink for Link {
        fn invalidate(&self) {}
        fn invalidate_execution(&self, _: &str) {}
        fn challenge(&self, _: PeerTransition) -> orch_core::store::Result<Box<dyn PeerChallenge>> {
            Ok(Box::new(Challenge(self.0.clone())))
        }
    }
    impl PeerChallenge for Challenge {
        fn confirm_terminal(
            self: Box<Self>,
            outcome: RemoteOutcome,
        ) -> orch_core::store::Result<Arc<RemoteOutcome>> {
            self.confirm()?;
            Ok(Arc::new(outcome))
        }
        fn confirm(self: Box<Self>) -> orch_core::store::Result<()> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    fn fixture() -> (Authority, PeerTransition, Arc<AtomicUsize>) {
        let confirmed = Arc::new(AtomicUsize::new(0));
        let mut state = Authority::default();
        state.install(Box::new(Issuer(confirmed.clone()))).unwrap();
        state.connect("w1", "controller", "worker", true).unwrap();
        state.ready("w1");
        state.pin_original("w1", "key").unwrap();
        state.original_submit("w1", "key").unwrap();
        state
            .submitted(
                "w1",
                "key",
                "tsk_mirror",
                Some(&format!("worker:{}", "a".repeat(32))),
                true,
            )
            .unwrap();
        let transition = PeerTransition {
            project: "p".into(),
            current: RestartSession {
                sequence: 1,
                identity: "current".into(),
                lineage: "lineage".into(),
                previous: None,
            },
            prior: None,
            lease: Lease {
                task: "t".into(),
                agent: "a".into(),
                run: "r".into(),
                lineage: "lineage".into(),
                epoch: 1,
                expires_at: 120000,
            },
            evidence: state.binding("w1", "key").unwrap(),
            action: PeerAction::Renew,
        };
        (state, transition, confirmed)
    }
    fn item(frame: Frame) -> SyncItem {
        let Frame::Attach {
            exec_key,
            authority_challenge,
            ..
        } = frame
        else {
            panic!("Attach")
        };
        SyncItem {
            worker_task_id: Some("tsk_mirror".into()),
            execution_observation: authority_challenge,
            ..SyncItem::new(&exec_key, "running")
        }
    }
    #[tokio::test]
    async fn terminal_response_is_bound_to_its_challenge_purpose() {
        let (mut authority, mut request, confirmations) = fixture();
        let outcome = orch_core::remote::RemoteOutcome::Cancelled {
            reason: "worker outcome".into(),
        };
        request.action = PeerAction::Terminal;
        let (frame, response) = authority.request(request.clone(), "one".into(), 7).unwrap();
        assert!(matches!(frame, Frame::Attach { after_seq: 7, .. }));
        authority.response("w1", &item(frame));
        assert!(response.await.unwrap().is_err());
        assert_eq!(confirmations.load(Ordering::SeqCst), 0);

        let (frame, response) = authority.request(request, "two".into(), 7).unwrap();
        let mut finished = item(frame);
        finished.state = "finished".into();
        finished.outcome = Some(outcome.clone());
        authority.response("w1", &finished);
        assert_eq!(response.await.unwrap().unwrap().as_deref(), Some(&outcome));
        assert_eq!(confirmations.load(Ordering::SeqCst), 1);
    }
    #[tokio::test]
    async fn authority_limits_and_chunking_fail_closed_without_legacy_drift() {
        for case in [
            "expired",
            "regressed",
            "disconnect",
            "takeover",
            "supersede",
            "caller_drop",
            "terminal",
            "unsolicited",
        ] {
            let (mut state, request, confirmed) = fixture();
            let (frame, response) = state.request(request.clone(), "n".repeat(32), 0).unwrap();
            let reply = item(frame);
            let mut response = Some(response);
            match case {
                "expired" => {
                    let p = state
                        .links
                        .get_mut("w1")
                        .unwrap()
                        .pending
                        .get_mut("key")
                        .unwrap();
                    p.started = p.started.checked_sub(5001).unwrap();
                }
                "regressed" => {
                    state
                        .links
                        .get_mut("w1")
                        .unwrap()
                        .pending
                        .get_mut("key")
                        .unwrap()
                        .started += 100000
                }
                "disconnect" => state.disconnect("w1"),
                "takeover" => {
                    state
                        .connect("w1", "controller", "replacement", true)
                        .unwrap();
                    state.ready("w1");
                }
                "supersede" => {
                    let _new = state.request(request.clone(), "x".repeat(32), 0).unwrap();
                }
                "caller_drop" => {
                    drop(response.take());
                }
                "terminal" => state.revoke("w1", "key"),
                "unsolicited" => state.links.get_mut("w1").unwrap().pending.clear(),
                _ => unreachable!(),
            }
            state.response("w1", &reply);
            assert_eq!(confirmed.load(Ordering::SeqCst), 0, "accepted {case}");
            if let Some(rx) = response {
                assert!(rx.await.map_or(true, |r| r.is_err()));
            }
        }
        let (mut state, request, _) = fixture();
        for n in 0..1024 {
            let key = format!("key-{n}");
            state.pin_original("w1", &key).unwrap();
            state.original_submit("w1", &key).unwrap();
            state
                .submitted(
                    "w1",
                    &key,
                    "tsk_mirror",
                    Some(&format!("worker:{}", "a".repeat(32))),
                    true,
                )
                .unwrap();
            let mut next = request.clone();
            next.evidence = state.binding("w1", &key).unwrap();
            let _retained = state.request(next, "n".repeat(32), 0).unwrap();
        }
        assert!(state.request(request, "n".repeat(32), 0).is_err());
        assert_eq!(state.links["w1"].pending.len(), 1024);
    }
    /// A writer that is busy when the producer reaches it.
    struct BusyWriter(Arc<AtomicUsize>);
    impl PeerLink for BusyWriter {
        fn invalidate(&self) {}
        fn invalidate_execution(&self, _: &str) {}
        fn challenge(&self, _: PeerTransition) -> orch_core::store::Result<Box<dyn PeerChallenge>> {
            Err(orch_core::store::StoreError::StaleEpoch)
        }
        fn challenge_aged(
            &self,
            request: PeerTransition,
            age: &mut dyn FnMut() -> Option<u64>,
        ) -> orch_core::store::Result<Box<dyn PeerChallenge>> {
            std::thread::sleep(std::time::Duration::from_millis(50));
            let age = age().expect("the producer's clock");
            self.0.store(age as usize, Ordering::SeqCst);
            self.challenge(request)
        }
    }

    #[test]
    fn v17_the_age_of_a_submitted_is_read_when_the_writer_asks() {
        let (mut state, mut request, confirmed) = fixture();
        request.action = PeerAction::Reserve;
        // An issuer that cannot count the age grants nothing for `Submitted`.
        assert!(state.request(request.clone(), "one".into(), 0).is_err());
        assert_eq!(confirmed.load(Ordering::SeqCst), 0);

        let (mut state, _, _) = fixture();
        let age = Arc::new(AtomicUsize::new(0));
        state.links.get_mut("w1").unwrap().native = Box::new(BusyWriter(age.clone()));
        assert!(state.request(request, "two".into(), 0).is_err());
        assert!(age.load(Ordering::SeqCst) >= 50);
    }
    #[test]
    fn rehydrated_tuple_cannot_reconstruct_submit_or_replace_original_ack() {
        let (mut state, mut request, _) = fixture();
        let original = request.evidence.clone();
        assert!(
            state
                .submitted(
                    "w1",
                    "key",
                    "tsk_other",
                    Some(&format!("worker:{}", "a".repeat(32))),
                    true
                )
                .is_err()
        );
        assert_eq!(state.binding("w1", "key").unwrap(), original);
        let mut restarted = Authority::default();
        restarted
            .install(Box::new(Issuer(Arc::new(AtomicUsize::new(0)))))
            .unwrap();
        restarted.rehydrate(original).unwrap();
        restarted
            .connect("w1", "controller", "worker", true)
            .unwrap();
        restarted.ready("w1");
        assert!(restarted.original_submit("w1", "key").is_err());
        request.action = PeerAction::Reserve;
        assert!(restarted.request(request, "n".repeat(32), 0).is_err());
    }
    #[test]
    fn a_pin_binds_one_original_submit_to_the_worker_instance_it_captured() {
        let mut state = Authority::default();
        state
            .install(Box::new(Issuer(Arc::new(AtomicUsize::new(0)))))
            .unwrap();
        // No pin, no Submit; a pin needs a ready link.
        assert!(state.original_submit("w1", "k").is_err());
        assert!(state.pin_original("w1", "k").is_err());
        state.connect("w1", "controller", "worker", true).unwrap();
        assert!(state.pin_original("w1", "k").is_err(), "link not ready");
        state.ready("w1");
        assert!(state.original_submit("w1", "k").is_err(), "unpinned");
        for (controller, worker) in [("controller", "other"), ("other", "worker")] {
            state.pin_original("w1", "k").unwrap();
            state.connect("w1", controller, worker, true).unwrap();
            state.ready("w1");
            assert!(state.original_submit("w1", "k").is_err());
            // Permanent: the failed Submit consumed the pin.
            state.connect("w1", "controller", "worker", true).unwrap();
            state.ready("w1");
            assert!(state.original_submit("w1", "k").is_err());
            assert!(!state.tracked("w1", "k"));
        }
        // A transient absence keeps the pin; the same worker may return.
        state.pin_original("w1", "k").unwrap();
        state.disconnect("w1");
        assert!(state.original_submit("w1", "k").is_err());
        state.connect("w1", "controller", "worker", true).unwrap();
        state.ready("w1");
        state.original_submit("w1", "k").unwrap();
        assert!(state.tracked("w1", "k"));
        // One pin, one Submit; stop forgets pins.
        assert!(state.original_submit("w1", "k").is_err());
        assert!(state.pin_original("w1", "k").is_err());
        state.pin_original("w1", "j").unwrap();
        state.stop();
        assert!(state.pins.is_empty());
    }
    fn selected_state(worker: &str) -> Authority {
        let mut state = Authority::default();
        state
            .install(Box::new(Issuer(Arc::new(AtomicUsize::new(0)))))
            .unwrap();
        state.connect("w1", "controller", worker, true).unwrap();
        state.ready("w1");
        state
    }
    #[test]
    fn a_selected_pin_refuses_a_different_instance_and_stores_nothing() {
        let mut state = selected_state("worker-b");
        assert!(state.pin_selected("w1", "k", "worker-a").is_err());
        assert!(state.pins.is_empty());
        assert!(state.original_submit("w1", "k").is_err());
        assert!(!state.tracked("w1", "k"));
        // No ready link at all refuses too, whatever instance is asked for.
        assert!(state.pin_selected("w2", "k", "worker-b").is_err());
        state.connect("w1", "controller", "worker-a", true).unwrap();
        assert!(
            state.pin_selected("w1", "k", "worker-a").is_err(),
            "not ready"
        );
        state.ready("w1");
        state.pin_selected("w1", "k", "worker-a").unwrap();
        assert_eq!(state.pins.len(), 1);
        state.original_submit("w1", "k").unwrap();
        assert!(state.tracked("w1", "k"));
    }
    #[test]
    fn the_same_instance_reconnecting_keeps_a_selected_pin_valid() {
        let mut state = selected_state("worker-a");
        state.pin_selected("w1", "k", "worker-a").unwrap();
        state.connect("w1", "controller", "worker-a", true).unwrap();
        state.ready("w1");
        state.original_submit("w1", "k").unwrap();
        assert!(state.tracked("w1", "k"));
    }
    #[test]
    fn a_replacement_after_a_selected_pin_drops_it_and_never_submits() {
        let mut state = selected_state("worker-a");
        state.pin_selected("w1", "k", "worker-a").unwrap();
        state.connect("w1", "controller", "worker-b", true).unwrap();
        state.ready("w1");
        assert!(state.original_submit("w1", "k").is_err());
        assert!(state.pins.is_empty());
        assert!(!state.tracked("w1", "k"));
    }
    #[test]
    fn a_legacy_pin_cannot_overwrite_a_selected_pin_but_still_overwrites_its_own() {
        let mut state = selected_state("worker-a");
        state.pin_selected("w1", "k", "worker-a").unwrap();
        state.connect("w1", "controller", "worker-b", true).unwrap();
        state.ready("w1");
        assert!(state.pin_original("w1", "k").is_err());
        assert_eq!(state.pins[&("w1".into(), "k".into())].worker, "worker-a");
        // Legacy retry loops re-pin one key until their Submit succeeds.
        state.pin_original("w1", "legacy").unwrap();
        state.pin_original("w1", "legacy").unwrap();
        state.original_submit("w1", "legacy").unwrap();
    }
    #[test]
    fn a_selected_pin_is_single_assignment_and_refuses_an_attempted_key() {
        let mut state = selected_state("worker-a");
        state.pin_selected("w1", "k", "worker-a").unwrap();
        assert!(state.pin_selected("w1", "k", "worker-a").is_err());
        assert_eq!(state.pins.len(), 1);
        state.original_submit("w1", "k").unwrap();
        assert!(state.pin_selected("w1", "k", "worker-a").is_err());
        // A legacy pin on the key refuses a later selected pin as well.
        state.pin_original("w1", "j").unwrap();
        assert!(state.pin_selected("w1", "j", "worker-a").is_err());
    }
    #[test]
    fn release_selected_pin_clears_only_matching_selected_pin_and_allows_repin() {
        let mut state = selected_state("worker-a");
        state
            .pin_selected("w1", "k", "worker-a")
            .expect("initial selected pin");
        assert!(
            state.release_selected_pin("w1", "k", "worker-a"),
            "matching selected pin must be released"
        );
        assert!(state.pins.is_empty(), "released pin must not remain");
        assert!(
            state.original_submit("w1", "k").is_err(),
            "released pin cannot submit"
        );
        assert!(
            !state.release_selected_pin("w1", "k", "worker-a"),
            "repeat release is idempotent"
        );
        // The same key can be pinned and submitted afresh after release.
        state
            .pin_selected("w1", "k", "worker-a")
            .expect("repin after release");
        state
            .original_submit("w1", "k")
            .expect("submit after repin");
        assert!(state.tracked("w1", "k"));

        // Release still cleans up this claim's pin even after the link
        // disconnects or is taken over by a replacement worker.
        state
            .pin_selected("w1", "k-disconnect", "worker-a")
            .expect("pin before disconnect");
        state.disconnect("w1");
        assert!(
            state.release_selected_pin("w1", "k-disconnect", "worker-a"),
            "disconnect must not leak this claim's pin"
        );
        assert!(state.pins.is_empty());

        state
            .connect("w1", "controller", "worker-a", true)
            .expect("reconnect worker-a");
        state.ready("w1");
        state
            .pin_selected("w1", "k-replaced", "worker-a")
            .expect("pin before replacement");
        state
            .connect("w1", "controller", "worker-b", true)
            .expect("replacement connects");
        state.ready("w1");
        assert!(
            state.release_selected_pin("w1", "k-replaced", "worker-a"),
            "replacement taking the link must not leak the earlier worker's pin"
        );
        assert!(state.pins.is_empty());
        // The replacement can now pin and submit that key cleanly.
        state
            .pin_selected("w1", "k-replaced", "worker-b")
            .expect("replacement pins released key");
        state
            .original_submit("w1", "k-replaced")
            .expect("replacement submits");
        assert!(state.tracked("w1", "k-replaced"));
    }
    #[test]
    fn release_selected_pin_preserves_replacement_other_worker_legacy_and_submitted() {
        let mut state = selected_state("worker-b");
        state
            .connect("w2", "controller", "worker-a", true)
            .expect("second alias");
        state.ready("w2");

        // Replacement worker's pin on ("w1", "k") must survive a stale release
        // naming "worker-a".
        state
            .pin_selected("w1", "k", "worker-b")
            .expect("replacement pin");
        // Sibling pins on another alias and another key.
        state
            .pin_selected("w2", "k", "worker-a")
            .expect("other alias pin");
        state
            .pin_selected("w1", "other-key", "worker-b")
            .expect("other key pin");
        // Legacy pin_original pin on the same alias and worker.
        state
            .pin_original("w1", "legacy")
            .expect("legacy pin_original");

        assert!(
            !state.release_selected_pin("w1", "k", "worker-a"),
            "different worker must not clear replacement pin"
        );
        assert!(
            !state.release_selected_pin("w1", "legacy", "worker-b"),
            "selected release must not clear a legacy pin_original pin"
        );
        assert_eq!(state.pins.len(), 4, "no protected pin may be removed");
        assert_eq!(state.pins[&("w1".into(), "k".into())].worker, "worker-b");
        assert_eq!(state.pins[&("w2".into(), "k".into())].worker, "worker-a");
        assert_eq!(
            state.pins[&("w1".into(), "other-key".into())].worker,
            "worker-b"
        );
        assert!(!state.pins[&("w1".into(), "legacy".into())].selected);

        // Releasing ("w2", "k", "worker-a") clears only ("w2", "k").
        assert!(state.release_selected_pin("w2", "k", "worker-a"));
        assert_eq!(state.pins.len(), 3);
        assert!(!state.pins.contains_key(&("w2".into(), "k".into())));

        // The preserved replacement, sibling and legacy pins still submit.
        state
            .original_submit("w1", "k")
            .expect("replacement pin still submits");
        state
            .original_submit("w1", "other-key")
            .expect("other key pin still submits");
        state
            .original_submit("w1", "legacy")
            .expect("legacy pin still submits");
        assert!(state.pins.is_empty());

        // Already submitted originals are untouched by release_selected_pin.
        assert!(!state.release_selected_pin("w1", "k", "worker-b"));
        assert!(state.tracked("w1", "k"));
        assert!(state.can_submit("w1", "k"));

        // Rehydrated originals are also untouched.
        let binding = ExecutionIdentity::PeerV2 {
            controller_id: "controller".into(),
            alias: "w1".into(),
            execution_key: "rehydrated".into(),
            worker_task_id: "tsk_mirror".into(),
            session: format!("worker-b:{}", "a".repeat(32)),
        };
        state.rehydrate(binding.clone()).expect("rehydrate");
        assert!(!state.release_selected_pin("w1", "rehydrated", "worker-b"));
        assert!(state.tracked("w1", "rehydrated"));
        assert_eq!(
            state.binding("w1", "rehydrated").expect("binding kept"),
            binding
        );
    }
    #[test]
    fn a_known_close_untracks_a_pinned_bound_or_rehydrated_key() {
        let (mut state, request, _) = fixture();
        // Bound: `fixture` submitted and acknowledged ("w1", "key").
        state.pin_selected("w1", "pinned", "worker").expect("pin");
        let ExecutionIdentity::PeerV2 { session, .. } = &request.evidence else {
            panic!("peer")
        };
        state
            .rehydrate(ExecutionIdentity::PeerV2 {
                controller_id: "controller".into(),
                alias: "w1".into(),
                execution_key: "rehydrated".into(),
                worker_task_id: "tsk_mirror".into(),
                session: session.clone(),
            })
            .expect("rehydrate");
        for key in ["key", "pinned", "rehydrated"] {
            assert!(state.tracks_reservation("w1", key), "{key}");
            for _ in 0..2 {
                state.evict("w1", "controller", key);
                assert!(!state.tracks_reservation("w1", key), "{key}");
            }
        }
        assert!(state.original_submit("w1", "pinned").is_err());
    }
    #[tokio::test]
    async fn prior_socket_response_and_drop_cannot_confirm_or_revoke_current_link() {
        let (mut state, request, confirmed) = fixture();
        let previous = state.generation("w1").unwrap();
        let current = state.connect("w1", "controller", "worker", true).unwrap();
        state.ready("w1");
        let (frame, response) = state.request(request, "n".repeat(32), 0).unwrap();
        let reply = item(frame);
        state.admit_response("w1", previous, &reply);
        assert_eq!(confirmed.load(Ordering::SeqCst), 0);
        assert!(!state.disconnect_if_current("w1", previous));
        state.admit_response("w1", current, &reply);
        assert!(response.await.unwrap().is_ok());
        assert_eq!(confirmed.load(Ordering::SeqCst), 1);
        state.admit_response("w1", current, &reply);
        assert_eq!(confirmed.load(Ordering::SeqCst), 1);
    }

    /// V17 and V18 against the real storage writer: only it can show that a
    /// proof binds, and binds once.
    mod submitted {
        use super::*;
        use orch_core::store::{
            Caller, Entity, Lane, Principal, StorageExt, StoreError,
            leases::{ClaimedRunOutcome, Lease, restart::*},
        };
        use orch_infra::{
            data_dir::{DataDir, Holder, LockKind},
            sqlite::{SqliteStorage, StorageOptions},
        };

        fn owner() -> Caller {
            Caller {
                project: "p".into(),
                principal: Principal::Owner {
                    identity: "synthetic".into(),
                },
            }
        }
        fn session_of(worker: &str) -> String {
            format!("{worker}:{}", "a".repeat(32))
        }
        fn data(temp: &tempfile::TempDir) -> Arc<DataDir> {
            let holder = Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "synthetic".into(),
            };
            Arc::new(DataDir::acquire(&temp.path().join("data"), &holder).expect("own data"))
        }
        fn open(data: &Arc<DataDir>) -> (SqliteStorage, Authority) {
            let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
                .expect("open synthetic storage");
            let mut authority = Authority::default();
            authority
                .install(storage.install_peer_authority(data).expect("issuer"))
                .expect("install");
            authority
                .connect("w1", "controller", "worker", true)
                .expect("link");
            authority.ready("w1");
            (storage, authority)
        }
        async fn begin(storage: &SqliteStorage) -> RestartSession {
            storage
                .transaction(owner(), Lane::Entities, |u| u.begin_restart_session())
                .await
                .expect("controller session")
        }

        struct Stored {
            temp: tempfile::TempDir,
            storage: SqliteStorage,
            authority: Authority,
            session: RestartSession,
            r: PeerReservation,
        }
        /// A committed reservation whose key is pinned but not yet submitted.
        async fn reserved() -> Stored {
            let temp = tempfile::tempdir().expect("temporary project");
            let (storage, mut authority) = open(&data(&temp));
            let session = begin(&storage).await;
            let lease = storage
                .transaction(owner(), Lane::Entities, |u| {
                    let mut task = orch_core::test_support::make_task();
                    task.id = "t".into();
                    task.status = orch_domain::TaskStatus::InProgress;
                    task.attempts = 1;
                    u.create(Entity::Task(Box::new(task)))?;
                    let mut run = orch_core::test_support::make_run();
                    run.id = "r".into();
                    run.task_id = "t".into();
                    run.agent_id = "a".into();
                    let ClaimedRunOutcome::Granted { lease, .. } =
                        u.allocate_claimed_run(run, 0)?
                    else {
                        panic!("synthetic claim is held")
                    };
                    Ok(lease)
                })
                .await
                .expect("claim");
            let r = PeerReservation {
                lease,
                session: session.sequence,
                controller_id: "controller".into(),
                alias: "w1".into(),
                execution_key: "key".into(),
            };
            let (s, copy) = (session.clone(), r.clone());
            storage
                .transaction(owner(), Lane::Entities, move |u| u.reserve_peer(&s, &copy))
                .await
                .expect("reserve");
            authority.pin_original("w1", "key").expect("pin");
            Stored {
                temp,
                storage,
                authority,
                session,
                r,
            }
        }
        async fn submitted_once() -> Stored {
            let mut f = reserved().await;
            f.authority.original_submit("w1", "key").expect("submit");
            f
        }
        impl Stored {
            fn acknowledge(&mut self, worker: &str) -> Result<()> {
                self.authority
                    .submitted("w1", "key", "tsk_mirror", Some(&session_of(worker)), true)
            }
            fn evidence(&self) -> ExecutionIdentity {
                ExecutionIdentity::PeerV2 {
                    controller_id: "controller".into(),
                    alias: "w1".into(),
                    execution_key: "key".into(),
                    worker_task_id: "tsk_mirror".into(),
                    session: session_of("worker"),
                }
            }
            fn reserve_request(&self, evidence: ExecutionIdentity) -> PeerTransition {
                PeerTransition {
                    project: "p".into(),
                    current: self.session.clone(),
                    prior: None,
                    lease: self.r.lease.clone(),
                    evidence,
                    action: PeerAction::Reserve,
                }
            }
            /// Ask for the `Reserve`. True when `Submitted` alone answered it.
            fn request(&mut self, nonce: &str) -> bool {
                let request = self.reserve_request(self.evidence());
                match self.authority.request(request, nonce.into(), 0) {
                    Ok((
                        Frame::Attach {
                            authority_challenge,
                            ..
                        },
                        mut reply,
                    )) => {
                        let answered = authority_challenge.is_none();
                        assert_eq!(matches!(reply.try_recv(), Ok(Ok(None))), answered);
                        answered
                    }
                    Ok(_) => panic!("Attach"),
                    Err(_) => false,
                }
            }
            async fn bind(&self, evidence: ExecutionIdentity) -> bool {
                let (s, r) = (self.session.clone(), self.r.clone());
                self.storage
                    .transaction(owner(), Lane::Entities, move |u| {
                        u.bind_peer(&s, &r, &evidence)
                    })
                    .await
                    .is_ok()
            }
            async fn close(
                &self,
                proof: Option<Arc<RemoteOutcome>>,
            ) -> orch_core::store::Result<ReservationClose> {
                use orch_core::store::finish::{RunFinish, TaskFinish};
                let (s, r) = (self.session.clone(), self.r.clone());
                let evidence = self.evidence();
                self.storage
                    .transaction(owner(), Lane::Entities, move |u| {
                        let task = u
                            .get(orch_core::store::EntityKind::Task, "t")?
                            .expect("task");
                        let Entity::Task(mut next) = task.entity else {
                            panic!("task")
                        };
                        next.status = orch_domain::TaskStatus::Cancelled;
                        let reason = "synthetic cancel".into();
                        let (outcome, result) = RemoteOutcome::Cancelled { reason }
                            .finish_fields("2026-11-30T00:00:00Z".into());
                        let finish = RunFinish {
                            run: r.lease.run.clone(),
                            lineage: r.lease.lineage.clone(),
                            epoch: r.lease.epoch,
                            outcome,
                            usage: Default::default(),
                            result,
                            task: Some(TaskFinish {
                                next: *next,
                                expected: task.revision,
                            }),
                            agent: None,
                            retry: None,
                            totals: Default::default(),
                            remove_workspace: false,
                        };
                        match proof {
                            Some(proof) => {
                                u.close_peer_terminal(&s, &r, &evidence, &proof, &finish, 1)
                            }
                            None => u.close_peer(&s, &r, &finish, 1),
                        }
                    })
                    .await
            }
            /// The owner cancel's closing transaction.
            async fn cancel(&self) {
                self.close(None).await.expect("cancel commits first");
            }
            fn terminal_request(&mut self) -> Result<(Frame, oneshot::Receiver<ObservationReply>)> {
                let mut request = self.reserve_request(self.evidence());
                request.action = PeerAction::Terminal;
                self.authority.request(request, "terminal".into(), 0)
            }
            fn terminal_item(frame: Frame) -> SyncItem {
                let mut item = item(frame);
                item.state = "finished".into();
                item.outcome = Some(RemoteOutcome::Cancelled {
                    reason: "synthetic cancel".into(),
                });
                item
            }
            async fn rows(
                &self,
            ) -> (
                Vec<PeerDiscovery>,
                Option<Lease>,
                Option<orch_core::store::Record>,
                Option<orch_core::store::Record>,
            ) {
                self.storage
                    .transaction(owner(), Lane::Entities, |u| {
                        use orch_core::store::EntityKind;
                        Ok((
                            u.peer_discovery()?,
                            u.get_lease("t")?,
                            u.get(EntityKind::Task, "t")?,
                            u.get(EntityKind::Run, "r")?,
                        ))
                    })
                    .await
                    .expect("synthetic rows")
            }
            async fn discovery(&self) -> Vec<PeerDiscovery> {
                self.storage
                    .transaction(owner(), Lane::Entities, |u| u.peer_discovery())
                    .await
                    .expect("discovery")
            }
            /// Move the acknowledgement into the past.
            fn age(&mut self, ms: u64) {
                let original = self
                    .authority
                    .originals
                    .get_mut(&("w1".into(), "key".into()))
                    .expect("original");
                original.acknowledged = original.acknowledged.map(|at| at - ms);
            }
            fn hint(&mut self, state: &str) {
                self.authority.response("w1", &SyncItem::new("key", state));
            }
        }

        #[tokio::test]
        async fn v17_a_matching_submitted_binds_once() {
            let mut f = submitted_once().await;
            f.acknowledge("worker").expect("Submitted");
            // The frames the worker sends behind `Submitted`, and a repeat.
            f.authority.revoke("w1", "key");
            f.hint("queued");
            f.hint("running");
            f.acknowledge("worker").expect("repeated Submitted");
            assert!(f.request("one"), "Submitted allows one Reserve");
            f.authority.accept_delivery("w1", "key", "one");
            f.authority.revoke("w1", "key");
            f.hint("queued");
            assert!(f.bind(f.evidence()).await);
            let bound = f.discovery().await;
            assert!(
                matches!(bound.as_slice(), [PeerDiscovery::Bound(b)] if b.evidence == f.evidence())
            );
            // The use is spent: what follows is the running path, unconfirmed.
            f.acknowledge("worker").expect("repeated Submitted");
            assert!(!f.request("two"));
            assert_eq!(f.discovery().await, bound);
        }

        #[tokio::test]
        async fn original_terminal_directly_closes_both_reserve_races() {
            for reserve_already_taken in [false, true] {
                let mut f = submitted_once().await;
                f.acknowledge("worker").expect("original Submitted");
                if reserve_already_taken {
                    assert!(f.request("reserve"));
                }
                f.authority.revoke_running("w1", "key");
                if !reserve_already_taken {
                    assert!(!f.request("reserve"));
                }
                let before = f.rows().await;
                assert!(!f.bind(f.evidence()).await, "Finished precludes live bind");
                assert_eq!(f.rows().await, before);
                let (frame, mut reply) = f.terminal_request().expect("terminal Attach");
                let mut terminal = Stored::terminal_item(frame);
                let observation = terminal.execution_observation.take();
                assert!(!f.authority.response("w1", &terminal));
                assert!(matches!(
                    reply.try_recv(),
                    Err(oneshot::error::TryRecvError::Empty)
                ));
                terminal.execution_observation = observation;
                assert!(f.authority.response("w1", &terminal));
                let proof = reply
                    .await
                    .expect("response")
                    .expect("proved")
                    .expect("outcome");
                assert!(matches!(
                    f.close(Some(proof.clone())).await,
                    Ok(ReservationClose::Settled(_))
                ));
                let after = f.rows().await;
                assert!(after.0.is_empty());
                assert!(after.1.is_none());
                assert!(
                    matches!(after.3.as_ref().map(|row| &row.entity), Some(Entity::Run(run)) if run.status == orch_domain::RunStatus::Cancelled)
                );
                assert!(matches!(
                    f.close(Some(proof)).await,
                    Err(StoreError::StaleEpoch)
                ));
                assert_eq!(f.rows().await, after);
            }
        }

        #[tokio::test]
        async fn terminal_confirmed_before_disconnect_requires_fresh_proof_at_the_writer() {
            let mut f = submitted_once().await;
            f.acknowledge("worker").expect("original Submitted");
            f.authority.revoke_running("w1", "key");
            let before = f.rows().await;
            let (frame, reply) = f.terminal_request().expect("first terminal Attach");
            assert!(f.authority.response("w1", &Stored::terminal_item(frame)));
            let stale = reply
                .await
                .expect("response")
                .expect("proof")
                .expect("outcome");
            f.authority.disconnect("w1");
            assert!(matches!(
                f.close(Some(stale)).await,
                Err(StoreError::StaleEpoch)
            ));
            assert_eq!(f.rows().await, before);

            let generation = f
                .authority
                .connect("w1", "controller", "worker", true)
                .expect("original worker reconnects");
            f.authority.ready("w1");
            let (frame, reply) = f.terminal_request().expect("fresh terminal Attach");
            assert!(
                f.authority
                    .admit_response("w1", generation, &Stored::terminal_item(frame))
            );
            let exact = reply
                .await
                .expect("response")
                .expect("proof")
                .expect("outcome");
            assert!(matches!(
                f.close(Some(exact.clone())).await,
                Ok(ReservationClose::Settled(_))
            ));
            let after = f.rows().await;
            assert!(after.0.is_empty());
            assert!(after.1.is_none());
            assert!(matches!(
                f.close(Some(exact)).await,
                Err(StoreError::StaleEpoch)
            ));
            assert_eq!(f.rows().await, after);
        }

        #[tokio::test]
        async fn original_terminal_refuses_wrong_session_mirror_or_replaced_worker() {
            for mismatch in ["session", "mirror", "worker"] {
                let mut f = submitted_once().await;
                f.acknowledge("worker").expect("original Submitted");
                f.authority.revoke_running("w1", "key");
                let before = f.rows().await;
                if mismatch == "worker" {
                    f.authority
                        .connect("w1", "controller", "replacement", true)
                        .expect("replacement link");
                    f.authority.ready("w1");
                    assert!(f.terminal_request().is_err());
                } else {
                    let (frame, reply) = f.terminal_request().expect("terminal Attach");
                    let mut item = Stored::terminal_item(frame);
                    if mismatch == "session" {
                        item.execution_observation
                            .as_mut()
                            .expect("challenge")
                            .session
                            .push('x');
                    } else {
                        item.worker_task_id = Some("different_mirror".into());
                    }
                    assert!(!f.authority.response("w1", &item));
                    assert!(reply.await.expect("refusal reply").is_err());
                }
                assert_eq!(f.rows().await, before, "{mismatch}");
            }
        }

        #[tokio::test]
        async fn terminal_observation_without_this_submit_acknowledgement_cannot_close_uncertain() {
            let mut f = submitted_once().await;
            assert!(
                f.terminal_request().is_err(),
                "the acknowledgement was lost"
            );
            // Even a complete discovery binding and fresh challenged response
            // cannot supply the missing original provenance.
            f.authority.evict("w1", "controller", "key");
            f.authority
                .rehydrate(f.evidence())
                .expect("discovery binding");
            let before = f.rows().await;
            let (frame, reply) = f.terminal_request().expect("ordinary terminal Attach");
            assert!(f.authority.response("w1", &Stored::terminal_item(frame)));
            let proof = reply
                .await
                .expect("response")
                .expect("proved")
                .expect("outcome");
            assert!(matches!(
                f.close(Some(proof)).await,
                Err(StoreError::StaleEpoch)
            ));
            assert_eq!(f.rows().await, before);
        }

        #[tokio::test]
        async fn v17_the_running_fallback_stays_after_the_one_use_expires() {
            let mut f = submitted_once().await;
            f.acknowledge("worker").expect("Submitted");
            f.age(5000);
            f.acknowledge("worker").expect("repeat does not refresh");
            let request = f.reserve_request(f.evidence());
            let (frame, reply) = f
                .authority
                .request(request, "running".into(), 0)
                .expect("challenge");
            assert!(!f.bind(f.evidence()).await, "nothing observed yet");
            // That refusal binds nothing and leaves the pending challenge.
            f.authority.response("w1", &item(frame));
            assert!(reply.await.expect("reply").is_ok());
            assert!(f.bind(f.evidence()).await);
        }

        #[tokio::test]
        async fn v17_inside_the_window_binds() {
            let mut f = submitted_once().await;
            f.acknowledge("worker").expect("Submitted");
            f.age(4000);
            assert!(f.request("one"));
            assert!(f.bind(f.evidence()).await);
        }

        /// The `Reserve` is admitted inside the window and written late: what
        /// had passed since `Submitted` still counts in the writer.
        #[tokio::test]
        async fn v17_a_write_delayed_to_5000_ms_after_submitted_binds_nothing() {
            let mut f = submitted_once().await;
            f.acknowledge("worker").expect("Submitted");
            f.age(4000);
            assert!(f.request("one"), "admitted inside the window");
            tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
            assert!(!f.bind(f.evidence()).await);
            assert_eq!(
                f.discovery().await,
                vec![PeerDiscovery::Uncertain(f.r.clone())]
            );
        }

        #[tokio::test]
        async fn v17_each_wrong_or_late_case_binds_nothing() {
            for case in [
                "instance",
                "mirror",
                "key",
                "generation before Submitted",
                "generation before Reserve",
                "at 5000 ms",
                "link lost",
                "caller gone",
                "terminal hint",
                "mirror unknown",
                "evicted",
            ] {
                let mut f = submitted_once().await;
                let mut evidence = f.evidence();
                if case == "generation before Submitted" {
                    f.authority
                        .connect("w1", "controller", "worker", true)
                        .expect("relink");
                    f.authority.ready("w1");
                }
                if case == "instance" {
                    assert!(f.acknowledge("replacement").is_err());
                } else {
                    f.acknowledge("worker").expect("Submitted");
                }
                match case {
                    "mirror" | "key" => {
                        let ExecutionIdentity::PeerV2 {
                            worker_task_id,
                            execution_key,
                            ..
                        } = &mut evidence
                        else {
                            panic!("peer")
                        };
                        if case == "mirror" {
                            worker_task_id.push('x');
                        } else {
                            execution_key.push('x');
                        }
                        let request = f.reserve_request(evidence.clone());
                        assert!(f.authority.request(request, "n".into(), 0).is_err());
                    }
                    "generation before Reserve" => {
                        f.authority
                            .connect("w1", "controller", "worker", true)
                            .expect("relink");
                        f.authority.ready("w1");
                    }
                    "at 5000 ms" => f.age(5000),
                    "link lost" => f.authority.disconnect("w1"),
                    "caller gone" => {
                        assert!(f.request("one"));
                        f.authority.abandon("w1", "key", "one");
                    }
                    "terminal hint" => f.authority.revoke_running("w1", "key"),
                    "mirror unknown" => f.hint("unknown"),
                    "evicted" => f.authority.evict("w1", "controller", "key"),
                    _ => {}
                }
                if !matches!(case, "mirror" | "key" | "caller gone") {
                    assert!(!f.request("late"), "{case}");
                }
                assert!(!f.bind(evidence).await, "{case}");
                assert_eq!(
                    f.discovery().await,
                    vec![PeerDiscovery::Uncertain(f.r.clone())],
                    "{case}"
                );
            }
        }

        #[tokio::test]
        async fn v17_link_loss_or_a_committed_cancel_defeats_a_taken_proof() {
            let mut f = submitted_once().await;
            f.acknowledge("worker").expect("Submitted");
            assert!(f.request("one"));
            f.authority.disconnect("w1");
            assert!(!f.bind(f.evidence()).await);
            assert_eq!(
                f.discovery().await,
                vec![PeerDiscovery::Uncertain(f.r.clone())]
            );

            let mut f = submitted_once().await;
            f.acknowledge("worker").expect("Submitted");
            assert!(f.request("one"));
            f.cancel().await;
            assert!(!f.bind(f.evidence()).await);
            assert!(f.discovery().await.is_empty());
        }

        #[tokio::test]
        async fn v18_a_restart_before_the_bind_holds_the_row_uncertain() {
            for window in ["W0", "W1", "W2"] {
                let mut f = reserved().await;
                if window != "W0" {
                    f.authority.original_submit("w1", "key").expect("submit");
                }
                if window == "W2" {
                    f.acknowledge("worker").expect("Submitted");
                }
                let evidence = f.evidence();
                drop(f.authority);
                f.storage.close().await.expect("close");
                drop(f.storage);
                let (storage, authority) = open(&data(&f.temp));
                f.session = begin(&storage).await;
                (f.storage, f.authority) = (storage, authority);
                // Nothing may be sent again: there is no pin and no original.
                assert!(!f.authority.can_submit("w1", "key"), "{window}");
                assert!(
                    f.authority.original_submit("w1", "key").is_err(),
                    "{window}"
                );
                // A late `Submitted` names no original and allows nothing.
                f.acknowledge("worker").expect("ignored");
                assert!(!f.request("late"), "{window}");
                assert!(!f.bind(evidence).await, "{window}");
                assert_eq!(
                    f.discovery().await,
                    vec![PeerDiscovery::Uncertain(f.r.clone())],
                    "{window}"
                );
            }
        }
    }
}
