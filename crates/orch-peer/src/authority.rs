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
use std::{collections::BTreeMap, sync::Arc};
use tokio::sync::oneshot;

struct Original {
    controller: String,
    worker: String,
    binding: Option<ExecutionIdentity>,
    captured: bool,
}
type ObservationReply = Result<Option<Arc<RemoteOutcome>>>;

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
}
#[derive(Default)]
pub(crate) struct Authority {
    issuer: Option<Box<dyn PeerAuthority>>,
    next_generation: u64,
    generations: BTreeMap<String, u64>,
    links: BTreeMap<String, Live>,
    originals: BTreeMap<(String, String), Original>,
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
        self.generation(alias) == Some(generation) && self.response(alias, item)
    }
    pub(crate) fn disconnect(&mut self, alias: &str) {
        self.generations.remove(alias);
        if let Some(link) = self.links.remove(alias) {
            link.native.invalidate();
        }
    }
    pub(crate) fn revoke(&mut self, alias: &str, key: &str) {
        if let Some(link) = self.links.get_mut(alias) {
            link.native.invalidate_execution(key);
            link.pending.remove(key);
            link.delivered.remove(key);
        }
    }
    pub(crate) fn revoke_running(&mut self, alias: &str, key: &str) {
        if let Some(link) = self.links.get_mut(alias) {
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
            self.revoke(alias, key);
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
    pub(crate) fn evict(&mut self, alias: &str, key: &str) {
        self.revoke(alias, key);
        self.originals.remove(&(alias.into(), key.into()));
    }
    pub(crate) fn tracked(&self, alias: &str, key: &str) -> bool {
        self.originals.contains_key(&(alias.into(), key.into()))
    }
    pub(crate) fn original_submit(&mut self, alias: &str, key: &str) -> Result<()> {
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
        self.originals.insert(
            id,
            Original {
                controller: link.controller.clone(),
                worker: link.worker.clone(),
                binding: None,
                captured: true,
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
            .get(alias)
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
        original.binding = Some(binding);
        Ok(())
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
        let native = link
            .native
            .challenge(transition.clone())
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
        let Some(link) = self.links.get_mut(alias) else {
            return false;
        };
        let Some(observation) = &item.execution_observation else {
            // Unsolicited terminal hints cannot consume a pending Attach.
            if item.state != "finished" {
                link.native.invalidate_execution(&item.exec_key);
                link.pending.remove(&item.exec_key);
                link.delivered.remove(&item.exec_key);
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
}
