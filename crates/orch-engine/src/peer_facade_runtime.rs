//! Runtime-owned native peer phases; transport never owns SQLite arbitration.
//!
//! All admitted phases outlive their waiting caller. Streams remain with this
//! owner until durable settlement; Unknown is never permission to resubmit.
use crate::{
    container::{
        finish_spool::port::{DecisionContext, FinishRecord, RetryObservation},
        restart_authority::Authority,
    },
    orchestrator::lifecycle_v2::evaluate_finish,
};
use futures::StreamExt;
use orch_core::{
    remote::{
        RemoteBridge, RemoteExecuteHandle, RemoteExecutionAuthority, RemoteOutcome, RemoteRecovery,
        RemoteRunEvent, RemoteSubmit,
    },
    store::{
        Caller, Lane, Storage, StorageExt, StoreError,
        leases::{Lease, restart::*},
    },
};
use orch_domain::{RunStatus, SchedulingConfig, TaskStatus};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio::{sync::oneshot, task::JoinSet};

type Result<T> = std::result::Result<T, Error>;
pub(crate) type PhaseCompletion = Arc<Result<Phase>>;
pub(crate) type JoinedPhase = std::result::Result<PhaseCompletion, Arc<tokio::task::JoinError>>;
#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Transport(#[from] orch_core::Error),
    #[error("native peer runtime is not ready or is stopping")]
    Stopped,
    #[error("native peer stream or original association differs")]
    Association,
    #[error("native peer outcome is not settled")]
    Unknown,
}
#[derive(Debug)]
pub(crate) enum Phase {
    Submitted,
    Existing,
    Bound,
    CancellationPending,
    Settled,
    AlreadyClosed,
}
pub(crate) struct Job(oneshot::Receiver<Arc<Result<Phase>>>);
impl Job {
    pub(crate) async fn wait(self) -> Result<Arc<Result<Phase>>> {
        self.0.await.map_err(|_| Error::Stopped)
    }
}
struct Stream {
    handle: RemoteExecuteHandle,
    terminal_hint: bool,
}
type RetainedStream = Arc<tokio::sync::Mutex<Stream>>;
struct Transport {
    bridge: Arc<dyn RemoteBridge>,
    authority: Arc<dyn RemoteExecutionAuthority>,
}
struct Work {
    stopped: bool,
    transport: Option<Arc<Transport>>,
    tasks: JoinSet<Arc<Result<Phase>>>,
    completed: Vec<JoinedPhase>,
}
#[allow(
    dead_code,
    reason = "inactive native phases require exact-head admission before executable wiring"
)]
pub(crate) struct PeerRuns {
    storage: Arc<dyn Storage>,
    caller: Caller,
    authority: Arc<Authority>,
    issuer: Mutex<Option<Box<dyn PeerAuthority>>>,
    discovery: Mutex<Option<Vec<PeerDiscovery>>>,
    prepare_gate: tokio::sync::Mutex<()>,
    attempted: Mutex<BTreeMap<(String, String), PeerReservation>>,
    streams: Mutex<BTreeMap<(String, String), RetainedStream>>,
    work: Mutex<Work>,
    shutdown_gate: tokio::sync::Mutex<()>,
}
#[allow(
    dead_code,
    reason = "inactive native phases require exact-head admission before executable wiring"
)]
impl PeerRuns {
    pub(crate) async fn new(
        caller: Caller,
        authority: Arc<Authority>,
        issuer: Box<dyn PeerAuthority>,
    ) -> Result<Self> {
        let storage = authority.storage(&caller)?;
        authority.sample()?;
        // Only concrete assembly supplies the issuer, from this authority's
        // held storage and the same acquired DataDir. No network call occurs.
        Ok(Self {
            storage,
            caller,
            authority,
            issuer: Mutex::new(Some(issuer)),
            discovery: Mutex::new(None),
            prepare_gate: tokio::sync::Mutex::new(()),
            attempted: Mutex::new(BTreeMap::new()),
            streams: Mutex::new(BTreeMap::new()),
            shutdown_gate: tokio::sync::Mutex::new(()),
            work: Mutex::new(Work {
                stopped: false,
                transport: None,
                tasks: JoinSet::new(),
                completed: Vec::new(),
            }),
        })
    }
    pub(crate) fn take_issuer(&self) -> Result<Box<dyn PeerAuthority>> {
        let work = self.work.lock().unwrap_or_else(|e| e.into_inner());
        if work.stopped {
            return Err(Error::Stopped);
        }
        self.issuer
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .ok_or(Error::Stopped)
    }
    /// Complete discovery occurs during explicit transport preparation, after
    /// local startup replay. Incomplete peer recovery refuses transport before
    /// dialing; it must not erase the local blocked/remaining-work report.
    pub(crate) async fn prepare(&self) -> Result<Vec<RemoteRecovery>> {
        let _prepare = self.prepare_gate.lock().await;
        self.authority.sample()?;
        let existing = self
            .discovery
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let discovery = match existing {
            Some(discovery) => discovery,
            None => {
                let discovery = self
                    .storage
                    .read(self.caller.clone())
                    .await?
                    .read_peer_discovery()
                    .await?;
                *self.discovery.lock().unwrap_or_else(|e| e.into_inner()) = Some(discovery.clone());
                discovery
            }
        };
        Ok(discovery
            .iter()
            .map(|row| match row {
                PeerDiscovery::Bound(binding) => RemoteRecovery::Bound(binding.evidence.clone()),
                PeerDiscovery::Uncertain(r) => RemoteRecovery::Uncertain {
                    alias: r.alias.clone(),
                    exec_key: r.execution_key.clone(),
                },
            })
            .collect())
    }
    /// Install once before transport starts; every recovered stream is retained
    /// in the complete discovery order. Failure leaves admission closed.
    pub(crate) fn install(
        &self,
        bridge: Arc<dyn RemoteBridge>,
        authority: Arc<dyn RemoteExecutionAuthority>,
        recovered: Vec<RemoteExecuteHandle>,
    ) -> Result<()> {
        let mut work = self.work.lock().unwrap_or_else(|e| e.into_inner());
        let discovery = self.discovery.lock().unwrap_or_else(|e| e.into_inner());
        let discovery = discovery.as_ref().ok_or(Error::Stopped)?;
        if work.stopped || work.transport.is_some() || recovered.len() != discovery.len() {
            return Err(Error::Association);
        }
        let mut streams = BTreeMap::new();
        for (row, handle) in discovery.iter().zip(recovered) {
            if handle.pid != 0 {
                return Err(Error::Association);
            }
            let key = match row {
                PeerDiscovery::Bound(RestartBinding {
                    evidence:
                        ExecutionIdentity::PeerV2 {
                            alias,
                            execution_key,
                            ..
                        },
                    ..
                }) => (alias.clone(), execution_key.clone()),
                PeerDiscovery::Uncertain(r) => (r.alias.clone(), r.execution_key.clone()),
                _ => return Err(Error::Association),
            };
            if streams
                .insert(
                    key,
                    Arc::new(tokio::sync::Mutex::new(Stream {
                        handle,
                        terminal_hint: false,
                    })),
                )
                .is_some()
            {
                return Err(Error::Association);
            }
        }
        *self.streams.lock().unwrap_or_else(|e| e.into_inner()) = streams;
        work.transport = Some(Arc::new(Transport { bridge, authority }));
        Ok(())
    }
    pub(crate) fn reservation(
        &self,
        lease: Lease,
        request: &RemoteSubmit,
        controller: &str,
    ) -> Result<PeerReservation> {
        let reservation = PeerReservation {
            lease,
            session: self.authority.session.sequence,
            controller_id: controller.into(),
            alias: request.alias.clone(),
            execution_key: request.exec_key.clone(),
        };
        if !reservation.valid() {
            return Err(Error::Association);
        }
        Ok(reservation)
    }
    fn phase(
        self: &Arc<Self>,
        run: impl FnOnce(
            Arc<Self>,
            Arc<Transport>,
        ) -> futures::future::BoxFuture<'static, Result<Phase>>,
    ) -> Result<Job> {
        let mut work = self.work.lock().unwrap_or_else(|e| e.into_inner());
        if work.stopped {
            return Err(Error::Stopped);
        }
        let transport = work.transport.clone().ok_or(Error::Stopped)?;
        let future = run(self.clone(), transport);
        let (sender, receiver) = oneshot::channel();
        work.tasks.spawn(async move {
            let result = Arc::new(future.await);
            let _ = sender.send(result.clone());
            result
        });
        Ok(Job(receiver))
    }
    /// Only the original known-committed Created result permits one enqueue.
    /// A dropped caller retains this entire phase and its returned stream.
    pub(crate) fn submit(
        self: &Arc<Self>,
        reservation: PeerReservation,
        request: RemoteSubmit,
    ) -> Result<Job> {
        if reservation.alias != request.alias || reservation.execution_key != request.exec_key {
            return Err(Error::Association);
        }
        let first = {
            let mut attempted = self.attempted.lock().unwrap_or_else(|e| e.into_inner());
            let key = (reservation.alias.clone(), reservation.execution_key.clone());
            match attempted.get(&key) {
                Some(original) if original != &reservation => return Err(Error::Association),
                Some(_) => false,
                None => {
                    attempted.insert(key, reservation.clone());
                    true
                }
            }
        };
        self.phase(move |owner, transport| {
            Box::pin(async move {
                if !first {
                    return Ok(Phase::Existing);
                }
                owner.authority.sample()?;
                let session = owner.authority.session.clone();
                let copy = reservation.clone();
                let outcome = owner
                    .storage
                    .transaction(owner.caller.clone(), Lane::Entities, move |u| {
                        u.reserve_peer(&session, &copy)
                    })
                    .await?;
                if outcome == ReservationOutcome::Existing {
                    return Ok(Phase::Existing);
                }
                let handle = transport.authority.submit_original(request)?;
                if handle.pid != 0 {
                    return Err(Error::Association);
                }
                let key = (reservation.alias, reservation.execution_key);
                let mut streams = owner.streams.lock().unwrap_or_else(|e| e.into_inner());
                if streams.contains_key(&key) {
                    return Err(Error::Association);
                }
                streams.insert(
                    key,
                    Arc::new(tokio::sync::Mutex::new(Stream {
                        handle,
                        terminal_hint: false,
                    })),
                );
                Ok(Phase::Submitted)
            })
        })
    }
    /// Original correlation and live custody are separate: observe outside the
    /// writer, then consume the opaque challenge in the exact fenced mutation.
    pub(crate) fn bind(self: &Arc<Self>, reservation: PeerReservation) -> Result<Job> {
        self.phase(move |owner, transport| Box::pin(async move {
            owner.authority.sample()?;
            let evidence=transport.authority.original_binding(&reservation.alias,&reservation.execution_key)?;
            if !matches!(&evidence,ExecutionIdentity::PeerV2 {controller_id,alias,execution_key,..} if controller_id==&reservation.controller_id && alias==&reservation.alias && execution_key==&reservation.execution_key) {return Err(Error::Association);}
            let session=owner.authority.session.clone();
            transport.authority.observe(PeerTransition {project:owner.caller.project.clone(),current:session.clone(),prior:None,lease:reservation.lease.clone(),evidence:evidence.clone(),action:PeerAction::Reserve}).await?;
            owner.storage.transaction(owner.caller.clone(),Lane::Entities,move |u|u.bind_peer(&session,&reservation,&evidence)).await?;
            Ok(Phase::Bound)
        }))
    }
    /// Queuing cancellation never releases or settles an execution. Keep the
    /// original stream until the worker supplies an actual terminal outcome.
    pub(crate) fn cancel(self: &Arc<Self>, alias: String, key: String) -> Result<Job> {
        self.stream(&alias, &key)?;
        self.phase(move |_owner, transport| {
            Box::pin(async move {
                transport.bridge.cancel(&alias, &key).await?;
                Ok(Phase::CancellationPending)
            })
        })
    }
    fn stream(&self, alias: &str, key: &str) -> Result<Arc<tokio::sync::Mutex<Stream>>> {
        self.streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(alias.into(), key.into()))
            .cloned()
            .ok_or(Error::Association)
    }
    pub(crate) async fn next(&self, alias: &str, key: &str) -> Result<Option<RemoteRunEvent>> {
        let stream = self.stream(alias, key)?;
        let mut stream = stream.lock().await;
        let event = stream.handle.events.next().await;
        match &event {
            Some(event) if event.is_terminal_hint() => stream.terminal_hint = true,
            Some(RemoteRunEvent::Unknown) | None => stream.terminal_hint = false,
            _ => {}
        }
        Ok(event)
    }

    /// A known Closed readback is sufficient for acknowledgement. For every
    /// held execution the worker's hint only prompts a fresh terminal Attach.
    pub(crate) fn settle(
        self: &Arc<Self>,
        reservation: PeerReservation,
        record: FinishRecord,
        scheduling: &SchedulingConfig,
    ) -> Result<Job> {
        if record.project != self.caller.project
            || record.run != reservation.lease.run
            || record.task != reservation.lease.task
            || record.agent != reservation.lease.agent
            || record.lineage != reservation.lease.lineage
            || record.epoch != reservation.lease.epoch
        {
            return Err(Error::Association);
        }
        let scheduling = scheduling.clone();
        self.phase(move |owner, transport| {
            Box::pin(async move {
                let (phase, closure) = owner
                    .finish_terminal(&transport, &reservation, record, &scheduling)
                    .await?;
                owner.evict(closure.reservation());
                if let Err(error) = transport.authority.acknowledge_closed(&closure) {
                    tracing::debug!(%error, "Peer closure acknowledgement deferred");
                }
                Ok(phase)
            })
        })
    }

    async fn finish_terminal(
        &self,
        transport: &Transport,
        reservation: &PeerReservation,
        mut record: FinishRecord,
        scheduling: &SchedulingConfig,
    ) -> Result<(Phase, KnownPeerClosure)> {
        self.authority.sample()?;
        let current = self.authority.session.clone();
        if let Some(closure) =
            KnownPeerClosure::read(self.storage.as_ref(), self.caller.clone(), reservation).await?
        {
            return Ok((Phase::AlreadyClosed, closure));
        }
        let stream = self.stream(&reservation.alias, &reservation.execution_key)?;
        if !stream.lock().await.terminal_hint {
            return Err(Error::Unknown);
        }
        let evidence = transport
            .authority
            .original_binding(&reservation.alias, &reservation.execution_key)?;
        if !matches!(&evidence, ExecutionIdentity::PeerV2 { controller_id, alias, execution_key, .. }
            if controller_id == &reservation.controller_id && alias == &reservation.alias
                && execution_key == &reservation.execution_key)
        {
            return Err(Error::Association);
        }
        let outcome = transport
            .authority
            .observe_terminal(PeerTransition {
                project: self.caller.project.clone(),
                current: current.clone(),
                prior: None,
                lease: reservation.lease.clone(),
                evidence: evidence.clone(),
                action: PeerAction::Terminal,
            })
            .await?;
        apply_terminal_outcome(&mut record, &outcome, scheduling)?;
        let (closure, close) = KnownPeerClosure::commit(
            self.storage.as_ref(),
            self.caller.clone(),
            reservation.clone(),
            move |unit, reservation| {
                let finish = evaluate_finish(unit, &record)?;
                let close = unit.close_peer_terminal(
                    &current,
                    reservation,
                    &evidence,
                    &outcome,
                    &finish,
                    record.policy.now_ms,
                )?;
                if matches!(close, ReservationClose::Settled(_)) {
                    for (after, dropped) in record.event_gaps {
                        unit.record_event_gap(&record.run, after, dropped)?;
                    }
                }
                Ok(close)
            },
        )
        .await?;
        let phase = match close {
            ReservationClose::Settled(_) => Phase::Settled,
            ReservationClose::AlreadyClosed => Phase::AlreadyClosed,
        };
        Ok((phase, closure))
    }

    pub(crate) fn evict(&self, reservation: &PeerReservation) {
        let key = (reservation.alias.clone(), reservation.execution_key.clone());
        self.streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&key);
        self.attempted
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&key);
        if let Some(discovery) = self
            .discovery
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_mut()
        {
            discovery.retain(|row| match row {
                PeerDiscovery::Bound(binding) => !matches!(&binding.evidence,
                    ExecutionIdentity::PeerV2 { alias, execution_key, .. } if alias == &key.0 && execution_key == &key.1),
                PeerDiscovery::Uncertain(held) => held.alias != key.0 || held.execution_key != key.1,
            });
        }
    }
    /// Called after external calls/collectors are quiesced, before releasing
    /// storage. Every admitted phase is joined, including lost caller results.
    /// Joined work keeps the installed transport; once every phase has ended
    /// the runtime drops its hold on it. Otherwise the transport's facade
    /// reaches this runtime and its storage again, and the data directory stays
    /// locked until the process exits.
    pub(crate) async fn shutdown(&self) -> Vec<JoinedPhase> {
        let _shutdown = self.shutdown_gate.lock().await;
        self.work.lock().unwrap_or_else(|e| e.into_inner()).stopped = true;
        // Retain under the same lock that removes each task. Neither a dropped
        // drain nor an outer shutdown await may discard the sole typed result.
        // Each caller receives a snapshot; repeated/concurrent drains therefore
        // report the same failures, including the original non-Clone JoinError.
        let (completed, transport) = std::future::poll_fn(|cx| {
            let mut work = self.work.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                match work.tasks.poll_join_next(cx) {
                    std::task::Poll::Ready(Some(result)) => {
                        work.completed.push(result.map_err(Arc::new));
                    }
                    std::task::Poll::Ready(None) => {
                        // Admission is closed, so nothing can take it again.
                        // Retained streams only hold receivers, not the hub.
                        return std::task::Poll::Ready((
                            work.completed.clone(),
                            work.transport.take(),
                        ));
                    }
                    std::task::Poll::Pending => return std::task::Poll::Pending,
                }
            }
        })
        .await;
        // Dropped outside the lock: releasing the last hub reference runs
        // arbitrary teardown.
        drop(transport);
        completed
    }
    /// The owner is being dropped without an explicit shutdown. Closes
    /// admission, aborts every pending phase and gives up the installed
    /// transport, whose hub reaches this runtime and its storage again.
    /// Aborted phases produce no typed result; only [`Self::shutdown`] reports
    /// outcomes. Harmless after an orderly shutdown, which already did all of
    /// it.
    pub(crate) fn abandon(&self) {
        let transport = {
            let mut work = self.work.lock().unwrap_or_else(|e| e.into_inner());
            work.stopped = true;
            work.tasks.abort_all();
            work.transport.take()
        };
        // Dropped outside the lock: releasing the last hub reference runs
        // arbitrary teardown.
        drop(transport);
    }
}

fn apply_terminal_outcome(
    record: &mut FinishRecord,
    outcome: &RemoteOutcome,
    scheduling: &SchedulingConfig,
) -> Result<()> {
    let policy = &mut record.policy;
    let (run, result) = outcome.finish_fields(orch_core::clock::iso_from_epoch_ms(policy.now_ms));
    let changed_status = record.outcome.status != run.status;
    record.outcome = run;
    record.result = result.map(|result| result.summary);

    if outcome.requires_review() {
        policy.completion_override = Some(TaskStatus::Review);
        policy.decision = Some(DecisionContext::ExplicitOverride);
        policy.remove_workspace = false;
    } else if changed_status {
        // Criteria, overrides and workspace effects captured for a different
        // terminal status cannot decide this finish.
        policy.completion_override = None;
        policy.decision = Some(DecisionContext::Ordinary);
        policy.remove_workspace = false;
    }
    if record.outcome.status != RunStatus::Failed || policy.attempt >= policy.max_attempts {
        policy.retry = None;
    } else if changed_status || policy.retry.is_none() {
        let base = scheduling.retry_base_delay_ms;
        let max = scheduling.retry_max_delay_ms;
        let delay = orch_domain::calculate_retry_delay(policy.attempt, base, max);
        let next_attempt = policy
            .attempt
            .checked_add(1)
            .ok_or(StoreError::CounterExhausted)?;
        let due_at_ms = policy
            .now_ms
            .checked_add(i64::try_from(delay).map_err(|_| StoreError::CounterExhausted)?)
            .ok_or(StoreError::CounterExhausted)?;
        policy.retry = Some(RetryObservation {
            next_attempt,
            base_delay_ms: base,
            max_delay_ms: max,
            sampled_delay_ms: delay,
            due_at_ms,
        });
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    pub(crate) fn admit(
        owner: &Arc<PeerRuns>,
        future: impl std::future::Future<Output = Result<Phase>> + Send + 'static,
    ) -> Job {
        owner.phase(move |_, _| Box::pin(future)).unwrap()
    }
    pub(crate) fn pending(owner: &PeerRuns) -> usize {
        owner.work.lock().unwrap().tasks.len()
    }
}
