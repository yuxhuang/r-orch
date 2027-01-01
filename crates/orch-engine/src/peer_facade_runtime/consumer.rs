//! Controller-side consumption of original and recovered native executions.
use super::*;
use crate::{
    container::finish_spool::port::{CriteriaObservation, CriteriaState, FinishPolicy},
    orchestrator::lifecycle_v2::outbound::RemoteReads,
    run_events::RunEventSequence,
};
use orch_core::{
    adapter::AgentEvent,
    clock::Clock,
    store::{Entity, EntityKind, ReadSnapshot, finish::RunOutcome},
};
use orch_domain::{ApprovalPolicy, RemotePhase, RunEvent, Task};

pub(super) struct Recovered {
    reservation: PeerReservation,
    pub(super) binding: RestartBinding,
    task: Box<Task>,
    running: bool,
    pub(super) cursor: u64,
}

impl Recovered {
    pub(super) async fn read(
        view: &dyn ReadSnapshot,
        binding: &RestartBinding,
    ) -> Result<Option<Self>> {
        let ExecutionIdentity::PeerV2 {
            controller_id,
            alias,
            execution_key,
            ..
        } = &binding.evidence
        else {
            return Err(Error::Association);
        };
        let Some(row) = view.read_peer_reservation(alias, execution_key).await? else {
            // A legacy binding still belongs in Sync. It has no reservation
            // with which to authorize native progress or settlement.
            return Ok(None);
        };
        let original = row.reservation;
        let lease = &binding.lease;
        if row.state != PeerReservationState::Bound
            || original.controller_id != *controller_id
            || original.alias != *alias
            || original.execution_key != *execution_key
            || !binding.evidence.valid_peer_v2()
            || !same_attempt(&original.lease, lease)
            || view.read_lease(&lease.task).await?.as_ref() != Some(lease)
        {
            return Err(Error::Association);
        }
        let Some(Record {
            entity: Entity::Task(task),
            ..
        }) = view.get(EntityKind::Task, &lease.task).await?
        else {
            return Err(StoreError::StaleEpoch.into());
        };
        let Some(Record {
            entity: Entity::Run(run),
            ..
        }) = view.get(EntityKind::Run, &lease.run).await?
        else {
            return Err(StoreError::StaleEpoch.into());
        };
        if run.task_id != lease.task
            || run.agent_id != lease.agent
            || run.attempt != task.attempts
            || !matches!(run.status, RunStatus::Preparing | RunStatus::Running)
        {
            return Err(StoreError::StaleEpoch.into());
        }
        // Startup recovery folds events-at-stop into the durable gap rows
        // before peer discovery can run. Read that high in this snapshot too.
        let events = RunEventSequence::restart(view, &lease.run, 0).await?;
        Ok(Some(Self {
            reservation: original,
            binding: binding.clone(),
            task,
            running: run.status == RunStatus::Running,
            cursor: events.last(),
        }))
    }
}

#[derive(Clone)]
pub(crate) struct RecoveryPolicy {
    clock: Arc<dyn Clock>,
    scheduling: SchedulingConfig,
    remote: Arc<dyn RemoteReads>,
}

impl RecoveryPolicy {
    pub(crate) fn new(
        clock: Arc<dyn Clock>,
        scheduling: SchedulingConfig,
        remote: Arc<dyn RemoteReads>,
    ) -> Self {
        Self {
            clock,
            scheduling,
            remote,
        }
    }

    async fn approval(&self, recovered: &Recovered) -> Option<ApprovalPolicy> {
        let ExecutionIdentity::PeerV2 { session, .. } = &recovered.binding.evidence else {
            return None;
        };
        let (worker, _) = session.split_once(':')?;
        let agents = self.remote.observe().await.ok()?;
        agents.into_iter().find_map(|(agent, instance)| {
            (agent.id == recovered.reservation.lease.agent && instance.as_deref() == Some(worker))
                .then_some(agent.config.approval_policy)
                .flatten()
        })
    }
}

fn same_attempt(original: &Lease, live: &Lease) -> bool {
    *original
        == Lease {
            expires_at: original.expires_at,
            ..live.clone()
        }
}

pub(crate) struct Consumer {
    clock: Arc<dyn Clock>,
    scheduling: SchedulingConfig,
    auto_approve: bool,
    allow_task_auto: bool,
}

impl Consumer {
    pub(crate) fn new(
        clock: Arc<dyn Clock>,
        scheduling: SchedulingConfig,
        auto_approve: bool,
    ) -> Self {
        Self {
            clock,
            scheduling,
            auto_approve,
            allow_task_auto: true,
        }
    }

    fn finish_record(&self, project: &str, lease: &Lease, task: &Task) -> FinishRecord {
        let now_ms = self.clock.now_ms();
        let auto = (self.auto_approve || (self.allow_task_auto && task.is_autonomous()))
            && task
                .review_criteria
                .as_deref()
                .unwrap_or_default()
                .is_empty();
        // evaluate_finish checks the owner's preapproval in the closing
        // writer. A worker's policy alone cannot approve a controller task.
        let decision = if auto {
            DecisionContext::Auto {
                configuration: vec![],
                observation: CriteriaObservation {
                    state: CriteriaState::Observed,
                    results: vec![],
                },
            }
        } else {
            DecisionContext::Ordinary
        };
        FinishRecord {
            project: project.into(),
            run: lease.run.clone(),
            task: lease.task.clone(),
            agent: lease.agent.clone(),
            lineage: lease.lineage.clone(),
            epoch: lease.epoch,
            // settle_stream replaces these defaults with the challenged
            // outcome and evaluates the finish inside the fenced writer.
            outcome: RunOutcome {
                status: RunStatus::Succeeded,
                finished_at: orch_core::clock::iso_from_epoch_ms(now_ms),
                error: None,
                error_kind: None,
                tokens: None,
            },
            result: None,
            usage: Default::default(),
            last_event_number: None,
            event_gaps: vec![],
            policy: FinishPolicy {
                decision: Some(decision),
                attempt: task.attempts,
                max_attempts: task.max_attempts,
                task_autonomous: task.is_autonomous(),
                remote_controlled: false,
                approval_policy: auto.then_some(ApprovalPolicy::Auto),
                completion_override: None,
                local_accounting: false,
                runtime_ms: 0,
                remove_workspace: false,
                now_ms,
                retry: None,
            },
        }
    }
}

impl PeerRuns {
    /// Reserve the reader under the same admission lock as the claim.
    /// Stop cancels reads after handoff. Until then the claim owns the
    /// sender, and dropping it ends the reader without touching a stream.
    pub(super) fn attach_consumer(
        self: &Arc<Self>,
        transport: Arc<Transport>,
        tasks: &mut JoinSet<PhaseCompletion>,
        consumer: Consumer,
    ) -> oneshot::Sender<(PeerReservation, Record)> {
        let (send, recv) = oneshot::channel::<(PeerReservation, Record)>();
        let owner = self.clone();
        tasks.spawn(async move {
            let Ok((
                reservation,
                Record {
                    entity: Entity::Task(task),
                    ..
                },
            )) = recv.await
            else {
                return Arc::new(Ok(Phase::ConsumerEnded));
            };
            owner
                .run_consumer(&transport, reservation, task, consumer, None)
                .await
        });
        send
    }

    pub(super) fn attach_recovered(
        self: &Arc<Self>,
        transport: Arc<Transport>,
        tasks: &mut JoinSet<PhaseCompletion>,
        recovered: Arc<Recovered>,
        policy: RecoveryPolicy,
    ) {
        let owner = self.clone();
        tasks.spawn(async move {
            let approval = tokio::select! {
                biased;
                () = owner.stop_consumers.cancelled() => return Arc::new(Ok(Phase::ConsumerEnded)),
                approval = policy.approval(&recovered) => approval,
            };
            let consumer = Consumer {
                clock: policy.clock,
                scheduling: policy.scheduling,
                auto_approve: approval == Some(ApprovalPolicy::Auto),
                allow_task_auto: approval.is_some(),
            };
            owner
                .run_consumer(
                    &transport,
                    recovered.reservation.clone(),
                    recovered.task.clone(),
                    consumer,
                    Some(&recovered),
                )
                .await
        });
    }

    async fn run_consumer(
        &self,
        transport: &Transport,
        reservation: PeerReservation,
        task: Box<Task>,
        consumer: Consumer,
        recovered: Option<&Recovered>,
    ) -> PhaseCompletion {
        let run = reservation.lease.run.clone();
        let result = self
            .consume(transport, reservation, task, consumer, recovered)
            .await;
        if let Err(error) = &result {
            // Failed persistence leaves custody held. Let Stop account
            // for this consumer without taking any further outcomes.
            tracing::warn!(%run, %error, "Native peer consumer retained custody");
            #[cfg(test)]
            self.consumer_failed.notify_one();
            self.stop_consumers.cancelled().await;
        }
        Arc::new(result.map(|_| Phase::ConsumerEnded))
    }

    async fn consume(
        &self,
        transport: &Transport,
        reservation: PeerReservation,
        task: Box<Task>,
        consumer: Consumer,
        recovered: Option<&Recovered>,
    ) -> Result<Phase> {
        let lease = &reservation.lease;
        let mut bound = recovered.is_some();
        let mut running = recovered.is_some_and(|state| state.running);
        let recovered_binding = recovered.map(|state| &state.binding);
        let mut events = EventCursor {
            high: recovered.map_or(0, |state| state.cursor),
            conflicts: 0,
            hinted: false,
            attempt: task.attempts,
            recovered: recovered_binding,
            same_event: transport.same_event,
        };
        loop {
            let event = tokio::select! {
                biased;
                _ = self.stop_consumers.cancelled() => return Ok(Phase::ConsumerEnded),
                event = self.next(&reservation.alias, &reservation.execution_key) => event,
            };
            let event = match event {
                Ok(Some(event)) => event,
                // A concurrent exact close may retire the stream first.
                Ok(None) | Err(Error::Association) => {
                    return Ok(self
                        .retire_closed(transport, &reservation, task.attempts)
                        .await?
                        .unwrap_or(Phase::ConsumerEnded));
                }
                Err(error) => return Err(error),
            };
            match event {
                RemoteRunEvent::Phase(phase)
                    if matches!(phase.phase, RemotePhase::Queued | RemotePhase::Running) =>
                {
                    if !bound {
                        match self.bind_original(transport, &reservation).await {
                            Ok(()) => bound = true,
                            // Finished may have arrived before the request or
                            // revoked Reserve while the writer was queued.
                            // Keep reading: only the terminal challenge can close.
                            Err(Error::Transport(_) | Error::Store(StoreError::StaleEpoch)) => {}
                            Err(error) => return Err(error),
                        }
                    }
                    if bound && !running && phase.phase == RemotePhase::Running {
                        let Ok(evidence) =
                            progress_origin(transport, &reservation, recovered_binding)
                        else {
                            continue;
                        };
                        if !matches!(&evidence, ExecutionIdentity::PeerV2 { worker_task_id, .. }
                            if phase.worker_task_id.as_ref() == Some(worker_task_id))
                        {
                            continue;
                        }
                        match self
                            .publish_running(
                                &reservation,
                                task.attempts,
                                evidence,
                                recovered_binding.cloned(),
                            )
                            .await
                        {
                            Ok(()) => running = true,
                            Err(Error::Store(StoreError::StaleEpoch)) => {
                                if let Some(phase) = self
                                    .retire_closed(transport, &reservation, task.attempts)
                                    .await?
                                {
                                    return Ok(phase);
                                }
                            }
                            Err(error) => return Err(error),
                        }
                    }
                }
                event if event.is_terminal_hint() => {
                    let record = consumer.finish_record(&self.caller.project, lease, &task);
                    // A replay longer than one budget refuses the proof once
                    // per chunk, and each refusal stores its chunk. Keep
                    // challenging while the cursor advances, and reprove once
                    // when it does not. The link bounds readiness and
                    // confirmation together. A subsequent hint can still start
                    // a fresh observation, also when the drain took it off the
                    // stream before this loop gave up.
                    let mut stalled = false;
                    loop {
                        let before = events.high;
                        // An attempt can fail before it reaches the drain, so
                        // no earlier hint may carry into it.
                        events.hinted = false;
                        match self
                            .settle_stream(
                                transport,
                                &reservation,
                                record.clone(),
                                &consumer.scheduling,
                                Some(&mut events),
                            )
                            .await
                        {
                            Err(error @ Error::Store(StoreError::StaleEpoch)) => {
                                // Reprove a revoked challenge only while the
                                // exact reservation remains open.
                                if KnownPeerClosure::read(
                                    self.storage.as_ref(),
                                    self.caller.clone(),
                                    &reservation,
                                )
                                .await?
                                .is_some()
                                {
                                    return Err(error);
                                }
                            }
                            Err(Error::Association) => {
                                if let Some(phase) = self
                                    .retire_closed(transport, &reservation, task.attempts)
                                    .await?
                                {
                                    return Ok(phase);
                                }
                                return Err(Error::Association);
                            }
                            Err(Error::Transport(_)) if !self.stop_consumers.is_cancelled() => {}
                            Err(Error::Transport(_) | Error::Unknown) => break,
                            result => return result,
                        }
                        let advanced = events.high > before;
                        if self.stop_consumers.is_cancelled() {
                            break;
                        }
                        // The worker sends no second copy of a drained hint, so
                        // it restarts the budget on either refusal.
                        let hinted = std::mem::take(&mut events.hinted);
                        if !advanced && stalled && !hinted {
                            break;
                        }
                        stalled = !advanced && !hinted;
                    }
                }
                RemoteRunEvent::Numbered { seq, event } => {
                    let Ok(evidence) = progress_origin(transport, &reservation, recovered_binding)
                    else {
                        continue;
                    };
                    let advances = seq > events.high;
                    match events
                        .append(self, &reservation, &evidence, seq, event)
                        .await
                    {
                        Ok(()) => {}
                        Err(StoreError::StaleEpoch) if advances => {
                            if self.owner_cancelled(&reservation, task.attempts).await? {
                                // The owner retires the stream before queuing
                                // Cancel. A second acknowledgement can erase it.
                                return Ok(Phase::ConsumerEnded);
                            }
                            // The event did not reach storage. This consumer
                            // cannot settle from a cursor with uncertain custody.
                            return Err(StoreError::StaleEpoch.into());
                        }
                        Err(error) => return Err(error.into()),
                    }
                }
                _ => {}
            }
        }
    }

    pub(super) async fn owner_cancelled(
        &self,
        reservation: &PeerReservation,
        attempt: u32,
    ) -> Result<bool> {
        let lease = &reservation.lease;
        let view = self.storage.read(self.caller.clone()).await?;
        if !view
            .read_peer_reservation(&reservation.alias, &reservation.execution_key)
            .await?
            .is_some_and(|row| {
                row.reservation == *reservation && row.state == PeerReservationState::Closed
            })
            || view.read_lease(&lease.task).await?.is_some()
        {
            return Ok(false);
        }
        Ok(matches!(
            view.get(EntityKind::Run, &lease.run).await?,
            Some(Record { entity: Entity::Run(run), .. })
                if run.id == lease.run && run.task_id == lease.task && run.agent_id == lease.agent
                    && run.attempt == attempt && run.status == RunStatus::Cancelled
                    && run.error.as_deref() == Some("Remote run cancelled by owner; outcome unknown")
        ))
    }

    async fn retire_closed(
        &self,
        transport: &Transport,
        reservation: &PeerReservation,
        attempt: u32,
    ) -> Result<Option<Phase>> {
        match KnownPeerClosure::read(self.storage.as_ref(), self.caller.clone(), reservation).await
        {
            Ok(Some(closure)) => {
                // Owner eviction can wake a pending read with EOF after
                // Cancel is queued. Leave that closure to the owner path.
                if self.owner_cancelled(reservation, attempt).await? {
                    return Ok(Some(Phase::ConsumerEnded));
                }
                self.acknowledge_closure(transport, &closure);
                Ok(Some(Phase::AlreadyClosed))
            }
            Ok(None) | Err(StoreError::StaleEpoch) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    async fn publish_running(
        &self,
        reservation: &PeerReservation,
        attempt: u32,
        evidence: ExecutionIdentity,
        binding: Option<RestartBinding>,
    ) -> Result<()> {
        self.authority.sample()?;
        let session = self.authority.session.clone();
        let reservation = reservation.clone();
        self.storage
            .transaction(self.caller.clone(), Lane::Entities, move |unit| {
                let Record {
                    entity: Entity::Run(mut run),
                    revision,
                    ..
                } = progress_run(
                    unit,
                    &session,
                    &reservation,
                    attempt,
                    &evidence,
                    binding.as_ref(),
                    true,
                )?
                else {
                    return Err(StoreError::StaleEpoch);
                };
                run.status = RunStatus::Running;
                unit.update(Entity::Run(run), revision)?;
                Ok(())
            })
            .await?;
        Ok(())
    }
}

pub(super) struct EventCursor<'a> {
    high: u64,
    conflicts: u64,
    /// A drain took a terminal hint that the retry loop has not used yet.
    hinted: bool,
    attempt: u32,
    recovered: Option<&'a RestartBinding>,
    same_event: fn(SequencedEvent, &SequencedEvent) -> bool,
}

impl EventCursor<'_> {
    pub(super) fn recovered_evidence(&self) -> Option<&ExecutionIdentity> {
        self.recovered.map(|binding| &binding.evidence)
    }

    pub(super) async fn drain(
        &mut self,
        owner: &PeerRuns,
        stream: &mut Stream,
        reservation: &PeerReservation,
        evidence: &ExecutionIdentity,
    ) -> Result<Option<u64>> {
        // The terminal observation is delivered by the link only after its
        // replay frames have been offered to this stream.
        loop {
            if owner.stop_consumers.is_cancelled() {
                return Err(Error::Unknown);
            }
            // Tokio's cooperative receive budget can yield even with a
            // queued frame. This is one nonblocking poll, then a writer await.
            match tokio::task::unconstrained(stream.handle.events.next()).now_or_never() {
                Some(Some(RemoteRunEvent::Numbered { seq, event })) => {
                    self.append(owner, reservation, evidence, seq, event)
                        .await
                        .map_err(Error::ReplayAppend)?;
                }
                Some(Some(other)) => self.hinted |= other.is_terminal_hint(),
                _ => return Ok((self.high != 0).then_some(self.high)),
            }
        }
    }

    async fn append(
        &mut self,
        owner: &PeerRuns,
        reservation: &PeerReservation,
        evidence: &ExecutionIdentity,
        seq: u64,
        event: AgentEvent,
    ) -> orch_core::store::Result<()> {
        if seq == 0 || seq > i64::MAX as u64 {
            return Err(StoreError::InvalidEvents(
                "Invalid remote event sequence".into(),
            ));
        }
        let row = SequencedEvent {
            seq,
            event: RunEvent {
                timestamp: event.timestamp,
                event_type: event.kind.to_run_event_type(),
                data: event.data,
            },
        };
        if seq <= self.high {
            // Only this reader writes this run's events. Previously stored
            // bytes are immutable. Compare in the representation the writer
            // stores so an identical replay of redacted output stays quiet.
            let view = owner.storage.read(owner.caller.clone()).await?;
            if view
                .read_events(&reservation.lease.run, seq - 1, 1)
                .await?
                .first()
                .is_some_and(|stored| stored.seq == seq && !(self.same_event)(row, stored))
            {
                self.conflicts = self.conflicts.saturating_add(1);
                tracing::warn!(run = %reservation.lease.run, seq,
                    conflicts = self.conflicts, "Conflicting repeated remote event");
            }
            return Ok(());
        }

        let original = reservation.clone();
        let session = owner.authority.session.clone();
        let attempt = self.attempt;
        let binding = self.recovered.cloned();
        let evidence = evidence.clone();
        let high = self.high;
        owner
            .storage
            .transaction(owner.caller.clone(), Lane::Entities, move |unit| {
                progress_run(
                    unit,
                    &session,
                    &original,
                    attempt,
                    &evidence,
                    binding.as_ref(),
                    false,
                )?;
                let lease = &original.lease;
                if seq - high > 1 {
                    unit.record_event_gap(&lease.run, high, seq - high - 1)?;
                }
                unit.append_events(&lease.run, &lease.lineage, lease.epoch, &[row])?;
                Ok(())
            })
            .await?;
        self.high = seq;
        Ok(())
    }
}

fn progress_origin(
    transport: &Transport,
    reservation: &PeerReservation,
    recovered: Option<&RestartBinding>,
) -> Result<ExecutionIdentity> {
    // The stream only admits native frames from the link that matches this
    // immutable Submitted identity. Check the entire association at the writer.
    let evidence = transport
        .authority
        .original_binding(&reservation.alias, &reservation.execution_key)?;
    if matches!(&evidence, ExecutionIdentity::PeerV2 { controller_id, alias, execution_key, .. }
        if controller_id == &reservation.controller_id && alias == &reservation.alias
            && execution_key == &reservation.execution_key)
        && evidence.valid_peer_v2()
        && recovered.is_none_or(|binding| binding.evidence == evidence)
    {
        Ok(evidence)
    } else {
        Err(Error::Association)
    }
}

fn progress_run(
    unit: &dyn UnitOfWork,
    session: &RestartSession,
    original: &PeerReservation,
    attempt: u32,
    evidence: &ExecutionIdentity,
    recovered: Option<&RestartBinding>,
    running_update: bool,
) -> orch_core::store::Result<Record> {
    let lease = &original.lease;
    if unit.get_restart_session()?.as_ref() != Some(session)
        || (recovered.is_none() && original.session != session.sequence)
        || !unit
            .get_lease(&lease.task)?
            .is_some_and(|live| same_attempt(lease, &live))
        || !matches!(unit.get(EntityKind::Task, &lease.task)?, Some(Record {
            entity: Entity::Task(task), ..
        }) if task.status == TaskStatus::InProgress && task.attempts == attempt)
    {
        return Err(StoreError::StaleEpoch);
    }
    let row = unit.get_peer_reservation(&original.alias, &original.execution_key)?;
    let binding = unit.get_restart_binding(&lease.task)?;
    let valid = row.as_ref().is_some_and(|row| {
        row.reservation == *original
            && match (&row.state, binding) {
                (PeerReservationState::Uncertain, None) => recovered.is_none() && !running_update,
                (PeerReservationState::Bound, Some(binding)) => {
                    binding.session == recovered.map_or(session.sequence, |saved| saved.session)
                        && binding.evidence == *evidence
                        && same_attempt(lease, &binding.lease)
                }
                _ => false,
            }
    });
    if !valid {
        return Err(StoreError::StaleEpoch);
    }
    let record = unit
        .get(EntityKind::Run, &lease.run)?
        .ok_or(StoreError::StaleEpoch)?;
    if !matches!(&record.entity, Entity::Run(run)
        if run.task_id == lease.task && run.agent_id == lease.agent && run.attempt == attempt
            && (run.status == RunStatus::Preparing || (!running_update && run.status == RunStatus::Running)))
    {
        return Err(StoreError::StaleEpoch);
    }
    Ok(record)
}
