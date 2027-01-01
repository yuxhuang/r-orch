//! Controller-side consumption of a single original native Submit.
use super::*;
use crate::{
    container::finish_spool::port::{CriteriaObservation, CriteriaState, FinishPolicy},
    run_events::RunEventSequence,
};
use orch_core::{
    clock::Clock,
    store::{Entity, EntityKind, finish::RunOutcome},
};
use orch_domain::{ApprovalPolicy, RemotePhase, RunEvent, Task};

pub(crate) struct Consumer {
    clock: Arc<dyn Clock>,
    scheduling: SchedulingConfig,
    auto_approve: bool,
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
        }
    }

    fn finish_record(&self, project: &str, lease: &Lease, task: &Task) -> FinishRecord {
        let now_ms = self.clock.now_ms();
        let auto = (self.auto_approve || task.is_autonomous())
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
            let run = reservation.lease.run.clone();
            let result = owner.consume(&transport, reservation, task, consumer).await;
            if let Err(error) = &result {
                // Failed persistence leaves custody held. Let Stop account
                // for this consumer without taking any further outcomes.
                tracing::warn!(%run, %error, "Native peer consumer retained custody");
                owner.stop_consumers.cancelled().await;
            }
            Arc::new(result.map(|_| Phase::ConsumerEnded))
        });
        send
    }

    async fn consume(
        &self,
        transport: &Transport,
        reservation: PeerReservation,
        task: Box<Task>,
        consumer: Consumer,
    ) -> Result<Phase> {
        let lease = &reservation.lease;
        let mut bound = false;
        let mut running = false;
        let mut events = RunEventSequence::resume(0, 0, 0);
        loop {
            let event = tokio::select! {
                biased;
                _ = self.stop_consumers.cancelled() => return Ok(Phase::ConsumerEnded),
                event = self.next(&reservation.alias, &reservation.execution_key) => event,
            };
            let event = match event {
                Ok(Some(event)) => event,
                // Stop or a concurrent known close can remove this stream.
                Ok(None) | Err(Error::Association) => return Ok(Phase::ConsumerEnded),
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
                        let Ok(evidence) = progress_origin(transport, &reservation) else {
                            continue;
                        };
                        if !matches!(&evidence, ExecutionIdentity::PeerV2 { worker_task_id, .. }
                            if phase.worker_task_id.as_ref() == Some(worker_task_id))
                        {
                            continue;
                        }
                        match self
                            .publish_running(&reservation, task.attempts, evidence)
                            .await
                        {
                            Ok(()) => running = true,
                            Err(Error::Store(StoreError::StaleEpoch)) => {
                                if let Some(phase) =
                                    self.retire_closed(transport, &reservation).await?
                                {
                                    return Ok(phase);
                                }
                            }
                            Err(error) => return Err(error),
                        }
                    }
                }
                event if event.is_terminal_hint() => {
                    let mut record = consumer.finish_record(&self.caller.project, lease, &task);
                    record.last_event_number = (events.last() != 0).then_some(events.last());
                    // Reprove once after a revoked or expired observation.
                    // The link bounds readiness and confirmation together.
                    // A subsequent hint can still start a fresh observation.
                    for _ in 0..2 {
                        match self
                            .settle_stream(
                                transport,
                                &reservation,
                                record.clone(),
                                &consumer.scheduling,
                            )
                            .await
                        {
                            Err(Error::Store(StoreError::StaleEpoch)) => {
                                if let Some(phase) =
                                    self.retire_closed(transport, &reservation).await?
                                {
                                    return Ok(phase);
                                }
                            }
                            Err(Error::Transport(_)) if !self.stop_consumers.is_cancelled() => {}
                            Err(Error::Transport(_) | Error::Unknown) => break,
                            result => return result,
                        }
                        if self.stop_consumers.is_cancelled() {
                            break;
                        }
                    }
                }
                RemoteRunEvent::Event(event) => {
                    let Ok(evidence) = progress_origin(transport, &reservation) else {
                        continue;
                    };
                    let mut admitted = RunEventSequence::resume(events.last(), 0, 0);
                    let event = admitted
                        .handover(RunEvent {
                            timestamp: event.timestamp,
                            event_type: event.kind.to_run_event_type(),
                            data: event.data,
                        })
                        .map_err(|_| StoreError::CounterExhausted)?;
                    let original = reservation.clone();
                    let session = self.authority.session.clone();
                    let attempt = task.attempts;
                    let result = self
                        .storage
                        .transaction(self.caller.clone(), Lane::Entities, move |unit| {
                            progress_run(unit, &session, &original, attempt, &evidence, false)?;
                            let lease = &original.lease;
                            unit.append_events(&lease.run, &lease.lineage, lease.epoch, &[event])?;
                            Ok(())
                        })
                        .await;
                    match result {
                        Ok(()) => events = admitted,
                        Err(StoreError::StaleEpoch) => {
                            if let Some(phase) = self.retire_closed(transport, &reservation).await?
                            {
                                return Ok(phase);
                            }
                        }
                        Err(error) => return Err(error.into()),
                    }
                }
                _ => {}
            }
        }
    }

    async fn retire_closed(
        &self,
        transport: &Transport,
        reservation: &PeerReservation,
    ) -> Result<Option<Phase>> {
        match KnownPeerClosure::read(self.storage.as_ref(), self.caller.clone(), reservation).await
        {
            Ok(Some(closure)) => {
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
                } = progress_run(unit, &session, &reservation, attempt, &evidence, true)?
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

fn progress_origin(
    transport: &Transport,
    reservation: &PeerReservation,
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
    running_update: bool,
) -> orch_core::store::Result<Record> {
    let lease = &original.lease;
    if unit.get_restart_session()?.as_ref() != Some(session)
        || original.session != session.sequence
        || !unit.get_lease(&lease.task)?.is_some_and(|live| {
            live == Lease {
                expires_at: live.expires_at,
                ..lease.clone()
            }
        })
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
                (PeerReservationState::Uncertain, None) => !running_update,
                (PeerReservationState::Bound, Some(binding)) => {
                    binding.session == session.sequence
                        && binding.evidence == *evidence
                        && binding.lease
                            == Lease {
                                expires_at: binding.lease.expires_at,
                                ..lease.clone()
                            }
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
