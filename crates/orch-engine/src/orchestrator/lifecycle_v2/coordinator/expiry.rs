//! Inactive expiry integration. `binding` puts the pass behind the maintenance
//! driver's port; the daemon builds neither. The first claim ordering is a
//! downstream consumer. This entry has no power to open either claim gate.

mod binding;

use super::{Runtime, sampled};
use crate::container::restart_authority::{ExpirySubmitError, ExpiryWriter};
use crate::maintenance::{driver::JobError, expiry, handlers::LeaseExpiry, roster};
use crate::orchestrator::lifecycle_v2::finish::owner::Withheld;
use orch_core::{
    clock::iso_from_epoch_ms,
    store::{
        Entity, EntityKind, Record, StoreError, UnitOfWork,
        expiry::{ExpiryEffect, ExpiryStepKind},
        intents::MAX_ROWS,
        leases::{
            Lease,
            restart::{ExecutionIdentity, RestartBinding, RestartSession},
        },
    },
};
use orch_domain::{AgentStatus, RunStatus, TaskStatus};
use std::sync::{Arc, atomic::Ordering};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use binding::{Binding, Fence};

#[derive(Debug, thiserror::Error)]
pub(super) enum Error {
    #[error("expiry recovery or renewal authority is unavailable")]
    Unchecked,
    #[error("supervised renewal did not authorize expiry: {0:?}")]
    Renewal(super::renewal::RenewalBlocked),
    #[error(transparent)]
    Roster(#[from] roster::RosterError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Submit(#[from] ExpirySubmitError),
}

/// What an admitted pass leaves committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Pass {
    /// False when the pass was not yet due. It then completed nothing.
    pub completed: bool,
    /// The due time the writer holds committed.
    pub due_at: i64,
}

/// The maintenance timer's hold on one runtime's expiry: the pass, the close and
/// the settlement of one binding. The runtime and the binding stay private.
/// Inactive: nothing in production builds one.
pub(crate) struct TimerExpiry {
    binding: Binding,
    due_at: Option<i64>,
    #[cfg(test)]
    writer: Arc<Mutex<ExpiryWriter>>,
}

impl TimerExpiry {
    /// The due time the writer held when it was bound. `None` is due at once.
    pub(crate) fn due_at(&self) -> Option<i64> {
        self.due_at
    }

    /// See `Binding::close`: the runtime admits nothing more, and then the
    /// shared stop is raised.
    pub(crate) fn close(&self) {
        self.binding.close();
    }

    /// Wait out an admitted pass, also one whose waiter is gone.
    pub(crate) async fn settled(&self) {
        self.binding.settled().await;
    }

    /// Hold the writer, so that an admitted pass cannot go on.
    #[cfg(test)]
    pub(crate) async fn hold_writer(&self) -> tokio::sync::OwnedMutexGuard<ExpiryWriter> {
        self.writer.clone().lock_owned().await
    }
}

#[async_trait::async_trait]
impl LeaseExpiry for TimerExpiry {
    async fn pass(&self) -> Result<i64, JobError> {
        self.binding.pass().await
    }
}

impl Runtime {
    /// Bind this runtime's expiry for the maintenance timer, over the writer that
    /// its authority opened. `stop` is the one the driver is run with.
    pub(in crate::orchestrator::lifecycle_v2) fn timer_expiry(
        self: &Arc<Self>,
        writer: ExpiryWriter,
        stop: CancellationToken,
    ) -> TimerExpiry {
        let due_at = writer.due_at();
        let writer = Arc::new(Mutex::new(writer));
        TimerExpiry {
            binding: Binding::new(self.clone(), writer.clone(), stop),
            due_at,
            #[cfg(test)]
            writer,
        }
    }

    /// `expire_fenced` with no stop to observe.
    pub(super) async fn expire(
        self: &Arc<Self>,
        writer: Arc<Mutex<ExpiryWriter>>,
    ) -> Result<bool, Error> {
        self.expire_fenced(writer, Arc::default())
            .await
            .map(|pass| pass.completed)
    }

    /// Run a due pass with the writer opened by this runtime's authority. The
    /// owned operation keeps custody through settlement even if its waiter
    /// drops. A known rollback leaves D and the current roster position intact.
    async fn expire_fenced(
        self: &Arc<Self>,
        writer: Arc<Mutex<ExpiryWriter>>,
        fence: Arc<Fence>,
    ) -> Result<Pass, Error> {
        let pass = self
            .expiry_pass
            .clone()
            .try_lock_owned()
            .map_err(|_| Error::Unchecked)?;
        let owner = self.clone();
        tokio::spawn(async move {
            let _pass = pass;
            owner.expire_pass(&mut *writer.lock().await, &fence).await
        })
        .await
        .map_err(|_| Error::Unchecked)?
    }

    async fn expire_pass(&self, writer: &mut ExpiryWriter, fence: &Fence) -> Result<Pass, Error> {
        let authority = self.authority.as_ref().ok_or(Error::Unchecked)?;
        if !authority.owns_expiry(writer)
            || !self.expiry_recovered.load(Ordering::Acquire)
            || self.closed.load(Ordering::Acquire)
            || fence.closed()
            || self.admission_failed()
            || !self.finish.expiry_inventory_known().await
        {
            return Err(Error::Unchecked);
        }
        sampled(authority).map_err(|_| Error::Unchecked)?;
        if let Some(due_at) = writer
            .due_at()
            .filter(|&due| due > self.deps.clock.now_ms())
        {
            return Ok(Pass {
                completed: false,
                due_at,
            });
        }
        if writer.roster.is_none() {
            let captured = self
                .after_supervised_renewal(
                    || fence.closed(),
                    async || {
                        #[cfg(test)]
                        {
                            let barrier = self
                                .before_expiry_capture
                                .lock()
                                .expect("expiry capture barrier")
                                .take();
                            if let Some((reached, release)) = barrier {
                                let _ = reached.send(());
                                let _ = release.await;
                            }
                        }
                        roster::capture(self.deps.storage.as_ref(), self.deps.caller.clone()).await
                    },
                )
                .await
                .map_err(Error::Renewal)?;
            writer.roster = Some(captured?.into());
        }
        while let Some(lease) = writer
            .roster
            .as_ref()
            .and_then(|roster| roster.front())
            .cloned()
        {
            self.expire_member_fenced(writer, lease, fence).await?;
            writer.roster.as_mut().expect("captured roster").pop_front();
            tokio::task::yield_now().await;
        }
        let _admission = self.serial.lock().await;
        if self.closed.load(Ordering::Acquire) || self.admission_failed() {
            return Err(Error::Unchecked);
        }
        // Members can leave the roster without a judgment (contention, custody),
        // and the view can be lost after the last one. Hold it through the
        // completion unit. Without it D stays, and the retry rebuilds the roster
        // from the head with committed rows in force.
        let Some(_view) = self.finish.expiry_view().await else {
            writer.roster = None;
            return Err(Error::Unchecked);
        };
        fence
            .admit(authority.expire_complete(writer))
            .await
            .ok_or(Error::Unchecked)??;
        writer.roster = None;
        Ok(Pass {
            completed: true,
            due_at: writer.due_at().expect("a committed completion has a due"),
        })
    }

    /// `expire_member_fenced` with no stop to observe.
    pub(super) async fn expire_member(
        &self,
        writer: &mut ExpiryWriter,
        lease: Lease,
    ) -> Result<(), Error> {
        self.expire_member_fenced(writer, lease, &Fence::default())
            .await
    }

    async fn expire_member_fenced(
        &self,
        writer: &mut ExpiryWriter,
        lease: Lease,
        fence: &Fence,
    ) -> Result<(), Error> {
        let authority = self.authority.as_ref().ok_or(Error::Unchecked)?;
        if !authority.owns_expiry(writer) || !self.expiry_recovered.load(Ordering::Acquire) {
            return Err(Error::Unchecked);
        }
        let _admission = self.serial.lock().await;
        if self.closed.load(Ordering::Acquire) || self.admission_failed() {
            return Err(Error::Unchecked);
        }
        // The native supervisor owns renewal and reap. Its control remains
        // registered through finish registration and settlement. A task with
        // any such owner is never taken over by expiry, even after failed renewal.
        if self
            .cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&lease.task)
        {
            return Ok(());
        }
        // An ended worker's lines are stored before the run is judged.
        if let Some(collector) = self.left_run(&lease) {
            // Its worker is joined, so nothing reads its pipes: the cut stays
            // whatever the pass decides.
            let _cut = collector.cut();
            let settled = fence
                .admit(collector.settle(self.deps.storage.clone(), &self.deps.caller, &lease))
                .await
                .ok_or(Error::Unchecked)?;
            match settled {
                Ok(()) => {}
                // The lease these lines belong to is gone.
                Err(StoreError::StaleEpoch) => {
                    self.forget_left(&lease);
                    return Ok(());
                }
                // Keep the lines and the lease: the next pass tries again.
                Err(_) => {
                    tracing::warn!("an ended run's output did not settle; its lease stays");
                    return Ok(());
                }
            }
        }
        let _custody = match self.finish.expiry_custody(&lease.run).await {
            Ok(custody) => custody,
            // No member can be judged: keep D and this roster position.
            Err(Withheld::Unknown) => return Err(Error::Unchecked),
            // Its finish owns the run, or publication is busy. The next pass
            // takes a fresh roster and asks again.
            Err(Withheld::Owned | Withheld::Contended) => return Ok(()),
        };
        let session = authority.session.clone();
        let task = lease.task.clone();
        let run = lease.run.clone();
        let read = fence
            .admit(authority.fenced(
                self.deps.storage.as_ref(),
                self.deps.caller.clone(),
                move |unit| {
                    if unit.get_restart_session()?.as_ref() != Some(&session) {
                        return Err(StoreError::StaleEpoch);
                    }
                    Ok((
                        unit.get(EntityKind::Run, &run)?,
                        unit.get_restart_binding(&task)?,
                    ))
                },
            ))
            .await
            .ok_or(Error::Unchecked)?;
        let (Some(record), Some(binding)) = (match read {
            Ok(rows) => rows,
            Err(crate::container::restart_authority::RenewError::Stopped) => {
                return Err(Error::Unchecked);
            }
            Err(crate::container::restart_authority::RenewError::Store(error)) => {
                return Err(error.into());
            }
        }) else {
            return Ok(());
        };
        let Entity::Run(ref run) = record.entity else {
            return Ok(());
        };
        let ExecutionIdentity::Local {
            boot_id,
            pid,
            start_ticks,
        } = &binding.evidence
        else {
            return Ok(());
        };
        if binding.session <= 0
            || binding.session > authority.session.sequence
            || !super::start::same_lease(&binding.lease, &lease)
            || run.task_id != lease.task
            || run.agent_id != lease.agent
            || *pid == 0
            || *pid > i32::MAX as u32
            || *start_ticks == 0
            || run.pid != Some(*pid)
            || run.process_start.as_deref() != Some(&format!("linux:{boot_id}:{start_ticks}"))
            || !authority.local_boot_matches(boot_id)?
            || !matches!(self.deps.process.observe(*pid), Ok(None))
        {
            return Ok(());
        }
        let caller = self.deps.caller.clone();
        let session = authority.session.clone();
        let judged = lease.clone();
        let released = fence
            .admit(authority.expire_row(writer, move |unit, at| {
                decide(unit, &caller, &session, &judged, &binding, &record, at)
            }))
            .await
            .ok_or(Error::Unchecked)??;
        // Every row step of an expiry releases its lease.
        if released {
            self.forget_left(&lease);
        }
        Ok(())
    }
}

/// Rebind writer-time facts before applying the shared R41 domain closure.
/// Custody is held by the caller across this callback and ordered settlement.
fn decide(
    unit: &mut dyn UnitOfWork,
    caller: &orch_core::store::Caller,
    session: &RestartSession,
    nominated: &Lease,
    binding: &RestartBinding,
    record: &Record,
    at: i64,
) -> orch_core::store::Result<Option<ExpiryStepKind>> {
    let Some(lease) = expiry::eligible_lease(unit, caller, session, nominated, binding, at)? else {
        return Ok(None);
    };
    let Some(current) = unit.get(EntityKind::Run, &lease.run)? else {
        return Ok(None);
    };
    if current.revision != record.revision || current.entity != record.entity {
        return Ok(None);
    }
    let Entity::Run(run) = current.entity else {
        return Ok(None);
    };
    // An incomplete intent inventory cannot establish that the member is
    // ordinary. Bound inspection inside the claims lane.
    let pending = unit.list_pending_intents(0, MAX_ROWS)?;
    if pending.len() >= MAX_ROWS || pending.iter().any(|i| i.payload.run() == Some(&lease.run)) {
        return Ok(None);
    }
    let Some(task) = unit.get(EntityKind::Task, &lease.task)? else {
        return Ok(None);
    };
    let Some(agent) = unit.get(EntityKind::Agent, &lease.agent)? else {
        return Ok(None);
    };
    let (Entity::Task(task), Entity::Agent(agent)) = (task.entity, agent.entity) else {
        return Ok(None);
    };
    let task_in_progress = task.status == TaskStatus::InProgress;
    let agent_busy = agent.status == AgentStatus::Running;
    let (effect, finding) = match run.status {
        RunStatus::Preparing => return Ok(None),
        RunStatus::Running => {
            let owned = task_in_progress
                && task.assignee.as_deref() == Some(&lease.agent)
                && agent.current_task.as_deref() == Some(&lease.task)
                && agent_busy;
            let unowned = matches!(
                task.status,
                TaskStatus::Todo
                    | TaskStatus::Retrying
                    | TaskStatus::Done
                    | TaskStatus::Failed
                    | TaskStatus::Cancelled
            );
            if !owned && !unowned {
                return Ok(None);
            }
            if unit.get_agent_lease(&lease.agent)?.as_ref() != Some(&lease) {
                return Ok(None);
            }
            super::super::finish::close_recovered(
                unit,
                &run,
                Some(&lease),
                &iso_from_epoch_ms(at),
            )?;
            if owned {
                (ExpiryEffect::CancelOwned, None)
            } else {
                (
                    ExpiryEffect::CancelUnowned,
                    expiry::report_stranded(unit, &lease, task_in_progress, agent_busy, at)?,
                )
            }
        }
        RunStatus::Succeeded | RunStatus::Failed | RunStatus::TimedOut | RunStatus::Cancelled => (
            ExpiryEffect::ReleaseTerminal,
            expiry::release_and_report(unit, caller, &lease, task_in_progress, agent_busy, at)?,
        ),
    };
    Ok(Some(ExpiryStepKind::Row {
        task: lease.task,
        run: lease.run,
        agent: lease.agent,
        epoch: lease.epoch,
        effect,
        finding,
    }))
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
