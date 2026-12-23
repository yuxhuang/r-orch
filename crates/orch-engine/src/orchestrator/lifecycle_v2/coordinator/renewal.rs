//! Inactive R42 gate for the lease-expiry job.
use super::{Control, Runtime};
use crate::container::restart_authority::{Authority, RenewError};
use crate::orchestrator::lifecycle_v2::{assembly::Supervision, start::same_lease};
use orch_core::store::{Entity, EntityKind, StoreError, leases::restart::ExecutionIdentity};
use orch_domain::RunStatus;
use std::{collections::BTreeMap, sync::Arc};

#[derive(Debug)]
pub(in crate::orchestrator::lifecycle_v2) enum RenewalBlocked {
    Unavailable,
    CustodyChanged,
    DeadlineElapsed,
    Member { task: String, cause: RenewError },
}

type Roster = BTreeMap<String, (Arc<Control>, Supervision)>;

impl Runtime {
    /// Run one expiry attempt only after a complete, confirmed renewal pass.
    /// The attempt must still recheck each candidate's current fence, custody
    /// and deadline. Successful renewals stand if a later member fails.
    /// `stopped` is the caller's own stop, which this runtime does not see.
    pub(in crate::orchestrator::lifecycle_v2) async fn after_supervised_renewal<T>(
        &self,
        stopped: impl Fn() -> bool,
        expiry: impl AsyncFnOnce() -> T,
    ) -> Result<T, RenewalBlocked> {
        let authority = self.renewal_authority()?;
        let roster = self.renewal_roster(|_| {});
        let mut earliest_expiry = i64::MAX;
        for (task, (control, supervision)) in &roster {
            // Look for a stop before each handoff. This is a check, not a
            // fence: a stop raised after it does not recall this renewal.
            self.renewal_authority()?;
            if stopped() {
                return Err(RenewalBlocked::Unavailable);
            }
            // A cancel ends the member's custody; queue nothing for it.
            if control.supervision().is_none() {
                return Err(RenewalBlocked::CustodyChanged);
            }
            let deadline = self
                .renew_member(
                    authority,
                    task.clone(),
                    control.clone(),
                    supervision.clone(),
                )
                .await
                .map_err(|cause| RenewalBlocked::Member {
                    task: task.clone(),
                    cause,
                })?;
            earliest_expiry = earliest_expiry.min(deadline);
        }
        let publication = &self.continuations.supervision_publication;
        let before_scan = publication
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let current = self.renewal_roster(|_task| {
            #[cfg(all(test, target_os = "linux"))]
            tests::visited(_task);
        });
        if current.len() != roster.len()
            || current.iter().any(|(task, (control, supervision))| {
                !roster.get(task).is_some_and(|(original, seen)| {
                    Arc::ptr_eq(original, control) && covers(task, seen, supervision)
                })
            })
        {
            return Err(RenewalBlocked::CustodyChanged);
        }
        self.renewal_authority()?;
        // At equality OD-5 preserves the member. The handoff requires a
        // positive margin, so it conservatively defers the entire attempt.
        if earliest_expiry <= self.deps.clock.now_ms() {
            return Err(RenewalBlocked::DeadlineElapsed);
        }
        // Linearize the handoff against publication after scanning. A child
        // published before this cutoff must have been included in the pass,
        // or we refuse. Later publications belong to the consumer's fresh
        // writer-side custody check. No lock crosses the continuation.
        if !Arc::ptr_eq(
            &before_scan,
            &publication.lock().unwrap_or_else(|e| e.into_inner()),
        ) {
            return Err(RenewalBlocked::CustodyChanged);
        }
        Ok(expiry().await)
    }

    fn renewal_authority(&self) -> Result<&Authority, RenewalBlocked> {
        self.authority
            .as_deref()
            .filter(|authority| {
                !self.closed.load(super::Ordering::Acquire)
                    && !self.failed.load(super::Ordering::Acquire)
                    && authority.sample().is_ok()
            })
            .ok_or(RenewalBlocked::Unavailable)
    }

    fn renewal_roster(&self, mut visited: impl FnMut(&str)) -> Roster {
        self.cancels
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .iter()
            .filter_map(|(task, control)| {
                let supervision = control.supervision();
                visited(task);
                supervision.map(|seen| (task.clone(), (control.clone(), seen)))
            })
            .collect()
    }

    async fn renew_member(
        &self,
        authority: &Authority,
        task: String,
        control: Arc<Control>,
        seen: Supervision,
    ) -> Result<i64, RenewError> {
        let session = authority.session.clone();
        let clock = self.deps.clock.clone();
        authority
            .fenced_renewal(
                self.deps.storage.as_ref(),
                self.deps.caller.clone(),
                move |unit| {
                    let lease = unit.get_lease(&task)?.ok_or(StoreError::StaleEpoch)?;
                    let binding = unit
                        .get_restart_binding(&task)?
                        .ok_or(StoreError::StaleEpoch)?;
                    let Some(Entity::Run(run)) =
                        unit.get(EntityKind::Run, &lease.run)?.map(|row| row.entity)
                    else {
                        return Err(StoreError::StaleEpoch);
                    };
                    let ExecutionIdentity::Local {
                        pid,
                        boot_id,
                        start_ticks,
                    } = &binding.evidence
                    else {
                        return Err(StoreError::StaleEpoch);
                    };
                    if binding.lease != lease
                        || binding.session != session.sequence
                        || !same_lease(&lease, &seen.lease)
                        || run.id != seen.run
                        || run.task_id != task
                        || run.agent_id != lease.agent
                        || run.status != RunStatus::Running
                        || run.pid != Some(*pid)
                        || run.process_start.as_deref()
                            != Some(&format!("linux:{boot_id}:{start_ticks}"))
                        || !control
                            .supervision()
                            .is_some_and(|current| covers(&task, &seen, &current))
                    {
                        return Err(StoreError::StaleEpoch);
                    }
                    // The restart port revalidates the active session, exact binding
                    // and live process identity, and moves the lease and binding together.
                    Ok(unit
                        .renew_restart_binding(&session, &lease, &binding.evidence, clock.now_ms())?
                        .expires_at)
                },
            )
            .await
    }
}

fn covers(task: &str, seen: &Supervision, current: &Supervision) -> bool {
    seen.covers(
        task,
        &current.run,
        current.session.as_deref(),
        &current.lease,
    )
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
