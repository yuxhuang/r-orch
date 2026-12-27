//! Reservation mutations share the existing writer, finish path and authority.
use super::super::leases::{reservation as sql, restart as bindings};
use super::*;
use orch_core::store::UnitOfWork;
use orch_core::store::finish::{FinishOutcome, FinishWrite, RunFinish};
use orch_core::store::leases::LeaseWrite;
use orch_core::store::leases::restart::*;

impl SqliteStorage {
    /// Whether an unfinished peer reservation or a binding backed by a
    /// current lease protects this registry alias in the caller's project.
    pub async fn peer_alias_in_use(&self, caller: Caller, alias: String) -> store::Result<bool> {
        if !matches!(caller.principal, store::Principal::Owner { .. }) {
            return Err(StoreError::Unrepresentable);
        }
        self.snapshot(caller)
            .await?
            .call(move |view| {
                view.tx
                    .query_row(
                        "SELECT EXISTS (
                             SELECT 1 FROM peer_reservations
                             WHERE project_id = ?1 AND alias = ?2 AND state != 'closed'
                         ) OR EXISTS (
                             SELECT 1 FROM restart_bindings AS b
                             JOIN leases AS l ON l.project_id = b.project_id
                                 AND l.task_id = b.task_id AND l.run_id = b.run_id
                                 AND l.agent_id = b.agent_id AND l.lineage = b.lineage
                                 AND l.epoch = b.epoch
                             WHERE b.project_id = ?1
                                 AND json_extract(b.evidence, '$.kind') IN ('peer', 'peer_v2')
                                 AND json_extract(b.evidence, '$.alias') = ?2
                         )",
                        rusqlite::params![view.caller.project, alias],
                        |row| row.get(0),
                    )
                    .map_err(Into::into)
            })
            .await
    }
}

fn live(unit: &Unit<'_, '_>, r: &PeerReservation) -> store::Result<()> {
    let Some(Record {
        entity: Entity::Task(task),
        ..
    }) = unit.get(EntityKind::Task, &r.lease.task)?
    else {
        return Err(StoreError::StaleEpoch);
    };
    let Some(Record {
        entity: Entity::Run(run),
        ..
    }) = unit.get(EntityKind::Run, &r.lease.run)?
    else {
        return Err(StoreError::StaleEpoch);
    };
    if task.status != orch_domain::TaskStatus::InProgress
        || task.awaits_approval()
        || !matches!(
            run.status,
            orch_domain::RunStatus::Preparing | orch_domain::RunStatus::Running
        )
        || run.task_id != r.lease.task
        || run.agent_id != r.lease.agent
    {
        return Err(StoreError::StaleEpoch);
    }
    Ok(())
}

impl Unit<'_, '_> {
    fn reservation_atomic<T>(
        &mut self,
        operation: impl FnOnce(&mut Self) -> Result<T>,
    ) -> store::Result<T> {
        port(self.ensure_committable())?;
        let result = (|| {
            self.tx.execute_batch("SAVEPOINT orch_peer_reservation")?;
            let result = operation(self).and_then(|value| {
                self.tx.execute_batch("RELEASE orch_peer_reservation")?;
                Ok(value)
            });
            match result {
                Ok(value) => Ok(value),
                Err(error) => {
                    if let Err(cleanup) = self.tx.execute_batch(
                        "ROLLBACK TO orch_peer_reservation; RELEASE orch_peer_reservation",
                    ) {
                        super::super::writer::contain::cleanup_failed(error, cleanup);
                    }
                    Err(error)
                }
            }
        })();
        self.observed(result)
    }
}

pub(super) fn reserve(
    unit: &mut Unit<'_, '_>,
    current: &RestartSession,
    r: &PeerReservation,
) -> store::Result<ReservationOutcome> {
    super::restart::active(unit, current)?;
    if !r.valid() || r.session != current.sequence {
        return Err(StoreError::StaleEpoch);
    }
    if unit
        .observed(sql::rows(unit.tx, unit.caller).map_err(Into::into))?
        .iter()
        .any(|(old, _)| old == r)
    {
        return Ok(ReservationOutcome::Existing);
    }
    live(unit, r)?;
    unit.reservation_atomic(|u| sql::reserve(u.tx, u.caller, current, r).map_err(Into::into))
}

pub(super) fn bind(
    unit: &mut Unit<'_, '_>,
    current: &RestartSession,
    r: &PeerReservation,
    evidence: &ExecutionIdentity,
) -> store::Result<()> {
    super::restart::active(unit, current)?;
    live(unit, r)?;
    if !sql::correlated(r, evidence) {
        return Err(StoreError::StaleEpoch);
    }
    let state = unit.observed(sql::stored(unit.tx, unit.caller, r).map_err(Into::into))?;
    if state == "bound" {
        let b = unit.observed(
            bindings::read_binding(unit.tx, unit.caller, &r.lease.task).map_err(Into::into),
        )?;
        // Exact duplicate is inert; it cannot renew or replace custody.
        if b.is_some_and(|b| {
            b.session == current.sequence
                && sql::same_attempt(&b.lease, &r.lease)
                && b.evidence == *evidence
        }) && unit
            .observed(bindings::current_session(unit.tx).map_err(Into::into))?
            .as_ref()
            == Some(current)
        {
            return Ok(());
        }
        return Err(StoreError::StaleEpoch);
    }
    if state != "uncertain" {
        return Err(StoreError::StaleEpoch);
    }
    unit.observed(sql::exact(unit.tx, unit.caller, current, r).map_err(Into::into))?;
    unit.reservation_atomic(|u| {
        super::restart::verified(
            &*u,
            current,
            None,
            &r.lease,
            evidence,
            super::restart::Proof::Live(PeerAction::Reserve),
            |u, _| {
                u.observed(
                    bindings::reserve_binding(u.tx, u.caller, current, &r.lease, evidence)
                        .map_err(Into::into),
                )?;
                u.observed(sql::retire(u.tx, u.caller, r, "bound").map_err(Into::into))
            },
        )
        .map_err(Into::into)
    })
}

pub(super) fn close(
    unit: &mut Unit<'_, '_>,
    current: &RestartSession,
    r: &PeerReservation,
    finish: &RunFinish,
    now: i64,
) -> store::Result<ReservationClose> {
    super::restart::active(unit, current)?;
    if !r.valid()
        || r.lease.lineage != current.lineage
        || finish.run != r.lease.run
        || finish.lineage != r.lease.lineage
        || finish.epoch != r.lease.epoch
    {
        return Err(StoreError::StaleEpoch);
    }
    let state = unit.observed(sql::stored(unit.tx, unit.caller, r).map_err(Into::into))?;
    if state == "closed" {
        return Ok(ReservationClose::AlreadyClosed);
    }
    let binding = unit.observed(
        bindings::read_binding(unit.tx, unit.caller, &r.lease.task).map_err(Into::into),
    )?;
    let bound_current = state == "bound"
        && binding.is_some_and(|b| {
            b.session == current.sequence
                && sql::same_attempt(&b.lease, &r.lease)
                && sql::correlated(r, &b.evidence)
        });
    if !bound_current && r.session != current.sequence && Some(r.session) != current.previous {
        return Err(StoreError::StaleEpoch);
    }
    let lease = unit
        .get_lease(&r.lease.task)?
        .ok_or(StoreError::StaleEpoch)?;
    if !sql::same_attempt(&lease, &r.lease) {
        return Err(StoreError::StaleEpoch);
    }
    // Caller is the existing trusted supervisor, which classifies timeout,
    // cancellation or peer outcome. Discovery is never outcome evidence. A
    // cancelled Task may precede its run settlement; preserve FinishWrite's
    // revision-checked TaskFinish rather than requiring Task to remain active.
    let Some(Record {
        entity: Entity::Run(run),
        ..
    }) = unit.get(EntityKind::Run, &r.lease.run)?
    else {
        return Err(StoreError::StaleEpoch);
    };
    if run.task_id != r.lease.task
        || run.agent_id != r.lease.agent
        || !matches!(
            run.status,
            orch_domain::RunStatus::Preparing | orch_domain::RunStatus::Running
        )
    {
        return Err(StoreError::StaleEpoch);
    }
    unit.reservation_atomic(|u| {
        let outcome = u.finish_run(finish, now)?;
        if !matches!(
            outcome,
            FinishOutcome::Finished(_) | FinishOutcome::ReleasedOnly { .. }
        ) {
            return Err(StoreError::StaleEpoch.into());
        }
        sql::retire(u.tx, u.caller, r, "closed").map_err(SqliteError::from)?;
        Ok(ReservationClose::Settled(Box::new(outcome)))
    })
}

pub(super) fn close_terminal(
    unit: &mut Unit<'_, '_>,
    current: &RestartSession,
    r: &PeerReservation,
    evidence: &ExecutionIdentity,
    proof: &Arc<orch_core::remote::RemoteOutcome>,
    finish: &RunFinish,
    now: i64,
) -> store::Result<ReservationClose> {
    super::restart::verified(
        unit,
        current,
        None,
        &r.lease,
        evidence,
        super::restart::Proof::Terminal(proof),
        |unit, task_status| {
            if !sql::correlated(r, evidence) {
                return Err(StoreError::StaleEpoch);
            }
            let row = unit.observed(sql::stored(unit.tx, unit.caller, r).map_err(Into::into))?;
            if row == "bound" {
                let binding = unit.observed(
                    bindings::read_binding(unit.tx, unit.caller, &r.lease.task).map_err(Into::into),
                )?;
                if !binding.is_some_and(|b| {
                    (b.session == current.sequence || Some(b.session) == current.previous)
                        && sql::same_attempt(&b.lease, &r.lease)
                        && b.evidence == *evidence
                }) {
                    return Err(StoreError::StaleEpoch);
                }
            }
            if proof.finish_fields(finish.outcome.finished_at.clone())
                != (finish.outcome.clone(), finish.result.clone())
            {
                return Err(StoreError::StaleEpoch);
            }
            if proof.requires_review() {
                use orch_domain::TaskStatus;
                let expected = if task_status == TaskStatus::InProgress {
                    TaskStatus::Review
                } else {
                    task_status
                };
                if finish.remove_workspace
                    || !finish
                        .task
                        .as_ref()
                        .is_some_and(|task| task.next.status == expected)
                {
                    return Err(StoreError::StaleEpoch);
                }
            }
            close(unit, current, r, finish, now)
        },
    )
}
