//! Internal transaction seam for the restart authority adapter. Evidence here is
//! data, not proof: the caller must hold exclusive startup ownership and verify
//! the original process/peer independently before calling these operations.
use super::*;

pub(crate) use orch_core::store::leases::restart::{
    ExecutionIdentity, RestartBinding as Binding, RestartSession as Session,
};

trait EvidenceEncoding {
    fn valid(&self) -> bool;
    fn encode(&self) -> Result<String>;
}
impl EvidenceEncoding for ExecutionIdentity {
    fn valid(&self) -> bool {
        let text = |s: &str| !s.is_empty() && s.len() <= 1024 && !s.contains('\0');
        match self {
            Self::Local {
                boot_id,
                pid,
                start_ticks,
            } => text(boot_id) && *pid > 0 && *start_ticks > 0,
            Self::Peer {
                alias,
                execution_key,
                session,
            } => text(alias) && text(execution_key) && text(session),
            Self::PeerV2 { .. } => self.valid_peer_v2(),
        }
    }

    fn encode(&self) -> Result<String> {
        if !self.valid() {
            return Err(StoreError::StaleEpoch.into());
        }
        let json = serde_json::to_string(self).map_err(|e| LeaseError::Corrupt(e.to_string()))?;
        if json.len() > 4096 {
            return Err(StoreError::StaleEpoch.into());
        }
        Ok(json)
    }
}

pub(crate) fn current_session(tx: &Transaction<'_>) -> Result<Option<Session>> {
    let current = tx.query_row(
        "SELECT s.sequence,s.identity,s.lineage,s.previous FROM restart_head h JOIN restart_sessions s ON s.sequence=h.session WHERE h.singleton=1",
        [], |r| Ok(Session { sequence: r.get(0)?, identity: r.get(1)?, lineage: r.get(2)?, previous: r.get(3)? }),
    ).optional()?;
    if current.is_none() {
        let history_or_head: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM restart_sessions) OR EXISTS(SELECT 1 FROM restart_head)",
            [],
            |r| r.get(0),
        )?;
        if history_or_head {
            return Err(LeaseError::Corrupt(
                "restart head is missing or detached from history".into(),
            ));
        }
    }
    Ok(current)
}

// Each operation also protects callers that catch an operation error and commit
// unrelated work. Failed savepoint cleanup must abort the containing writer.
fn atomic<T>(tx: &Transaction<'_>, operation: impl FnOnce() -> Result<T>) -> Result<T> {
    tx.execute_batch("SAVEPOINT orch_restart_authority")?;
    let result = operation();
    let result = match result {
        Ok(value) => match tx.execute_batch("RELEASE orch_restart_authority") {
            Ok(()) => return Ok(value),
            Err(error) => Err(error.into()),
        },
        Err(error) => Err(error),
    };
    if let Err(cleanup) =
        tx.execute_batch("ROLLBACK TO orch_restart_authority; RELEASE orch_restart_authority")
    {
        // Failed cleanup must never become a catchable error that permits
        // committing a partially applied operation, even after a typed refusal.
        let operation = match result {
            Err(LeaseError::Sql(error)) => error,
            _ => rusqlite::Error::InvalidQuery,
        };
        crate::sqlite::writer::contain::cleanup_failed(operation, cleanup);
    }
    result
}

/// Called once under exclusive startup ownership. A failed or stale startup
/// consumes neither a history row nor the current head.
pub(crate) fn begin_session(tx: &Transaction<'_>, expected: Option<&Session>) -> Result<Session> {
    if current_session(tx)?.as_ref() != expected {
        return Err(StoreError::StaleEpoch.into());
    }
    let lineage = lineage(tx)?;
    atomic(tx, || {
        let session = tx.query_row(
            "INSERT INTO restart_sessions(identity,lineage,previous) VALUES(lower(hex(randomblob(16))),?1,?2) RETURNING sequence,identity,lineage,previous",
            params![lineage, expected.map(|s| s.sequence)],
            |r| Ok(Session { sequence: r.get(0)?, identity: r.get(1)?, lineage: r.get(2)?, previous: r.get(3)? }),
        )?;
        tx.execute("INSERT INTO restart_head(singleton,session) VALUES(1,?1) ON CONFLICT(singleton) DO UPDATE SET session=excluded.session", [session.sequence])?;
        Ok(session)
    })
}

pub(super) fn active(tx: &Transaction<'_>, session: &Session) -> Result<()> {
    if current_session(tx)?.as_ref() != Some(session) || lineage(tx)? != session.lineage {
        return Err(StoreError::StaleEpoch.into());
    }
    Ok(())
}

pub(super) fn exact_lease(tx: &Transaction<'_>, caller: &Caller, lease: &Lease) -> Result<()> {
    check(tx, caller, lease, &lease.lineage, lease.epoch)?;
    if get_lease(tx, caller, &lease.task)?.as_ref() != Some(lease) {
        return Err(StoreError::StaleEpoch.into());
    }
    Ok(())
}

pub(crate) fn read_binding(
    tx: &Transaction<'_>,
    caller: &Caller,
    task: &str,
) -> Result<Option<Binding>> {
    let stored = tx.query_row(
        "SELECT task_id,agent_id,run_id,lineage,epoch,expires_at,session,evidence FROM restart_bindings WHERE project_id=?1 AND task_id=?2",
        params![caller.project, task], |r| Ok((row(r)?, r.get::<_, i64>(6)?, r.get::<_, String>(7)?)),
    ).optional()?;
    stored
        .map(|(lease, session, json)| {
            if json.len() > 4096 {
                return Err(LeaseError::Corrupt("oversize restart evidence".into()));
            }
            let evidence: ExecutionIdentity = serde_json::from_str(&json)
                .map_err(|e| LeaseError::Corrupt(format!("invalid restart evidence: {e}")))?;
            if !evidence.valid() || json.len() > 4096 {
                return Err(LeaseError::Corrupt(
                    "invalid restart evidence fields".into(),
                ));
            }
            Ok(Binding {
                lease,
                session,
                evidence,
            })
        })
        .transpose()
}

/// Reserve original execution identity beside the launch transition, before
/// enqueue. An identical retry is inert. Evidence for a different lease can be
/// replaced only after that exact new lease is already held in this transaction.
pub(crate) fn reserve_binding(
    tx: &Transaction<'_>,
    caller: &Caller,
    session: &Session,
    lease: &Lease,
    evidence: &ExecutionIdentity,
) -> Result<()> {
    active(tx, session)?;
    exact_lease(tx, caller, lease)?;
    let encoded = evidence.encode()?;
    if let Some(binding) = read_binding(tx, caller, &lease.task)?
        && binding.lease.lineage == lease.lineage
        && binding.lease.epoch == lease.epoch
    {
        if binding.lease == *lease
            && binding.session == session.sequence
            && binding.evidence == *evidence
        {
            return Ok(());
        }
        return Err(StoreError::StaleEpoch.into());
    }
    tx.execute(
        "INSERT INTO restart_bindings(project_id,task_id,agent_id,run_id,lineage,epoch,expires_at,session,evidence) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9) ON CONFLICT(project_id,task_id) DO UPDATE SET agent_id=excluded.agent_id,run_id=excluded.run_id,lineage=excluded.lineage,epoch=excluded.epoch,expires_at=excluded.expires_at,session=excluded.session,evidence=excluded.evidence",
        params![caller.project, lease.task, lease.agent, lease.run, lease.lineage, i64::try_from(lease.epoch).map_err(|_| StoreError::StaleEpoch)?, lease.expires_at, session.sequence, encoded],
    )?;
    Ok(())
}

/// Consume a prior binding and renew before the runtime performs expiry work.
/// Only the immediately preceding incarnation may reattach. No PID is signalled.
pub(crate) fn reattach(
    tx: &Transaction<'_>,
    caller: &Caller,
    prior: &Session,
    current: &Session,
    lease: &Lease,
    verified_evidence: &ExecutionIdentity,
    now_ms: i64,
) -> Result<Lease> {
    active(tx, current)?;
    exact_lease(tx, caller, lease)?;
    verified_evidence.encode()?;
    if current.previous != Some(prior.sequence) || prior.lineage != current.lineage {
        return Err(StoreError::StaleEpoch.into());
    }
    // Compare the complete predecessor, not merely a caller-supplied sequence.
    let stored_prior = tx
        .query_row(
            "SELECT identity,lineage,previous FROM restart_sessions WHERE sequence=?1",
            [prior.sequence],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<i64>>(2)?,
                ))
            },
        )
        .optional()?;
    if stored_prior
        != Some((
            prior.identity.clone(),
            prior.lineage.clone(),
            prior.previous,
        ))
    {
        return Err(StoreError::StaleEpoch.into());
    }
    let binding = read_binding(tx, caller, &lease.task)?.ok_or(StoreError::StaleEpoch)?;
    if binding.session != prior.sequence
        || binding.lease != *lease
        || binding.evidence != *verified_evidence
    {
        return Err(StoreError::StaleEpoch.into());
    }
    // Compute overflow before opening the savepoint or making any change.
    let expires_at = expiry(now_ms)?;
    atomic(tx, || {
        let renewed = renew_lease(tx, caller, &lease.task, &lease.lineage, lease.epoch, now_ms)?;
        let changed = tx.execute("UPDATE restart_bindings SET session=?3,expires_at=?4 WHERE project_id=?1 AND task_id=?2 AND session=?5", params![caller.project, lease.task, current.sequence, expires_at, prior.sequence])?;
        if changed != 1 {
            return Err(StoreError::StaleEpoch.into());
        }
        Ok(renewed)
    })
}

/// Renew a currently supervised binding without losing its original evidence.
/// Runtime renewal must use this operation for bound runs, rather than updating
/// the lease alone and leaving the restart snapshot at an obsolete expiry.
pub(crate) fn renew_binding(
    tx: &Transaction<'_>,
    caller: &Caller,
    session: &Session,
    lease: &Lease,
    verified_evidence: &ExecutionIdentity,
    now_ms: i64,
) -> Result<Lease> {
    active(tx, session)?;
    exact_lease(tx, caller, lease)?;
    verified_evidence.encode()?;
    let binding = read_binding(tx, caller, &lease.task)?.ok_or(StoreError::StaleEpoch)?;
    if binding.session != session.sequence
        || binding.lease != *lease
        || binding.evidence != *verified_evidence
    {
        return Err(StoreError::StaleEpoch.into());
    }
    let expires_at = expiry(now_ms)?;
    atomic(tx, || {
        let renewed = renew_lease(tx, caller, &lease.task, &lease.lineage, lease.epoch, now_ms)?;
        let changed = tx.execute("UPDATE restart_bindings SET expires_at=?3 WHERE project_id=?1 AND task_id=?2 AND session=?4", params![caller.project, lease.task, expires_at, session.sequence])?;
        if changed != 1 {
            return Err(StoreError::StaleEpoch.into());
        }
        Ok(renewed)
    })
}
