//! Writer-side primitives for the inactive expiry job. The coordinator must
//! establish checked recovery, finish custody and affirmative process absence
//! before supplying an observation to the writer.

use orch_core::store::attention::AttentionFacts;
use orch_core::store::leases::Lease;
use orch_core::store::leases::restart::{ExecutionIdentity, RestartBinding, RestartSession};
use orch_core::store::{Caller, Result, StoreError, UnitOfWork};

/// Rebind the ordered process observation to the writer's own state.
/// The caller supplies the writer clock sample from the row callback.
pub(crate) fn eligible_lease(
    unit: &dyn UnitOfWork,
    caller: &Caller,
    session: &RestartSession,
    nominated: &Lease,
    observed_gone: &RestartBinding,
    now_ms: i64,
) -> Result<Option<Lease>> {
    if unit.caller() != caller || caller.project.is_empty() {
        return Err(StoreError::StaleEpoch);
    }

    let Some(current) = unit.get_lease(&nominated.task)? else {
        return Ok(None);
    };
    if !matches_observation(&current, nominated, session, observed_gone, now_ms) {
        return Ok(None);
    }

    // A deadline change between observation and this callback preserves the
    // lease on this visit. A later visit can observe the new binding.
    if unit.get_restart_session()?.as_ref() != Some(session)
        || unit.get_restart_binding(&current.task)?.as_ref() != Some(observed_gone)
    {
        return Ok(None);
    }
    Ok(Some(current))
}

fn matches_observation(
    current: &Lease,
    nominated: &Lease,
    session: &RestartSession,
    observed_gone: &RestartBinding,
    now_ms: i64,
) -> bool {
    current.task == nominated.task
        && current.agent == nominated.agent
        && current.run == nominated.run
        && current.lineage == nominated.lineage
        && current.epoch == nominated.epoch
        && current.lineage == session.lineage
        && current.expires_at < now_ms
        && observed_gone.session > 0
        && observed_gone.session <= session.sequence
        && observed_gone.lease == *current
        && matches!(
            &observed_gone.evidence,
            ExecutionIdentity::Local { boot_id, pid, start_ticks }
                if !boot_id.is_empty() && *pid > 0 && *start_ticks > 0
        )
}

/// Stage release and its finding in the caller's unit after the custody and
/// domain decisions. The enclosing callback must propagate errors and append
/// expiry evidence before returning success.
pub(crate) fn release_and_report(
    unit: &mut dyn UnitOfWork,
    caller: &Caller,
    lease: &Lease,
    task_in_progress: bool,
    agent_busy: bool,
    at: i64,
) -> Result<Option<u64>> {
    if unit.caller() != caller || caller.project.is_empty() {
        return Err(StoreError::StaleEpoch);
    }
    let released = unit.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
    if released != *lease {
        return Err(StoreError::StaleEpoch);
    }
    report_stranded(unit, lease, task_in_progress, agent_busy, at)
}

pub(crate) fn report_stranded(
    unit: &mut dyn UnitOfWork,
    lease: &Lease,
    task_in_progress: bool,
    agent_busy: bool,
    at: i64,
) -> Result<Option<u64>> {
    if !task_in_progress && !agent_busy {
        return Ok(None);
    }

    let facts = AttentionFacts::StrandedLease {
        run: lease.run.clone(),
        task: lease.task.clone(),
        lineage: lease.lineage.clone(),
        epoch: lease.epoch,
        task_in_progress,
        agent_busy,
    };
    // The attention port scopes the open to unit.caller(). An acknowledged
    // row is still open, so only its exact attribution decides reuse.
    let found = unit.open_attention(&facts, at)?;
    if found.facts != facts || found.resolution.is_some() {
        return Err(StoreError::InvalidAttention(
            "stranded lease finding does not match the released lease".into(),
        ));
    }
    Ok(Some(found.id))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lease() -> Lease {
        Lease {
            task: "task".into(),
            agent: "agent".into(),
            run: "run".into(),
            lineage: "0123456789abcdef0123456789abcdef".into(),
            epoch: 7,
            expires_at: 100,
        }
    }

    #[test]
    fn eligibility_uses_the_current_deadline_and_exact_observed_fence() {
        let nominated = lease();
        let session = RestartSession {
            sequence: 2,
            identity: "daemon".into(),
            lineage: nominated.lineage.clone(),
            previous: Some(1),
        };
        let mut observed = RestartBinding {
            lease: nominated.clone(),
            session: session.sequence,
            evidence: ExecutionIdentity::Local {
                boot_id: "boot".into(),
                pid: 42,
                start_ticks: 123,
            },
        };
        for now in [99, 100] {
            assert!(!matches_observation(
                &nominated, &nominated, &session, &observed, now
            ));
        }
        assert!(matches_observation(
            &nominated, &nominated, &session, &observed, 101
        ));

        let mut current = nominated.clone();
        current.expires_at = 120;
        observed.lease = current.clone();
        assert!(!matches_observation(
            &current, &nominated, &session, &observed, 101
        ));
        assert!(matches_observation(
            &current, &nominated, &session, &observed, 121
        ));

        current.epoch += 1;
        observed.lease = current.clone();
        assert!(!matches_observation(
            &current, &nominated, &session, &observed, 121
        ));
    }

    #[tokio::test]
    async fn attention_refusal_or_misattribution_rolls_back_the_release() {
        use orch_core::store::fake::FakeStorage;
        use orch_core::store::leases::{ClaimOutcome, NewLease};
        use orch_core::store::{Lane, Principal, Storage};

        for (epoch_matches, flags_match, at) in [
            (true, true, 120_001),
            (false, true, 120_001),
            (true, false, 120_001),
            (true, true, -1),
        ] {
            let storage = FakeStorage::default();
            let nominated = lease();
            storage.restore_to_lineage(&nominated.lineage).await;
            let caller = Caller {
                project: "project".into(),
                principal: Principal::Owner {
                    identity: "owner".into(),
                },
            };
            storage
                .write(
                    caller.clone(),
                    Lane::Entities,
                    Box::new(move |unit| {
                        let ClaimOutcome::Granted(current) = unit.claim_lease(
                            &NewLease {
                                task: nominated.task,
                                agent: nominated.agent,
                                run: nominated.run,
                            },
                            0,
                        )?
                        else {
                            panic!("the fixture starts without a lease");
                        };
                        let finding = unit.open_attention(
                            &AttentionFacts::StrandedLease {
                                run: current.run,
                                task: current.task,
                                lineage: current.lineage,
                                epoch: current.epoch + u64::from(!epoch_matches),
                                task_in_progress: flags_match,
                                agent_busy: true,
                            },
                            10,
                        )?;
                        unit.ack_attention(finding.id, finding.revision, 11)?;
                        Ok(())
                    }),
                )
                .await
                .unwrap();

            let before = storage.read(caller.clone()).await.unwrap();
            let current = before.read_lease("task").await.unwrap().unwrap();
            let finding = before.read_attention(1).await.unwrap().unwrap();
            assert!(finding.acknowledgement.is_some());
            drop(before);

            let scope = caller.clone();
            let candidate = current.clone();
            let result = storage
                .write(
                    caller.clone(),
                    Lane::Claims,
                    Box::new(move |unit| {
                        let linked = release_and_report(unit, &scope, &candidate, true, true, at)?;
                        assert_eq!(linked, Some(1));
                        Ok(())
                    }),
                )
                .await;

            let after = storage.read(caller).await.unwrap();
            if epoch_matches && flags_match && at >= 0 {
                result.unwrap();
                assert_eq!(after.read_lease("task").await.unwrap(), None);
            } else {
                assert!(matches!(result, Err(StoreError::InvalidAttention(_))));
                assert_eq!(after.read_lease("task").await.unwrap(), Some(current));
            }
            assert_eq!(after.read_attention(1).await.unwrap(), Some(finding));
        }
    }
}
