//! Inactive lease changes (T18b, R52–R53).

use orch_core::store::leases::Lease;
use orch_core::store::{Lane, Storage, StorageExt};
use orch_proto::error::ErrorBody;

use super::{Authority, DaemonOperation, Subject, authorize, refusal};
use crate::ops::protocol3::store_error;

/// The task comes from the daemon's current lease. The unit of work checks
/// lineage and epoch again because the lease may change before admission.
fn authorized_lease(
    authority: &Authority<'_>,
    operation: DaemonOperation,
) -> Result<Lease, ErrorBody> {
    authorize(authority, Subject::Daemon(operation))?;
    authority
        .lease
        .map(|state| state.current.clone())
        .ok_or_else(refusal)
}

pub(super) async fn renew_lease(
    storage: &dyn Storage,
    authority: &Authority<'_>,
    now_ms: i64,
) -> Result<Lease, ErrorBody> {
    let lease = authorized_lease(authority, DaemonOperation::RenewLease)?;
    storage
        .transaction(authority.caller.clone(), Lane::Claims, move |unit| {
            unit.renew_lease(&lease.task, &lease.lineage, lease.epoch, now_ms)
        })
        .await
        .map_err(|error| store_error(&error))
}

pub(super) async fn release_lease(
    storage: &dyn Storage,
    authority: &Authority<'_>,
) -> Result<Lease, ErrorBody> {
    let lease = authorized_lease(authority, DaemonOperation::ReleaseLease)?;
    storage
        .transaction(authority.caller.clone(), Lane::Claims, move |unit| {
            unit.release_lease(&lease.task, &lease.lineage, lease.epoch)
        })
        .await
        .map_err(|error| store_error(&error))
}

#[cfg(test)]
mod tests {
    use orch_core::store::leases::{ClaimOutcome, LEASE_MS, NewLease};
    use orch_proto::error::{ErrorCode, Execution};
    use orch_proto::handshake::{CallerKind, SessionMode};

    use super::*;
    use crate::ops::authorization::LeaseState;
    use crate::ops::authorization::tests::{
        PROJECT, Untouched, assert_refused, authority, owner, session, storages, task, worker,
    };

    fn held(current: &Lease) -> LeaseState<'_> {
        LeaseState {
            current,
            lineage: &current.lineage,
            epoch: current.epoch,
            held_by_caller: true,
        }
    }

    async fn assert_no_admission(authority: &Authority<'_>) {
        assert_refused(renew_lease(&Untouched, authority, 20).await);
        assert_refused(release_lease(&Untouched, authority).await);
    }

    #[tokio::test]
    async fn missing_or_mismatched_lease_proof_stops_before_admission() {
        let caller = owner(PROJECT);
        let cli = session(CallerKind::Cli, SessionMode::Normal);
        let authority = authority(&caller, &cli);
        assert_no_admission(&authority).await;

        let current = Lease {
            task: "tsk_1".into(),
            agent: "agt_1".into(),
            run: "run_1".into(),
            lineage: "lineage".into(),
            epoch: 2,
            expires_at: LEASE_MS,
        };
        let valid = held(&current);
        for lease in [
            LeaseState {
                lineage: "prior-lineage",
                ..valid
            },
            LeaseState { epoch: 1, ..valid },
            LeaseState {
                held_by_caller: false,
                ..valid
            },
        ] {
            assert_no_admission(&Authority {
                lease: Some(lease),
                ..authority
            })
            .await;
        }
    }

    #[tokio::test]
    async fn ineligible_lease_callers_stop_before_admission_even_with_current_fence() {
        let cli = session(CallerKind::Cli, SessionMode::Normal);
        let read_only = session(CallerKind::Cli, SessionMode::ReadOnly);
        let mcp = session(CallerKind::Mcp, SessionMode::AllowDestructive);
        let agent = session(CallerKind::Agent, SessionMode::Normal);
        let current = Lease {
            task: "tsk_1".into(),
            agent: "agt_1".into(),
            run: "run_1".into(),
            lineage: "lineage".into(),
            epoch: 1,
            expires_at: LEASE_MS,
        };
        for (caller, session) in [
            (task(), &cli),
            (owner("other"), &cli),
            (owner(PROJECT), &read_only),
            (owner(PROJECT), &mcp),
            (owner(PROJECT), &agent),
        ] {
            assert_no_admission(&Authority {
                lease: Some(held(&current)),
                ..authority(&caller, session)
            })
            .await;
        }
    }

    async fn claim(storage: &dyn Storage, run: &'static str, now_ms: i64) -> Lease {
        let result = storage
            .transaction(owner(PROJECT), Lane::Claims, move |unit| {
                unit.claim_lease(
                    &NewLease {
                        task: "tsk_1".into(),
                        agent: "agt_1".into(),
                        run: run.into(),
                    },
                    now_ms,
                )
            })
            .await
            .unwrap();
        let ClaimOutcome::Granted(lease) = result else {
            panic!("expected to claim the lease, got {result:?}");
        };
        lease
    }

    #[tokio::test]
    async fn current_owner_and_holding_worker_can_renew_and_release() {
        let root = tempfile::tempdir().unwrap();
        let cli = session(CallerKind::Cli, SessionMode::Normal);
        for storage in storages(&root) {
            for caller in [owner(PROJECT), worker()] {
                let storage = storage.as_ref();
                let current = claim(storage, "run_1", 10).await;
                let authority = Authority {
                    lease: Some(held(&current)),
                    ..authority(&caller, &cli)
                };
                let renewed = renew_lease(storage, &authority, 20).await.unwrap();
                assert_eq!(
                    renewed,
                    Lease {
                        expires_at: 20 + LEASE_MS,
                        ..current.clone()
                    }
                );
                let snapshot = storage.read(owner(PROJECT)).await.unwrap();
                assert_eq!(
                    snapshot.read_lease(&current.task).await.unwrap(),
                    Some(renewed.clone())
                );
                drop(snapshot);
                assert_eq!(release_lease(storage, &authority).await.unwrap(), renewed);
                let snapshot = storage.read(owner(PROJECT)).await.unwrap();
                assert_eq!(snapshot.read_lease(&current.task).await.unwrap(), None);
            }
        }
    }

    #[tokio::test]
    async fn the_write_fence_protects_a_replacement_lease_after_authority_was_captured() {
        let root = tempfile::tempdir().unwrap();
        let cli = session(CallerKind::Cli, SessionMode::Normal);
        let caller = owner(PROJECT);
        for storage in storages(&root) {
            let storage = storage.as_ref();
            let original = claim(storage, "run_1", 10).await;
            let authority = Authority {
                lease: Some(held(&original)),
                ..authority(&caller, &cli)
            };
            release_lease(storage, &authority).await.unwrap();
            let replacement = claim(storage, "run_2", 30).await;
            assert!(replacement.epoch > original.epoch);

            let renew = renew_lease(storage, &authority, 40).await.unwrap_err();
            let release = release_lease(storage, &authority).await.unwrap_err();
            for error in [renew, release] {
                assert_eq!(error.code, ErrorCode::Conflict);
                assert_eq!(error.execution, Execution::NotExecuted);
            }
            let snapshot = storage.read(caller.clone()).await.unwrap();
            assert_eq!(
                snapshot.read_lease(&original.task).await.unwrap(),
                Some(replacement)
            );
        }
    }
}
