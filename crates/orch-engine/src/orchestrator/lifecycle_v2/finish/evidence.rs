use orch_core::store::{
    Caller, CommitEvidence, EntityKind, ReadSnapshot, Result, Revision, StoreError,
};
use orch_core::store::{intents::Intent, leases::Lease};
use std::sync::{Arc, Mutex};

#[derive(Clone)]
pub(super) enum Staged {
    Run { id: String, revision: Revision },
    Released(Lease),
    StartCompleted(Intent),
    NoEffect,
    Undecidable,
}
impl Staged {
    pub(super) fn with_start_completion(self, start: Option<Intent>) -> Self {
        // A run revision or released lease already witnesses the whole unit.
        match (self, start) {
            (Self::NoEffect, Some(done)) => Self::StartCompleted(done),
            (proof, _) => proof,
        }
    }
}

pub(super) struct Evidence {
    pub(super) caller: Caller,
    pub(super) staged: Mutex<Option<Staged>>,
}
impl Evidence {
    pub(super) fn new(caller: Caller) -> Arc<Self> {
        Arc::new(Self {
            caller,
            staged: Mutex::new(None),
        })
    }
}
#[async_trait::async_trait]
impl CommitEvidence for Evidence {
    async fn committed(&self, snapshot: &dyn ReadSnapshot) -> Result<bool> {
        if snapshot.caller() != &self.caller {
            return Err(StoreError::Unrepresentable);
        }
        let staged = self
            .staged
            .lock()
            .map_err(|_| StoreError::Unrepresentable)?
            .clone();
        match staged {
            None => Ok(false),
            Some(Staged::NoEffect) => Ok(true),
            Some(Staged::StartCompleted(done)) => {
                Ok(snapshot.read_intent(done.id).await?.as_ref() == Some(&done))
            }

            Some(Staged::Undecidable) => Err(StoreError::Unrepresentable),
            Some(Staged::Run { id, revision }) => {
                let row = snapshot
                    .get(EntityKind::Run, &id)
                    .await?
                    .ok_or(StoreError::Unrepresentable)?;
                match row.revision.get().cmp(&revision.get()) {
                    std::cmp::Ordering::Equal => Ok(true),
                    std::cmp::Ordering::Less => Ok(false),
                    std::cmp::Ordering::Greater => Err(StoreError::Unrepresentable),
                }
            }
            Some(Staged::Released(expected)) => Ok(snapshot
                .read_lease(&expected.task)
                .await?
                .is_none_or(|actual| !same_lease(&actual, &expected))),
        }
    }
}

pub(super) fn same_lease(a: &Lease, b: &Lease) -> bool {
    a.task == b.task
        && a.agent == b.agent
        && a.run == b.run
        && a.lineage == b.lineage
        && a.epoch == b.epoch
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_core::store::{Entity, Lane, StorageExt};
    fn caller() -> Caller {
        Caller {
            project: "p".into(),
            principal: orch_core::store::Principal::Owner {
                identity: "daemon".into(),
            },
        }
    }
    #[tokio::test]
    async fn final_revision_decides_applied_unapplied_and_rejects_impossible_states() {
        for kind in ["memory", "file", "sqlite"] {
            let f = crate::container::diagnostic_fixture::Fixture::new(kind).await;
            let s = f.storage.as_ref();
            let record = s
                .transaction(caller(), Lane::Entities, |u| {
                    u.create(Entity::Run(Box::new(orch_core::test_support::make_run())))
                })
                .await
                .unwrap();
            let evidence = Evidence::new(caller());
            let id = record.entity.id().to_owned();
            *evidence.staged.lock().unwrap() = Some(Staged::Run {
                id: id.clone(),
                revision: record.revision,
            });
            assert!(
                evidence
                    .committed(s.read(caller()).await.unwrap().as_ref())
                    .await
                    .unwrap()
            );
            *evidence.staged.lock().unwrap() = Some(Staged::Run {
                id: id.clone(),
                revision: record.revision.next().unwrap(),
            });
            assert!(
                !evidence
                    .committed(s.read(caller()).await.unwrap().as_ref())
                    .await
                    .unwrap()
            );
            *evidence.staged.lock().unwrap() = Some(Staged::Run {
                id: id.clone(),
                revision: record.revision,
            });
            s.transaction(caller(), Lane::Entities, move |u| {
                u.update(record.entity, record.revision)?;
                Ok(())
            })
            .await
            .unwrap();
            assert!(
                evidence
                    .committed(s.read(caller()).await.unwrap().as_ref())
                    .await
                    .is_err()
            );
            *evidence.staged.lock().unwrap() = Some(Staged::Run {
                id: "absent".into(),
                revision: Revision::ONE,
            });
            assert!(
                evidence
                    .committed(s.read(caller()).await.unwrap().as_ref())
                    .await
                    .is_err()
            );
            if let Some(sql) = &f.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
    #[tokio::test]
    async fn empty_noeffect_undecidable_and_other_caller_are_distinct() {
        for kind in ["memory", "file", "sqlite"] {
            let f = crate::container::diagnostic_fixture::Fixture::new(kind).await;
            let s = f.storage.as_ref();
            let e = Evidence::new(caller());
            let snapshot = s.read(caller()).await.unwrap();
            assert!(!e.committed(snapshot.as_ref()).await.unwrap());
            *e.staged.lock().unwrap() = Some(Staged::NoEffect);
            assert!(e.committed(snapshot.as_ref()).await.unwrap());
            *e.staged.lock().unwrap() = Some(Staged::Undecidable);
            assert!(e.committed(snapshot.as_ref()).await.is_err());
            let mut other = caller();
            other.project = "other".into();
            assert!(
                e.committed(s.read(other).await.unwrap().as_ref())
                    .await
                    .is_err()
            );
            drop(snapshot);
            if let Some(sql) = &f.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
    #[tokio::test]
    async fn release_evidence_compares_exact_identity_and_ignores_renewed_expiry() {
        for kind in ["memory", "file", "sqlite"] {
            let f = crate::container::diagnostic_fixture::Fixture::new(kind).await;
            let s = f.storage.as_ref();
            let lease = s
                .transaction(caller(), Lane::Claims, |u| {
                    let orch_core::store::leases::ClaimOutcome::Granted(l) = u.claim_lease(
                        &orch_core::store::leases::NewLease {
                            task: "t".into(),
                            agent: "a".into(),
                            run: "r".into(),
                        },
                        0,
                    )?
                    else {
                        panic!()
                    };
                    Ok(l)
                })
                .await
                .unwrap();
            let e = Evidence::new(caller());
            let mut renewed = lease.clone();
            renewed.expires_at += 1;
            *e.staged.lock().unwrap() = Some(Staged::Released(renewed));
            assert!(
                !e.committed(s.read(caller()).await.unwrap().as_ref())
                    .await
                    .unwrap()
            );
            let copy = lease.clone();
            s.transaction(caller(), Lane::Claims, move |u| {
                u.release_lease(&copy.task, &copy.lineage, copy.epoch)
            })
            .await
            .unwrap();
            assert!(
                e.committed(s.read(caller()).await.unwrap().as_ref())
                    .await
                    .unwrap()
            );
            s.transaction(caller(), Lane::Claims, |u| {
                u.claim_lease(
                    &orch_core::store::leases::NewLease {
                        task: "t".into(),
                        agent: "a".into(),
                        run: "new".into(),
                    },
                    0,
                )?;
                Ok(())
            })
            .await
            .unwrap();
            assert!(
                e.committed(s.read(caller()).await.unwrap().as_ref())
                    .await
                    .unwrap()
            );
            if let Some(sql) = &f.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}
