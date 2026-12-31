//! The one owner, project and store that claims are admitted for (#1057).
//!
//! Inactive: nothing builds one yet. A [`Provider`] is the only way to build an
//! [`Admission`] or to change its facts from outside this module's parent. It
//! keeps its admission to itself and binds it once: a refresh carries new facts
//! and a caller that is only compared. Another owner, project or store needs
//! this provider retired and a new one.
//!
//! The dispatcher that builds it must have authenticated the owner. The daemon
//! still attests every fact of [`AdmissionPolicy`] and calls
//! [`Provider::refresh`] when one changes. What the store holds itself (the
//! paused goals, the owner's `run_cap` and the leases) is read from the store.

use std::ops::Deref;
use std::sync::Arc;

use orch_core::clock::Clock;
use orch_core::scheduler::{Request, Scheduler};
use orch_core::store::attention::DiskSubject;
use orch_core::store::{Caller, Principal, StoreError};

use super::{
    Admission, AdmissionPolicy, ClaimAttempt, Pass, Planned, Selection, StoredInputError,
    TickStore, claim, select,
};
use crate::disk_floor::{FilesystemSpace, below_disk_floor};

/// What a refresh came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refresh {
    /// The replacement had its turn on the writer. Every earlier selection is
    /// stale, also when the facts are equal, and a later refresh or a
    /// retirement that was asked for first keeps these facts out.
    Fenced,
    /// Not the bound owner and project. Nothing changed.
    Unauthorized,
}

/// An [`Admission`] that stays with the authority it was bound for.
#[derive(Debug)]
pub struct Provider<H> {
    owner: Caller,
    admission: Admission<H>,
}

impl<H, T> Provider<H>
where
    H: Deref<Target = T>,
    T: TickStore + ?Sized,
{
    /// Bind the authenticated `owner` and its project to the opened store.
    /// `None` when the caller is not an owner.
    pub fn bind(store: H, owner: Caller, policy: AdmissionPolicy) -> Option<Self> {
        if !matches!(owner.principal, Principal::Owner { .. }) {
            return None;
        }
        let admission = Admission::new(store, owner.clone(), policy);
        Some(Self { owner, admission })
    }

    /// Admit new facts, for the bound owner and project only. A claim that
    /// reaches the writer after this call grants no selection made before it,
    /// and the call returns only after every claim already writing has
    /// committed or rolled back. An error, or a call dropped before it returns,
    /// admits nothing of the new facts.
    pub async fn refresh(
        &self,
        caller: &Caller,
        policy: AdmissionPolicy,
    ) -> Result<Refresh, StoreError> {
        if *caller != self.owner {
            return Ok(Refresh::Unauthorized);
        }
        self.admission.replace(self.owner.clone(), policy).await?;
        Ok(Refresh::Fenced)
    }

    /// Publish the daemon's facts at the settled saved-switch revision.
    pub(crate) async fn refresh_dispatch(
        &self,
        caller: &Caller,
        policy: AdmissionPolicy,
        revision: u64,
    ) -> Result<Refresh, StoreError> {
        if *caller != self.owner {
            return Ok(Refresh::Unauthorized);
        }
        self.admission
            .replace_at(self.owner.clone(), policy, Some(revision))
            .await?;
        if self
            .admission
            .current()
            .is_some_and(|context| context.dispatch_revision == Some(revision))
        {
            Ok(Refresh::Fenced)
        } else {
            Err(StoreError::Backend(orch_core::Error::other(
                "saved dispatch refresh did not become current",
            )))
        }
    }

    #[cfg(test)]
    pub(crate) fn dispatch_revision(&self) -> Option<(bool, u64)> {
        let current = self.admission.current()?;
        Some((current.policy.dispatch, current.dispatch_revision?))
    }

    /// [`select`] on the bound admission.
    pub async fn select<S: Scheduler>(
        &self,
        scheduler: S,
        page_limit: usize,
        request: Request,
        now_ms: i64,
    ) -> Result<Option<Selection<S>>, StoredInputError> {
        select(scheduler, &self.admission, page_limit, request, now_ms).await
    }

    /// Every pair and hold `scheduler` gives for `request` with the facts of
    /// `pass`, over one snapshot of the bound store. Read-only: it claims
    /// nothing, and a planned pair is only a proposal.
    pub async fn plan<S: Scheduler>(
        &self,
        scheduler: S,
        page_limit: usize,
        request: Request,
        pass: &Pass<'_>,
        now_ms: i64,
    ) -> Result<Planned, StoredInputError> {
        claim::plan(
            scheduler,
            &self.admission,
            page_limit,
            request,
            pass,
            now_ms,
        )
        .await
    }

    /// [`Selection::claim`] on the bound admission. A caller other than the
    /// bound owner and project is refused here, before the writer: a selection
    /// that another provider made would match its own caller.
    pub async fn claim<S: Scheduler + 'static>(
        &self,
        selection: Selection<S>,
        caller: Caller,
        run_id: String,
        clock: Arc<dyn Clock>,
    ) -> Result<ClaimAttempt, StoreError> {
        if caller != self.owner {
            return Ok(ClaimAttempt::Unauthorized);
        }
        selection
            .claim(&self.admission, caller, run_id, clock)
            .await
    }

    /// [`Provider::claim`] after a new observation of both filesystems (R85):
    /// the data directory, then the bound project's workspaces. `sample` is the
    /// daemon's trusted measurement of the subject it is given.
    ///
    /// A caller other than the bound one is refused before anything is sampled.
    /// Nothing is written when a sample fails, which returns its error, or when
    /// either filesystem is under its floor, which is [`ClaimAttempt::Stale`] as
    /// for any start check. The observations can only refuse: an admitted
    /// [`AdmissionPolicy::below_disk_floor`] still holds over a healthy pair,
    /// and a [`Provider::refresh`] made while they are taken leaves the
    /// selection stale.
    pub async fn claim_above_floor<S: Scheduler + 'static>(
        &self,
        selection: Selection<S>,
        caller: Caller,
        run_id: String,
        clock: Arc<dyn Clock>,
        mut sample: impl AsyncFnMut(DiskSubject) -> Result<FilesystemSpace, StoreError>,
    ) -> Result<ClaimAttempt, StoreError> {
        if caller != self.owner {
            return Ok(ClaimAttempt::Unauthorized);
        }
        let data = sample(DiskSubject::DataDirectory).await?;
        let workspaces = sample(DiskSubject::ProjectWorkspaces {
            project: self.owner.project.clone(),
        })
        .await?;
        if below_disk_floor(data, workspaces) {
            return Ok(ClaimAttempt::Stale);
        }
        self.claim(selection, caller, run_id, clock).await
    }

    /// [`Admission::retire`], for a store that is being closed or replaced.
    pub async fn retire(&self) -> Result<(), StoreError> {
        self.admission.retire().await
    }
}

#[cfg(test)]
mod tests {
    use orch_core::store::fake::FakeStorage;
    use orch_core::store::leases::Lease;
    use orch_core::store::{Entity, EntityKind, Lane, Record, Storage, StorageExt};
    use orch_core::test_support::{FixedClock, make_agent, make_task};

    use super::*;
    use crate::scheduler::LegacyScheduler;

    /// The floor of a filesystem too small for its 5% to matter.
    const FLOOR: u64 = 5 * 1024 * 1024 * 1024;
    const HEALTHY: FilesystemSpace = FilesystemSpace {
        available_bytes: FLOOR,
        total_bytes: FLOOR,
    };
    const LOW: FilesystemSpace = FilesystemSpace {
        available_bytes: FLOOR - 1,
        total_bytes: FLOOR,
    };
    const NOW: i64 = 5_000;

    type Bound<'a> = Provider<&'a FakeStorage>;

    fn owner() -> Caller {
        Caller {
            principal: Principal::Owner {
                identity: "owner".into(),
            },
            project: "synthetic".into(),
        }
    }

    fn subjects() -> [DiskSubject; 2] {
        [
            DiskSubject::DataDirectory,
            DiskSubject::ProjectWorkspaces {
                project: "synthetic".into(),
            },
        ]
    }

    /// One todo task and one agent that can take it.
    async fn seeded() -> FakeStorage {
        let store = FakeStorage::default();
        store
            .transaction(owner(), Lane::Entities, |unit| {
                unit.create(Entity::Task(Box::new(make_task())))?;
                unit.create(Entity::Agent(Box::new(make_agent())))?;
                Ok(())
            })
            .await
            .unwrap();
        store
    }

    fn bound(store: &FakeStorage) -> Bound<'_> {
        Provider::bind(store, owner(), AdmissionPolicy::new()).expect("an owner")
    }

    async fn pair(provider: &Bound<'_>) -> Selection<LegacyScheduler> {
        provider
            .select(LegacyScheduler, 10, Request::Tick, NOW)
            .await
            .unwrap()
            .expect("a pair")
    }

    async fn claim(
        provider: &Bound<'_>,
        selection: Selection<LegacyScheduler>,
        caller: Caller,
        sample: impl AsyncFnMut(DiskSubject) -> Result<FilesystemSpace, StoreError>,
    ) -> Result<ClaimAttempt, StoreError> {
        let clock = Arc::new(FixedClock::at(NOW));
        provider
            .claim_above_floor(selection, caller, "run-1".into(), clock, sample)
            .await
    }

    /// The task, the agent, the claim's run and every lease.
    async fn stored(store: &FakeStorage) -> (Vec<Option<Record>>, Vec<Lease>) {
        let snapshot = store.read(owner()).await.unwrap();
        let mut rows = Vec::new();
        for (kind, id) in [
            (EntityKind::Task, make_task().id),
            (EntityKind::Agent, make_agent().id),
            (EntityKind::Run, "run-1".into()),
        ] {
            rows.push(snapshot.get(kind, &id).await.unwrap());
        }
        (rows, snapshot.read_leases().await.unwrap())
    }

    #[tokio::test]
    async fn both_filesystems_at_the_floor_grant_the_claim() {
        let store = seeded().await;
        let provider = bound(&store);
        let selection = pair(&provider).await;
        let before = stored(&store).await;
        let mut sampled = Vec::new();
        let outcome = claim(&provider, selection, owner(), async |subject| {
            sampled.push(subject);
            Ok(HEALTHY)
        })
        .await
        .unwrap();
        assert!(
            matches!(outcome, ClaimAttempt::Claimed { .. }),
            "{outcome:?}"
        );
        assert_eq!(sampled, subjects());
        let after = stored(&store).await;
        assert_ne!(after, before, "a grant is seen by the rows read here");
        assert_eq!(after.1.len(), 1);
    }

    #[tokio::test]
    async fn either_filesystem_under_the_floor_refuses_without_writing() {
        for low in subjects() {
            let store = seeded().await;
            let provider = bound(&store);
            let selection = pair(&provider).await;
            let before = stored(&store).await;
            let outcome = claim(&provider, selection, owner(), async |subject| {
                Ok(if subject == low { LOW } else { HEALTHY })
            })
            .await
            .unwrap();
            assert!(
                matches!(outcome, ClaimAttempt::Stale),
                "{low:?} {outcome:?}"
            );
            assert_eq!(stored(&store).await, before, "{low:?}");
            // The refusal keeps the admission as it was: space can come back.
            let again = pair(&provider).await;
            let outcome = claim(&provider, again, owner(), async |_| Ok(HEALTHY))
                .await
                .unwrap();
            assert!(
                matches!(outcome, ClaimAttempt::Claimed { .. }),
                "{outcome:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_failed_sample_refuses_without_writing() {
        for failed in subjects() {
            let store = seeded().await;
            let provider = bound(&store);
            let selection = pair(&provider).await;
            let before = stored(&store).await;
            let outcome = claim(&provider, selection, owner(), async |subject| {
                if subject == failed {
                    Err(StoreError::InvalidCursor)
                } else {
                    Ok(HEALTHY)
                }
            })
            .await;
            assert!(
                matches!(outcome, Err(StoreError::InvalidCursor)),
                "{failed:?} {outcome:?}"
            );
            assert_eq!(stored(&store).await, before, "{failed:?}");
        }
    }

    #[tokio::test]
    async fn another_caller_is_refused_before_any_sample() {
        let store = seeded().await;
        let provider = bound(&store);
        let mut other_project = owner();
        other_project.project = "other".into();
        let mut other_owner = owner();
        other_owner.principal = Principal::Owner {
            identity: "other".into(),
        };
        for stranger in [other_project, other_owner] {
            let selection = pair(&provider).await;
            let before = stored(&store).await;
            let outcome = claim(&provider, selection, stranger, async |subject| {
                panic!("sampled {subject:?} for a stranger")
            })
            .await
            .unwrap();
            assert!(matches!(outcome, ClaimAttempt::Unauthorized), "{outcome:?}");
            assert_eq!(stored(&store).await, before);
        }
    }

    #[tokio::test]
    async fn a_refresh_during_the_sample_still_refuses_the_selection() {
        let mut full = AdmissionPolicy::new();
        full.below_disk_floor = true;
        // Equal facts fence too, and a healthy pair overrides neither.
        for facts in [full, AdmissionPolicy::new()] {
            let store = seeded().await;
            let provider = bound(&store);
            let selection = pair(&provider).await;
            let before = stored(&store).await;
            let outcome = claim(&provider, selection, owner(), async |_| {
                provider.refresh(&owner(), facts.clone()).await?;
                Ok(HEALTHY)
            })
            .await
            .unwrap();
            assert!(matches!(outcome, ClaimAttempt::Stale), "{outcome:?}");
            assert_eq!(stored(&store).await, before);
        }
    }
}
