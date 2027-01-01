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
    Admission, AdmissionPolicy, AdmittedPlan, ClaimAttempt, Pass, PlanEvidence, PlanInput, Planned,
    Selection, StoredInputError, TickStore, claim, select,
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

    /// The inactive joined proposal, bound to the authenticated caller before
    /// any read. Only its existing writer may act on the returned evidence.
    pub(crate) async fn plan_admitted<S: Scheduler>(
        &self,
        scheduler: S,
        input: PlanInput<'_>,
    ) -> Result<AdmittedPlan, StoredInputError> {
        if *input.caller != self.owner {
            return Ok(AdmittedPlan::NotAdmitted);
        }
        claim::plan_admitted(scheduler, &self.admission, input).await
    }

    /// Check the exact context on the writer, after replay and before effects.
    pub(crate) fn plan_context_is_current<A>(&self, evidence: &PlanEvidence<A>) -> bool {
        self.admission.stands()(&evidence.admitted)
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
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;
    use orch_core::store::fake::FakeStorage;
    use orch_core::store::leases::Lease;
    use orch_core::store::{
        CommitEvidence, Entity, EntityKind, Lane, ReadSnapshot, Record, Storage, StorageExt,
        WriteWork,
    };
    use orch_core::test_support::{FixedClock, make_agent, make_task};
    use orch_domain::{Goal, GoalStatus, TaskStatus};

    use super::*;
    use crate::joined_controls::Origin;
    use crate::scheduler::LegacyScheduler;
    use crate::scheduler::stored::TickSnapshot;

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

    /// Count the planner snapshots and forbid access through any other read.
    struct PlanningStore<'a> {
        store: &'a FakeStorage,
        reads: AtomicUsize,
    }

    #[async_trait]
    impl Storage for PlanningStore<'_> {
        async fn read(&self, _: Caller) -> Result<Box<dyn ReadSnapshot>, StoreError> {
            panic!("planning must read through its tick snapshot")
        }

        async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> Result<(), StoreError> {
            panic!("planning must not write")
        }

        async fn write_daemon_owned(
            &self,
            caller: Caller,
            lane: Lane,
            work: WriteWork,
            evidence: Arc<dyn CommitEvidence>,
        ) -> Result<(), StoreError> {
            self.store
                .write_daemon_owned(caller, lane, work, evidence)
                .await
        }
    }

    #[async_trait]
    impl TickStore for PlanningStore<'_> {
        async fn tick_snapshot(&self, caller: Caller) -> Result<Box<dyn TickSnapshot>, StoreError> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.store.tick_snapshot(caller).await
        }
    }

    #[tokio::test]
    async fn a_foreign_joined_plan_is_refused_before_any_read() {
        let store = seeded().await;
        let probe = PlanningStore {
            store: &store,
            reads: AtomicUsize::new(0),
        };
        let provider = Provider::bind(&probe, owner(), AdmissionPolicy::new()).expect("an owner");
        let none = BTreeSet::new();
        let pass = Pass {
            origin: Origin::Automatic,
            controller: None,
            below_disk_floor: false,
            skip_tasks: &none,
            skip_agents: &none,
        };
        for caller in [
            Caller {
                project: "other".into(),
                ..owner()
            },
            Caller {
                principal: Principal::Owner {
                    identity: "other".into(),
                },
                ..owner()
            },
        ] {
            let answer = provider
                .plan_admitted(
                    LegacyScheduler,
                    PlanInput {
                        caller: &caller,
                        request: Request::Tick,
                        pass: &pass,
                        remote: &[],
                        page_limit: 1,
                        now_ms: NOW,
                    },
                )
                .await
                .expect("foreign callers are refused without a store error");
            assert!(matches!(answer, AdmittedPlan::NotAdmitted), "{answer:?}");
        }
        assert_eq!(probe.reads.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn joined_candidates_keep_their_single_snapshot_marks_and_admission() {
        for exhausted in [false, true] {
            let store = FakeStorage::default();
            let mut task = make_task();
            let mut agent = make_agent();
            let goal = Goal {
                id: "goal_synthetic".into(),
                title: "Synthetic goal".into(),
                description: String::new(),
                status: GoalStatus::Active,
                assignee: None,
                created_at: task.created_at.clone(),
                updated_at: None,
            };
            task.goal_id = Some(goal.id.clone());
            if exhausted {
                task.status = TaskStatus::Retrying;
                task.attempts = task.max_attempts;
                task.assignee = Some(agent.id.clone());
            }
            let mut skipped = agent.clone();
            skipped.id = "skipped".into();
            let skipped_id = skipped.id.clone();
            let pair = (task.id.clone(), agent.id.clone());
            // The actual agent is past the first page and has a newer revision.
            agent.role = Some("original".into());
            let (task_mark, agent_mark) = store
                .transaction(owner(), Lane::Entities, move |unit| {
                    unit.create(Entity::Goal(Box::new(goal)))?;
                    unit.create(Entity::Agent(Box::new(skipped)))?;
                    let t = unit.create(Entity::Task(Box::new(task)))?;
                    let a = unit.create(Entity::Agent(Box::new(agent.clone())))?;
                    agent.role = Some("updated".into());
                    let a = unit.update(Entity::Agent(Box::new(agent)), a.revision)?;
                    Ok(((t.revision, t.position), (a.revision, a.position)))
                })
                .await
                .expect("the planning rows are stored");
            let probe = PlanningStore {
                store: &store,
                reads: AtomicUsize::new(0),
            };
            let policy = AdmissionPolicy::new();
            let caller = owner();
            let provider =
                Provider::bind(&probe, caller.clone(), policy.clone()).expect("an owner");
            provider
                .refresh_dispatch(&caller, policy.clone(), 7)
                .await
                .expect("the revision is admitted");
            let before = stored(&store).await;
            let none = BTreeSet::new();
            let skip_agents = BTreeSet::from([skipped_id]);
            let pass = Pass {
                origin: Origin::Automatic,
                controller: Some("controller".into()),
                below_disk_floor: false,
                skip_tasks: &none,
                skip_agents: &skip_agents,
            };
            let answer = provider
                .plan_admitted(
                    LegacyScheduler,
                    PlanInput {
                        caller: &caller,
                        request: Request::Tick,
                        pass: &pass,
                        remote: &[],
                        page_limit: 1,
                        now_ms: NOW,
                    },
                )
                .await
                .expect("one complete planning snapshot");
            let AdmittedPlan::Proposed(evidence) = answer else {
                panic!("expected a candidate: {answer:?}")
            };
            assert_eq!(probe.reads.load(Ordering::SeqCst), 1);
            assert_eq!(stored(&store).await, before);
            assert_eq!(
                (
                    evidence.pair.task_id.as_str(),
                    evidence.pair.agent_id.as_str()
                ),
                (pair.0.as_str(), pair.1.as_str())
            );
            assert_eq!((evidence.task, evidence.agent), (task_mark, agent_mark));
            assert!(evidence.goal_seen);
            assert_eq!(evidence.exhausted, exhausted);
            assert_eq!(evidence.request, Request::Tick);
            assert_eq!(evidence.origin, pass.origin);
            assert_eq!(evidence.controller, None, "the selected task is ordinary");
            assert_eq!(evidence.admitted.caller, caller);
            assert_eq!(evidence.admitted.dispatch_revision, Some(7));
            assert!(provider.plan_context_is_current(&evidence));
            let other =
                Provider::bind(&probe, caller.clone(), policy.clone()).expect("another binding");
            assert!(!other.plan_context_is_current(&evidence));
            provider
                .refresh_dispatch(&caller, policy, 7)
                .await
                .expect("identical facts are refreshed");
            assert!(!provider.plan_context_is_current(&evidence));
        }
    }

    #[tokio::test]
    async fn an_offline_projection_does_not_hide_an_independent_local_candidate() {
        use crate::scheduler::stored::RemoteCandidate;
        use orch_domain::RemoteRef;

        let store = FakeStorage::default();
        let mut projected = make_agent();
        projected.id = "remote@worker".into();
        projected.capabilities = vec!["synthetic-platform".into()];
        projected.remote = Some(RemoteRef {
            alias: "worker".into(),
            online: false,
        });
        let mut projection = RemoteCandidate {
            agent: projected,
            generation: (2, 5),
            instance: "synthetic-worker".into(),
        };
        let mut assigned = make_task();
        assigned.id = "tsk_peer".into();
        assigned.priority = 1;
        assigned.assignee = Some(projection.agent.id.clone());
        assigned.labels = vec!["cap:synthetic-platform".into()];
        let unassigned = make_task();
        let local = make_agent();
        let local_pair = (unassigned.id.clone(), local.id.clone());
        store
            .transaction(owner(), Lane::Entities, move |unit| {
                unit.create(Entity::Task(Box::new(assigned)))?;
                unit.create(Entity::Task(Box::new(unassigned)))?;
                unit.create(Entity::Agent(Box::new(local)))?;
                Ok(())
            })
            .await
            .expect("seed tasks and the local agent");
        let caller = owner();
        let provider =
            Provider::bind(&store, caller.clone(), AdmissionPolicy::new()).expect("an owner");
        let skips = BTreeSet::new();
        let pass = Pass {
            origin: Origin::Automatic,
            controller: None,
            below_disk_floor: false,
            skip_tasks: &skips,
            skip_agents: &skips,
        };
        let plan = async |remote: &[RemoteCandidate]| {
            provider
                .plan_admitted(
                    LegacyScheduler,
                    PlanInput {
                        caller: &caller,
                        request: Request::Tick,
                        pass: &pass,
                        remote,
                        page_limit: 1,
                        now_ms: NOW,
                    },
                )
                .await
                .expect("a complete planning snapshot")
        };

        let AdmittedPlan::Proposed(local) = plan(std::slice::from_ref(&projection)).await else {
            panic!("an independent local pair should be proposed");
        };
        assert_eq!((local.pair.task_id, local.pair.agent_id), local_pair);

        projection
            .agent
            .remote
            .as_mut()
            .expect("the projection is remote")
            .online = true;
        let AdmittedPlan::Remote(selected) = plan(std::slice::from_ref(&projection)).await else {
            panic!("the now eligible remote pair should be proposed first");
        };
        assert_eq!(selected.pair.task_id, "tsk_peer");
        assert_eq!(selected.pair.agent_id, projection.agent.id);
        assert_eq!(selected.agent.generation, (2, 5));
        assert_eq!(selected.agent.instance, "synthetic-worker");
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
