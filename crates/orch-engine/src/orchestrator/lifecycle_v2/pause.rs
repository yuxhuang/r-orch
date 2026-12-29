//! Inactive R38 goal pause. One writer transaction pauses the goal and cancels
//! the tasks 1.0's pause cancels, ending the execution each one's lease stands
//! for as R37 does. It signals nothing: a recorded process is stopped by the
//! `process.stop` intent that the same transaction writes, which R28 replays
//! after the commit. A historical run of a cancelled task is left as it is.
use std::{collections::BTreeMap, sync::Arc};

use orch_core::{
    clock::{Clock, iso_from_epoch_ms},
    store::{
        Caller, Entity, EntityKind, Filter, Lane, PageRequest, Revision, Storage, StorageExt,
        StoreError, UnitOfWork,
        leases::Lease,
        request_keys::{KeyCheck, RequestScope},
    },
};
use orch_domain::{DomainError, GoalStatus, Task, TaskStatus};

use super::{
    super::claim_v2,
    cancel::Execution,
    finish::collector::{Collector, Cut, joined, standing_leases},
    start::same_lease,
};
use crate::container::{held_launch::request_hash, restart_authority::Authority};

/// The public operation that pauses a goal; it also activates and achieves one,
/// so the target status is part of the hashed body.
const OP: &str = "goal.status";

#[derive(Debug, Clone)]
pub(crate) struct Request {
    pub(crate) goal: String,
    pub(crate) revision: Revision,
    pub(crate) key: String,
}

pub(crate) type JoinedAnswer = Result<(bool, Option<String>), DomainError>;

#[derive(Clone)]
pub(super) struct Order {
    goal: String,
    expected: Option<Revision>,
    key: Option<(String, String)>,
    caller: Option<Caller>,
}

impl Order {
    pub(super) fn joined(
        caller: Caller,
        goal: String,
        expected: Option<Revision>,
        key: Option<(String, String)>,
    ) -> Self {
        Self {
            goal,
            expected,
            key,
            caller: Some(caller),
        }
    }
}

impl TryFrom<Request> for Order {
    type Error = StoreError;

    fn try_from(request: Request) -> Result<Self, StoreError> {
        let body = serde_json::to_vec(&(&request.goal, GoalStatus::Paused, request.revision))
            .map_err(|_| StoreError::Unrepresentable)?;
        Ok(Self {
            goal: request.goal,
            expected: Some(request.revision),
            key: Some((request.key, request_hash(&body))),
            caller: None,
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Paused,
    Replay,
    Applied(String),
    Replayed(Option<String>),
    CannotPause(GoalStatus),
    KeyConflict,
    ActiveExecution,
    NotPausable,
    RecoveryPending,
}

pub(super) struct Transaction {
    authority: Arc<Authority>,
    caller: Caller,
    clock: Arc<dyn Clock>,
}

// Each roster entry is found by run and fenced by the whole lease identity.
type Retained = BTreeMap<String, (Lease, Collector)>;

enum Phase {
    Preflight,
    Release {
        retained: Arc<Retained>,
        settled: Vec<Lease>,
    },
}

enum Attempt {
    Settle(Vec<Lease>),
    Done(Outcome, Vec<Lease>),
}

impl Attempt {
    fn declined(outcome: Outcome) -> Self {
        Self::Done(outcome, Vec::new())
    }
}

impl Transaction {
    pub(super) fn new(authority: Arc<Authority>, caller: Caller, clock: Arc<dyn Clock>) -> Self {
        Self {
            authority,
            caller,
            clock,
        }
    }

    #[cfg(test)]
    pub(super) async fn apply(&self, request: Request) -> Result<Outcome, StoreError> {
        self.authority.sample()?;
        let storage = self.authority.storage(&self.caller)?;
        self.commit(storage.as_ref(), request).await
    }

    #[cfg(test)]
    async fn commit(&self, storage: &dyn Storage, request: Request) -> Result<Outcome, StoreError> {
        let phase = Phase::Release {
            retained: Arc::default(),
            settled: Vec::new(),
        };
        match self.round(storage, &request.try_into()?, phase).await? {
            Attempt::Done(outcome, _) => Ok(outcome),
            Attempt::Settle(_) => Err(StoreError::Unrepresentable),
        }
    }

    pub(super) async fn apply_owned(
        &self,
        hold: impl Send + 'static,
        request: Request,
        retained: Vec<(Lease, Collector)>,
        retire: impl Fn(&Lease) + Send + 'static,
    ) -> Result<Outcome, StoreError> {
        self.apply_order_owned(hold, request.try_into()?, retained, retire)
            .await
    }

    pub(super) async fn apply_order_owned(
        &self,
        hold: impl Send + 'static,
        request: Order,
        retained: Vec<(Lease, Collector)>,
        retire: impl Fn(&Lease) + Send + 'static,
    ) -> Result<Outcome, StoreError> {
        let pause = Self::new(
            self.authority.clone(),
            self.caller.clone(),
            self.clock.clone(),
        );
        #[cfg(test)]
        let hooks = retention::PAUSE_HOOKS
            .try_with(|hooks| hooks.take())
            .unwrap_or_default();
        let operation = async move {
            let _hold = hold;
            pause.apply_order_retained(request, retained, retire).await
        };
        #[cfg(test)]
        let operation = retention::PAUSE_HOOKS.scope(std::cell::RefCell::new(hooks), operation);
        joined(tokio::spawn(operation)).await
    }

    #[cfg(test)]
    async fn apply_retained(
        &self,
        request: Request,
        retained: Vec<(Lease, Collector)>,
        retire: impl Fn(&Lease),
    ) -> Result<Outcome, StoreError> {
        self.apply_order_retained(request.try_into()?, retained, retire)
            .await
    }

    async fn apply_order_retained(
        &self,
        request: Order,
        retained: Vec<(Lease, Collector)>,
        retire: impl Fn(&Lease),
    ) -> Result<Outcome, StoreError> {
        self.authority.sample()?;
        let storage = self.authority.storage(&self.caller)?;
        let mut by_run = Retained::new();
        for (lease, collector) in retained {
            // The registration is authoritative when also found in left runs.
            by_run
                .entry(lease.run.clone())
                .or_insert((lease, collector));
        }
        let retained = Arc::new(by_run);
        let mut cuts = Vec::<(Lease, Cut)>::new();
        let result = async {
            let mut needed = if retained.is_empty() {
                Vec::new()
            } else {
                match self
                    .round(storage.as_ref(), &request, Phase::Preflight)
                    .await?
                {
                    Attempt::Settle(leases) => leases,
                    Attempt::Done(..) => Vec::new(),
                }
            };
            #[cfg(test)]
            retention::run_hook(|hooks| hooks.after_preflight.take()).await;

            loop {
                for lease in needed {
                    if let Some((held, collector)) = retained.get(&lease.run)
                        && same_lease(held, &lease)
                    {
                        cuts.push((lease.clone(), collector.cut()));
                        #[cfg(test)]
                        retention::before_settlement(&lease)?;
                        collector
                            .settle(storage.clone(), &self.caller, &lease)
                            .await?;
                    }
                }
                // The gate prevents the roster from growing. A deferred unit
                // requires at least one cut it has never requested before.
                #[cfg(test)]
                {
                    retention::run_hook(|hooks| hooks.after_settlement.take()).await;
                    retention::before_release()?;
                }
                let phase = Phase::Release {
                    retained: retained.clone(),
                    settled: cuts.iter().map(|(lease, _)| lease.clone()).collect(),
                };
                match self.round(storage.as_ref(), &request, phase).await? {
                    Attempt::Done(outcome, released) => return Ok((outcome, released)),
                    Attempt::Settle(leases) => {
                        #[cfg(test)]
                        retention::run_hook(|hooks| hooks.release_deferred.take()).await;
                        needed = leases;
                    }
                }
            }
        }
        .await;

        if let Ok((Outcome::Paused | Outcome::Applied(_), released)) = &result {
            cuts.retain_mut(|(lease, cut)| {
                if released.iter().any(|ended| same_lease(ended, lease)) {
                    cut.mark_released();
                    retire(lease);
                    false
                } else {
                    true
                }
            });
        }
        for (lease, collector) in retained.values() {
            if !cuts.iter().any(|(held, _)| same_lease(held, lease))
                && let Some(cut) = collector.pending_cut()
            {
                cuts.push((lease.clone(), cut));
            }
        }
        if !cuts.is_empty() {
            let leases = cuts.iter().map(|(lease, _)| lease.clone()).collect();
            let readback = async {
                #[cfg(test)]
                retention::before_readback()?;
                standing_leases(storage.as_ref(), self.caller.clone(), leases).await
            }
            .await;
            if let Ok(standing) = readback {
                for ((lease, cut), stands) in cuts.into_iter().zip(standing) {
                    if stands {
                        cut.give_up();
                    } else {
                        cut.release();
                        retire(&lease);
                    }
                }
            }
            // An unavailable answer leaves the cuts, and any release samples,
            // in the collectors for the next owner.
        }
        result.map(|(outcome, _)| outcome)
    }

    async fn round(
        &self,
        storage: &dyn Storage,
        request: &Order,
        phase: Phase,
    ) -> Result<Attempt, StoreError> {
        let request = request.clone();
        let caller = request.caller.as_ref().unwrap_or(&self.caller).clone();
        let keyed = request
            .key
            .as_ref()
            .map(|(key, hash)| RequestScope::of(&caller, key).map(|scope| (scope, hash.clone())))
            .transpose()?;
        let now = self.clock.now_ms();
        let session = self.authority.session.clone();
        #[cfg(test)]
        let session = {
            let mut session = session;
            if retention::stale_session() {
                session.sequence += 1;
            }
            session
        };
        storage
            .transaction(caller, Lane::Entities, move |unit| {
                if unit.get_restart_session()?.as_ref() != Some(&session) {
                    return Err(StoreError::StaleEpoch);
                }
                if let Some((scope, hash)) = &keyed {
                    let replay = match unit.check_request_key(scope, OP, hash, now)? {
                        KeyCheck::Replay(text) => Some(Some(text)),
                        KeyCheck::ReplayWithoutResult => Some(None),
                        KeyCheck::Mismatch => return Ok(Attempt::declined(Outcome::KeyConflict)),
                        KeyCheck::New => None,
                    };
                    if let Some(replay) = replay {
                        let outcome = if request.caller.is_some() {
                            Outcome::Replayed(replay)
                        } else {
                            Outcome::Replay
                        };
                        return Ok(Attempt::declined(outcome));
                    }
                }

                let row = match request.expected {
                    Some(expected) => {
                        claim_v2::selected(unit, EntityKind::Goal, &request.goal, expected)?
                    }
                    None => unit.get(EntityKind::Goal, &request.goal)?.ok_or_else(|| {
                        StoreError::Backend(DomainError::GoalNotFound(request.goal.clone()).into())
                    })?,
                };
                let Entity::Goal(mut goal) = row.entity else {
                    return Err(StoreError::Unrepresentable);
                };
                if !goal.status.can_transition_to(GoalStatus::Paused) {
                    let outcome = if request.caller.is_some() {
                        Outcome::CannotPause(goal.status)
                    } else {
                        Outcome::NotPausable
                    };
                    return Ok(Attempt::declined(outcome));
                }
                // 1.0 reads an empty assignee as unassigned.
                let assignee = goal.assignee.clone().filter(|id| !id.is_empty());
                let pending = match &assignee {
                    Some(assignee) => pending_tasks(unit, &request.goal, assignee)?,
                    None => Vec::new(),
                };
                // Expiry does not end a lease, so an expired one still names
                // the run to end. Rows that do not describe one execution are
                // custody that recovery or the run's supervisor settles. Judge
                // every lease before the first write: this callback commits
                // whatever it has staged.
                let mut executions = Vec::new();
                for (task, _) in &pending {
                    if let Some(lease) = unit.get_lease(&task.id)? {
                        match Execution::of(unit, lease)? {
                            Some(execution) => executions.push(execution),
                            None => return Ok(Attempt::declined(Outcome::ActiveExecution)),
                        }
                    }
                }

                let released: Vec<_> = executions.iter().map(|run| run.lease().clone()).collect();
                let Phase::Release { retained, settled } = phase else {
                    return Ok(Attempt::Settle(released));
                };
                let needs_settlement = |lease: &&Lease| {
                    retained
                        .get(&lease.run)
                        .is_some_and(|(held, _)| same_lease(held, lease))
                        && !settled.iter().any(|held| same_lease(held, lease))
                };
                let missing = released
                    .iter()
                    .filter(needs_settlement)
                    .cloned()
                    .collect::<Vec<_>>();
                if !missing.is_empty() {
                    return Ok(Attempt::Settle(missing));
                }
                for lease in &released {
                    if let Some((held, collector)) = retained.get(&lease.run)
                        && same_lease(held, lease)
                    {
                        collector.sample_release(unit, &lease.run)?;
                    }
                }

                let at = iso_from_epoch_ms(now);
                goal.status = GoalStatus::Paused;
                goal.updated_at = Some(at.clone());
                let record = unit.update(Entity::Goal(goal), row.revision)?;
                for (mut task, revision) in pending {
                    let id = task.id.clone();
                    task.status = TaskStatus::Cancelled;
                    task.updated_at = at.clone();
                    unit.update(Entity::Task(task), revision)?;
                    unit.delete_retry(&id)?;
                }
                // Before the autonomy write: an execution updates its agent at
                // the revision read above.
                for execution in executions {
                    execution.end(unit, now)?;
                }
                if let Some(assignee) = &assignee {
                    end_autonomy_after_last_goal(unit, assignee)?;
                }
                let outcome = if request.caller.is_some() {
                    let Entity::Goal(goal) = record.entity else {
                        return Err(StoreError::Unrepresentable);
                    };
                    #[derive(serde::Serialize)]
                    struct Versioned {
                        entity: Box<orch_domain::Goal>,
                        revision: Revision,
                    }
                    let text = serde_json::to_string(&Versioned {
                        entity: goal,
                        revision: record.revision,
                    })
                    .map_err(|_| StoreError::Unrepresentable)?;
                    Outcome::Applied(text)
                } else {
                    Outcome::Paused
                };
                if let Some((scope, hash)) = keyed {
                    let text = match &outcome {
                        Outcome::Applied(text) => text.as_str(),
                        _ => "paused",
                    };
                    unit.store_request_key(&scope, OP, &hash, text, now)?;
                }
                Ok(Attempt::Done(outcome, released))
            })
            .await
    }
}

/// The tasks 1.0's pause cancels: this goal's `todo` and `retrying` autonomous
/// tasks of its assignee. Every page is read before the first write, so no
/// write moves a row under a cursor.
fn pending_tasks(
    unit: &dyn UnitOfWork,
    goal: &str,
    assignee: &str,
) -> Result<Vec<(Box<Task>, Revision)>, StoreError> {
    let mut pending = Vec::new();
    for status in [TaskStatus::Todo, TaskStatus::Retrying] {
        let filter = Filter::Tasks {
            status: Some(status),
            goal: Some(goal.into()),
        };
        let mut page = PageRequest::default();
        loop {
            let next = unit.list(&filter, &page)?;
            for row in next.items {
                let Entity::Task(task) = row.entity else {
                    return Err(StoreError::Unrepresentable);
                };
                if task.assignee.as_deref() == Some(assignee) && task.is_autonomous() {
                    pending.push((task, row.revision));
                }
            }
            match next.next_cursor {
                Some(cursor) => page.cursor = Some(cursor),
                None => break,
            }
        }
    }
    Ok(pending)
}

/// As 1.0: the assignee stays autonomous while another of its goals is active.
/// A deleted agent, or a peer's, has no row here.
fn end_autonomy_after_last_goal(
    unit: &mut dyn UnitOfWork,
    assignee: &str,
) -> Result<(), StoreError> {
    let filter = Filter::Goals {
        status: Some(GoalStatus::Active),
    };
    let mut page = PageRequest::default();
    loop {
        let next = unit.list(&filter, &page)?;
        if next.items.iter().any(|row| {
            matches!(&row.entity, Entity::Goal(goal) if goal.assignee.as_deref() == Some(assignee))
        }) {
            return Ok(());
        }
        match next.next_cursor {
            Some(cursor) => page.cursor = Some(cursor),
            None => break,
        }
    }
    if let Some(row) = unit.get(EntityKind::Agent, assignee)?
        && let Entity::Agent(mut agent) = row.entity
        && agent.autonomous != Some(false)
    {
        agent.autonomous = Some(false);
        unit.update(Entity::Agent(agent), row.revision)?;
    }
    Ok(())
}

#[cfg(test)]
mod assembled;
#[cfg(test)]
mod retention;
#[cfg(test)]
mod transactions;

#[cfg(test)]
mod joined_tests {
    use super::*;
    use crate::orchestrator::lifecycle_v2::assembly::recovery_fixture;
    use orch_core::{store::Principal, test_support::clock::FixedClock};
    use serde_json::{Value, json};

    #[tokio::test]
    async fn joined_pause_uses_optional_revision_and_the_authenticated_receipt() {
        let root = tempfile::tempdir().expect("an invented project");
        let data = recovery_fixture::data(&root.path().join("data"));
        let owner = |identity: &str| Caller {
            project: "joined-pause-fixture".into(),
            principal: Principal::Owner {
                identity: identity.into(),
            },
        };
        let base = owner("runtime");
        let caller = owner("session");
        let (storage, _) = recovery_fixture::sqlite(&data);
        let authority = Authority::begin(Arc::clone(&storage), base.clone())
            .await
            .expect("a fresh restart session");
        let transaction = Transaction::new(
            Arc::new(authority),
            base.clone(),
            Arc::new(FixedClock::at(0)),
        );
        let pause = |goal: &str, expected, key| {
            transaction.apply_order_owned(
                (),
                Order::joined(caller.clone(), goal.to_owned(), expected, key),
                Vec::new(),
                |_| {},
            )
        };
        storage.transaction(base.clone(), Lane::Entities, |unit| {
            let at = iso_from_epoch_ms(0);
            for (id, assignee) in [("goal_keyed", Some("agt_local")), ("goal_plain", None)] {
                let goal = serde_json::from_value(json!({
                    "id": id, "title": "invented", "description": "", "status": "active",
                    "assignee": assignee, "created_at": at
                })).expect("the seeded goal");
                unit.create(Entity::Goal(Box::new(goal)))?;
            }
            let task = serde_json::from_value(json!({
                "id": "tsk_child", "title": "invented child", "description": "", "status": "todo",
                "priority": 2, "assignee": "agt_local", "goalId": "goal_keyed", "labels": ["autonomous"],
                "created_at": at, "updated_at": at, "attempts": 0, "max_attempts": 3
            })).expect("the seeded child");
            unit.create(Entity::Task(Box::new(task)))?;
            Ok(())
        }).await.expect("store fixture goal and task");

        let key = "joined-pause-proof-key";
        let hash = "1".repeat(64);
        let request_key = || Some((key.to_owned(), hash.clone()));
        let stale = pause(
            "goal_keyed",
            Some(Revision::ONE.next().expect("revision two")),
            request_key(),
        )
        .await
        .expect_err("the comparison refused before the first write");
        assert!(matches!(stale, StoreError::StaleRevision { .. }));
        let Outcome::Applied(text) = pause("goal_keyed", Some(Revision::ONE), request_key())
            .await
            .expect("the pause settled")
        else {
            panic!("the pause applied");
        };
        let reply: Value = serde_json::from_str(&text).expect("a JSON receipt");
        assert_eq!(reply["entity"]["status"], "paused");
        assert_eq!(reply["revision"], 2);
        assert_eq!(
            pause("goal_keyed", Some(Revision::ONE), request_key())
                .await
                .expect("the replay settled"),
            Outcome::Replayed(Some(text)),
        );

        let view = storage
            .read(caller.clone())
            .await
            .expect("the project is readable");
        let task = view
            .get(EntityKind::Task, "tsk_child")
            .await
            .expect("read the child")
            .expect("the child exists");
        assert!(matches!(task.entity, Entity::Task(task) if task.status == TaskStatus::Cancelled));
        drop(view);
        let base_scope = RequestScope::of(&base, key).expect("a valid key scope");
        let absent = storage
            .transaction(base, Lane::Entities, move |unit| {
                unit.check_request_key(&base_scope, OP, &hash, 0)
            })
            .await
            .expect("look up the other owner's key");
        assert!(matches!(absent, KeyCheck::New));
        let Outcome::Applied(text) = pause("goal_plain", None, None)
            .await
            .expect("the plain pause settled")
        else {
            panic!("the plain pause applied");
        };
        let reply: Value = serde_json::from_str(&text).expect("a JSON receipt");
        assert_eq!(reply["entity"]["status"], "paused");
        assert_eq!(reply["revision"], 2);
        storage.close().await.expect("the fixture storage closes");
    }
}
