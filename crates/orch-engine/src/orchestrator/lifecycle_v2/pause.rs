//! Inactive R38 goal pause. One writer transaction pauses the goal and cancels
//! the tasks 1.0's pause cancels, ending the execution each one's lease stands
//! for as R37 does. It signals nothing: a recorded process is stopped by the
//! `process.stop` intent that the same transaction writes, which R28 replays
//! after the commit. A historical run of a cancelled task is left as it is.
use std::{collections::BTreeMap, future::Future, sync::Arc};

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

/// How a unit knows an order: whose it is and which key it answers.
struct Bound {
    caller: Caller,
    keyed: Option<(RequestScope, String)>,
}

impl Transaction {
    pub(super) fn new(authority: Arc<Authority>, caller: Caller, clock: Arc<dyn Clock>) -> Self {
        Self {
            authority,
            caller,
            clock,
        }
    }

    fn bound(&self, order: &Order) -> Result<Bound, StoreError> {
        let caller = order.caller.clone().unwrap_or_else(|| self.caller.clone());
        let keyed = order
            .key
            .as_ref()
            .map(|(key, hash)| RequestScope::of(&caller, key).map(|scope| (scope, hash.clone())))
            .transpose()?;
        Ok(Bound { caller, keyed })
    }

    /// What `order`'s key already answers, read in a unit of its own before
    /// the barrier, so that a stored reply outlives the barrier's refusals: a
    /// caller that lost a committed pause's answer is answered from its key
    /// while recovery still holds, and nothing is recovered for it (R45). The
    /// release unit asks again, which covers a pause that commits between the
    /// two reads.
    pub(super) fn answered<'a>(
        &'a self,
        order: &Order,
    ) -> impl Future<Output = Result<Option<Outcome>, StoreError>> + Send + 'a {
        let bound = self.bound(order);
        async move {
            let Bound { caller, keyed } = bound?;
            let Some((scope, hash)) = keyed else {
                return Ok(None);
            };
            self.authority.sample()?;
            let storage = self.authority.storage(&self.caller)?;
            let now = self.clock.now_ms();
            let session = self.authority.session.clone();
            storage
                .transaction(caller, Lane::Entities, move |unit| {
                    if unit.get_restart_session()?.as_ref() != Some(&session) {
                        return Err(StoreError::StaleEpoch);
                    }
                    Ok(match unit.check_request_key(&scope, OP, &hash, now)? {
                        KeyCheck::Replay(text) => Some(Outcome::Replayed(Some(text))),
                        KeyCheck::ReplayWithoutResult => Some(Outcome::Replayed(None)),
                        KeyCheck::Mismatch => Some(Outcome::KeyConflict),
                        KeyCheck::New => None,
                    })
                })
                .await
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
        let Bound { caller, keyed } = self.bound(&request)?;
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
                    // Match the flat protocol 3 reply without a wire-crate dependency.
                    #[derive(serde::Serialize)]
                    struct Versioned {
                        #[serde(flatten)]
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
        assert!(reply.get("entity").is_none());
        assert_eq!(reply["revision"], 2);
        let goal: orch_domain::Goal = serde_json::from_value(reply).expect("a flat goal receipt");
        assert_eq!(goal.id, "goal_keyed");
        assert_eq!(goal.status, GoalStatus::Paused);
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
        assert!(reply.get("entity").is_none());
        assert_eq!(reply["revision"], 2);
        let goal: orch_domain::Goal = serde_json::from_value(reply).expect("a flat goal receipt");
        assert_eq!(goal.id, "goal_plain");
        assert_eq!(goal.status, GoalStatus::Paused);
        storage.close().await.expect("the fixture storage closes");
    }

    /// The lookup before the barrier answers only the authenticated caller's
    /// own key and body, and only under the restart session that may write.
    #[tokio::test]
    async fn the_lookup_before_the_barrier_is_scoped_to_the_caller_and_restart_fenced() {
        let root = tempfile::tempdir().expect("an invented project");
        let data = recovery_fixture::data(&root.path().join("data"));
        let owner = |identity: &str| Caller {
            project: "joined-pause-lookup".into(),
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
        let key = "joined-pause-lookup-key";
        let order = |caller: &Caller, key: Option<(&str, &str)>| {
            Order::joined(
                caller.clone(),
                "goal_any".into(),
                None,
                key.map(|(key, hash)| (key.to_owned(), hash.to_owned())),
            )
        };
        let keyed = |caller: &Caller, hash: &str| order(caller, Some((key, hash)));
        let body = "3".repeat(64);
        // An unkeyed order has nothing to look up, and a fresh key answers nothing.
        assert_eq!(
            transaction
                .answered(&order(&caller, None))
                .await
                .expect("an unkeyed lookup"),
            None
        );
        assert_eq!(
            transaction
                .answered(&keyed(&caller, &body))
                .await
                .expect("a fresh lookup"),
            None
        );
        storage
            .transaction(base.clone(), Lane::Entities, |unit| {
                let goal = serde_json::from_value(json!({
                    "id": "goal_any", "title": "invented", "description": "", "status": "active",
                    "created_at": iso_from_epoch_ms(0)
                }))
                .expect("the seeded goal");
                unit.create(Entity::Goal(Box::new(goal)))?;
                Ok(())
            })
            .await
            .expect("store the fixture goal");
        let Outcome::Applied(text) = transaction
            .apply_order_owned((), keyed(&caller, &body), Vec::new(), |_| {})
            .await
            .expect("the pause applied")
        else {
            panic!("the pause applied");
        };
        // The same caller, key and body are answered the receipt.
        assert_eq!(
            transaction
                .answered(&keyed(&caller, &body))
                .await
                .expect("the replay lookup"),
            Some(Outcome::Replayed(Some(text)))
        );
        // The same key with another body is a conflict.
        assert_eq!(
            transaction
                .answered(&keyed(&caller, &"4".repeat(64)))
                .await
                .expect("the conflict lookup"),
            Some(Outcome::KeyConflict)
        );
        // Another caller's scope holds nothing, even with the same key and body.
        assert_eq!(
            transaction
                .answered(&keyed(&owner("other"), &body))
                .await
                .expect("the other caller's lookup"),
            None
        );
        // A superseded authority is fenced: as a later generation would leave
        // it, its session no longer names the stored one, and its lookup
        // refuses before it reads the receipt.
        let mut transaction = transaction;
        Arc::get_mut(&mut transaction.authority)
            .expect("this proof holds the only authority")
            .session
            .sequence += 1;
        assert!(matches!(
            transaction.answered(&keyed(&caller, &body)).await,
            Err(StoreError::StaleEpoch)
        ));
        storage.close().await.expect("the fixture storage closes");
    }

    /// The joined pause cancels a leased task as the proof entry does: its run
    /// ends in the same unit, so the Runs store changes with the goal and task.
    #[tokio::test]
    async fn joined_pause_ends_the_run_of_the_leased_task_it_cancels() {
        use orch_core::store::leases::ClaimedRunOutcome;
        use orch_domain::{AgentStatus, RunStatus};

        let root = tempfile::tempdir().expect("an invented project");
        let data = recovery_fixture::data(&root.path().join("data"));
        let owner = |identity: &str| Caller {
            project: "joined-pause-leased".into(),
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
        let at = iso_from_epoch_ms(0);
        storage
            .transaction(base.clone(), Lane::Entities, |unit| {
                let at = iso_from_epoch_ms(0);
                let goal = serde_json::from_value(json!({
                    "id": "goal_leased", "title": "invented", "description": "", "status": "active",
                    "assignee": "agt_local", "created_at": at
                }))
                .expect("the seeded goal");
                unit.create(Entity::Goal(Box::new(goal)))?;
                let task = serde_json::from_value(json!({
                    "id": "tsk_leased", "title": "invented child", "description": "", "status": "todo",
                    "priority": 2, "assignee": "agt_local", "goalId": "goal_leased", "labels": ["autonomous"],
                    "created_at": at, "updated_at": at, "attempts": 0, "max_attempts": 3
                }))
                .expect("the seeded child");
                unit.create(Entity::Task(Box::new(task)))?;
                let mut agent = orch_core::test_support::make_agent();
                agent.id = "agt_local".into();
                agent.name = "agt_local".into();
                unit.create(Entity::Agent(Box::new(agent)))?;
                // The agent runs the task: its run is claimed and preparing.
                let row = unit.get(EntityKind::Agent, "agt_local")?.expect("the agent");
                let Entity::Agent(mut bound) = row.entity else {
                    panic!("an agent row");
                };
                bound.status = AgentStatus::Running;
                bound.current_task = Some("tsk_leased".into());
                unit.update(Entity::Agent(bound), row.revision)?;
                let mut run = orch_core::test_support::make_run();
                run.id = "run_leased".into();
                run.task_id = "tsk_leased".into();
                run.agent_id = "agt_local".into();
                run.status = RunStatus::Preparing;
                run.pid = None;
                assert!(matches!(
                    unit.allocate_claimed_run(run, 0)?,
                    ClaimedRunOutcome::Granted { .. }
                ));
                Ok(())
            })
            .await
            .expect("store a leased execution");
        let view = storage
            .read(caller.clone())
            .await
            .expect("a readable project");
        assert!(
            view.read_lease("tsk_leased")
                .await
                .expect("read the lease")
                .is_some()
        );
        let Entity::Run(run) = view
            .get(EntityKind::Run, "run_leased")
            .await
            .expect("read the run")
            .expect("the run exists")
            .entity
        else {
            panic!("a run row");
        };
        assert_eq!(run.status, RunStatus::Preparing);
        assert!(run.finished_at.is_none());
        drop(view);

        let Outcome::Applied(text) = transaction
            .apply_order_owned(
                (),
                Order::joined(
                    caller.clone(),
                    "goal_leased".into(),
                    Some(Revision::ONE),
                    Some(("joined-pause-leased-key".into(), "5".repeat(64))),
                ),
                Vec::new(),
                |_| {},
            )
            .await
            .expect("the pause settled")
        else {
            panic!("the pause applied");
        };
        assert_eq!(
            serde_json::from_str::<Value>(&text).expect("a JSON receipt")["status"],
            "paused"
        );

        // The run ended with the task, in the same unit: Runs changed too.
        let view = storage
            .read(caller.clone())
            .await
            .expect("a readable project");
        let Entity::Run(run) = view
            .get(EntityKind::Run, "run_leased")
            .await
            .expect("read the run")
            .expect("the run exists")
            .entity
        else {
            panic!("a run row");
        };
        assert_eq!(run.status, RunStatus::Cancelled);
        assert_eq!(run.finished_at, Some(at));
        let Entity::Task(task) = view
            .get(EntityKind::Task, "tsk_leased")
            .await
            .expect("read the child")
            .expect("the child exists")
            .entity
        else {
            panic!("a task row");
        };
        assert_eq!(task.status, TaskStatus::Cancelled);
        let Entity::Agent(agent) = view
            .get(EntityKind::Agent, "agt_local")
            .await
            .expect("read the agent")
            .expect("the agent exists")
            .entity
        else {
            panic!("an agent row");
        };
        assert_eq!(agent.status, AgentStatus::Idle);
        assert!(
            view.read_lease("tsk_leased")
                .await
                .expect("read the lease")
                .is_none()
        );
        drop(view);
        storage.close().await.expect("the fixture storage closes");
    }

    const BARRIER_GOAL: &str = "gol_joined_barrier";

    /// One assembled lifetime over an invented project with a single goal,
    /// seeded on the first lifetime and found stored by a later one. It
    /// launches no child. `again` takes back the data lock a shut-down
    /// lifetime released; otherwise the lock is taken afresh.
    async fn assembled_with_goal(
        root: &std::path::Path,
        directory: &std::path::Path,
        again: bool,
        caller: &Caller,
    ) -> crate::container::assembly::Inactive {
        let data = if again {
            recovery_fixture::reacquired(directory).await
        } else {
            recovery_fixture::data(directory)
        };
        let engine = recovery_fixture::assembled(root, data, caller.clone()).await;
        engine
            .storage
            .transaction(caller.clone(), Lane::Entities, |unit| {
                if unit.get(EntityKind::Goal, BARRIER_GOAL)?.is_none() {
                    let goal = serde_json::from_value(json!({
                        "id": BARRIER_GOAL, "title": "invented", "description": "",
                        "status": "active", "created_at": iso_from_epoch_ms(0)
                    }))
                    .expect("the seeded goal");
                    unit.create(Entity::Goal(Box::new(goal)))?;
                }
                Ok(())
            })
            .await
            .expect("store the fixture goal");
        engine
    }

    async fn barrier_goal_row(
        engine: &crate::container::assembly::Inactive,
        caller: &Caller,
    ) -> orch_core::store::Record {
        let view = engine
            .storage
            .read(caller.clone())
            .await
            .expect("a readable project");
        let row = view
            .get(EntityKind::Goal, BARRIER_GOAL)
            .await
            .expect("read the goal")
            .expect("the goal exists");
        drop(view);
        row
    }

    /// A caller that lost a committed joined pause's answer reconnects after a
    /// restart into recovery. Its repeat is answered from the receipt, through
    /// the real barrier and without recovering anything for it; a fresh pause,
    /// another caller's and another body's are refused as before the receipt.
    #[tokio::test]
    async fn joined_pause_answers_its_receipt_while_the_barrier_holds_and_refuses_a_fresh_one() {
        use orch_core::store::leases::{ClaimOutcome, NewLease};
        use orch_domain::DomainError;

        let owner = |identity: &str| Caller {
            project: "joined-pause-barrier".into(),
            principal: Principal::Owner {
                identity: identity.into(),
            },
        };
        let caller = owner("runtime");
        let root = tempfile::tempdir().expect("an invented project");
        std::fs::create_dir(root.path().join(".orchestry")).expect("the invented project root");
        let directory = root.path().join("data");
        let engine = assembled_with_goal(root.path(), &directory, false, &caller).await;
        let key = "joined-pause-barrier-key";
        let body = || Some((key.to_owned(), "1".repeat(64)));
        let Ok(Ok((false, Some(text)))) = engine
            .lifecycle
            .pause_joined_goal(
                caller.clone(),
                BARRIER_GOAL.into(),
                Some(Revision::ONE),
                body(),
            )
            .await
        else {
            panic!("the first joined pause applied");
        };
        // A prior lease awaits recovery after the restart: the barrier holds.
        engine
            .storage
            .transaction(caller.clone(), Lane::Entities, |unit| {
                let claim = NewLease {
                    task: "prior-task".into(),
                    agent: "prior-agent".into(),
                    run: "prior-run".into(),
                };
                assert!(matches!(
                    unit.claim_lease(&claim, 0)?,
                    ClaimOutcome::Granted(_)
                ));
                Ok(())
            })
            .await
            .expect("store a prior lease");
        assert_eq!(engine.lifecycle.shutdown().await.failed(), 0);
        drop(engine);
        let engine = assembled_with_goal(root.path(), &directory, true, &caller).await;
        assert_eq!(engine.lifecycle.drain().await.restart_remaining(), 1);
        let before = barrier_goal_row(&engine, &caller).await;
        assert_eq!(before.revision, Revision::ONE.next().expect("revision two"));

        // The same body is answered from its receipt, through the barrier.
        assert_eq!(
            engine
                .lifecycle
                .pause_joined_goal(
                    caller.clone(),
                    BARRIER_GOAL.into(),
                    Some(Revision::ONE),
                    body()
                )
                .await
                .expect("the joined pause answered"),
            Ok((true, Some(text)))
        );
        // The same key with another body is a conflict, answered before the barrier.
        assert_eq!(
            engine
                .lifecycle
                .pause_joined_goal(
                    caller.clone(),
                    BARRIER_GOAL.into(),
                    Some(Revision::ONE),
                    Some((key.to_owned(), "2".repeat(64))),
                )
                .await
                .expect("the joined pause answered"),
            Err(DomainError::Other(
                "this request key was used with a different request".into()
            ))
        );
        // A fresh key still waits for recovery and stores nothing.
        let fresh = "joined-pause-barrier-fresh";
        let waiting = Err(DomainError::Other(
            "goal pause is waiting for recovery".into(),
        ));
        assert_eq!(
            engine
                .lifecycle
                .pause_joined_goal(
                    caller.clone(),
                    BARRIER_GOAL.into(),
                    Some(Revision::ONE),
                    Some((fresh.to_owned(), "1".repeat(64))),
                )
                .await
                .expect("the joined pause answered"),
            waiting
        );
        let scope = RequestScope::of(&caller, fresh).expect("a valid key scope");
        let receipt = engine
            .storage
            .transaction(caller.clone(), Lane::Entities, move |unit| {
                unit.check_request_key(&scope, OP, &"1".repeat(64), 0)
            })
            .await
            .expect("look the fresh key up");
        assert_eq!(receipt, KeyCheck::New);
        // Another caller's scope holds no receipt: its pause waits as a fresh one.
        assert_eq!(
            engine
                .lifecycle
                .pause_joined_goal(
                    owner("other"),
                    BARRIER_GOAL.into(),
                    Some(Revision::ONE),
                    body()
                )
                .await
                .expect("the joined pause answered"),
            waiting
        );
        // Nothing was recovered or changed for any of them.
        assert_eq!(barrier_goal_row(&engine, &caller).await, before);
        let view = engine
            .storage
            .read(caller.clone())
            .await
            .expect("a readable project");
        let leases = view.read_leases().await.expect("read the leases");
        assert_eq!(leases.len(), 1);
        assert_eq!(leases[0].run, "prior-run");
        drop(view);
        assert_eq!(engine.lifecycle.shutdown().await.failed(), 0);
    }
}
