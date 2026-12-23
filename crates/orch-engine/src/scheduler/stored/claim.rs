//! One chosen pair, from its snapshot to its claim.
//!
//! Inactive: nothing in the production tick or the daemon calls it. [`select`]
//! decides over [`assemble_snapshot_view`]'s view and keeps the first pair with
//! the revisions that snapshot holds. [`Selection::claim`] spends it on one
//! write unit, which grants only if both rows are unchanged and the same
//! scheduler, asked again about that pair, still gives it at the writer's
//! current time. The unit reads the task and its dependencies, its goal, the
//! agent, the leases with their runs, agents and tasks, and the task's retry.
//! The scheduler uses these rows to recheck eligibility for the selected pair.
//! Order among candidates is not asked again.
//!
//! The grant is what the reservation of
//! [`claim_v2`](crate::orchestrator::claim_v2) writes: the claimed run as
//! `preparing`, the task `in_progress` with one more attempt and no retry row,
//! and the agent not saved, so tied agents keep their stored order. It is only
//! part of starting a run (R35). Full start admission, trusted authorization
//! and daemon generation binding are prerequisites for wiring this path.
//!
//! [`assemble_snapshot_view`]: super::assemble_snapshot_view

use std::collections::BTreeMap;
use std::sync::Arc;

use orch_core::clock::{Clock, iso_from_epoch_ms};
use orch_core::scheduler::{
    Assignment, LeaseView, Request, RetryWait, SchedAgent, SchedTask, Scheduler, SchedulerView,
};
use orch_core::store::leases::{ClaimedRunOutcome, Lease};
use orch_core::store::{
    Caller, Entity, EntityKind, Lane, Principal, ReadSnapshot, Record, Revision, Storage,
    StorageExt, StoreError, UnitOfWork,
};
use orch_domain::{GoalStatus, Run, RunStatus, TaskStatus};

use super::{StoredInputError, TickSettings, snapshot_view};

/// One pair a scheduler chose, and what its claim holds it to. It is good for
/// one attempt.
#[derive(Debug)]
pub struct Selection<S> {
    scheduler: S,
    pair: Assignment,
    task_revision: Revision,
    agent_revision: Revision,
    request: Request,
    caller: Caller,
    settings: TickSettings,
}

/// What one claim attempt came to. Only `Claimed` wrote anything.
#[derive(Debug)]
pub enum ClaimAttempt {
    Claimed {
        task: Box<Record>,
        run: Box<Record>,
        lease: Lease,
    },
    /// The task or the agent changed since the selection, or the scheduler no
    /// longer gives the pair, or the claim has a different caller.
    Stale,
    /// The lease port holds the task, the agent or the run id.
    Held(Lease),
}

/// The first pair `scheduler` gives for `request` over one snapshot, read
/// `page_limit` rows a page, or `None` when it gives none. A walk that is
/// refused gives no selection. Bind the choice to the owner caller of the
/// snapshot. The dispatcher must authenticate that caller before first use.
pub async fn select<P: ReadSnapshot + ?Sized, S: Scheduler>(
    scheduler: S,
    snapshot: &P,
    page_limit: usize,
    request: Request,
    now_ms: i64,
    settings: TickSettings,
) -> Result<Option<Selection<S>>, StoredInputError> {
    let caller = snapshot.caller();
    if !matches!(caller.principal, Principal::Owner { .. }) {
        return Ok(None);
    }
    let (mut view, revisions) =
        snapshot_view(snapshot, page_limit, now_ms, settings.clone()).await?;
    view.request = request.clone();
    let Some(pair) = scheduler.decide(&view).assignments.into_iter().next() else {
        return Ok(None);
    };
    // A scheduler names rows of its view; one that does not has chosen nothing.
    let (Some(&task_revision), Some(&agent_revision)) = (
        revisions.tasks.get(&pair.task_id),
        revisions.agents.get(&pair.agent_id),
    ) else {
        return Ok(None);
    };
    Ok(Some(Selection {
        scheduler,
        pair,
        task_revision,
        agent_revision,
        request,
        caller: caller.clone(),
        settings,
    }))
}

impl<S: Scheduler + 'static> Selection<S> {
    pub fn pair(&self) -> &Assignment {
        &self.pair
    }

    /// Claim the pair as run `run_id` in one write unit. A storage error rolls
    /// the whole unit back. Use the clock once the writer has the unit.
    pub async fn claim<T: Storage + ?Sized>(
        self,
        storage: &T,
        caller: Caller,
        run_id: String,
        clock: Arc<dyn Clock>,
    ) -> Result<ClaimAttempt, StoreError> {
        if caller != self.caller {
            return Ok(ClaimAttempt::Stale);
        }
        storage
            .transaction(caller, Lane::Claims, move |unit| {
                attempt(&self, unit, run_id, clock.as_ref())
            })
            .await
    }
}

fn attempt<S: Scheduler>(
    selection: &Selection<S>,
    unit: &mut dyn UnitOfWork,
    run_id: String,
    clock: &dyn Clock,
) -> Result<ClaimAttempt, StoreError> {
    let Assignment { task_id, agent_id } = &selection.pair;
    let Some(Record {
        entity: Entity::Task(mut task),
        revision,
        position,
    }) = unit.get(EntityKind::Task, task_id)?
    else {
        return Ok(ClaimAttempt::Stale);
    };
    let Some((agent, agent_revision)) = agent_row(unit, agent_id)? else {
        return Ok(ClaimAttempt::Stale);
    };
    if revision != selection.task_revision || agent_revision != selection.agent_revision {
        return Ok(ClaimAttempt::Stale);
    }
    if let Some(goal_id) = &task.goal_id
        && let Some(Record {
            entity: Entity::Goal(goal),
            ..
        }) = unit.get(EntityKind::Goal, goal_id)?
        && goal.status == GoalStatus::Paused
    {
        return Ok(ClaimAttempt::Stale);
    }
    let chosen = SchedTask {
        ordinal: position,
        task: (*task).clone(),
    };
    let view = recheck_view(selection, unit, chosen, agent, clock)?;
    let now_ms = view.now_ms;
    let again = selection.scheduler.decide(&view).assignments;
    if again.first() != Some(&selection.pair) {
        return Ok(ClaimAttempt::Stale);
    }
    let attempts = task
        .attempts
        .checked_add(1)
        .ok_or(StoreError::CounterExhausted)?;
    let now = iso_from_epoch_ms(now_ms);
    let run = Run {
        id: run_id,
        task_id: task_id.clone(),
        agent_id: agent_id.clone(),
        attempt: attempts,
        status: RunStatus::Preparing,
        started_at: now.clone(),
        finished_at: None,
        workspace_path: String::new(),
        prompt: String::new(),
        pid: None,
        process_start: None,
        error: None,
        error_kind: None,
        tokens: None,
    };
    let (lease, run) = match unit.allocate_claimed_run(run, now_ms)? {
        ClaimedRunOutcome::Granted { lease, record } => (lease, record),
        ClaimedRunOutcome::Held(lease) => return Ok(ClaimAttempt::Held(lease)),
    };
    unit.delete_retry(task_id)?;
    task.status = TaskStatus::InProgress;
    task.assignee = Some(agent_id.clone());
    task.attempts = attempts;
    task.updated_at = now;
    let task = unit.update(Entity::Task(task), revision)?;
    Ok(ClaimAttempt::Claimed {
        task: Box::new(task),
        run: Box::new(run),
        lease,
    })
}

/// The agent of that id with its revision and stored position.
fn agent_row(
    unit: &dyn UnitOfWork,
    id: &str,
) -> Result<Option<(SchedAgent, Revision)>, StoreError> {
    Ok(unit.get(EntityKind::Agent, id)?.and_then(|row| {
        let revision = row.revision;
        SchedAgent::from_record(row).map(|agent| (agent, revision))
    }))
}

/// The view that asks the scheduler about the chosen pair alone. A lease whose
/// agent is gone has no known locality, so the pair cannot be judged and the
/// view holds no agent.
fn recheck_view<S>(
    selection: &Selection<S>,
    unit: &dyn UnitOfWork,
    chosen: SchedTask,
    agent: SchedAgent,
    clock: &dyn Clock,
) -> Result<SchedulerView, StoreError> {
    let task_id = chosen.task.id.clone();
    let mut named: Vec<String> = chosen.task.depends_on.clone();
    let mut agents = vec![agent];
    let mut leases = Vec::new();
    for lease in unit.list_leases()? {
        let Some((holder, _)) = agent_row(unit, &lease.agent)? else {
            agents.clear();
            break;
        };
        let run = match unit.get(EntityKind::Run, &lease.run)? {
            Some(Record {
                entity: Entity::Run(run),
                ..
            }) => Some(run.status),
            _ => None,
        };
        named.push(lease.task.clone());
        leases.push(LeaseView::from_lease(
            &lease,
            run,
            holder.agent.remote.is_some(),
        ));
    }
    let mut tasks = BTreeMap::from([(task_id.clone(), chosen)]);
    for id in named {
        if let Some(task) = unit
            .get(EntityKind::Task, &id)?
            .and_then(SchedTask::from_record)
        {
            tasks.insert(id, task);
        }
    }
    let retries = unit
        .get_retry(&task_id)?
        .iter()
        .map(RetryWait::from)
        .collect();
    Ok(SchedulerView {
        request: selection.request.clone(),
        now_ms: clock.now_ms(),
        tasks: tasks.into_values().collect(),
        agents,
        leases,
        retries,
        paused_goals: selection.settings.paused_goals.clone(),
        controller: selection.settings.controller.clone(),
        max_local_runs: selection.settings.max_local_runs,
    })
}
