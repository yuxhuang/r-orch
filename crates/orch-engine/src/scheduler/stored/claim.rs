//! One chosen pair, from its snapshot to its claim, and the plan of a pass.
//!
//! Inactive: nothing in the production tick or the daemon calls it. [`select`]
//! reads one snapshot of the store an [`Admission`] is bound to, decides over it,
//! holding back the goals the snapshot has paused besides those the admission
//! names, and keeps the first pair, the two rows as that snapshot holds them and
//! the admission as it stood. [`Selection::claim`] spends it on one write unit,
//! which grants only if that admission still stands, both rows are the same
//! ones, unchanged, and the same scheduler, asked again about the pair, still
//! gives it at the writer's current time. The unit reads the task and its
//! dependencies, its goal, the agent, the leases with their runs, agents and
//! tasks, and the task's retry. It counts the local ones against the project
//! limit ([`crate::run_cap`]), which never refuses a peer's agent, and for a
//! scoped task it looks for overlapping work in progress.
//! Order among candidates is not asked again.
//!
//! The grant is what the reservation of
//! [`claim_v2`](crate::orchestrator::claim_v2) writes: the claimed run as
//! `preparing`, the task `in_progress` with one more attempt and no retry row,
//! and the agent not saved, so tied agents keep their stored order. It is only
//! part of starting a run (R35) and no authority to launch. A trusted provider
//! of the admission's facts is a prerequisite for wiring this path.
//!
//! [`plan`] reads the same view for a caller that claims by its own path. It
//! gives every pair and every hold of one snapshot, writes nothing and grants
//! nothing: the caller decides each start again.
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Deref;
use std::sync::Arc;

use orch_core::clock::{Clock, iso_from_epoch_ms};
use orch_core::scheduler::{
    Assignment, Decision, Held, HoldReason, LeasePhase, LeaseView, Request, RetryWait, SchedAgent,
    SchedTask, Scheduler, SchedulerView,
};
use orch_core::store::attention::{DeadlineGate, RetryDeletionRoute, RetryOperation};
use orch_core::store::leases::{ClaimedRunOutcome, Lease};
use orch_core::store::{
    Caller, Entity, EntityKind, Filter, Lane, PageRequest, Principal, Record, Revision, Sort,
    Storage, StorageExt, StoreError, UnitOfWork,
};
use orch_domain::{AgentStatus, GoalStatus, Run, RunStatus, Task, TaskStatus, scopes_overlap};

use super::admission::{Admission, Context, Pass};
use super::{
    PageSource, Revisions, StoredInputError, TickSettings, TickSnapshot, TickSource, TickStore,
    sched_agent, slots, snapshot_view, walk,
};
use crate::joined_controls::Origin;
use crate::orchestrator::retry_deletion;
use crate::peer_facade::inbound::controller_of;
use crate::run_cap;

/// One pair a scheduler chose, and what its claim holds it to. It is good for
/// one attempt.
#[derive(Debug)]
pub struct Selection<S> {
    scheduler: S,
    pair: Assignment,
    task: RowMark,
    agent: RowMark,
    /// The chosen task named a goal that the snapshot held.
    goal_seen: bool,
    request: Request,
    admitted: Arc<Context>,
}

/// What one claim attempt came to. Only `Claimed` wrote anything; a storage
/// failure is an error of its own.
#[derive(Debug)]
pub enum ClaimAttempt {
    Claimed {
        task: Box<Record>,
        run: Box<Record>,
        lease: Lease,
    },
    /// The selection no longer holds: the admission was replaced or retired,
    /// the task or the agent is not the row that was selected, or a start check
    /// no longer gives the pair.
    Stale,
    /// The caller is not the one the selection was admitted for, or not the one
    /// the receiving [`Provider`](super::Provider) is bound to.
    Unauthorized,
    /// The lease port holds the task, the agent or the run id.
    Held(Lease),
}

/// The first pair `scheduler` gives for `request` over one snapshot of the
/// admitted store, read `page_limit` rows a page. `None` when it gives none,
/// when the admission's facts refuse the request and when its caller is not an
/// owner; the dispatcher must have authenticated that owner. A walk that is
/// refused gives no selection.
pub async fn select<H, T, S>(
    scheduler: S,
    admission: &Admission<H>,
    page_limit: usize,
    request: Request,
    now_ms: i64,
) -> Result<Option<Selection<S>>, StoredInputError>
where
    H: Deref<Target = T>,
    T: TickStore + ?Sized,
    S: Scheduler,
{
    let Some(admitted) = admission.current() else {
        return Ok(None);
    };
    if !matches!(admitted.caller.principal, Principal::Owner { .. }) {
        return Ok(None);
    }
    let read = |list| move |source| StoredInputError::Read { list, source };
    let snapshot = admission
        .store()
        .tick_snapshot(admitted.caller.clone())
        .await
        .map_err(read("snapshot"))?;
    let settings = admitted.policy.tick.clone();
    let (mut view, revisions) =
        snapshot_view(snapshot.as_ref(), page_limit, now_ms, settings).await?;
    if !admitted.policy.admits(&request) {
        return Ok(None);
    }
    narrow(snapshot.as_ref(), page_limit, &request, &mut view).await?;
    let Some(pair) = scheduler.decide(&view).assignments.into_iter().next() else {
        return Ok(None);
    };
    // A scheduler names rows of its view; one that does not has chosen nothing.
    let (Some(chosen), Some(&task_revision), Some(agent), Some(&agent_revision)) = (
        view.tasks.iter().find(|t| t.task.id == pair.task_id),
        revisions.tasks.get(&pair.task_id),
        view.agents.iter().find(|a| a.agent.id == pair.agent_id),
        revisions.agents.get(&pair.agent_id),
    ) else {
        return Ok(None);
    };
    let goal_seen = match &chosen.task.goal_id {
        Some(id) => snapshot
            .rows()
            .get(EntityKind::Goal, id)
            .await
            .map_err(read("goals"))?
            .is_some(),
        None => false,
    };
    Ok(Some(Selection {
        task: (task_revision, chosen.ordinal),
        agent: (agent_revision, agent.ordinal),
        goal_seen,
        scheduler,
        pair,
        request,
        admitted,
    }))
}

/// Turn the tick view of a snapshot into the one `request` is decided over, by
/// the rules a claim holds a pair to.
async fn narrow<P: TickSource + ?Sized>(
    snapshot: &P,
    page_limit: usize,
    request: &Request,
    view: &mut SchedulerView,
) -> Result<(), StoredInputError> {
    // Every local lease counts against the limit on the writer, whatever its
    // phase. With no place left only a peer's agent may be chosen.
    if local_leases(view) >= view.max_local_runs {
        view.max_local_runs = 0;
    }
    view.request = request.clone();
    view.paused_goals
        .extend(paused_goals(snapshot, page_limit).await?);
    Ok(())
}

/// What [`plan`] came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Planned {
    /// The admitted facts or the pass refuse the request, or the provider admits
    /// nothing. Nothing was decided.
    NotAdmitted,
    /// Every pair, in dispatch order, and every hold.
    Decided(Decision),
}

/// Inputs to the inactive joined planner. The receiving provider compares the
/// authenticated caller before opening the snapshot.
pub(crate) struct PlanInput<'a> {
    pub(crate) caller: &'a Caller,
    pub(crate) request: Request,
    pub(crate) pass: &'a Pass<'a>,
    pub(crate) remote: &'a [RemoteCandidate],
    pub(crate) page_limit: usize,
    pub(crate) now_ms: i64,
}

#[derive(Debug)]
pub(crate) enum AdmittedPlan {
    NotAdmitted,
    NoPair,
    Proposed(Box<PlanEvidence>),
    Remote(Box<PlanEvidence<RemoteCandidate>>),
}

/// The proposal from one snapshot. Only the joined writer can reserve it.
#[derive(Debug)]
pub(crate) struct PlanEvidence<A = RowMark> {
    pub(crate) pair: Assignment,
    pub(crate) task: RowMark,
    pub(crate) agent: A,
    pub(crate) goal_seen: bool,
    pub(crate) exhausted: bool,
    pub(crate) request: Request,
    pub(crate) origin: Origin,
    /// The selected task's controller label, when it is an inbound mirror.
    pub(crate) controller: Option<String>,
    pub(crate) admitted: Arc<Context>,
}

/// A live remote advertisement has no stored agent row. Its link and worker
/// are part of the proposal and are checked again on the writer.
#[derive(Debug, Clone)]
pub(crate) struct RemoteCandidate {
    pub(crate) agent: orch_domain::Agent,
    pub(crate) generation: (u64, u64),
    pub(crate) instance: String,
}

struct PlanningView {
    admitted: Arc<Context>,
    snapshot: Box<dyn TickSnapshot>,
    view: SchedulerView,
    revisions: Revisions,
}

/// What `scheduler` gives for `request` over one snapshot of the admitted store,
/// read `page_limit` rows a page, with the facts of `pass`. It writes nothing.
/// A refused walk gives no decision; a refused request reads nothing.
pub(super) async fn plan<H, T, S>(
    scheduler: S,
    admission: &Admission<H>,
    page_limit: usize,
    request: Request,
    pass: &Pass<'_>,
    now_ms: i64,
) -> Result<Planned, StoredInputError>
where
    H: Deref<Target = T>,
    T: TickStore + ?Sized,
    S: Scheduler,
{
    let Some(planning) = planning_view(admission, page_limit, &request, pass, now_ms).await? else {
        return Ok(Planned::NotAdmitted);
    };
    Ok(Planned::Decided(scheduler.decide(&planning.view)))
}

pub(super) async fn plan_admitted<H, T, S>(
    scheduler: S,
    admission: &Admission<H>,
    input: PlanInput<'_>,
) -> Result<AdmittedPlan, StoredInputError>
where
    H: Deref<Target = T>,
    T: TickStore + ?Sized,
    S: Scheduler,
{
    let PlanInput {
        request,
        pass,
        remote,
        page_limit,
        now_ms,
        ..
    } = input;
    let Some(mut planning) = planning_view(admission, page_limit, &request, pass, now_ms).await?
    else {
        return Ok(AdmittedPlan::NotAdmitted);
    };
    let remote = if pass.origin == Origin::Automatic && request == Request::Tick {
        append_remote(&mut planning, pass, remote)
    } else {
        BTreeMap::new()
    };
    let decision = scheduler.decide(&planning.view);
    let (pair, exhausted) = if let Some(pair) = decision.assignments.into_iter().next() {
        (pair, false)
    } else if let Some(pair) = exhaustion_pair(&decision.held, &planning.view, pass) {
        (pair, true)
    } else {
        return Ok(AdmittedPlan::NoPair);
    };
    let (Some(task), Some(&task_revision)) = (
        planning
            .view
            .tasks
            .iter()
            .find(|row| row.task.id == pair.task_id),
        planning.revisions.tasks.get(&pair.task_id),
    ) else {
        return Ok(AdmittedPlan::NoPair);
    };
    let goal_seen = match &task.task.goal_id {
        Some(id) => planning
            .snapshot
            .rows()
            .get(EntityKind::Goal, id)
            .await
            .map_err(|source| StoredInputError::Read {
                list: "goals",
                source,
            })?
            .is_some(),
        None => false,
    };
    let agent = remote.get(pair.agent_id.as_str()).map(|row| (*row).clone());
    let local = planning
        .view
        .agents
        .iter()
        .find(|row| row.agent.id == pair.agent_id)
        .zip(planning.revisions.agents.get(&pair.agent_id))
        .map(|(row, &revision)| (revision, row.ordinal));
    let evidence = PlanEvidence {
        pair,
        task: (task_revision, task.ordinal),
        agent: local,
        goal_seen,
        exhausted,
        request,
        origin: pass.origin,
        controller: controller_of(&task.task).map(str::to_owned),
        admitted: planning.admitted,
    };
    Ok(match (local, agent) {
        (Some(local), _) => AdmittedPlan::Proposed(Box::new(evidence.with_agent(local))),
        (None, Some(agent)) => AdmittedPlan::Remote(Box::new(evidence.with_agent(agent))),
        _ => AdmittedPlan::NoPair,
    })
}

impl<A> PlanEvidence<A> {
    fn with_agent<B>(self, agent: B) -> PlanEvidence<B> {
        PlanEvidence {
            pair: self.pair,
            task: self.task,
            agent,
            goal_seen: self.goal_seen,
            exhausted: self.exhausted,
            request: self.request,
            origin: self.origin,
            controller: self.controller,
            admitted: self.admitted,
        }
    }
}

fn append_remote<'a>(
    planning: &mut PlanningView,
    pass: &Pass<'_>,
    remote: &'a [RemoteCandidate],
) -> BTreeMap<&'a str, &'a RemoteCandidate> {
    let mut seen = BTreeSet::new();
    let mut duplicate = BTreeSet::new();
    for row in remote {
        if !seen.insert(row.agent.id.as_str()) {
            duplicate.insert(row.agent.id.as_str());
        }
    }
    // Every remote lease holds its agent through settlement, even after the
    // worker advertises it idle. Stored rows retain their positions and win
    // ties with projected agents.
    let leased: BTreeSet<_> = planning
        .view
        .leases
        .iter()
        .filter_map(|lease| lease.agent_id.as_deref())
        .collect();
    let first = planning
        .view
        .agents
        .iter()
        .map(|agent| agent.ordinal)
        .max()
        .unwrap_or(0);
    let mut offered = BTreeMap::new();
    for (position, row) in remote.iter().enumerate() {
        let agent = &row.agent;
        if agent.status != AgentStatus::Idle
            || agent.current_task.is_some()
            || !agent.remote.as_ref().is_some_and(|remote| remote.online)
            || leased.contains(agent.id.as_str())
            || planning.revisions.agents.contains_key(&agent.id)
            || pass.skip_agents.contains(&agent.id)
            || duplicate.contains(agent.id.as_str())
        {
            continue;
        }
        planning.view.agents.push(SchedAgent {
            ordinal: first.saturating_add(position as u64).saturating_add(1),
            agent: agent.clone(),
        });
        offered.insert(agent.id.as_str(), row);
    }
    offered
}

/// Keep the joined route's exhaustion order and exact assignee semantics.
/// The local idle agent comes from the same ordered rows as the decision.
fn exhaustion_pair(holds: &[Held], view: &SchedulerView, pass: &Pass<'_>) -> Option<Assignment> {
    holds.iter().find_map(|held| {
        if held.reason != HoldReason::FinalFailureUnrecorded
            || pass.skip_tasks.contains(&held.task_id)
        {
            return None;
        }
        let task = view.tasks.iter().find(|row| row.task.id == held.task_id)?;
        let agent = view.agents.iter().find(|row| {
            let agent = &row.agent;
            agent.status == AgentStatus::Idle
                && agent.current_task.is_none()
                && agent.remote.is_none()
                && task.task.assignee.as_ref().is_none_or(|id| id == &agent.id)
        })?;
        Some(Assignment {
            task_id: held.task_id.clone(),
            agent_id: agent.agent.id.clone(),
        })
    })
}

async fn planning_view<H, T>(
    admission: &Admission<H>,
    page_limit: usize,
    request: &Request,
    pass: &Pass<'_>,
    now_ms: i64,
) -> Result<Option<PlanningView>, StoredInputError>
where
    H: Deref<Target = T>,
    T: TickStore + ?Sized,
{
    let Some(admitted) = admission.current() else {
        return Ok(None);
    };
    if pass.below_disk_floor || !admitted.policy.admits_from(pass.origin, request) {
        return Ok(None);
    }
    let snapshot = admission
        .store()
        .tick_snapshot(admitted.caller.clone())
        .await
        .map_err(|source| StoredInputError::Read {
            list: "snapshot",
            source,
        })?;
    let settings = TickSettings {
        paused_goals: admitted.policy.tick.paused_goals.clone(),
        controller: pass.controller.clone(),
    };
    let (mut view, revisions) =
        snapshot_view(snapshot.as_ref(), page_limit, now_ms, settings).await?;
    narrow(snapshot.as_ref(), page_limit, request, &mut view).await?;
    // Only now: a lease's locality was read with every agent, and a skipped
    // task's place holder must not count against the limit.
    view.agents
        .retain(|agent| !pass.skip_agents.contains(&agent.agent.id));
    view.leases
        .extend(pass.skip_tasks.iter().map(|task| passed_over(task)));
    Ok(Some(PlanningView {
        admitted,
        snapshot,
        view,
        revisions,
    }))
}

/// A lease that holds `task` and nothing else, so that it is not offered and its
/// dependents still see it.
fn passed_over(task: &str) -> LeaseView {
    LeaseView {
        task_id: task.to_owned(),
        agent_id: None,
        phase: LeasePhase::Draining,
        remote: false,
    }
}

/// The goals the snapshot holds as paused, read `limit` rows a page by the walk
/// of the tasks and agents: the selection is refused unless the pages keep moving
/// and give as many goals as the store counted, each once. This only keeps a
/// selection off a pair its claim would refuse: the claim reads the chosen
/// task's goal again on the writer.
///
/// The count is the store's own. A store that leaves a paused goal out of both
/// the count and the pages, or gives another goal in its place, is not noticed
/// here. The claim still refuses the missed goal's tasks, so such a pair can be
/// chosen again and hold back later work.
pub(super) async fn paused_goals<P: PageSource + ?Sized>(
    source: &P,
    limit: usize,
) -> Result<BTreeSet<String>, StoredInputError> {
    let filter = Filter::Goals {
        status: Some(GoalStatus::Paused),
    };
    let rows = walk(source, "goals", &filter, Sort::Default, limit).await?;
    Ok(rows.iter().map(|row| row.entity.id().to_owned()).collect())
}

impl<S: Scheduler + 'static> Selection<S> {
    pub fn pair(&self) -> &Assignment {
        &self.pair
    }

    /// Claim the pair as run `run_id` in one write unit of the admitted store.
    /// `caller` is the one the dispatcher authenticated for this claim. Use the
    /// clock once the writer has the unit. A refused unit rolls back whole.
    /// An unknown commit can also come back as a storage error, so read the
    /// stored rows before choosing again.
    pub async fn claim<H, T>(
        self,
        admission: &Admission<H>,
        caller: Caller,
        run_id: String,
        clock: Arc<dyn Clock>,
    ) -> Result<ClaimAttempt, StoreError>
    where
        H: Deref<Target = T>,
        T: Storage + ?Sized,
    {
        if caller != self.admitted.caller {
            return Ok(ClaimAttempt::Unauthorized);
        }
        let stands = admission.stands();
        admission
            .store()
            .transaction(caller, Lane::Claims, move |unit| {
                // On the writer, so a replacement is wholly before or after.
                if !stands(&self.admitted) {
                    return Ok(ClaimAttempt::Stale);
                }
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
    let Some((agent, agent_mark)) = agent_row(unit, agent_id)? else {
        return Ok(ClaimAttempt::Stale);
    };
    // A row made again under its id repeats the revision, never the position.
    if (revision, position) != selection.task || agent_mark != selection.agent {
        return Ok(ClaimAttempt::Stale);
    }
    if !goal_admits(selection, unit, &task)? || overlaps_work_in_progress(unit, &task)? {
        return Ok(ClaimAttempt::Stale);
    }
    let chosen = SchedTask {
        ordinal: position,
        task: (*task).clone(),
    };
    let local = agent.agent.remote.is_none();
    let view = recheck_view(selection, unit, chosen, agent, clock)?;
    if !selection.admitted.policy.admits(&selection.request)
        || (local && local_leases(&view) >= view.max_local_runs)
    {
        return Ok(ClaimAttempt::Stale);
    }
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
    if let Some(lost) = retry_deletion::delete_retry(unit, task_id)? {
        // A todo task never waited. A retrying one was chosen once due.
        let gate = if task.status == TaskStatus::Retrying && lost.due_at <= now_ms {
            DeadlineGate::Elapsed
        } else {
            DeadlineGate::Bypassed
        };
        let operation = RetryOperation::Claim {
            run: lease.run.clone(),
            attempt: attempts,
            epoch: lease.epoch,
        };
        retry_deletion::record(
            unit,
            task_id,
            lost,
            RetryDeletionRoute::LocalClaim,
            gate,
            operation,
            now_ms,
        )?;
    }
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

/// The leases that hold a place under the project's limit.
fn local_leases(view: &SchedulerView) -> usize {
    view.leases.iter().filter(|lease| !lease.remote).count()
}

/// A stored row as a selection saw it: its revision and its position, which a
/// store gives once.
type RowMark = (Revision, u64);

/// The goal of `task` is not paused, and is still there if the selection saw it.
/// As in 1.0, a goal that was deleted holds nothing back.
fn goal_admits<S>(
    selection: &Selection<S>,
    unit: &dyn UnitOfWork,
    task: &Task,
) -> Result<bool, StoreError> {
    let Some(id) = &task.goal_id else {
        return Ok(true);
    };
    Ok(match unit.get(EntityKind::Goal, id)? {
        Some(Record {
            entity: Entity::Goal(goal),
            ..
        }) => goal.status != GoalStatus::Paused,
        _ => !selection.goal_seen,
    })
}

/// Another task in progress has a scope that overlaps, with a lease or without:
/// the start transaction refuses both.
fn overlaps_work_in_progress(unit: &dyn UnitOfWork, task: &Task) -> Result<bool, StoreError> {
    if task.scope.as_ref().is_none_or(Vec::is_empty) {
        return Ok(false);
    }
    let filter = Filter::Tasks {
        status: Some(TaskStatus::InProgress),
        goal: None,
    };
    let mut request = PageRequest::default();
    loop {
        let page = unit.list(&filter, &request)?;
        let overlaps = page.items.iter().any(|row| {
            matches!(&row.entity, Entity::Task(other) if other.id != task.id
                && scopes_overlap(task.scope.as_deref(), other.scope.as_deref()))
        });
        match page.next_cursor {
            Some(cursor) if !overlaps => request.cursor = Some(cursor),
            _ => return Ok(overlaps),
        }
    }
}

/// The agent of that id with its row mark.
fn agent_row(unit: &dyn UnitOfWork, id: &str) -> Result<Option<(SchedAgent, RowMark)>, StoreError> {
    Ok(unit.get(EntityKind::Agent, id)?.and_then(|row| {
        let mark = (row.revision, row.position);
        sched_agent(row).map(|agent| (agent, mark))
    }))
}

/// The view that asks the scheduler about the chosen pair alone. A lease whose
/// agent is gone and that no peer association names has no known locality, so
/// the pair cannot be judged and the view holds no agent.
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
        let remote = if run_cap::sent_to_peer_on_writer(unit, &lease)? {
            true
        } else if let Some((holder, _)) = agent_row(unit, &lease.agent)? {
            holder.agent.remote.is_some()
        } else {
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
        leases.push(LeaseView::from_lease(&lease, run, remote));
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
    // The point read opens no diagnostic, so a damaged one cannot hold a task.
    let retries = unit
        .retry_point(&task_id)?
        .map(|(due_at, _)| RetryWait {
            task_id: task_id.clone(),
            due_at_ms: due_at,
        })
        .into_iter()
        .collect();
    Ok(SchedulerView {
        request: selection.request.clone(),
        now_ms: clock.now_ms(),
        tasks: tasks.into_values().collect(),
        agents,
        leases,
        retries,
        paused_goals: selection.admitted.policy.tick.paused_goals.clone(),
        controller: selection.admitted.policy.tick.controller.clone(),
        max_local_runs: slots(run_cap::on_writer(unit)?),
    })
}
