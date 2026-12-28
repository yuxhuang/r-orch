//! What the dispatch-off evaluation is given (R83): whether dispatch is on, the
//! work waiting while it is off and since when this daemon has seen it wait.
//! The spec's "R83 waiting time" says how the wait is measured. Nothing of it
//! is stored, so no stored time of a row says when its task became ready.
//!
//! Inactive: nothing calls it.

use std::collections::{BTreeSet, HashMap};
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use orch_core::clock::Clock;
use orch_core::scheduler::{Request, RetryWait, SchedAgent, SchedTask, Scheduler, SchedulerView};
use orch_core::store::{
    Caller, Entity, EntityKind, Filter, Page, PageRequest, ReadSnapshot, Record, Result, Sort,
    Storage, StoreError,
};
use orch_domain::{AgentStatus, GoalStatus, Task, TaskStatus};

use super::WaitingWork;
use crate::agent_service::project_local_capability;
use crate::maintenance::dispatch::SavedDispatch;
use crate::scheduler::metrics::MonotonicClock;
use crate::scheduler::{LegacyScheduler, agent_eligible};

/// The longest one sample may take. Until it ends it holds its subject and the
/// queue's expiry.
pub const SAMPLE_LIMIT: Duration = Duration::from_secs(5);

/// The most items a sample works on before it gives the runtime a turn and
/// reads the clock.
const ITEMS_BETWEEN_PAUSES: usize = 64;

/// Agents to a page: the most the port allows, because the SQLite adapter reads
/// every agent for each page.
const AGENTS_PER_PAGE: usize = 1_000;

/// The samples of one project's
/// [`Evaluator::dispatch_off`](super::persist::Evaluator::dispatch_off) calls,
/// with the first sighting of each task that waits. Keep one for each project
/// and daemon generation: a new one starts every wait again.
pub struct WaitingInput {
    storage: Arc<dyn Storage>,
    saved: Arc<dyn SavedDispatch>,
    caller: Caller,
    controller: Option<String>,
    clock: Arc<dyn Clock>,
    monotonic: Arc<dyn MonotonicClock>,
    /// The monotonic time at which each waiting task was first seen, by id.
    since: HashMap<String, Duration>,
    /// Told when a sample's waiter returns at its time limit.
    #[cfg(test)]
    timed_out: Arc<tokio::sync::Notify>,
}

/// What one complete read found.
struct Reading {
    dispatch_enabled: bool,
    waiting: Vec<String>,
    now_ms: i64,
    seen_at: Duration,
}

/// A sample that is complete and not yet returned: the timers that replace the
/// kept ones, and the answer they give.
struct Staged {
    since: HashMap<String, Duration>,
    sample: (bool, Option<WaitingWork>, i64),
}

impl WaitingInput {
    /// `caller` names the served project, and `controller` the remote
    /// controller this daemon answers for.
    pub fn new(
        storage: Arc<dyn Storage>,
        saved: Arc<dyn SavedDispatch>,
        caller: Caller,
        controller: Option<String>,
        clock: Arc<dyn Clock>,
        monotonic: Arc<dyn MonotonicClock>,
    ) -> Self {
        Self {
            storage,
            saved,
            caller,
            controller,
            clock,
            monotonic,
            since: HashMap::new(),
            #[cfg(test)]
            timed_out: Arc::default(),
        }
    }

    /// Tell `seen` when a sample's waiter returns at its time limit.
    #[cfg(test)]
    pub(crate) fn noting_timeout(mut self, seen: Arc<tokio::sync::Notify>) -> Self {
        self.timed_out = seen;
        self
    }

    /// Whether dispatch is on, the work waiting while it is off, and the time.
    /// A setting never saved is off (R44).
    ///
    /// A read that fails, or a sample that takes longer than [`SAMPLE_LIMIT`],
    /// is an error and changes no wait, so nothing is opened or resolved from it.
    /// That holds for the retry row of one task too.
    pub async fn sample(&mut self) -> Result<(bool, Option<WaitingWork>, i64)> {
        let started = self.monotonic.now();
        let staged = tokio::time::timeout(SAMPLE_LIMIT, self.stage(started))
            .await
            .unwrap_or_else(|_| {
                #[cfg(test)]
                self.timed_out.notify_one();
                Err(unsampled("attention sample timed out"))
            })?;
        // The timeout cannot stop a poll that is under way. Nothing fails or
        // waits after this check: the waits change only with a result that is
        // returned.
        on_time(self.monotonic.as_ref(), started)?;
        self.since = staged.since;
        Ok(staged.sample)
    }

    /// Read the work and build the next timers beside the kept ones.
    async fn stage(&self, started: Duration) -> Result<Staged> {
        let mut pace = Pace {
            monotonic: self.monotonic.as_ref(),
            started,
            items: 0,
        };
        let reading = self.read(&mut pace).await?;
        let counted = reading.waiting.len();
        let mut since = HashMap::with_capacity(counted);
        let mut oldest: Option<Duration> = None;
        for id in reading.waiting {
            let first = self.since.get(&id).copied().unwrap_or(reading.seen_at);
            oldest = Some(oldest.map_or(first, |oldest| oldest.min(first)));
            since.insert(id, first);
            pace.item().await?;
        }
        let work = NonZeroU64::new(counted as u64)
            .zip(oldest)
            .map(|(tasks, first)| {
                let waited = reading.seen_at.saturating_sub(first).as_millis();
                WaitingWork {
                    tasks,
                    // As long before the wall time as the monotonic clock says,
                    // so a step of the wall clock moves no wait.
                    oldest_waiting_at: reading
                        .now_ms
                        .saturating_sub(i64::try_from(waited).unwrap_or(i64::MAX))
                        // The stored item refuses a time before the epoch.
                        .max(0),
                }
            });
        let sample = (reading.dispatch_enabled, work, reading.now_ms);
        Ok(Staged { since, sample })
    }

    /// The setting and, while it is off, the tasks that the scheduler would
    /// give to an agent if nothing were running: busy agents, full slots and
    /// held scopes are left out of the question.
    async fn read(&self, pace: &mut Pace<'_>) -> Result<Reading> {
        if self.saved.load().await?.unwrap_or(false) {
            return Ok(Reading {
                dispatch_enabled: true,
                waiting: Vec::new(),
                now_ms: self.clock.now_ms(),
                seen_at: self.monotonic.now(),
            });
        }
        let snapshot = self.storage.read(self.caller.clone()).await?;
        let snapshot = snapshot.as_ref();
        // Both are read with the snapshot open: this is when its rows are seen.
        let seen_at = self.monotonic.now();
        let now_ms = self.clock.now_ms();

        let mut work = Work {
            snapshot,
            roster: Roster::read(snapshot, pace).await?,
            paused_goals: HashMap::new(),
            blocking: HashMap::new(),
            view: SchedulerView {
                request: Request::Tick,
                now_ms,
                tasks: Vec::new(),
                agents: Vec::new(),
                leases: Vec::new(),
                retries: Vec::new(),
                paused_goals: BTreeSet::new(),
                controller: self.controller.clone(),
                max_local_runs: usize::MAX,
            },
        };

        let mut waiting = Vec::new();
        for status in [TaskStatus::Todo, TaskStatus::Retrying] {
            let filter = Filter::Tasks {
                status: Some(status),
                goal: None,
            };
            let mut request = PageRequest {
                // The primary key serves this order, so ties in a stored time
                // make no page sort or repeat the rows before it.
                sort: Sort::Id,
                ..PageRequest::default()
            };
            loop {
                let rows = page(snapshot, &filter, &request, pace).await?;
                for task in rows.items.into_iter().filter_map(SchedTask::from_record) {
                    let id = task.task.id.clone();
                    if work.waits(task, pace).await? {
                        waiting.push(id);
                    }
                    pace.item().await?;
                }
                request.cursor = rows.next_cursor;
                if request.cursor.is_none() {
                    break;
                }
            }
        }
        Ok(Reading {
            dispatch_enabled: false,
            waiting,
            now_ms,
            seen_at,
        })
    }
}

/// The count of one sample's work and the time it has left.
struct Pace<'a> {
    monotonic: &'a dyn MonotonicClock,
    started: Duration,
    items: usize,
}

/// Refuse a sample that began more than [`SAMPLE_LIMIT`] ago.
fn on_time(monotonic: &dyn MonotonicClock, started: Duration) -> Result<()> {
    if monotonic.now().saturating_sub(started) > SAMPLE_LIMIT {
        return Err(unsampled("attention sample is late"));
    }
    Ok(())
}

impl Pace<'_> {
    /// One agent, candidate, task, dependency or timer is done.
    async fn item(&mut self) -> Result<()> {
        self.items += 1;
        if self.items.is_multiple_of(ITEMS_BETWEEN_PAUSES) {
            self.pause().await?;
        }
        Ok(())
    }

    /// Let other work of the runtime run, and stop a sample that is late.
    async fn pause(&mut self) -> Result<()> {
        tokio::task::yield_now().await;
        on_time(self.monotonic, self.started)
    }
}

/// Every agent, indexed once, so that no task walks or ranks the whole list.
#[derive(Default)]
struct Roster {
    agents: Vec<SchedAgent>,
    /// The first agent in scheduling order that has this id or name: the one
    /// that an assignee names, whether or not it can take the task.
    named: HashMap<String, usize>,
    /// The agents that are idle and online, and those of them that offer each
    /// capability.
    idle: Vec<usize>,
    offering: HashMap<String, Vec<usize>>,
    /// The agent found for each set of required capabilities.
    found: HashMap<BTreeSet<String>, Option<usize>>,
}

impl Roster {
    /// A busy agent counts as idle: it can be given work once it is done.
    async fn read(snapshot: &dyn ReadSnapshot, pace: &mut Pace<'_>) -> Result<Self> {
        let mut roster = Self::default();
        let mut request = PageRequest {
            limit: AGENTS_PER_PAGE,
            ..PageRequest::default()
        };
        loop {
            let rows = page(snapshot, &Filter::Agents, &request, pace).await?;
            for mut entry in rows.items.into_iter().filter_map(SchedAgent::from_record) {
                project_local_capability(&mut entry.agent);
                if entry.agent.status == AgentStatus::Running {
                    entry.agent.status = AgentStatus::Idle;
                }
                roster.add(entry);
                pace.item().await?;
            }
            request.cursor = rows.next_cursor;
            if request.cursor.is_none() {
                return Ok(roster);
            }
        }
    }

    fn add(&mut self, entry: SchedAgent) {
        let at = self.agents.len();
        for key in [&entry.agent.id, &entry.agent.name] {
            match self.named.get_mut(key) {
                // Scheduling order: the ordinal, then the id.
                Some(first) => {
                    let held = &self.agents[*first];
                    if (entry.ordinal, &entry.agent.id) < (held.ordinal, &held.agent.id) {
                        *first = at;
                    }
                }
                None => {
                    self.named.insert(key.clone(), at);
                }
            }
        }
        let online = entry.agent.remote.as_ref().is_none_or(|peer| peer.online);
        if entry.agent.status == AgentStatus::Idle && online {
            self.idle.push(at);
            for capability in &entry.agent.capabilities {
                self.offering
                    .entry(capability.clone())
                    .or_default()
                    .push(at);
            }
        }
        self.agents.push(entry);
    }

    /// One agent that could take `task`, if any could. An assignee is a hard
    /// constraint; without one, any eligible agent answers the question.
    async fn candidate(&mut self, task: &Task, pace: &mut Pace<'_>) -> Result<Option<&SchedAgent>> {
        if let Some(assignee) = task.assignee.as_deref().filter(|name| !name.is_empty()) {
            return Ok(self
                .named
                .get(assignee)
                .map(|&at| &self.agents[at])
                .filter(|entry| agent_eligible(task, &entry.agent)));
        }
        let required: BTreeSet<String> = task
            .labels
            .iter()
            .filter_map(|label| label.strip_prefix("cap:"))
            .map(str::to_owned)
            .collect();
        let at = match self.found.get(&required) {
            Some(&found) => found,
            None => {
                // Only the agents of the rarest required capability are tried.
                let pool: &[usize] = if required.is_empty() {
                    &self.idle
                } else {
                    required
                        .iter()
                        .map(|capability| self.offering.get(capability))
                        .min_by_key(|agents| agents.map_or(0, Vec::len))
                        .flatten()
                        .map_or(&[][..], Vec::as_slice)
                };
                let mut found = None;
                for &at in pool {
                    if agent_eligible(task, &self.agents[at].agent) {
                        found = Some(at);
                        break;
                    }
                    pace.item().await?;
                }
                self.found.insert(required, found);
                found
            }
        };
        Ok(at.map(|at| &self.agents[at]))
    }
}

/// One snapshot's open tasks against its roster. Each goal and dependency that
/// a task needs is read once, and no other goal or finished task is read.
struct Work<'a> {
    snapshot: &'a dyn ReadSnapshot,
    roster: Roster,
    paused_goals: HashMap<String, bool>,
    /// Whether each dependency holds its dependants back; a gone one does not.
    blocking: HashMap<String, bool>,
    /// The scheduler's view of one task and one agent.
    view: SchedulerView,
}

impl Work<'_> {
    /// Whether the scheduler would give `task` to an agent. What rules a task
    /// out without its retry row is looked at first, so that the row of a task
    /// that does not wait is never read.
    async fn waits(&mut self, mut task: SchedTask, pace: &mut Pace<'_>) -> Result<bool> {
        let Some(agent) = self.roster.candidate(&task.task, pace).await? else {
            return Ok(false);
        };
        self.view.agents.clear();
        self.view.agents.push(agent.clone());

        self.view.paused_goals.clear();
        if let Some(id) = &task.task.goal_id {
            let paused = match self.paused_goals.get(id) {
                Some(&paused) => paused,
                None => {
                    let paused = matches!(
                        self.snapshot.get(EntityKind::Goal, id).await?,
                        Some(Record { entity: Entity::Goal(goal), .. })
                            if goal.status == GoalStatus::Paused
                    );
                    self.paused_goals.insert(id.clone(), paused);
                    paused
                }
            };
            if paused {
                self.view.paused_goals.insert(id.clone());
            }
        }

        // The dependencies are judged here, a paced item each, and not by the
        // scheduler in one go.
        let depends_on = std::mem::take(&mut task.task.depends_on);
        let id = task.task.id.clone();
        let retrying = task.task.status == TaskStatus::Retrying;
        self.view.request = Request::Launch {
            task_id: id.clone(),
            override_retry_wait: false,
        };
        self.view.tasks.clear();
        self.view.tasks.push(task);
        self.view.retries.clear();
        if !self.assigns() || self.blocked(&depends_on, pace).await? {
            return Ok(false);
        }
        if self.snapshot.read_lease(&id).await?.is_some() {
            return Ok(false);
        }
        // Every error fails the sample: this read cannot say which part of the
        // row failed, or whether the store did (R83).
        if retrying && let Some(retry) = self.snapshot.read_retry(&id).await? {
            self.view.retries.push(RetryWait::from(&retry));
            return Ok(self.assigns());
        }
        Ok(true)
    }

    fn assigns(&self) -> bool {
        !LegacyScheduler.decide(&self.view).assignments.is_empty()
    }

    /// `orch_domain::is_blocked`, one dependency at a time: one that exists and
    /// is not done holds the task back.
    async fn blocked(&mut self, depends_on: &[String], pace: &mut Pace<'_>) -> Result<bool> {
        for id in depends_on {
            let blocks = match self.blocking.get(id) {
                Some(&blocks) => blocks,
                None => {
                    let found = self.snapshot.get(EntityKind::Task, id).await?;
                    let blocks = found
                        .and_then(SchedTask::from_record)
                        .is_some_and(|found| found.task.status != TaskStatus::Done);
                    self.blocking.insert(id.clone(), blocks);
                    blocks
                }
            };
            if blocks {
                return Ok(true);
            }
            pace.item().await?;
        }
        Ok(false)
    }
}

/// One page, after which other work of the runtime gets to run, also when the
/// store answers at once.
async fn page(
    snapshot: &dyn ReadSnapshot,
    filter: &Filter,
    request: &PageRequest,
    pace: &mut Pace<'_>,
) -> Result<Page<Record>> {
    let page = snapshot.list(filter, request).await?;
    pace.pause().await?;
    Ok(page)
}

fn unsampled(why: &str) -> StoreError {
    orch_core::Error::other(why).into()
}
