//! R57: a measured tick over the complete stored inputs.
//!
//! Inactive. [`MeasuredTick`] reads every task and every agent of one snapshot,
//! page by page, builds the [`SchedulerView`] of a tick from them, and decides
//! it through a [`TickRecorder`]. Nothing in the production tick, the daemon or
//! `metrics.get` calls it yet.
//!
//! The scheduler judges dependencies and scope overlap against *every* task and
//! breaks ties by the stored position, and the sample counts the open tasks of
//! the view. A view that lacks a row, repeats one or loses the order would
//! therefore decide, and count, something other than the store holds, and the
//! difference would not show. So the walk checks the set before it decides. For
//! tasks and agents it asks the first page for the total, and refuses the lists
//! unless the rows read are exactly that many, each once, in strictly rising
//! stored position. Retries have no total: the walk refuses a page that breaks
//! the [`RetryDeadlinePage`] contract (a `next` that is not the cursor after the last
//! row, an empty page after a promised one, more rows than the limit) and rows
//! that repeat or fall out of order. It cannot see a row that a store drops
//! while keeping that evidence consistent. A failed read, a short walk and a
//! repeated row are errors; the decision is not taken, the clock is not read
//! and the last sample stays as it was, so a sample never describes part of a
//! tick. Each page of tasks or agents is checked as it arrives: nothing is read
//! after a broken one, after the total is met or under a cursor given before.
//! [`select`] reads the paused goals by the same walk, without the position
//! check, since their order is not the stored one.
//!
//! These checks give completeness only against one stable view, and for retries
//! only the consistency of what the store reported. Pages read from different
//! views could swap one row for another and keep all of them. Both stores give
//! every read of a [`ReadSnapshot`] one
//! committed state (the file store loads one private project, SQLite pins its
//! connection before it acknowledges the snapshot), and
//! [`MeasuredTick::tick_snapshot`] reads only from the snapshot it is given: it
//! opens no second read and takes no later view. [`MeasuredTick::tick`] takes a
//! [`PageSource`] and a caller-built [`TickContext`], so it makes no such
//! promise about what it is given.
//!
//! Besides the tasks and agents, [`MeasuredTick::tick_snapshot`] reads the
//! leases, the status of the run each lease names, every retry deadline and the
//! project's agent limit ([`crate::run_cap`]) from the same snapshot, and the
//! peer association or else the agent of a lease says whether it holds a local
//! slot. It does not guess what it cannot read: a lease that no peer
//! association names and whose agent is not in the agent list has no known
//! locality and refuses the tick, and so does a limit that cannot be read.
//! Paused goals and the controller are not stored with these; the caller
//! supplies them in [`TickSettings`].
//!
//! Retries are read as deadlines alone, never as whole rows. No port has that
//! read: it is the storage's own, behind [`TickStore`], so a store without one
//! cannot be ticked, and no diagnostic is opened by a tick.
//!
//! A [`Provider`] also plans a pass ([`Provider::plan`]): every pair and hold of
//! one snapshot for the facts of a [`Pass`], without a claim. It has no
//! production caller either.

use std::collections::{BTreeMap, BTreeSet};

use async_trait::async_trait;
use orch_core::scheduler::{
    Decision, LeaseView, Request, RetryWait, SchedAgent, SchedTask, Scheduler, SchedulerView,
};
use orch_core::store::leases::{Lease, restart::PeerReservationRecord};
use orch_core::store::retries::{MAX_DUE_RETRIES, RetryCursor};
use orch_core::store::{
    Caller, Entity, EntityKind, Filter, Page, PageRequest, ReadSnapshot, Record, Revision, Sort,
    Storage, StoreError,
};

use super::metrics::{MonotonicClock, TickRecorder, TickSample};
use crate::agent_service::project_local_capability;
use crate::run_cap::{self, RunCap};

mod admission;
mod claim;
mod provider;
pub use admission::{Admission, AdmissionPolicy, Pass};
pub(crate) use claim::{AdmittedPlan, PlanEvidence, PlanInput, RemoteCandidate};
pub use claim::{ClaimAttempt, Planned, Selection, select};
pub use provider::{Provider, Refresh};

/// What a page walk needs of a snapshot: one filtered, sorted page of records.
/// Every [`ReadSnapshot`] is one; a double that wraps a snapshot can fail or
/// reshape a page without implementing the rest of the read port.
#[async_trait]
pub trait PageSource: Send + Sync {
    async fn list(&self, filter: &Filter, page: &PageRequest) -> Result<Page<Record>, StoreError>;
}

#[async_trait]
impl<T: ReadSnapshot + ?Sized> PageSource for T {
    async fn list(&self, filter: &Filter, page: &PageRequest) -> Result<Page<Record>, StoreError> {
        ReadSnapshot::list(self, filter, page).await
    }
}

/// The task and deadline of one stored retry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryDeadline {
    /// The task waiting for its retry.
    pub task: String,
    /// Milliseconds since the Unix epoch.
    pub due_at: i64,
}

/// One page of [`TickSnapshot::retry_deadlines`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryDeadlinePage {
    /// The rows, ascending in (deadline, task id as bytes).
    pub rows: Vec<RetryDeadline>,
    /// The cursor after the last row. Only a full page with further rows
    /// supplies a cursor.
    pub next: Option<RetryCursor>,
}

/// One committed state of a store, with the read a tick needs that no
/// [`ReadSnapshot`] has.
#[async_trait]
pub trait TickSnapshot: Send + Sync {
    /// The snapshot itself, for every other read of the tick.
    fn rows(&self) -> &dyn ReadSnapshot;
    /// One page of every retry's task and deadline, from the same state as
    /// [`Self::rows`], ascending in (deadline, task id as bytes), after an
    /// exclusive cursor. No diagnostic is read.
    async fn retry_deadlines(
        &self,
        after: Option<&RetryCursor>,
        limit: usize,
    ) -> Result<RetryDeadlinePage, StoreError>;
}

/// A store that can be ticked. The default implementation is deliberately
/// absent: nothing falls back to reading whole retries.
#[async_trait]
pub trait TickStore: Storage {
    /// [`Storage::read`], as a snapshot a tick can walk.
    async fn tick_snapshot(&self, caller: Caller) -> Result<Box<dyn TickSnapshot>, StoreError>;
}

/// The in-memory double of this crate's tests. It keeps no object a read
/// could open, so its whole rows stand for the deadline read.
#[cfg(test)]
mod fake_store {
    use orch_core::store::fake::FakeStorage;
    use orch_core::store::retries::RetryRead;

    use super::*;

    struct Snapshot(Box<dyn ReadSnapshot>);

    #[async_trait]
    impl TickSnapshot for Snapshot {
        fn rows(&self) -> &dyn ReadSnapshot {
            self.0.as_ref()
        }

        async fn retry_deadlines(
            &self,
            after: Option<&RetryCursor>,
            limit: usize,
        ) -> Result<RetryDeadlinePage, StoreError> {
            let page = RetryRead::read_retries(self.0.as_ref(), after, limit).await?;
            Ok(RetryDeadlinePage {
                rows: page
                    .rows
                    .into_iter()
                    .map(|row| RetryDeadline {
                        task: row.task,
                        due_at: row.due_at,
                    })
                    .collect(),
                next: page.next,
            })
        }
    }

    #[async_trait]
    impl TickStore for FakeStorage {
        async fn tick_snapshot(&self, caller: Caller) -> Result<Box<dyn TickSnapshot>, StoreError> {
            Ok(Box::new(Snapshot(self.read(caller).await?)))
        }
    }
}

/// What a stored tick reads of a snapshot besides the pages: the leases, the
/// run a lease names and the retry deadlines. Every [`TickSnapshot`] is one; like
/// [`PageSource`], a double that wraps a snapshot can fail a read or reshape a
/// result without implementing the rest of the read port.
#[async_trait]
pub trait TickSource: PageSource {
    /// Every lease, as [`LeaseRead::read_leases`].
    ///
    /// [`LeaseRead::read_leases`]: orch_core::store::leases::LeaseRead::read_leases
    async fn leases(&self) -> Result<Vec<Lease>, StoreError>;
    /// The stored run of that id, whatever its kind turns out to be.
    async fn run(&self, id: &str) -> Result<Option<Record>, StoreError>;
    /// One page of every retry deadline, as
    /// [`TickSnapshot::retry_deadlines`].
    async fn retry_deadlines(
        &self,
        after: Option<&RetryCursor>,
        limit: usize,
    ) -> Result<RetryDeadlinePage, StoreError>;
    /// The [`run_cap::KEY`] row, or `None` when the project stores none.
    async fn run_cap(&self) -> Result<Option<Record>, StoreError>;
    /// The peer association recorded under `alias` and `execution_key`, as
    /// [`LeaseRead::read_peer_reservation`].
    ///
    /// [`LeaseRead::read_peer_reservation`]: orch_core::store::leases::LeaseRead::read_peer_reservation
    async fn peer_reservation(
        &self,
        alias: &str,
        execution_key: &str,
    ) -> Result<Option<PeerReservationRecord>, StoreError>;
}

#[async_trait]
impl PageSource for dyn TickSnapshot + '_ {
    async fn list(&self, filter: &Filter, page: &PageRequest) -> Result<Page<Record>, StoreError> {
        ReadSnapshot::list(self.rows(), filter, page).await
    }
}

#[async_trait]
impl TickSource for dyn TickSnapshot + '_ {
    async fn leases(&self) -> Result<Vec<Lease>, StoreError> {
        orch_core::store::leases::LeaseRead::read_leases(self.rows()).await
    }

    async fn run(&self, id: &str) -> Result<Option<Record>, StoreError> {
        ReadSnapshot::get(self.rows(), EntityKind::Run, id).await
    }

    async fn retry_deadlines(
        &self,
        after: Option<&RetryCursor>,
        limit: usize,
    ) -> Result<RetryDeadlinePage, StoreError> {
        TickSnapshot::retry_deadlines(self, after, limit).await
    }

    async fn run_cap(&self) -> Result<Option<Record>, StoreError> {
        ReadSnapshot::get(self.rows(), EntityKind::Config, run_cap::KEY).await
    }

    async fn peer_reservation(
        &self,
        alias: &str,
        execution_key: &str,
    ) -> Result<Option<PeerReservationRecord>, StoreError> {
        orch_core::store::leases::LeaseRead::read_peer_reservation(
            self.rows(),
            alias,
            execution_key,
        )
        .await
    }
}

/// The local slots a scheduler is given. Only a stored `null` has no limit.
fn slots(cap: RunCap) -> usize {
    cap.limit().unwrap_or(usize::MAX)
}

/// How a walk fell short of the complete, ordered set.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Defect {
    #[error("the first page gave no total")]
    NoTotal,
    #[error("a page with no rows named a next page")]
    EmptyPage,
    /// The rows end short of the total or pass it, or a page that meets it
    /// names another. A continuing retry page must also fill its own limit.
    #[error("the pages do not end at the total: {read} rows read of {total}")]
    Count { total: u64, read: u64 },
    #[error("row {0} was read twice")]
    Repeated(String),
    #[error("row {0} is not after the one before it")]
    OutOfOrder(String),
    #[error("row {0} is not of the kind listed")]
    WrongKind(String),
    #[error("the next page does not start after the last row of this one")]
    NotContinued,
    #[error("a page the one before it promised has no rows")]
    PromisedPageEmpty,
    #[error("{rows} rows came back for a limit of {limit}")]
    OverLimit { limit: usize, rows: usize },
    #[error("the lease of task {0} names an agent that is not in the agent list")]
    UnknownAgent(String),
}

/// Why a tick was not decided. In every case nothing was recorded.
#[derive(Debug, thiserror::Error)]
pub enum StoredInputError {
    #[error("reading the scheduler's {list} failed: {source}")]
    Read {
        list: &'static str,
        source: StoreError,
    },
    #[error("the scheduler's {list} are not the complete stored set: {defect}")]
    Incomplete { list: &'static str, defect: Defect },
}

/// What a tick reads besides the stored tasks and agents.
#[derive(Debug, Clone, PartialEq)]
pub struct TickContext {
    pub now_ms: i64,
    pub leases: Vec<LeaseView>,
    pub retries: Vec<RetryWait>,
    pub paused_goals: BTreeSet<String>,
    pub controller: Option<String>,
    pub max_local_runs: usize,
}

impl TickContext {
    /// A tick with no lease, retry, paused goal or controller.
    pub fn new(now_ms: i64, max_local_runs: usize) -> Self {
        Self {
            now_ms,
            leases: Vec::new(),
            retries: Vec::new(),
            paused_goals: BTreeSet::new(),
            controller: None,
            max_local_runs,
        }
    }
}

/// Every record the filter matches in one snapshot, in the sort's order, or the
/// reason it is not all of them. All but goals must come in rising position.
async fn walk<P: PageSource + ?Sized>(
    source: &P,
    list: &'static str,
    filter: &Filter,
    sort: Sort,
    limit: usize,
) -> Result<Vec<Record>, StoredInputError> {
    let incomplete = |defect| StoredInputError::Incomplete { list, defect };
    let mut request = PageRequest {
        limit,
        cursor: None,
        sort,
        with_count: true,
    };
    let mut expected: Option<u64> = None;
    let mut rows: Vec<Record> = Vec::new();
    // Each page is checked against every row and cursor before it, so that a
    // broken walk is refused without another read.
    let mut ids = BTreeSet::new();
    let mut named = BTreeSet::new();
    loop {
        let page = source
            .list(filter, &request)
            .await
            .map_err(|source| StoredInputError::Read { list, source })?;
        let total = match expected {
            Some(total) => total,
            None => {
                let total = page.total.ok_or_else(|| incomplete(Defect::NoTotal))?;
                expected = Some(total);
                total
            }
        };
        if page.items.is_empty() && page.next_cursor.is_some() {
            return Err(incomplete(Defect::EmptyPage));
        }
        // Another page is named only while rows are still owed, and the last one
        // brings them to the total.
        let read = (rows.len() + page.items.len()) as u64;
        let counted = match page.next_cursor {
            Some(_) => read < total,
            None => read == total,
        };
        if !counted {
            return Err(incomplete(Defect::Count { total, read }));
        }
        for row in page.items {
            let id = row.entity.id();
            if row.entity.kind() != filter.kind() {
                return Err(incomplete(Defect::WrongKind(id.to_owned())));
            }
            if !ids.insert(id.to_owned()) {
                return Err(incomplete(Defect::Repeated(id.to_owned())));
            }
            // Goals are ordered by update time before position.
            if filter.kind() != EntityKind::Goal
                && rows
                    .last()
                    .is_some_and(|last| last.position >= row.position)
            {
                return Err(incomplete(Defect::OutOfOrder(id.to_owned())));
            }
            rows.push(row);
        }
        let Some(cursor) = page.next_cursor else {
            return Ok(rows);
        };
        // A cursor given before leads back over pages already read.
        if !named.insert(cursor.as_str().to_owned()) {
            return Err(incomplete(Defect::NotContinued));
        }
        request.cursor = Some(cursor);
        request.with_count = false;
    }
}

/// What a snapshot tick reads besides the snapshot. The default has no paused
/// goal and no controller.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TickSettings {
    pub paused_goals: BTreeSet<String>,
    pub controller: Option<String>,
}

/// The revision of each task and agent a walk read, by id, for a claim to
/// recheck the pair it was given.
struct Revisions {
    tasks: BTreeMap<String, Revision>,
    agents: BTreeMap<String, Revision>,
}

fn revisions_of(rows: &[Record]) -> BTreeMap<String, Revision> {
    rows.iter()
        .map(|row| (row.entity.id().to_owned(), row.revision))
        .collect()
}

/// The agent a stored record holds, as the scheduler reads it: a local one with
/// the host's capability. The tick and the claim both take their agents here.
fn sched_agent(row: Record) -> Option<SchedAgent> {
    let mut agent = SchedAgent::from_record(row)?;
    project_local_capability(&mut agent.agent);
    Some(agent)
}

/// All the tasks by stored position and all the agents by the agent default
/// order, read through pages of `page_limit` rows.
async fn walk_rows<P: PageSource + ?Sized>(
    source: &P,
    page_limit: usize,
) -> Result<(Vec<SchedTask>, Vec<SchedAgent>, Revisions), StoredInputError> {
    let task_filter = Filter::Tasks {
        status: None,
        goal: None,
    };
    let tasks = walk(source, "tasks", &task_filter, Sort::Position, page_limit).await?;
    // Agents offer no position sort; their default order is the stored one.
    let agents = walk(source, "agents", &Filter::Agents, Sort::Default, page_limit).await?;
    let wrong_kind = |list, id: &str| StoredInputError::Incomplete {
        list,
        defect: Defect::WrongKind(id.to_owned()),
    };
    let revisions = Revisions {
        tasks: revisions_of(&tasks),
        agents: revisions_of(&agents),
    };
    let tasks = tasks
        .into_iter()
        .map(|row| {
            let id = row.entity.id().to_owned();
            SchedTask::from_record(row).ok_or_else(|| wrong_kind("tasks", &id))
        })
        .collect::<Result<_, _>>()?;
    let agents = agents
        .into_iter()
        .map(|row| {
            let id = row.entity.id().to_owned();
            sched_agent(row).ok_or_else(|| wrong_kind("agents", &id))
        })
        .collect::<Result<_, _>>()?;
    Ok((tasks, agents, revisions))
}

fn view_of(tasks: Vec<SchedTask>, agents: Vec<SchedAgent>, context: TickContext) -> SchedulerView {
    SchedulerView {
        request: Request::Tick,
        now_ms: context.now_ms,
        tasks,
        agents,
        leases: context.leases,
        retries: context.retries,
        paused_goals: context.paused_goals,
        controller: context.controller,
        max_local_runs: context.max_local_runs,
    }
}

/// The view of a tick: all the tasks by stored position and all the agents by
/// the agent default order, read through pages of `page_limit` rows.
pub async fn assemble_tick_view<P: PageSource + ?Sized>(
    source: &P,
    page_limit: usize,
    context: TickContext,
) -> Result<SchedulerView, StoredInputError> {
    let (tasks, agents, _) = walk_rows(source, page_limit).await?;
    Ok(view_of(tasks, agents, context))
}

/// The leases of the snapshot as the scheduler sees them. Each lease says what
/// holds its task; the run it names says how far it has got (no such run is a
/// bare claim), and it is a peer's when its peer association or its agent says
/// so ([`crate::run_cap`]). An outbound claim has no agent row. Any other lease
/// whose agent is not in the list has no locality to read, and nothing stands in
/// for it.
async fn lease_views<P: TickSource + ?Sized>(
    source: &P,
    agents: &[SchedAgent],
) -> Result<Vec<LeaseView>, StoredInputError> {
    let read = |list| move |source| StoredInputError::Read { list, source };
    let leases = source.leases().await.map_err(read("leases"))?;
    let mut seen = BTreeSet::new();
    let mut views = Vec::with_capacity(leases.len());
    for lease in &leases {
        let incomplete = |defect| StoredInputError::Incomplete {
            list: "leases",
            defect,
        };
        if !seen.insert(lease.task.as_str()) {
            return Err(incomplete(Defect::Repeated(lease.task.clone())));
        }
        let sent = match run_cap::peer_key(lease) {
            Some((alias, key)) => {
                run_cap::sent_to_peer(lease, source.peer_reservation(alias, key).await)
                    .map_err(read("peer reservations"))?
            }
            None => false,
        };
        let remote = if sent {
            true
        } else if let Some(holder) = agents.iter().find(|a| a.agent.id == lease.agent) {
            holder.agent.remote.is_some()
        } else {
            return Err(incomplete(Defect::UnknownAgent(lease.task.clone())));
        };
        let run = match source.run(&lease.run).await.map_err(read("runs"))? {
            None => None,
            Some(Record {
                entity: Entity::Run(run),
                ..
            }) => Some(run.status),
            Some(row) => {
                return Err(StoredInputError::Incomplete {
                    list: "runs",
                    defect: Defect::WrongKind(row.entity.id().to_owned()),
                });
            }
        };
        views.push(LeaseView::from_lease(lease, run, remote));
    }
    Ok(views)
}

/// The wait of every retry of the snapshot, earliest deadline first, or the
/// reason the pages that came back do not hold together as one walk. The store
/// gives no total, so nothing here proves that no row is missing; what a walk
/// can refuse is evidence that contradicts the [`RetryDeadlinePage`] contract:
///
/// - a page with more rows than the limit asked for;
/// - rows that repeat a task or do not rise strictly in (deadline, task);
/// - a `next` that is not the cursor after the last row of its page, whether
///   it skips ahead, falls back or ties on the wrong task;
/// - a continuing page with fewer rows than the effective limit;
/// - a page that was promised by the one before it and has no rows, whether
///   it names a further page or ends the walk.
///
/// A nonempty final page may have any length up to the limit. An empty first
/// page that ends the walk is also valid, and rows tied on a deadline continue
/// by task. A store that drops a row and keeps all of this consistent is not
/// detected.
///
/// The deadline read opens no diagnostic, so one that cannot be read does not
/// hold back the tick; it fails the readers that ask for it.
async fn retry_waits<P: TickSource + ?Sized>(
    source: &P,
    page_limit: usize,
) -> Result<Vec<RetryWait>, StoredInputError> {
    let incomplete = |defect| StoredInputError::Incomplete {
        list: "retries",
        defect,
    };
    let limit = page_limit.min(MAX_DUE_RETRIES);
    let mut waits: Vec<RetryWait> = Vec::new();
    let mut seen = BTreeSet::new();
    let mut after: Option<RetryCursor> = None;
    loop {
        let page = source
            .retry_deadlines(after.as_ref(), limit)
            .await
            .map_err(|source| StoredInputError::Read {
                list: "retries",
                source,
            })?;
        if page.rows.len() > limit {
            return Err(incomplete(Defect::OverLimit {
                limit,
                rows: page.rows.len(),
            }));
        }
        if page.rows.is_empty() {
            // A first page may be empty and end the walk. Any page after a
            // promise, or one that makes a promise, must hold a row.
            if page.next.is_some() {
                return Err(incomplete(Defect::EmptyPage));
            }
            if after.is_some() {
                return Err(incomplete(Defect::PromisedPageEmpty));
            }
        }
        for retry in &page.rows {
            if !seen.insert(retry.task.clone()) {
                return Err(incomplete(Defect::Repeated(retry.task.clone())));
            }
            if let Some(last) = waits.last()
                && (last.due_at_ms, last.task_id.as_str()) >= (retry.due_at, retry.task.as_str())
            {
                return Err(incomplete(Defect::OutOfOrder(retry.task.clone())));
            }
            waits.push(RetryWait {
                task_id: retry.task.clone(),
                due_at_ms: retry.due_at,
            });
        }
        let Some(next) = page.next else {
            return Ok(waits);
        };
        // `rows` is not empty here: an empty page with a `next` was refused.
        let last = page.rows.last();
        if !last.is_some_and(|row| row.due_at == next.due_at && row.task == next.task) {
            return Err(incomplete(Defect::NotContinued));
        }
        // A cursor promises more rows, so this page had to fill its limit.
        if page.rows.len() < limit {
            return Err(incomplete(Defect::Count {
                total: limit as u64,
                read: page.rows.len() as u64,
            }));
        }
        after = Some(next);
    }
}

/// The view of a tick at `now_ms` over one snapshot: the tasks and agents of
/// [`assemble_tick_view`], and the leases, retries and agent limit the same
/// snapshot holds.
pub async fn assemble_snapshot_view<P: TickSource + ?Sized>(
    snapshot: &P,
    page_limit: usize,
    now_ms: i64,
    settings: TickSettings,
) -> Result<SchedulerView, StoredInputError> {
    let (view, _) = snapshot_view(snapshot, page_limit, now_ms, settings).await?;
    Ok(view)
}

/// [`assemble_snapshot_view`], with the revisions of the rows it read.
async fn snapshot_view<P: TickSource + ?Sized>(
    snapshot: &P,
    page_limit: usize,
    now_ms: i64,
    settings: TickSettings,
) -> Result<(SchedulerView, Revisions), StoredInputError> {
    let (tasks, agents, revisions) = walk_rows(snapshot, page_limit).await?;
    let leases = lease_views(snapshot, &agents).await?;
    let retries = retry_waits(snapshot, page_limit).await?;
    let unread = |source| StoredInputError::Read {
        list: run_cap::KEY,
        source,
    };
    let row = snapshot.run_cap().await.map_err(unread)?;
    let context = TickContext {
        now_ms,
        leases,
        retries,
        paused_goals: settings.paused_goals,
        controller: settings.controller,
        max_local_runs: slots(run_cap::resolve(row.as_ref()).map_err(unread)?),
    };
    Ok((view_of(tasks, agents, context), revisions))
}

/// A scheduler that decides over the complete stored inputs and records what the
/// tick measured.
#[derive(Debug)]
pub struct MeasuredTick<S, C> {
    scheduler: S,
    recorder: TickRecorder<C>,
    page_limit: usize,
}

impl<S: Scheduler, C: MonotonicClock> MeasuredTick<S, C> {
    /// Pages of the store's default size.
    pub fn new(scheduler: S, clock: C) -> Self {
        Self {
            scheduler,
            recorder: TickRecorder::new(clock),
            page_limit: PageRequest::default().limit,
        }
    }

    /// Read `limit` rows a page instead. The decision does not depend on it.
    #[must_use]
    pub fn with_page_limit(mut self, limit: usize) -> Self {
        self.page_limit = limit;
        self
    }

    /// Read the snapshot's tasks, agents, leases, retries and agent limit,
    /// decide at `now_ms`, and record the tick. Everything comes from `snapshot`,
    /// so the view is the one committed state it holds. On an error nothing was
    /// decided or recorded.
    pub async fn tick_snapshot<P: TickSource + ?Sized>(
        &mut self,
        snapshot: &P,
        now_ms: i64,
        settings: TickSettings,
    ) -> Result<Decision, StoredInputError> {
        let view = assemble_snapshot_view(snapshot, self.page_limit, now_ms, settings).await?;
        Ok(self.recorder.decide(&self.scheduler, &view))
    }

    /// Read the snapshot's tasks and agents, decide with the leases and retries
    /// the caller built, and record the tick. On an error nothing was decided
    /// or recorded.
    pub async fn tick<P: PageSource + ?Sized>(
        &mut self,
        snapshot: &P,
        context: TickContext,
    ) -> Result<Decision, StoredInputError> {
        let view = assemble_tick_view(snapshot, self.page_limit, context).await?;
        Ok(self.recorder.decide(&self.scheduler, &view))
    }

    /// The last tick that was decided, or `None` before the first.
    pub fn last(&self) -> Option<&TickSample> {
        self.recorder.last()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use orch_core::store::{Cursor, Entity};
    use orch_core::test_support::{make_agent, make_task};
    use orch_domain::{Goal, GoalStatus, Task, TaskStatus};

    use super::*;
    use crate::scheduler::LegacyScheduler;

    /// Pages of a list, handed out in order whatever the request asks.
    struct Script {
        pages: Mutex<VecDeque<Result<Page<Record>, StoreError>>>,
    }

    impl Script {
        fn new(pages: Vec<Result<Page<Record>, StoreError>>) -> Self {
            Self {
                pages: Mutex::new(pages.into()),
            }
        }
    }

    #[async_trait]
    impl PageSource for Script {
        async fn list(&self, _: &Filter, _: &PageRequest) -> Result<Page<Record>, StoreError> {
            self.pages
                .lock()
                .unwrap()
                .pop_front()
                .expect("the walk asked for more pages than scripted")
        }
    }

    fn row(id: &str, position: u64) -> Record {
        Record {
            entity: Entity::Task(Box::new(Task {
                id: id.into(),
                ..make_task()
            })),
            revision: Revision::ONE,
            position,
        }
    }

    fn page(rows: Vec<Record>, more: bool, total: Option<u64>) -> Result<Page<Record>, StoreError> {
        Ok(Page {
            items: rows,
            next_cursor: more.then(|| Cursor::new("next".into()).unwrap()),
            total,
        })
    }

    async fn tasks(script: &Script) -> Result<Vec<Record>, StoredInputError> {
        walk(
            script,
            "tasks",
            &Filter::Tasks {
                status: None,
                goal: None,
            },
            Sort::Position,
            2,
        )
        .await
    }

    fn defect(result: Result<Vec<Record>, StoredInputError>) -> Defect {
        match result {
            Err(StoredInputError::Incomplete { defect, .. }) => defect,
            other => panic!("expected an incomplete walk, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_walk_collects_every_page_in_order() {
        let script = Script::new(vec![
            page(vec![row("a", 1), row("b", 2)], true, Some(3)),
            page(vec![row("c", 7)], false, None),
        ]);
        let rows = tasks(&script).await.unwrap();
        assert_eq!(
            rows.iter().map(|r| r.entity.id()).collect::<Vec<_>>(),
            ["a", "b", "c"]
        );
    }

    #[tokio::test]
    async fn an_empty_list_is_complete() {
        let script = Script::new(vec![page(Vec::new(), false, Some(0))]);
        assert!(tasks(&script).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn the_total_asked_of_the_first_page_is_required() {
        let script = Script::new(vec![page(vec![row("a", 1)], false, None)]);
        assert_eq!(defect(tasks(&script).await), Defect::NoTotal);
    }

    #[tokio::test]
    async fn fewer_rows_than_the_total_is_refused() {
        // The last page is lost: the cursor ends early.
        let script = Script::new(vec![page(vec![row("a", 1), row("b", 2)], false, Some(3))]);
        assert_eq!(
            defect(tasks(&script).await),
            Defect::Count { total: 3, read: 2 }
        );
    }

    #[tokio::test]
    async fn more_rows_than_the_total_is_refused_without_following_the_cursor() {
        // One page is scripted: asking for a second would panic the script.
        let script = Script::new(vec![page(
            vec![row("a", 1), row("b", 2), row("c", 3)],
            true,
            Some(2),
        )]);
        assert_eq!(
            defect(tasks(&script).await),
            Defect::Count { total: 2, read: 3 }
        );
    }

    #[tokio::test]
    async fn a_page_with_no_rows_cannot_name_another() {
        let script = Script::new(vec![page(Vec::new(), true, Some(2))]);
        assert_eq!(defect(tasks(&script).await), Defect::EmptyPage);
    }

    #[tokio::test]
    async fn a_row_read_twice_is_refused_even_when_the_count_agrees() {
        // The total is met because a repeat stands in for the row that is missing.
        let script = Script::new(vec![
            page(vec![row("a", 1), row("b", 2)], true, Some(3)),
            page(vec![row("b", 3)], false, None),
        ]);
        assert_eq!(defect(tasks(&script).await), Defect::Repeated("b".into()));
    }

    #[tokio::test]
    async fn rows_out_of_stored_order_are_refused() {
        let script = Script::new(vec![page(vec![row("a", 5), row("b", 5)], false, Some(2))]);
        assert_eq!(defect(tasks(&script).await), Defect::OutOfOrder("b".into()));
        let script = Script::new(vec![
            page(vec![row("a", 1), row("b", 4)], true, Some(3)),
            page(vec![row("c", 2)], false, None),
        ]);
        assert_eq!(defect(tasks(&script).await), Defect::OutOfOrder("c".into()));
    }

    #[tokio::test]
    async fn a_row_of_another_kind_is_refused() {
        let agent = Record {
            entity: Entity::Agent(Box::new(make_agent())),
            revision: Revision::ONE,
            position: 1,
        };
        let script = Script::new(vec![page(vec![agent], false, Some(1))]);
        assert!(matches!(defect(tasks(&script).await), Defect::WrongKind(_)));
    }

    #[tokio::test]
    async fn a_failed_page_is_a_read_error_naming_the_list() {
        let script = Script::new(vec![
            page(vec![row("a", 1), row("b", 2)], true, Some(3)),
            Err(StoreError::InvalidCursor),
        ]);
        assert!(matches!(
            tasks(&script).await,
            Err(StoredInputError::Read {
                list: "tasks",
                source: StoreError::InvalidCursor
            })
        ));
    }

    /// Reads the clock exactly twice, as a tick does, and never otherwise.
    struct Ticks(Mutex<VecDeque<u64>>);

    impl MonotonicClock for &Ticks {
        fn now(&self) -> Duration {
            Duration::from_millis(self.0.lock().unwrap().pop_front().expect("extra read"))
        }
    }

    #[tokio::test]
    async fn an_error_leaves_the_last_sample_and_the_clock_alone() {
        let clock = Ticks(Mutex::new([10, 14].into()));
        let mut measured = MeasuredTick::new(LegacyScheduler, &clock).with_page_limit(2);
        // Tasks, then agents: both lists complete and empty.
        let ok = Script::new(vec![
            page(Vec::new(), false, Some(0)),
            page(Vec::new(), false, Some(0)),
        ]);
        measured.tick(&ok, TickContext::new(0, 1)).await.unwrap();
        let sample = measured.last().cloned().unwrap();
        assert_eq!(sample.duration, Duration::from_millis(4));

        // The agents fail after a full task list: the tasks were read, nothing recorded.
        let failing = Script::new(vec![
            page(vec![row("a", 1)], false, Some(1)),
            Err(StoreError::InvalidCursor),
        ]);
        let err = measured
            .tick(&failing, TickContext::new(0, 1))
            .await
            .unwrap_err();
        assert!(matches!(err, StoredInputError::Read { list: "agents", .. }));
        assert_eq!(measured.last(), Some(&sample));
        assert!(
            clock.0.lock().unwrap().is_empty(),
            "no clock read was left over"
        );
    }

    #[tokio::test]
    async fn the_view_carries_the_stored_rows_and_the_callers_context() {
        let tasks = page(vec![row("a", 4), row("b", 9)], false, Some(2));
        let agents = page(Vec::new(), false, Some(0));
        let script = Script::new(vec![tasks, agents]);
        let mut context = TickContext::new(77, 3);
        context.controller = Some("ctl".into());
        context.paused_goals.insert("goal".into());
        let view = assemble_tick_view(&script, 2, context.clone())
            .await
            .unwrap();
        assert_eq!(view.request, Request::Tick);
        assert_eq!(view.now_ms, 77);
        assert_eq!(
            view.tasks
                .iter()
                .map(|t| (t.task.id.as_str(), t.ordinal))
                .collect::<Vec<_>>(),
            [("a", 4), ("b", 9)]
        );
        assert_eq!(view.controller, context.controller);
        assert_eq!(view.paused_goals, context.paused_goals);
        assert_eq!(view.max_local_runs, 3);
        assert!(view.tasks.iter().all(|t| t.task.status == TaskStatus::Todo));
    }

    // ── Progress evidence of the paused-goal walk ──────────────────────────

    fn goal(id: &str, position: u64) -> Record {
        Record {
            entity: Entity::Goal(Box::new(Goal {
                id: id.into(),
                title: "Synthetic goal".into(),
                description: String::new(),
                status: GoalStatus::Paused,
                assignee: None,
                created_at: "2026-01-01T00:00:00.000Z".into(),
                updated_at: None,
            })),
            revision: Revision::ONE,
            position,
        }
    }

    fn goal_page(
        rows: Vec<Record>,
        next: Option<&str>,
        total: Option<u64>,
    ) -> Result<Page<Record>, StoreError> {
        Ok(Page {
            items: rows,
            next_cursor: next.map(|token| Cursor::new(token.into()).unwrap()),
            total,
        })
    }

    /// The paused goals a walk over `pages` returns. A walk that asks for more
    /// than these pages panics.
    async fn paused(
        pages: Vec<Result<Page<Record>, StoreError>>,
    ) -> Result<Vec<String>, StoredInputError> {
        let found = claim::paused_goals(&Script::new(pages), 1).await?;
        Ok(found.into_iter().collect())
    }

    async fn goals_defect(pages: Vec<Result<Page<Record>, StoreError>>) -> Defect {
        match paused(pages).await {
            Err(StoredInputError::Incomplete {
                list: "goals",
                defect,
            }) => defect,
            other => panic!("expected an incomplete walk of goals, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn paused_goals_come_in_the_goal_order_not_the_stored_one() {
        // The newest update comes first, so positions may fall.
        let found = paused(vec![
            goal_page(vec![goal("b", 5)], Some("one"), Some(3)),
            goal_page(vec![goal("c", 9)], Some("two"), None),
            goal_page(vec![goal("a", 2)], None, None),
        ])
        .await
        .unwrap();
        assert_eq!(found, ["a", "b", "c"]);
        let none = paused(vec![goal_page(Vec::new(), None, Some(0))]).await;
        assert!(none.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_paused_goal_page_with_no_rows_cannot_name_another() {
        let first = vec![goal_page(Vec::new(), Some("one"), Some(1))];
        assert_eq!(goals_defect(first).await, Defect::EmptyPage);
        let later = vec![
            goal_page(vec![goal("a", 1)], Some("one"), Some(2)),
            goal_page(Vec::new(), Some("two"), None),
        ];
        assert_eq!(goals_defect(later).await, Defect::EmptyPage);
    }

    #[tokio::test]
    async fn a_paused_goal_cursor_named_again_is_refused_without_following_it() {
        let at_once = vec![
            goal_page(vec![goal("a", 1)], Some("one"), Some(3)),
            goal_page(vec![goal("b", 2)], Some("one"), None),
        ];
        assert_eq!(goals_defect(at_once).await, Defect::NotContinued);
        let later = vec![
            goal_page(vec![goal("a", 1)], Some("one"), Some(4)),
            goal_page(vec![goal("b", 2)], Some("two"), None),
            goal_page(vec![goal("c", 3)], Some("one"), None),
        ];
        assert_eq!(goals_defect(later).await, Defect::NotContinued);
    }

    #[tokio::test]
    async fn a_paused_goal_page_that_meets_the_count_cannot_name_another() {
        let first = vec![goal_page(vec![goal("a", 1)], Some("one"), Some(1))];
        assert_eq!(
            goals_defect(first).await,
            Defect::Count { total: 1, read: 1 }
        );
        let later = vec![
            goal_page(vec![goal("a", 1)], Some("one"), Some(2)),
            goal_page(vec![goal("b", 2)], Some("two"), None),
        ];
        assert_eq!(
            goals_defect(later).await,
            Defect::Count { total: 2, read: 2 }
        );
    }

    #[tokio::test]
    async fn a_paused_goal_read_twice_is_refused() {
        let at_the_end = vec![
            goal_page(vec![goal("a", 1)], Some("one"), Some(2)),
            goal_page(vec![goal("a", 1)], None, None),
        ];
        assert_eq!(goals_defect(at_the_end).await, Defect::Repeated("a".into()));
        // The page names another, which is not read.
        let on_the_way = vec![
            goal_page(vec![goal("a", 1)], Some("one"), Some(3)),
            goal_page(vec![goal("a", 1)], Some("two"), None),
        ];
        assert_eq!(goals_defect(on_the_way).await, Defect::Repeated("a".into()));
    }

    #[tokio::test]
    async fn a_paused_goal_walk_must_meet_the_count() {
        let early = vec![goal_page(vec![goal("a", 1)], None, Some(2))];
        assert_eq!(
            goals_defect(early).await,
            Defect::Count { total: 2, read: 1 }
        );
        let over = vec![goal_page(vec![goal("a", 1), goal("b", 2)], None, Some(1))];
        assert_eq!(
            goals_defect(over).await,
            Defect::Count { total: 1, read: 2 }
        );
        let uncounted = vec![goal_page(vec![goal("a", 1)], None, None)];
        assert_eq!(goals_defect(uncounted).await, Defect::NoTotal);
    }

    // ── Continuation evidence of a retry walk ───────────────────────────────
    //
    // `RetryDeadlinePage` promises that `next` is the cursor after the last row and is
    // `Some` exactly when a row follows. A walk that is shown otherwise is
    // refused before it decides, reads the clock or touches the sample.

    /// A snapshot whose tasks, agents and leases are empty and whose retry
    /// pages are scripted, recording what each retry read asked for.
    struct Wire {
        lists: Script,
        retries: Mutex<VecDeque<Result<RetryDeadlinePage, StoreError>>>,
        asked: Mutex<Vec<(Option<RetryCursor>, usize)>>,
    }

    impl Wire {
        fn new(retries: Vec<Result<RetryDeadlinePage, StoreError>>) -> Self {
            Self {
                lists: Script::new(vec![
                    page(Vec::new(), false, Some(0)),
                    page(Vec::new(), false, Some(0)),
                ]),
                retries: Mutex::new(retries.into()),
                asked: Mutex::new(Vec::new()),
            }
        }

        fn asked(&self) -> Vec<(Option<RetryCursor>, usize)> {
            self.asked.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl PageSource for Wire {
        async fn list(&self, f: &Filter, p: &PageRequest) -> Result<Page<Record>, StoreError> {
            PageSource::list(&self.lists, f, p).await
        }
    }

    #[async_trait]
    impl TickSource for Wire {
        async fn leases(&self) -> Result<Vec<Lease>, StoreError> {
            Ok(Vec::new())
        }

        async fn run(&self, _: &str) -> Result<Option<Record>, StoreError> {
            panic!("no lease names a run")
        }

        async fn run_cap(&self) -> Result<Option<Record>, StoreError> {
            Ok(None)
        }

        async fn peer_reservation(
            &self,
            _: &str,
            _: &str,
        ) -> Result<Option<PeerReservationRecord>, StoreError> {
            panic!("no lease names a peer's agent")
        }

        async fn retry_deadlines(
            &self,
            after: Option<&RetryCursor>,
            limit: usize,
        ) -> Result<RetryDeadlinePage, StoreError> {
            self.asked.lock().unwrap().push((after.cloned(), limit));
            self.retries
                .lock()
                .unwrap()
                .pop_front()
                .expect("the walk asked for more retry pages than scripted")
        }
    }

    fn due(task: &str, due_at: i64) -> RetryDeadline {
        RetryDeadline {
            task: task.into(),
            due_at,
        }
    }

    fn after(row: &RetryDeadline) -> Option<RetryCursor> {
        Some(RetryCursor {
            task: row.task.clone(),
            due_at: row.due_at,
        })
    }

    fn retry_page(
        rows: Vec<RetryDeadline>,
        next: Option<RetryCursor>,
    ) -> Result<RetryDeadlinePage, StoreError> {
        Ok(RetryDeadlinePage { rows, next })
    }

    /// The waits a walk over `pages` returns at a limit of two, and what it asked.
    async fn accepted(
        pages: Vec<Result<RetryDeadlinePage, StoreError>>,
    ) -> (Vec<(String, i64)>, Vec<(Option<RetryCursor>, usize)>) {
        let wire = Wire::new(pages);
        let view = assemble_snapshot_view(&wire, 2, 0, TickSettings::default())
            .await
            .unwrap();
        let waits = view
            .retries
            .into_iter()
            .map(|w| (w.task_id, w.due_at_ms))
            .collect();
        (waits, wire.asked())
    }

    /// Counts the ticks it was asked to decide.
    #[derive(Clone, Default)]
    struct Counted(Arc<AtomicUsize>);

    impl Scheduler for Counted {
        fn decide(&self, view: &SchedulerView) -> Decision {
            self.0.fetch_add(1, Ordering::SeqCst);
            LegacyScheduler.decide(view)
        }
    }

    /// A good tick, then a tick over `pages`. The second must be refused as an
    /// incomplete list of retries without a decision, a clock read or a new
    /// sample, and without asking for a page past the scripted ones. Returns
    /// the defect and how many pages the walk read.
    async fn refused(pages: Vec<Result<RetryDeadlinePage, StoreError>>) -> (Defect, usize) {
        let scripted = pages.len();
        let clock = Ticks(Mutex::new([10, 14].into()));
        let decided = Counted::default();
        let mut measured = MeasuredTick::new(decided.clone(), &clock).with_page_limit(2);
        let good = Wire::new(vec![retry_page(Vec::new(), None)]);
        measured
            .tick_snapshot(&good, 0, TickSettings::default())
            .await
            .unwrap();
        let sample = measured.last().cloned().unwrap();
        assert_eq!(decided.0.load(Ordering::SeqCst), 1);

        let wire = Wire::new(pages);
        let error = measured
            .tick_snapshot(&wire, 0, TickSettings::default())
            .await
            .expect_err("the walk must be refused");
        assert_eq!(decided.0.load(Ordering::SeqCst), 1, "nothing was decided");
        assert_eq!(measured.last(), Some(&sample), "the sample is the last one");
        assert!(clock.0.lock().unwrap().is_empty(), "the clock was not read");
        let read = wire.asked().len();
        assert!(read <= scripted);
        match error {
            StoredInputError::Incomplete {
                list: "retries",
                defect,
            } => (defect, read),
            other => panic!("expected an incomplete walk of retries, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn an_empty_first_page_with_no_next_is_the_complete_empty_walk() {
        let (waits, asked) = accepted(vec![retry_page(Vec::new(), None)]).await;
        assert!(waits.is_empty());
        assert_eq!(asked, [(None, 2)]);
    }

    #[tokio::test]
    async fn a_final_page_of_exactly_the_limit_ends_the_walk() {
        let (a, b, c, d) = (due("a", 1), due("b", 2), due("c", 3), due("d", 4));
        let (waits, asked) = accepted(vec![
            retry_page(vec![a.clone(), b.clone()], after(&b)),
            retry_page(vec![c, d], None),
        ])
        .await;
        assert_eq!(
            waits,
            [
                ("a".into(), 1),
                ("b".into(), 2),
                ("c".into(), 3),
                ("d".into(), 4)
            ]
        );
        // The cursor given back is the one the page named, with the same limit.
        assert_eq!(asked, [(None, 2), (after(&b), 2)]);
    }

    #[tokio::test]
    async fn rows_tied_on_the_deadline_continue_across_pages_by_task() {
        let (a, b, c) = (due("a", 5), due("b", 5), due("c", 5));
        let (waits, asked) = accepted(vec![
            retry_page(vec![a, b.clone()], after(&b)),
            retry_page(vec![c], None),
        ])
        .await;
        assert_eq!(waits, [("a".into(), 5), ("b".into(), 5), ("c".into(), 5)]);
        assert_eq!(
            asked[1].0,
            Some(RetryCursor {
                due_at: 5,
                task: "b".into()
            })
        );
    }

    #[tokio::test]
    async fn a_next_that_skips_ahead_of_the_last_row_is_refused() {
        // Rows a and b, but the cursor starts after a row that is not b: the
        // rows between are never read.
        let (a, b, skipped) = (due("a", 1), due("b", 2), due("c", 3));
        let (defect, read) = refused(vec![retry_page(vec![a, b], after(&skipped))]).await;
        assert_eq!(defect, Defect::NotContinued);
        assert_eq!(read, 1, "the cursor was not followed");
    }

    #[tokio::test]
    async fn a_next_with_the_wrong_task_on_a_tied_deadline_is_refused() {
        let (a, b) = (due("a", 5), due("b", 5));
        // Past the tie: a row tied with b and after it is skipped.
        let later = RetryCursor {
            due_at: 5,
            task: "z".into(),
        };
        let (defect, _) = refused(vec![retry_page(vec![a.clone(), b.clone()], Some(later))]).await;
        assert_eq!(defect, Defect::NotContinued);
        // Behind the last row: b would be read again.
        let (defect, _) = refused(vec![retry_page(vec![a.clone(), b], after(&a))]).await;
        assert_eq!(defect, Defect::NotContinued);
    }

    #[tokio::test]
    async fn a_next_that_names_the_wrong_deadline_is_refused() {
        let (a, b) = (due("a", 1), due("b", 2));
        let behind = RetryCursor {
            due_at: 1,
            task: "b".into(),
        };
        let (defect, _) = refused(vec![retry_page(vec![a, b], Some(behind))]).await;
        assert_eq!(defect, Defect::NotContinued);
    }

    #[tokio::test]
    async fn an_empty_end_after_a_promised_page_is_refused() {
        // Page one promises a row; the walk ends without one.
        let (a, b) = (due("a", 1), due("b", 2));
        let (defect, read) = refused(vec![
            retry_page(vec![a, b.clone()], after(&b)),
            retry_page(Vec::new(), None),
        ])
        .await;
        assert_eq!(defect, Defect::PromisedPageEmpty);
        assert_eq!(read, 2);
    }

    #[tokio::test]
    async fn an_empty_page_that_names_a_next_is_still_empty_page() {
        let (defect, read) = refused(vec![retry_page(
            Vec::new(),
            Some(RetryCursor {
                due_at: 1,
                task: "a".into(),
            }),
        )])
        .await;
        assert_eq!(defect, Defect::EmptyPage);
        assert_eq!(read, 1);
    }

    #[tokio::test]
    async fn a_page_over_the_limit_is_refused_whether_or_not_it_continues() {
        let rows = vec![due("a", 1), due("b", 2), due("c", 3)];
        let over = Defect::OverLimit { limit: 2, rows: 3 };
        let (defect, read) = refused(vec![retry_page(rows.clone(), None)]).await;
        assert_eq!(defect, over);
        assert_eq!(read, 1);
        let (defect, _) = refused(vec![retry_page(rows.clone(), after(&rows[2]))]).await;
        assert_eq!(defect, over);
        // A later page, too.
        let (a, b) = (due("a", 1), due("b", 2));
        let (defect, read) = refused(vec![
            retry_page(vec![a, b.clone()], after(&b)),
            retry_page(vec![due("c", 3), due("d", 4), due("e", 5)], None),
        ])
        .await;
        assert_eq!(defect, over);
        assert_eq!(read, 2);
    }

    #[tokio::test]
    async fn the_duplicate_and_order_checks_still_name_their_defects() {
        let (a, b) = (due("a", 1), due("b", 2));
        let (defect, _) = refused(vec![retry_page(vec![a.clone(), a.clone()], None)]).await;
        assert_eq!(defect, Defect::Repeated("a".into()));
        let (defect, _) = refused(vec![retry_page(vec![b, a], None)]).await;
        assert_eq!(defect, Defect::OutOfOrder("a".into()));
    }
}
