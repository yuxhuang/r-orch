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
//! difference would not show. So the walk proves the set before it decides. It
//! asks the first page for the total, and refuses the lists unless the rows
//! read are exactly that many, each once, in strictly rising stored position.
//! A failed read, a short walk and a repeated row are errors; the decision is
//! not taken, the clock is not read and the last sample stays as it was, so a
//! sample never describes part of a tick.
//!
//! Leases, retries, paused goals, the controller and the local run cap are not
//! in these two lists. The caller supplies them in a [`TickContext`].

use std::collections::BTreeSet;

use async_trait::async_trait;
use orch_core::scheduler::{
    Decision, LeaseView, Request, RetryWait, SchedAgent, SchedTask, Scheduler, SchedulerView,
};
use orch_core::store::{Filter, Page, PageRequest, ReadSnapshot, Record, Sort, StoreError};

use super::metrics::{MonotonicClock, TickRecorder, TickSample};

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

/// How a walk fell short of the complete, ordered set.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Defect {
    #[error("the first page gave no total")]
    NoTotal,
    #[error("a page with no rows named a next page")]
    EmptyPage,
    #[error("{read} rows read for a total of {total}")]
    Count { total: u64, read: u64 },
    #[error("row {0} was read twice")]
    Repeated(String),
    #[error("row {0} is not after the one before it")]
    OutOfOrder(String),
    #[error("row {0} is not of the kind listed")]
    WrongKind(String),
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
/// reason it is not all of them.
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
        rows.extend(page.items);
        // A cursor that never ends cannot run on: every page adds a row, and the
        // rows may not pass the total.
        if rows.len() as u64 > total {
            return Err(incomplete(Defect::Count {
                total,
                read: rows.len() as u64,
            }));
        }
        let Some(cursor) = page.next_cursor else {
            if rows.len() as u64 != total {
                return Err(incomplete(Defect::Count {
                    total,
                    read: rows.len() as u64,
                }));
            }
            break;
        };
        request.cursor = Some(cursor);
        request.with_count = false;
    }
    let mut seen = BTreeSet::new();
    for (n, row) in rows.iter().enumerate() {
        let id = row.entity.id();
        if row.entity.kind() != filter.kind() {
            return Err(incomplete(Defect::WrongKind(id.to_owned())));
        }
        if !seen.insert(id) {
            return Err(incomplete(Defect::Repeated(id.to_owned())));
        }
        if n > 0 && rows[n - 1].position >= row.position {
            return Err(incomplete(Defect::OutOfOrder(id.to_owned())));
        }
    }
    Ok(rows)
}

/// The view of a tick: all the tasks by stored position and all the agents by
/// the agent default order, read through pages of `page_limit` rows.
pub async fn assemble_tick_view<P: PageSource + ?Sized>(
    source: &P,
    page_limit: usize,
    context: TickContext,
) -> Result<SchedulerView, StoredInputError> {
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
    Ok(SchedulerView {
        request: Request::Tick,
        now_ms: context.now_ms,
        tasks: tasks
            .into_iter()
            .map(|row| {
                let id = row.entity.id().to_owned();
                SchedTask::from_record(row).ok_or_else(|| wrong_kind("tasks", &id))
            })
            .collect::<Result<_, _>>()?,
        agents: agents
            .into_iter()
            .map(|row| {
                let id = row.entity.id().to_owned();
                SchedAgent::from_record(row).ok_or_else(|| wrong_kind("agents", &id))
            })
            .collect::<Result<_, _>>()?,
        leases: context.leases,
        retries: context.retries,
        paused_goals: context.paused_goals,
        controller: context.controller,
        max_local_runs: context.max_local_runs,
    })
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

    /// Read the snapshot's tasks and agents, decide, and record the tick. On an
    /// error nothing was decided or recorded.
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
    use std::sync::Mutex;
    use std::time::Duration;

    use orch_core::store::{Cursor, Entity, Revision};
    use orch_core::test_support::{make_agent, make_task};
    use orch_domain::{Task, TaskStatus};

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
}
