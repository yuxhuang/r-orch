//! R57 measured scheduling over the complete stored inputs, on both stores.
//!
//! Inactive: these tests drive `MeasuredTick` directly. Nothing in the daemon's
//! tick calls it.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use orch_core::scheduler::{Decision, Scheduler, SchedulerView};
use orch_core::store::{
    Caller, Entity, EntityKind, Filter, Lane, Page, PageRequest, Principal, ReadSnapshot, Record,
    Revision, Sort, Storage, StorageExt, StoreError,
};
use orch_core::test_support::{make_agent, make_task};
use orch_domain::TaskStatus::{self, Cancelled, Done, Failed, InProgress, Retrying, Review, Todo};
use orch_domain::{Agent, Task};
use orch_engine::scheduler::LegacyScheduler;
use orch_engine::scheduler::metrics::{MonotonicClock, TickSample};
use orch_engine::scheduler::stored::{
    Defect, MeasuredTick, PageSource, StoredInputError, TickContext,
};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_infra::storage::v2::FileStorage;

const OPEN: [TaskStatus; 4] = [Todo, InProgress, Retrying, Review];

fn caller() -> Caller {
    Caller {
        principal: Principal::Owner {
            identity: "test".into(),
        },
        project: "synthetic".into(),
    }
}

fn task(id: &str, status: TaskStatus) -> Task {
    Task {
        id: id.into(),
        status,
        ..make_task()
    }
}

fn agent(id: &str) -> Agent {
    Agent {
        id: id.into(),
        name: id.into(),
        ..make_agent()
    }
}

async fn seed(storage: &dyn Storage, tasks: Vec<Task>, agents: Vec<Agent>) {
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            for task in tasks {
                unit.create(Entity::Task(Box::new(task)))?;
            }
            for agent in agents {
                unit.create(Entity::Agent(Box::new(agent)))?;
            }
            Ok(())
        })
        .await
        .unwrap();
}

async fn set_status(storage: &dyn Storage, id: &'static str, status: TaskStatus) {
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let row = unit.get(EntityKind::Task, id)?.expect("task to update");
            let Entity::Task(mut task) = row.entity else {
                panic!("expected task {id}");
            };
            task.status = status;
            unit.update(Entity::Task(task), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();
}

async fn remove_all(storage: &dyn Storage, tasks: Vec<String>) {
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            for id in &tasks {
                let row = unit.get(EntityKind::Task, id)?.expect("task to delete");
                unit.delete(EntityKind::Task, id, row.revision)?;
            }
            Ok(())
        })
        .await
        .unwrap();
}

/// A monotonic clock the test moves by hand, counting how often it is read.
#[derive(Clone, Default)]
struct Shared {
    ms: Arc<AtomicU64>,
    reads: Arc<AtomicUsize>,
}

impl Shared {
    fn advance(&self, ms: u64) {
        self.ms.fetch_add(ms, Ordering::SeqCst);
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }
}

impl MonotonicClock for Shared {
    fn now(&self) -> Duration {
        self.reads.fetch_add(1, Ordering::SeqCst);
        Duration::from_millis(self.ms.load(Ordering::SeqCst))
    }
}

/// The 1.0 selection, moving the shared clock while it decides: the only time a
/// tick can show is the time spent here.
struct Advancing {
    clock: Shared,
    by_ms: u64,
}

impl Scheduler for Advancing {
    fn decide(&self, view: &SchedulerView) -> Decision {
        self.clock.advance(self.by_ms);
        LegacyScheduler.decide(view)
    }
}

type Reshape = fn(call: usize, page: &mut Page<Record>);

/// A snapshot as the walk sees it, optionally failing a call, reshaping a page,
/// or moving the clock on every read.
struct Probe<'a> {
    inner: &'a dyn ReadSnapshot,
    calls: AtomicUsize,
    fail_at: Option<usize>,
    reshape: Option<Reshape>,
    read_cost: Option<(Shared, u64)>,
}

impl<'a> Probe<'a> {
    fn of(inner: &'a dyn ReadSnapshot) -> Self {
        Self {
            inner,
            calls: AtomicUsize::new(0),
            fail_at: None,
            reshape: None,
            read_cost: None,
        }
    }
}

#[async_trait]
impl PageSource for Probe<'_> {
    async fn list(
        &self,
        filter: &Filter,
        request: &PageRequest,
    ) -> Result<Page<Record>, StoreError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some((clock, ms)) = &self.read_cost {
            clock.advance(*ms);
        }
        if self.fail_at == Some(call) {
            return Err(StoreError::InvalidPage("injected read failure".into()));
        }
        let mut page = ReadSnapshot::list(self.inner, filter, request).await?;
        if let Some(reshape) = self.reshape {
            reshape(call, &mut page);
        }
        Ok(page)
    }
}

fn pairs(decision: &Decision) -> Vec<(&str, &str)> {
    decision
        .assignments
        .iter()
        .map(|pair| (pair.task_id.as_str(), pair.agent_id.as_str()))
        .collect()
}

fn open_counts(sample: &TickSample) -> Vec<(TaskStatus, u64)> {
    sample.open_tasks.iter().collect()
}

/// What the store itself counts for each open status, by its own filtered total.
async fn stored_open_counts(storage: &dyn Storage) -> Vec<(TaskStatus, u64)> {
    let snapshot = storage.read(caller()).await.unwrap();
    let mut counts = Vec::new();
    for status in OPEN {
        let page = ReadSnapshot::list(
            snapshot.as_ref(),
            &Filter::Tasks {
                status: Some(status),
                goal: None,
            },
            &PageRequest {
                limit: 1,
                sort: Sort::Position,
                with_count: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        counts.push((status, page.total.expect("the count asked for")));
    }
    counts
}

/// One tick over a fresh snapshot, and how many pages it read.
async fn tick_counting(
    storage: &dyn Storage,
    measured: &mut MeasuredTick<impl Scheduler, Shared>,
    max_local_runs: usize,
) -> (Result<Decision, StoredInputError>, usize) {
    let snapshot = storage.read(caller()).await.unwrap();
    let probe = Probe::of(snapshot.as_ref());
    let result = measured
        .tick(&probe, TickContext::new(0, max_local_runs))
        .await;
    (result, probe.calls.load(Ordering::SeqCst))
}

async fn tick(
    storage: &dyn Storage,
    measured: &mut MeasuredTick<impl Scheduler, Shared>,
    max_local_runs: usize,
) -> Result<Decision, StoredInputError> {
    tick_counting(storage, measured, max_local_runs).await.0
}

// ── Open totals beyond one page ─────────────────────────────────────────────

async fn open_totals_span_pages_and_match_the_store(storage: &dyn Storage) {
    // 250 tasks: more than two default pages of 100, in blocks by status.
    let mut tasks = Vec::new();
    for (status, n) in [
        (Todo, 120),
        (InProgress, 40),
        (Retrying, 25),
        (Review, 15),
        (Done, 30),
        (Failed, 12),
        (Cancelled, 8),
    ] {
        for _ in 0..n {
            tasks.push(task(&format!("tsk_{:03}", tasks.len()), status));
        }
    }
    assert_eq!(tasks.len(), 250);
    seed(
        storage,
        tasks,
        ["agt_a", "agt_b", "agt_c"].map(agent).into(),
    )
    .await;

    let expected = vec![(Todo, 120), (InProgress, 40), (Retrying, 25), (Review, 15)];
    assert_eq!(
        stored_open_counts(storage).await,
        expected,
        "the store's own totals"
    );

    let mut decisions = Vec::new();
    // Task pages plus agent pages: 250 and 3 rows.
    for (limit, pages) in [(None, 4), (Some(1000), 2), (Some(7), 37), (Some(1), 253)] {
        let clock = Shared::default();
        let mut measured = MeasuredTick::new(LegacyScheduler, clock.clone());
        if let Some(limit) = limit {
            measured = measured.with_page_limit(limit);
        }
        let (decision, read) = tick_counting(storage, &mut measured, 3).await;
        let decision = decision.unwrap();
        assert_eq!(read, pages, "pages read at page limit {limit:?}");
        let sample = measured.last().expect("the tick was recorded");
        assert_eq!(open_counts(sample), expected, "page limit {limit:?}");
        assert_eq!(sample.open_tasks.total(), 200);
        assert_eq!(clock.reads(), 2, "a tick reads the clock twice");
        decisions.push(decision);
    }
    assert_eq!(
        pairs(&decisions[0]),
        [
            ("tsk_000", "agt_a"),
            ("tsk_001", "agt_b"),
            ("tsk_002", "agt_c")
        ]
    );
    assert!(
        decisions.windows(2).all(|w| w[0] == w[1]),
        "the page size changes no decision"
    );
}

// ── Order and rotation ──────────────────────────────────────────────────────

async fn tied_agents_rotate_across_page_boundaries(storage: &dyn Storage) {
    seed(
        storage,
        vec![make_task()],
        ["agt_b", "agt_a", "agt_c"].map(agent).into(),
    )
    .await;
    let mut measured = MeasuredTick::new(LegacyScheduler, Shared::default()).with_page_limit(2);
    let mut selected = Vec::new();
    for _ in 0..6 {
        let (decision, read) = tick_counting(storage, &mut measured, 5).await;
        let decision = decision.unwrap();
        assert_eq!(read, 3, "one page of the task, two of the three agents");
        let [pair] = decision.assignments.as_slice() else {
            panic!("expected one assignment, got {decision:?}");
        };
        assert_eq!(pair.task_id, "tsk_test1");
        let id = pair.agent_id.clone();
        selected.push(id.clone());
        assert_eq!(
            open_counts(measured.last().unwrap()),
            [(Todo, 1), (InProgress, 0), (Retrying, 0), (Review, 0)]
        );
        // The ordering effect of a 1.0 lifecycle save.
        storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let row = unit.get(EntityKind::Agent, &id)?.expect("selected agent");
                unit.move_to_end(EntityKind::Agent, &id, row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
    }
    assert_eq!(
        selected,
        ["agt_b", "agt_a", "agt_c", "agt_b", "agt_a", "agt_c"]
    );
}

async fn dispatch_order_matches_1_0_across_page_boundaries(storage: &dyn Storage) {
    let at = |id: &str, day: &str| Task {
        updated_at: format!("2025-01-{day}T00:00:00.000Z"),
        ..task(id, Todo)
    };
    seed(
        storage,
        vec![
            at("tsk_z_tie", "01"),
            at("tsk_recent", "03"),
            at("tsk_a_tie", "01"),
            Task {
                goal_id: Some("goal_test".into()),
                labels: vec!["review".into()],
                ..at("tsk_goal", "01")
            },
            Task {
                priority: 1,
                assignee: Some("agt_pinned".into()),
                ..at("tsk_urgent", "01")
            },
        ],
        vec![
            agent("agt_z"),
            agent("agt_a"),
            agent("agt_pinned"),
            agent("agt_b"),
            Agent {
                role: Some("review".into()),
                ..agent("agt_review")
            },
        ],
    )
    .await;
    let expected = [
        ("tsk_urgent", "agt_pinned"),
        ("tsk_goal", "agt_review"),
        ("tsk_recent", "agt_z"),
        ("tsk_z_tie", "agt_a"),
        ("tsk_a_tie", "agt_b"),
    ];
    for (limit, pages) in [(2, 6), (1000, 2)] {
        let mut measured =
            MeasuredTick::new(LegacyScheduler, Shared::default()).with_page_limit(limit);
        let (decision, read) = tick_counting(storage, &mut measured, 5).await;
        let decision = decision.unwrap();
        assert_eq!(read, pages, "pages read at page limit {limit}");
        assert_eq!(pairs(&decision), expected, "page limit {limit}");
        assert_eq!(open_counts(measured.last().unwrap())[0], (Todo, 5));
    }
}

async fn a_dependency_beyond_the_first_page_still_holds_its_task(storage: &dyn Storage) {
    // A missing dependency counts as resolved, so a view that stops at the first
    // page would start the dependent: the failed dependency is on the last page.
    seed(
        storage,
        vec![
            Task {
                depends_on: vec!["tsk_dependency".into()],
                ..task("tsk_dependent", Todo)
            },
            task("tsk_done_1", Done),
            task("tsk_done_2", Done),
            task("tsk_done_3", Done),
            task("tsk_dependency", Failed),
        ],
        vec![agent("agt_a")],
    )
    .await;
    let mut measured = MeasuredTick::new(LegacyScheduler, Shared::default()).with_page_limit(2);
    let (held, read) = tick_counting(storage, &mut measured, 1).await;
    let held = held.unwrap();
    assert_eq!(read, 4, "three pages of tasks and one of the agent");
    assert!(held.assignments.is_empty(), "{held:?}");
    assert_eq!(open_counts(measured.last().unwrap())[0], (Todo, 1));

    set_status(storage, "tsk_dependency", Done).await;
    let released = tick(storage, &mut measured, 1).await.unwrap();
    assert_eq!(pairs(&released), [("tsk_dependent", "agt_a")]);
}

// ── Empty tick ──────────────────────────────────────────────────────────────

async fn an_empty_store_ticks_to_zero_and_replaces_the_sample(storage: &dyn Storage) {
    let clock = Shared::default();
    let mut measured = MeasuredTick::new(
        Advancing {
            clock: clock.clone(),
            by_ms: 3,
        },
        clock.clone(),
    )
    .with_page_limit(2);
    assert!(measured.last().is_none());

    let none = [(Todo, 0), (InProgress, 0), (Retrying, 0), (Review, 0)];
    let decision = tick(storage, &mut measured, 1).await.unwrap();
    assert_eq!(decision, Decision::default());
    let first = measured.last().unwrap().clone();
    assert_eq!(open_counts(&first), none);
    assert_eq!(first.duration, Duration::from_millis(3));

    let ids: Vec<String> = (0..5).map(|n| format!("tsk_{n}")).collect();
    seed(
        storage,
        ids.iter().map(|id| task(id, Review)).collect(),
        vec![agent("agt_a")],
    )
    .await;
    tick(storage, &mut measured, 1).await.unwrap();
    assert_eq!(open_counts(measured.last().unwrap())[3], (Review, 5));

    remove_all(storage, ids).await;
    let decision = tick(storage, &mut measured, 1).await.unwrap();
    assert_eq!(decision, Decision::default());
    assert_eq!(
        open_counts(measured.last().unwrap()),
        none,
        "nothing of the last tick is left"
    );
}

// ── Read failure and incomplete walks ───────────────────────────────────────

async fn seed_five_tasks_three_agents(storage: &dyn Storage) {
    seed(
        storage,
        ["tsk_a", "tsk_b", "tsk_c", "tsk_d", "tsk_e"]
            .map(|id| task(id, Todo))
            .into(),
        ["agt_a", "agt_b", "agt_c"].map(agent).into(),
    )
    .await;
}

/// A good tick first, then one over `probe`; afterwards the sample is the good
/// tick's and the clock was not read for the failed one.
async fn failed_tick_leaves_the_sample(
    storage: &dyn Storage,
    configure: impl FnOnce(&mut Probe<'_>),
) -> StoredInputError {
    let clock = Shared::default();
    let mut measured = MeasuredTick::new(LegacyScheduler, clock.clone()).with_page_limit(2);
    tick(storage, &mut measured, 3).await.unwrap();
    let sample = measured.last().cloned().unwrap();
    assert_eq!(clock.reads(), 2);

    let snapshot = storage.read(caller()).await.unwrap();
    let mut probe = Probe::of(snapshot.as_ref());
    configure(&mut probe);
    let error = measured
        .tick(&probe, TickContext::new(0, 3))
        .await
        .expect_err("the tick must be refused");
    assert_eq!(measured.last(), Some(&sample), "no partial sample");
    assert_eq!(clock.reads(), 2, "an undecided tick reads no clock");
    error
}

async fn a_failed_read_decides_and_records_nothing(storage: &dyn Storage) {
    seed_five_tasks_three_agents(storage).await;
    // Calls: tasks pages 1, 2, 3, then agents pages 4, 5.
    for (call, list) in [
        (1, "tasks"),
        (2, "tasks"),
        (3, "tasks"),
        (4, "agents"),
        (5, "agents"),
    ] {
        let error = failed_tick_leaves_the_sample(storage, |p| p.fail_at = Some(call)).await;
        match error {
            StoredInputError::Read {
                list: failed,
                source: StoreError::InvalidPage(_),
            } => assert_eq!(failed, list, "call {call}"),
            other => panic!("call {call}: {other:?}"),
        }
    }

    // The first tick of all, refused: there is still no sample to hold.
    let clock = Shared::default();
    let mut measured = MeasuredTick::new(LegacyScheduler, clock.clone()).with_page_limit(2);
    let snapshot = storage.read(caller()).await.unwrap();
    let mut probe = Probe::of(snapshot.as_ref());
    probe.fail_at = Some(2);
    assert!(measured.tick(&probe, TickContext::new(0, 3)).await.is_err());
    assert!(measured.last().is_none());
    assert_eq!(clock.reads(), 0);
}

async fn an_incomplete_walk_decides_and_records_nothing(storage: &dyn Storage) {
    seed_five_tasks_three_agents(storage).await;
    let incomplete = |error: StoredInputError| match error {
        StoredInputError::Incomplete { list, defect } => (list, defect),
        other => panic!("{other:?}"),
    };

    // The last task page loses its row.
    let error = failed_tick_leaves_the_sample(storage, |p| {
        p.reshape = Some(|call, page| {
            if call == 3 {
                page.items.pop();
            }
        });
    })
    .await;
    assert_eq!(
        incomplete(error),
        ("tasks", Defect::Count { total: 5, read: 4 })
    );

    // The first page claims to be the last.
    let error = failed_tick_leaves_the_sample(storage, |p| {
        p.reshape = Some(|call, page| {
            if call == 1 {
                page.next_cursor = None;
            }
        });
    })
    .await;
    assert_eq!(
        incomplete(error),
        ("tasks", Defect::Count { total: 5, read: 2 })
    );

    // A row of the last page is replaced by one already read: the count is met.
    let error = failed_tick_leaves_the_sample(storage, |p| {
        p.reshape = Some(|call, page| {
            if call == 3 {
                page.items[0] = page_one_row();
            }
        });
    })
    .await;
    assert_eq!(
        incomplete(error),
        ("tasks", Defect::Repeated("tsk_a".into()))
    );

    // The agents lose a row on their own last page.
    let error = failed_tick_leaves_the_sample(storage, |p| {
        p.reshape = Some(|call, page| {
            if call == 5 {
                page.items.clear();
            }
        });
    })
    .await;
    assert_eq!(
        incomplete(error),
        ("agents", Defect::Count { total: 3, read: 2 })
    );
}

/// The first task row, as the first page gave it.
fn page_one_row() -> Record {
    Record {
        entity: Entity::Task(Box::new(task("tsk_a", Todo))),
        revision: Revision::ONE,
        position: 1,
    }
}

// ── The clock brackets the decision and nothing else ────────────────────────

async fn the_duration_is_the_decision_alone(storage: &dyn Storage) {
    seed_five_tasks_three_agents(storage).await;
    let clock = Shared::default();
    // Both reads move the clock by 100 ms, in the walk before the decision. A
    // clock read around the walk would add 500; one on the wrong side of the
    // decision would give 0 for a decision that takes 9.
    let mut measured = MeasuredTick::new(
        Advancing {
            clock: clock.clone(),
            by_ms: 9,
        },
        clock.clone(),
    )
    .with_page_limit(2);
    for _ in 0..2 {
        let snapshot = storage.read(caller()).await.unwrap();
        let mut probe = Probe::of(snapshot.as_ref());
        probe.read_cost = Some((clock.clone(), 100));
        let decision = measured.tick(&probe, TickContext::new(0, 3)).await.unwrap();
        assert_eq!(decision.assignments.len(), 3);
        assert_eq!(
            measured.last().unwrap().duration,
            Duration::from_millis(9),
            "the time of the decision, not of the reads"
        );
        assert_eq!(probe.calls.load(Ordering::SeqCst), 5);
    }
    assert_eq!(clock.reads(), 4);
}

fn sqlite(root: &Path) -> SqliteStorage {
    let data_dir = DataDir::acquire(
        &root.join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    SqliteStorage::open(Arc::new(data_dir), StorageOptions::default()).unwrap()
}

macro_rules! on_both_stores {
    ($($scenario:ident),+ $(,)?) => {$(
        mod $scenario {
            use super::*;

            #[tokio::test]
            async fn on_files() {
                let root = tempfile::tempdir().unwrap();
                super::$scenario(&FileStorage::new(root.path())).await;
            }

            #[tokio::test]
            async fn on_sqlite() {
                let root = tempfile::tempdir().unwrap();
                let storage = sqlite(root.path());
                super::$scenario(&storage).await;
                storage.close().await.unwrap();
            }
        }
    )+};
}

on_both_stores!(
    open_totals_span_pages_and_match_the_store,
    tied_agents_rotate_across_page_boundaries,
    dispatch_order_matches_1_0_across_page_boundaries,
    a_dependency_beyond_the_first_page_still_holds_its_task,
    an_empty_store_ticks_to_zero_and_replaces_the_sample,
    a_failed_read_decides_and_records_nothing,
    an_incomplete_walk_decides_and_records_nothing,
    the_duration_is_the_decision_alone,
);
