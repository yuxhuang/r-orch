//! R57 measured scheduling over the complete stored inputs, on both stores.
//!
//! Inactive: these tests drive `MeasuredTick` directly. Nothing in the daemon's
//! tick calls it.
//!
//! The first group hands the walk a context of its own making (`tick`). The
//! second, from "Leases and retries" on, takes one snapshot and a tick time
//! (`tick_snapshot`) and reads the leases, the runs they name and every retry
//! from that same snapshot (#860).

use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use orch_core::scheduler::{Decision, LeasePhase, LeaseView, RetryWait, Scheduler, SchedulerView};
use orch_core::store::leases::{Lease, NewLease};
use orch_core::store::retries::{Retry, RetryCursor, RetryPage};
use orch_core::store::{
    Caller, Entity, EntityKind, Filter, Lane, Page, PageRequest, Principal, ReadSnapshot, Record,
    Revision, Sort, Storage, StorageExt, StoreError,
};
use orch_core::test_support::{make_agent, make_run, make_task};
use orch_domain::TaskStatus::{self, Cancelled, Done, Failed, InProgress, Retrying, Review, Todo};
use orch_domain::{Agent, RemoteRef, Run, RunStatus, Task};
use orch_engine::scheduler::LegacyScheduler;
use orch_engine::scheduler::metrics::{MonotonicClock, TickSample};
use orch_engine::scheduler::stored::{
    Defect, MeasuredTick, PageSource, StoredInputError, TickContext, TickSettings, TickSource,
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

// ── Leases and retries from one snapshot (#860) ─────────────────────────────

async fn put_runs(storage: &dyn Storage, runs: Vec<Run>) {
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            for run in runs {
                unit.create(Entity::Run(Box::new(run)))?;
            }
            Ok(())
        })
        .await
        .unwrap();
}

fn run(id: &str, task: &str, agent: &str, status: RunStatus) -> Run {
    Run {
        id: id.into(),
        task_id: task.into(),
        agent_id: agent.into(),
        status,
        ..make_run()
    }
}

async fn claim(storage: &dyn Storage, task: &str, agent: &str, run: &str) -> Lease {
    let new = NewLease {
        task: task.into(),
        agent: agent.into(),
        run: run.into(),
    };
    match storage
        .transaction(caller(), Lane::Claims, move |unit| {
            unit.claim_lease(&new, 0)
        })
        .await
        .unwrap()
    {
        orch_core::store::leases::ClaimOutcome::Granted(lease) => lease,
        held => panic!("the claim was refused: {held:?}"),
    }
}

fn retry(task: &str, due_at: i64) -> Retry {
    Retry {
        task: task.into(),
        attempt: 1,
        due_at,
        error: "synthetic".into(),
    }
}

async fn put_retries(storage: &dyn Storage, rows: Vec<Retry>) {
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            for row in &rows {
                unit.put_retry(row)?;
            }
            Ok(())
        })
        .await
        .unwrap();
}

fn retrying(id: &str) -> Task {
    Task {
        attempts: 1,
        ..task(id, Retrying)
    }
}

fn remote_agent(id: &str) -> Agent {
    Agent {
        remote: Some(RemoteRef {
            alias: "synthetic-peer".into(),
            online: true,
        }),
        ..agent(id)
    }
}

/// The 1.0 selection, keeping the last view it was asked to decide.
#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Option<SchedulerView>>>);

impl Capture {
    fn view(&self) -> SchedulerView {
        self.0.lock().unwrap().take().expect("a tick was decided")
    }
}

impl Scheduler for Capture {
    fn decide(&self, view: &SchedulerView) -> Decision {
        *self.0.lock().unwrap() = Some(view.clone());
        LegacyScheduler.decide(view)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Read {
    Leases,
    Run,
    Retries,
}

type ReshapeLeases = fn(&mut Vec<Lease>);
type ReshapeRetries = fn(call: usize, &mut RetryPage);

/// A snapshot as a stored tick sees it, counting the reads of each kind and
/// optionally failing the n-th of one kind or reshaping what a read returned.
struct Tap<'a> {
    inner: &'a dyn ReadSnapshot,
    pages: AtomicUsize,
    leases: AtomicUsize,
    runs: AtomicUsize,
    retries: AtomicUsize,
    fail: Option<(Read, usize)>,
    reshape_leases: Option<ReshapeLeases>,
    reshape_retries: Option<ReshapeRetries>,
    run_of_another_kind: bool,
}

impl<'a> Tap<'a> {
    fn of(inner: &'a dyn ReadSnapshot) -> Self {
        Self {
            inner,
            pages: AtomicUsize::new(0),
            leases: AtomicUsize::new(0),
            runs: AtomicUsize::new(0),
            retries: AtomicUsize::new(0),
            fail: None,
            reshape_leases: None,
            reshape_retries: None,
            run_of_another_kind: false,
        }
    }

    fn count(&self, kind: Read) -> Result<usize, StoreError> {
        let counter = match kind {
            Read::Leases => &self.leases,
            Read::Run => &self.runs,
            Read::Retries => &self.retries,
        };
        let call = counter.fetch_add(1, Ordering::SeqCst) + 1;
        if self.fail == Some((kind, call)) {
            return Err(StoreError::InvalidPage("injected read failure".into()));
        }
        Ok(call)
    }

    fn reads(&self) -> [usize; 4] {
        [&self.pages, &self.leases, &self.runs, &self.retries].map(|n| n.load(Ordering::SeqCst))
    }
}

#[async_trait]
impl PageSource for Tap<'_> {
    async fn list(
        &self,
        filter: &Filter,
        request: &PageRequest,
    ) -> Result<Page<Record>, StoreError> {
        self.pages.fetch_add(1, Ordering::SeqCst);
        ReadSnapshot::list(self.inner, filter, request).await
    }
}

#[async_trait]
impl TickSource for Tap<'_> {
    async fn leases(&self) -> Result<Vec<Lease>, StoreError> {
        self.count(Read::Leases)?;
        let mut rows = self.inner.read_leases().await?;
        if let Some(reshape) = self.reshape_leases {
            reshape(&mut rows);
        }
        Ok(rows)
    }

    async fn run(&self, id: &str) -> Result<Option<Record>, StoreError> {
        self.count(Read::Run)?;
        if self.run_of_another_kind {
            return Ok(Some(page_one_row()));
        }
        ReadSnapshot::get(self.inner, EntityKind::Run, id).await
    }

    async fn retries(
        &self,
        after: Option<&RetryCursor>,
        limit: usize,
    ) -> Result<RetryPage, StoreError> {
        let call = self.count(Read::Retries)?;
        let mut page = self.inner.read_retries(after, limit).await?;
        if let Some(reshape) = self.reshape_retries {
            reshape(call, &mut page);
        }
        Ok(page)
    }
}

/// One tick of `storage` over a fresh snapshot, with `max_local_runs` slots.
async fn snapshot_tick(
    storage: &dyn Storage,
    measured: &mut MeasuredTick<impl Scheduler, Shared>,
    now_ms: i64,
    max_local_runs: usize,
) -> Result<Decision, StoredInputError> {
    let snapshot = storage.read(caller()).await.unwrap();
    measured
        .tick_snapshot(snapshot.as_ref(), now_ms, TickSettings::new(max_local_runs))
        .await
}

fn lease_view(task: &str, agent: &str, phase: LeasePhase, remote: bool) -> LeaseView {
    LeaseView {
        task_id: task.into(),
        agent_id: Some(agent.into()),
        phase,
        remote,
    }
}

fn wait(task: &str, due_at_ms: i64) -> RetryWait {
    RetryWait {
        task_id: task.into(),
        due_at_ms,
    }
}

/// An agent holds a running lease, another is free, three retries wait beyond
/// the first page of two, and a control is runnable. The reserved agent comes
/// first in the agent order, so only its lease keeps the control off it, and the
/// retry of the page after the first is the one a short walk would lose.
async fn seed_reserved_agent_and_waiting_retries(storage: &dyn Storage) {
    seed(
        storage,
        vec![
            task("tsk_leased", InProgress),
            retrying("tsk_wait_a"),
            retrying("tsk_wait_b"),
            retrying("tsk_wait_c"),
            task("tsk_control", Todo),
        ],
        vec![agent("agt_reserved"), agent("agt_other")],
    )
    .await;
    put_runs(
        storage,
        vec![run(
            "run_leased",
            "tsk_leased",
            "agt_reserved",
            RunStatus::Running,
        )],
    )
    .await;
    claim(storage, "tsk_leased", "agt_reserved", "run_leased").await;
    // Due order is c, b, a: the task that is first to dispatch is the last to wait.
    put_retries(
        storage,
        vec![
            retry("tsk_wait_a", 7_000),
            retry("tsk_wait_b", 6_000),
            retry("tsk_wait_c", 5_000),
        ],
    )
    .await;
}

async fn a_reserved_agent_and_a_future_retry_decide_the_tick(storage: &dyn Storage) {
    seed_reserved_agent_and_waiting_retries(storage).await;
    let capture = Capture::default();
    let clock = Shared::default();
    let mut measured = MeasuredTick::new(capture.clone(), clock.clone()).with_page_limit(2);

    // Before any retry is due, and with the only free agent being `agt_other`.
    let snapshot = storage.read(caller()).await.unwrap();
    let tap = Tap::of(snapshot.as_ref());
    let decision = measured
        .tick_snapshot(&tap, 1_000, TickSettings::new(3))
        .await
        .unwrap();
    let view = capture.view();
    assert_eq!(
        view.leases,
        [lease_view(
            "tsk_leased",
            "agt_reserved",
            LeasePhase::Running,
            false
        )]
    );
    assert_eq!(
        view.retries,
        [
            wait("tsk_wait_c", 5_000),
            wait("tsk_wait_b", 6_000),
            wait("tsk_wait_a", 7_000)
        ],
        "every retry, the last of them after the first page, in due order"
    );
    assert_eq!((view.now_ms, view.max_local_runs), (1_000, 3));
    assert!(view.paused_goals.is_empty() && view.controller.is_none());
    assert_eq!(
        view.tasks
            .iter()
            .map(|t| t.task.id.as_str())
            .collect::<Vec<_>>(),
        [
            "tsk_leased",
            "tsk_wait_a",
            "tsk_wait_b",
            "tsk_wait_c",
            "tsk_control"
        ]
    );
    assert_eq!(
        view.agents
            .iter()
            .map(|a| a.agent.id.as_str())
            .collect::<Vec<_>>(),
        ["agt_reserved", "agt_other"]
    );
    // Five tasks and two agents over pages of two, then one lease, its run and
    // two pages of retries, all of the one snapshot.
    assert_eq!(tap.reads(), [3 + 1, 1, 1, 2]);
    // The reservation keeps the control off the first agent, and the three
    // retrying tasks, which sort ahead of it, are all still waiting.
    assert_eq!(pairs(&decision), [("tsk_control", "agt_other")]);
    assert!(decision.held.is_empty(), "{decision:?}");
    assert_eq!(clock.reads(), 2);

    // At the last deadline every retry is due, and the first in dispatch order
    // takes the one agent that is free.
    let decision = snapshot_tick(storage, &mut measured, 7_000, 3)
        .await
        .unwrap();
    assert_eq!(pairs(&decision), [("tsk_wait_a", "agt_other")]);
    assert_eq!(capture.view().retries.len(), 3, "a due retry is still read");
}

async fn lease_phase_and_locality_come_from_the_same_snapshot(storage: &dyn Storage) {
    seed(
        storage,
        vec![
            task("tsk_running", InProgress),
            task("tsk_preparing", InProgress),
            task("tsk_remote", InProgress),
            task("tsk_claimed", InProgress),
            task("tsk_draining", InProgress),
            task("tsk_control_1", Todo),
            task("tsk_control_2", Todo),
            task("tsk_control_3", Todo),
        ],
        vec![
            agent("agt_1_run"),
            agent("agt_2_prep"),
            remote_agent("agt_3_remote_run"),
            agent("agt_4_claim"),
            agent("agt_5_drain"),
            remote_agent("agt_6_remote_free"),
        ],
    )
    .await;
    put_runs(
        storage,
        vec![
            run("run_1", "tsk_running", "agt_1_run", RunStatus::Running),
            run("run_2", "tsk_preparing", "agt_2_prep", RunStatus::Preparing),
            run(
                "run_3",
                "tsk_remote",
                "agt_3_remote_run",
                RunStatus::Running,
            ),
            run("run_5", "tsk_draining", "agt_5_drain", RunStatus::Succeeded),
        ],
    )
    .await;
    claim(storage, "tsk_running", "agt_1_run", "run_1").await;
    claim(storage, "tsk_preparing", "agt_2_prep", "run_2").await;
    claim(storage, "tsk_remote", "agt_3_remote_run", "run_3").await;
    // A claim with no run recorded.
    claim(storage, "tsk_claimed", "agt_4_claim", "run_4").await;
    claim(storage, "tsk_draining", "agt_5_drain", "run_5").await;

    let capture = Capture::default();
    let mut measured = MeasuredTick::new(capture.clone(), Shared::default()).with_page_limit(3);
    // Two local slots are in use of three. The first control takes the third on
    // the agent whose claim holds no agent; the second finds the local slots
    // full and goes to the free peer's agent.
    let decision = snapshot_tick(storage, &mut measured, 0, 3).await.unwrap();
    assert_eq!(
        capture.view().leases,
        [
            lease_view("tsk_claimed", "agt_4_claim", LeasePhase::Claimed, false),
            lease_view("tsk_draining", "agt_5_drain", LeasePhase::Draining, false),
            lease_view("tsk_preparing", "agt_2_prep", LeasePhase::Preparing, false),
            lease_view("tsk_remote", "agt_3_remote_run", LeasePhase::Running, true),
            lease_view("tsk_running", "agt_1_run", LeasePhase::Running, false),
        ]
    );
    assert_eq!(
        pairs(&decision),
        [
            ("tsk_control_1", "agt_4_claim"),
            ("tsk_control_2", "agt_6_remote_free")
        ]
    );
}

async fn a_pinned_snapshot_keeps_its_leases_and_retries_across_a_later_write(
    storage: &dyn Storage,
) {
    seed(
        storage,
        vec![
            task("tsk_held", InProgress),
            retrying("tsk_waits"),
            task("tsk_next", InProgress),
            retrying("tsk_waits_later"),
            task("tsk_control", Todo),
        ],
        vec![agent("agt_first"), agent("agt_second")],
    )
    .await;
    put_runs(
        storage,
        vec![
            run("run_held", "tsk_held", "agt_first", RunStatus::Running),
            run("run_next", "tsk_next", "agt_second", RunStatus::Running),
        ],
    )
    .await;
    let held = claim(storage, "tsk_held", "agt_first", "run_held").await;
    put_retries(
        storage,
        vec![retry("tsk_waits", 9_000), retry("tsk_waits_later", 20_000)],
    )
    .await;

    let capture = Capture::default();
    let mut measured = MeasuredTick::new(capture.clone(), Shared::default());
    let pinned = storage.read(caller()).await.unwrap();
    let before = measured
        .tick_snapshot(pinned.as_ref(), 0, TickSettings::new(3))
        .await
        .unwrap();
    let before_view = capture.view();
    assert_eq!(
        before_view.leases,
        [lease_view(
            "tsk_held",
            "agt_first",
            LeasePhase::Running,
            false
        )]
    );
    assert_eq!(
        before_view.retries,
        [wait("tsk_waits", 9_000), wait("tsk_waits_later", 20_000)]
    );
    assert_eq!(pairs(&before), [("tsk_control", "agt_second")]);

    // The lease and one retry go, a second lease arrives and the other retry
    // comes due sooner.
    storage
        .transaction(caller(), Lane::Claims, move |unit| {
            unit.release_lease(&held.task, &held.lineage, held.epoch)?;
            unit.delete_retry("tsk_waits")?;
            Ok(())
        })
        .await
        .unwrap();
    claim(storage, "tsk_next", "agt_second", "run_next").await;
    put_retries(storage, vec![retry("tsk_waits_later", 8_000)]).await;

    // The snapshot taken first still holds the state it had.
    let after = measured
        .tick_snapshot(pinned.as_ref(), 0, TickSettings::new(3))
        .await
        .unwrap();
    assert_eq!(capture.view(), before_view);
    assert_eq!(after, before);

    // A fresh tick holds the state written since.
    let fresh = snapshot_tick(storage, &mut measured, 0, 3).await.unwrap();
    let fresh_view = capture.view();
    assert_eq!(
        fresh_view.leases,
        [lease_view(
            "tsk_next",
            "agt_second",
            LeasePhase::Running,
            false
        )]
    );
    assert_eq!(fresh_view.retries, [wait("tsk_waits_later", 8_000)]);
    assert_eq!(pairs(&fresh), [("tsk_waits", "agt_first")]);
}

/// A good tick first, then one over `tap`; afterwards the sample is the good
/// tick's and the clock was not read for the failed one.
async fn refused_snapshot_tick(
    storage: &dyn Storage,
    configure: impl FnOnce(&mut Tap<'_>),
) -> StoredInputError {
    let clock = Shared::default();
    let mut measured = MeasuredTick::new(LegacyScheduler, clock.clone()).with_page_limit(2);
    snapshot_tick(storage, &mut measured, 1_000, 3)
        .await
        .unwrap();
    let sample = measured.last().cloned().unwrap();
    assert_eq!(clock.reads(), 2);

    let snapshot = storage.read(caller()).await.unwrap();
    let mut tap = Tap::of(snapshot.as_ref());
    configure(&mut tap);
    let error = measured
        .tick_snapshot(&tap, 1_000, TickSettings::new(3))
        .await
        .expect_err("the tick must be refused");
    assert_eq!(measured.last(), Some(&sample), "no partial sample");
    assert_eq!(clock.reads(), 2, "an undecided tick reads no clock");
    error
}

async fn a_failed_lease_run_or_retry_read_decides_and_records_nothing(storage: &dyn Storage) {
    seed_reserved_agent_and_waiting_retries(storage).await;
    // The retries are read in two pages of two rows each.
    for (read, call, list) in [
        (Read::Leases, 1, "leases"),
        (Read::Run, 1, "runs"),
        (Read::Retries, 1, "retries"),
        (Read::Retries, 2, "retries"),
    ] {
        let error = refused_snapshot_tick(storage, |tap| tap.fail = Some((read, call))).await;
        match error {
            StoredInputError::Read {
                list: failed,
                source: StoreError::InvalidPage(_),
            } => assert_eq!(failed, list, "{read:?} call {call}"),
            other => panic!("{read:?} call {call}: {other:?}"),
        }
    }

    // The first tick of all, refused: there is still no sample to hold.
    let clock = Shared::default();
    let mut measured = MeasuredTick::new(LegacyScheduler, clock.clone()).with_page_limit(2);
    let snapshot = storage.read(caller()).await.unwrap();
    let mut tap = Tap::of(snapshot.as_ref());
    tap.fail = Some((Read::Retries, 2));
    assert!(
        measured
            .tick_snapshot(&tap, 0, TickSettings::new(3))
            .await
            .is_err()
    );
    assert!(measured.last().is_none());
    assert_eq!(clock.reads(), 0);
}

async fn an_incomplete_lease_or_retry_set_decides_and_records_nothing(storage: &dyn Storage) {
    seed_reserved_agent_and_waiting_retries(storage).await;
    let incomplete = |error: StoredInputError| match error {
        StoredInputError::Incomplete { list, defect } => (list, defect),
        other => panic!("{other:?}"),
    };

    // A lease read twice.
    let error = refused_snapshot_tick(storage, |tap| {
        tap.reshape_leases = Some(|rows| rows.push(rows[0].clone()));
    })
    .await;
    assert_eq!(
        incomplete(error),
        ("leases", Defect::Repeated("tsk_leased".into()))
    );

    // A lease whose agent is not in the agent list: its locality is unknown.
    let error = refused_snapshot_tick(storage, |tap| {
        tap.reshape_leases = Some(|rows| rows[0].agent = "agt_unlisted".into());
    })
    .await;
    assert_eq!(
        incomplete(error),
        ("leases", Defect::UnknownAgent("tsk_leased".into()))
    );

    // The run a lease names is a row of another kind.
    let error = refused_snapshot_tick(storage, |tap| tap.run_of_another_kind = true).await;
    assert_eq!(
        incomplete(error),
        ("runs", Defect::WrongKind("tsk_a".into()))
    );

    // A page of retries with no rows names a next page.
    let error = refused_snapshot_tick(storage, |tap| {
        tap.reshape_retries = Some(|call, page| {
            if call == 1 {
                page.rows.clear();
            }
        });
    })
    .await;
    assert_eq!(incomplete(error), ("retries", Defect::EmptyPage));

    // Retries out of due order.
    let error = refused_snapshot_tick(storage, |tap| {
        tap.reshape_retries = Some(|call, page| {
            if call == 1 {
                page.rows.swap(0, 1);
            }
        });
    })
    .await;
    assert_eq!(
        incomplete(error),
        ("retries", Defect::OutOfOrder("tsk_wait_c".into()))
    );

    // The last page repeats a row of the first: the walk still ends.
    let error = refused_snapshot_tick(storage, |tap| {
        tap.reshape_retries = Some(|call, page| {
            if call == 2 {
                page.rows[0] = retry("tsk_wait_c", 5_000);
            }
        });
    })
    .await;
    assert_eq!(
        incomplete(error),
        ("retries", Defect::Repeated("tsk_wait_c".into()))
    );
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
    a_reserved_agent_and_a_future_retry_decide_the_tick,
    lease_phase_and_locality_come_from_the_same_snapshot,
    a_pinned_snapshot_keeps_its_leases_and_retries_across_a_later_write,
    a_failed_lease_run_or_retry_read_decides_and_records_nothing,
    an_incomplete_lease_or_retry_set_decides_and_records_nothing,
);
