//! R57 measured scheduling over the complete stored inputs, on both stores.
//!
//! Inactive: these tests drive `MeasuredTick` directly. Nothing in the daemon's
//! tick calls it.
//!
//! The first group hands the walk a context of its own making (`tick`). The
//! second, from "Leases and retries" on, takes one snapshot and a tick time
//! (`tick_snapshot`) and reads the leases, the runs they name and every retry
//! deadline from that same snapshot (#860). The last group, "Large and unreadable
//! retry diagnostics", pins that a tick reads no diagnostic, so that neither a
//! large nor an unreadable one changes it. "Retry decisions carried through a claim" (T14) takes one
//! chosen pair from such a snapshot to its claim.

use std::collections::{BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

mod file_ticks;

use async_trait::async_trait;
use file_ticks::FileTicks;
use orch_core::RunUsage;
use orch_core::clock::{Clock, iso_from_epoch_ms};
use orch_core::scheduler::{
    Decision, Held, HoldReason, LeasePhase, LeaseView, Request, RetryWait, Scheduler, SchedulerView,
};
use orch_core::store::attention::{
    Attention, AttentionCursor, AttentionFacts, AttentionFilter, AttentionPage, AttentionRead,
    DeadlineGate, DiagnosticClass, RetryDeletionRoute, RetryOperation,
};
use orch_core::store::events::{EventGap, EventRead, SequencedEvent};
use orch_core::store::expiry::ExpiryRead;
use orch_core::store::finish::{FinishRead, ProjectTotals, RunResult};
use orch_core::store::intents::{Intent, IntentRead};
use orch_core::store::leases::restart::{PeerReservation, ReservationOutcome};
use orch_core::store::leases::{
    ClaimOutcome, LEASE_MS, Lease, LeaseRead, NewLease, restart::PeerReservationRecord,
};
use orch_core::store::retries::stream::{self, RetryTextPage, RetryTextRead, RetryTextSink};
use orch_core::store::retries::{MAX_RETRY_ERROR_BYTES, Retry, RetryCursor, RetryPage, RetryRead};
use orch_core::store::{
    Caller, ConfigEntry, Entity, EntityKind, Filter, Lane, Page, PageRequest, Principal,
    ReadSnapshot, Record, Revision, Sort, Storage, StorageExt, StoreError, WriteWork,
};
use orch_core::test_support::{FixedClock, make_agent, make_run, make_task};
use orch_domain::TaskStatus::{self, Cancelled, Done, Failed, InProgress, Retrying, Review, Todo};
use orch_domain::{Agent, AgentStatus, Goal, GoalStatus, RemoteRef, Run, RunStatus, Task};
use orch_engine::joined_controls::Origin;
use orch_engine::scheduler::LegacyScheduler;
use orch_engine::scheduler::metrics::{MonotonicClock, TickSample};
use orch_engine::scheduler::stored::{
    AdmissionPolicy, ClaimAttempt, Defect, MeasuredTick, PageSource, Pass, Planned, Provider,
    Refresh, RetryDeadline, RetryDeadlinePage, Selection, StoredInputError, TickContext,
    TickSettings, TickSnapshot, TickSource, TickStore,
};
use orch_infra::blob::BlobHash;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use tokio_util::sync::CancellationToken;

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

async fn seed(storage: &dyn TickStore, tasks: Vec<Task>, agents: Vec<Agent>) {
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

async fn set_status(storage: &dyn TickStore, id: &'static str, status: TaskStatus) {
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

async fn remove_all(storage: &dyn TickStore, tasks: Vec<String>) {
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
async fn stored_open_counts(storage: &dyn TickStore) -> Vec<(TaskStatus, u64)> {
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
    storage: &dyn TickStore,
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
    storage: &dyn TickStore,
    measured: &mut MeasuredTick<impl Scheduler, Shared>,
    max_local_runs: usize,
) -> Result<Decision, StoredInputError> {
    tick_counting(storage, measured, max_local_runs).await.0
}

// ── Open totals beyond one page ─────────────────────────────────────────────

async fn open_totals_span_pages_and_match_the_store(storage: &dyn TickStore) {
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
            let mut row = task(&format!("tsk_{:03}", tasks.len()), status);
            // Keep todos ahead of retries at every page size while preserving
            // stored order within each status.
            if status == Todo {
                row.priority = 2;
            }
            tasks.push(row);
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

async fn tied_agents_rotate_across_page_boundaries(storage: &dyn TickStore) {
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

async fn dispatch_order_matches_1_0_across_page_boundaries(storage: &dyn TickStore) {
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

async fn a_dependency_beyond_the_first_page_still_holds_its_task(storage: &dyn TickStore) {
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

async fn an_empty_store_ticks_to_zero_and_replaces_the_sample(storage: &dyn TickStore) {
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

async fn seed_five_tasks_three_agents(storage: &dyn TickStore) {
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
    storage: &dyn TickStore,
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

async fn a_failed_read_decides_and_records_nothing(storage: &dyn TickStore) {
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

async fn an_incomplete_walk_decides_and_records_nothing(storage: &dyn TickStore) {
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

async fn the_duration_is_the_decision_alone(storage: &dyn TickStore) {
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

async fn put_runs(storage: &dyn TickStore, runs: Vec<Run>) {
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

async fn claim(storage: &dyn TickStore, task: &str, agent: &str, run: &str) -> Lease {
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

async fn put_retries(storage: &dyn TickStore, rows: Vec<Retry>) {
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

    /// Whether a view was decided since the last [`Capture::view`].
    fn decided(&self) -> bool {
        self.0.lock().unwrap().is_some()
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
fn deadline(task: &str, due_at: i64) -> RetryDeadline {
    RetryDeadline {
        task: task.into(),
        due_at,
    }
}

fn cursor_of(row: &RetryDeadline) -> RetryCursor {
    RetryCursor {
        task: row.task.clone(),
        due_at: row.due_at,
    }
}

type ReshapeRetries = fn(call: usize, &mut RetryDeadlinePage);
const CONTINUATION_FAILURE: &str = "synthetic retry continuation read failure";
const RUN_LOOKUP_FAILURE: &str = "synthetic run lookup backend failure";

/// What a run lookup of a [`Tap`] answered.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Looked {
    Found,
    Absent,
    Failed,
}

/// What the n-th run lookup answers, whichever lease it serves: a backend
/// error of its own, or "no such run" (a claim whose run was never recorded).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum RunLookup {
    Fails,
    Absent,
}

/// A snapshot as a stored tick sees it, counting the reads of each kind and
/// optionally failing the n-th of one kind or reshaping what a read returned.
struct Tap<'a> {
    inner: &'a dyn TickSnapshot,
    pages: AtomicUsize,
    leases: AtomicUsize,
    runs: AtomicUsize,
    retries: AtomicUsize,
    /// What the retry pages that were read held: rows, diagnostic bytes, and
    /// the most bytes in one page.
    retry_rows: AtomicUsize,
    retry_page_peak: AtomicUsize,
    fail: Option<(Read, usize)>,
    fail_retry_after: Option<RetryCursor>,
    run_lookup: Option<(usize, RunLookup)>,
    run_lookups: Mutex<Vec<(String, Looked)>>,
    reshape_leases: Option<ReshapeLeases>,
    reshape_retries: Option<ReshapeRetries>,
    retry_cursor_for_read: Option<fn(&RetryCursor) -> RetryCursor>,
    run_of_another_kind: bool,
}

impl<'a> Tap<'a> {
    fn of(inner: &'a dyn TickSnapshot) -> Self {
        Self {
            inner,
            pages: AtomicUsize::new(0),
            leases: AtomicUsize::new(0),
            runs: AtomicUsize::new(0),
            retries: AtomicUsize::new(0),
            retry_rows: AtomicUsize::new(0),
            retry_page_peak: AtomicUsize::new(0),
            fail: None,
            fail_retry_after: None,
            run_lookup: None,
            run_lookups: Mutex::new(Vec::new()),
            reshape_leases: None,
            reshape_retries: None,
            retry_cursor_for_read: None,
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

    /// The runs looked up, in the order asked, and what each lookup answered.
    fn looked_up(&self) -> Vec<(String, Looked)> {
        self.run_lookups.lock().unwrap().clone()
    }

    fn reads(&self) -> [usize; 4] {
        [&self.pages, &self.leases, &self.runs, &self.retries].map(|n| n.load(Ordering::SeqCst))
    }

    /// The retry rows and the largest page of them that the deadline reads
    /// returned.
    fn retry_cost(&self) -> (usize, usize) {
        (
            self.retry_rows.load(Ordering::SeqCst),
            self.retry_page_peak.load(Ordering::SeqCst),
        )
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
        ReadSnapshot::list(self.inner.rows(), filter, request).await
    }
}

#[async_trait]
impl TickSource for Tap<'_> {
    async fn leases(&self) -> Result<Vec<Lease>, StoreError> {
        self.count(Read::Leases)?;
        let mut rows = self.inner.rows().read_leases().await?;
        if let Some(reshape) = self.reshape_leases {
            reshape(&mut rows);
        }
        Ok(rows)
    }

    async fn run(&self, id: &str) -> Result<Option<Record>, StoreError> {
        let call = self.count(Read::Run)?;
        let injected = self
            .run_lookup
            .filter(|(at, _)| *at == call)
            .map(|(_, how)| how);
        let (answer, looked) = match injected {
            Some(RunLookup::Fails) => (
                Err(orch_core::Error::other(RUN_LOOKUP_FAILURE).into()),
                Looked::Failed,
            ),
            Some(RunLookup::Absent) => (Ok(None), Looked::Absent),
            None if self.run_of_another_kind => (Ok(Some(page_one_row())), Looked::Found),
            None => {
                let row = ReadSnapshot::get(self.inner.rows(), EntityKind::Run, id).await?;
                let looked = if row.is_some() {
                    Looked::Found
                } else {
                    Looked::Absent
                };
                (Ok(row), looked)
            }
        };
        self.run_lookups
            .lock()
            .unwrap()
            .push((id.to_owned(), looked));
        answer
    }

    async fn retry_deadlines(
        &self,
        after: Option<&RetryCursor>,
        limit: usize,
    ) -> Result<RetryDeadlinePage, StoreError> {
        let call = self.count(Read::Retries)?;
        if self
            .fail_retry_after
            .as_ref()
            .is_some_and(|cursor| after == Some(cursor))
        {
            return Err(orch_core::Error::other(CONTINUATION_FAILURE).into());
        }
        let adapter_cursor = after
            .zip(self.retry_cursor_for_read)
            .map(|(cursor, translate)| translate(cursor));
        let mut page = self
            .inner
            .retry_deadlines(adapter_cursor.as_ref().or(after), limit)
            .await?;
        if let Some(reshape) = self.reshape_retries {
            reshape(call, &mut page);
        }
        self.retry_rows.fetch_add(page.rows.len(), Ordering::SeqCst);
        self.retry_page_peak
            .fetch_max(page.rows.len(), Ordering::SeqCst);
        Ok(page)
    }

    async fn run_cap(&self) -> Result<Option<Record>, StoreError> {
        ReadSnapshot::get(self.inner.rows(), EntityKind::Config, "run_cap").await
    }

    async fn peer_reservation(
        &self,
        alias: &str,
        execution_key: &str,
    ) -> Result<Option<PeerReservationRecord>, StoreError> {
        self.inner
            .rows()
            .read_peer_reservation(alias, execution_key)
            .await
    }
}

/// One tick of `storage` over a fresh snapshot, with `max_local_runs` slots.
async fn snapshot_tick(
    storage: &dyn TickStore,
    measured: &mut MeasuredTick<impl Scheduler, impl MonotonicClock>,
    now_ms: i64,
    max_local_runs: usize,
) -> Result<Decision, StoredInputError> {
    put_run_cap(storage, &max_local_runs.to_string()).await;
    let snapshot = storage.tick_snapshot(caller()).await.unwrap();
    measured
        .tick_snapshot(snapshot.as_ref(), now_ms, TickSettings::default())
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
async fn seed_reserved_agent_and_waiting_retries(storage: &dyn TickStore) {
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

async fn a_reserved_agent_and_a_future_retry_decide_the_tick(storage: &dyn TickStore) {
    seed_reserved_agent_and_waiting_retries(storage).await;
    let capture = Capture::default();
    let clock = Shared::default();
    let mut measured = MeasuredTick::new(capture.clone(), clock.clone()).with_page_limit(2);

    // Before any retry is due, and with the only free agent being `agt_other`.
    put_run_cap(storage, "3").await;
    let snapshot = storage.tick_snapshot(caller()).await.unwrap();
    let tap = Tap::of(snapshot.as_ref());
    let decision = measured
        .tick_snapshot(&tap, 1_000, TickSettings::default())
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

async fn lease_phase_and_locality_come_from_the_same_snapshot(storage: &dyn TickStore) {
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

async fn terminal_run_drains_without_reserving_agent_or_local_slot(
    storage: &dyn TickStore,
    terminal: RunStatus,
) {
    seed(
        storage,
        vec![
            Task {
                priority: 1,
                ..task("tsk_held", Todo)
            },
            task("tsk_control", Todo),
        ],
        vec![agent("agt_1_holder"), agent("agt_2_spare")],
    )
    .await;
    put_runs(
        storage,
        vec![run(
            "run_held",
            "tsk_held",
            "agt_1_holder",
            RunStatus::Running,
        )],
    )
    .await;
    let lease = claim(storage, "tsk_held", "agt_1_holder", "run_held").await;

    let capture = Capture::default();
    let mut measured = MeasuredTick::new(capture.clone(), Shared::default());
    let at_capacity = snapshot_tick(storage, &mut measured, 0, 1).await.unwrap();
    assert_eq!(
        capture.view().leases,
        [lease_view(
            "tsk_held",
            "agt_1_holder",
            LeasePhase::Running,
            false
        )]
    );
    assert!(
        at_capacity.assignments.is_empty(),
        "the active run occupies the sole local slot"
    );
    let with_spare_slot = snapshot_tick(storage, &mut measured, 0, 2).await.unwrap();
    assert_eq!(pairs(&with_spare_slot), [("tsk_control", "agt_2_spare")]);

    // End only the run. The task stays dispatchable and the lease stays held.
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let row = unit.get(EntityKind::Run, "run_held")?.expect("held run");
            let Entity::Run(mut run) = row.entity else {
                panic!("expected the held run");
            };
            run.status = terminal;
            run.finished_at = Some("2025-01-01T00:00:01.000Z".into());
            unit.update(Entity::Run(run), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();

    let draining = snapshot_tick(storage, &mut measured, 0, 1).await.unwrap();
    assert_eq!(
        capture.view().leases,
        [lease_view(
            "tsk_held",
            "agt_1_holder",
            LeasePhase::Draining,
            false
        )]
    );
    assert_eq!(pairs(&draining), [("tsk_control", "agt_1_holder")]);

    // Releasing exactly this lease makes the higher-priority task win the same
    // slot while the task's status stays Todo.
    let held = lease.clone();
    let released = storage
        .transaction(caller(), Lane::Claims, move |unit| {
            unit.release_lease(&held.task, &held.lineage, held.epoch)
        })
        .await
        .unwrap();
    assert_eq!(released, lease);
    let unleased = snapshot_tick(storage, &mut measured, 0, 1).await.unwrap();
    assert!(capture.view().leases.is_empty());
    assert_eq!(pairs(&unleased), [("tsk_held", "agt_1_holder")]);
}

async fn a_failed_run_drains_while_its_task_stays_held(storage: &dyn TickStore) {
    terminal_run_drains_without_reserving_agent_or_local_slot(storage, RunStatus::Failed).await;
}

async fn a_timed_out_run_drains_while_its_task_stays_held(storage: &dyn TickStore) {
    terminal_run_drains_without_reserving_agent_or_local_slot(storage, RunStatus::TimedOut).await;
}

async fn a_cancelled_run_drains_while_its_task_stays_held(storage: &dyn TickStore) {
    terminal_run_drains_without_reserving_agent_or_local_slot(storage, RunStatus::Cancelled).await;
}

async fn a_running_scope_blocks_across_pages_until_its_run_drains(storage: &dyn TickStore) {
    seed(
        storage,
        vec![
            Task {
                priority: 1,
                scope: Some(vec!["synthetic/src/api/**".into()]),
                ..task("tsk_overlap", Todo)
            },
            Task {
                priority: 2,
                scope: Some(vec!["synthetic/src/**".into()]),
                ..task("tsk_holder", Todo)
            },
            Task {
                priority: 3,
                scope: Some(vec!["synthetic/docs/**".into()]),
                ..task("tsk_disjoint", Todo)
            },
        ],
        vec![
            agent("agt_1_holder"),
            agent("agt_2_free"),
            agent("agt_3_free"),
        ],
    )
    .await;
    put_runs(
        storage,
        vec![run(
            "run_holder",
            "tsk_holder",
            "agt_1_holder",
            RunStatus::Running,
        )],
    )
    .await;
    let lease = claim(storage, "tsk_holder", "agt_1_holder", "run_holder").await;

    // One row per page puts the candidate and its blocker on separate
    // pages. Even after the disjoint assignment, an agent and slot are free.
    let (running, view, reads, _) = tapped_tick(storage, 1, 0, 3).await;
    assert_eq!(reads, [3 + 3, 1, 1, 1], "three task and three agent pages");
    assert_eq!(
        view.leases,
        [lease_view(
            "tsk_holder",
            "agt_1_holder",
            LeasePhase::Running,
            false
        )]
    );
    assert_eq!(
        running.held,
        [Held {
            task_id: "tsk_overlap".into(),
            reason: HoldReason::ScopeOverlap {
                blocker: "tsk_holder".into()
            }
        }],
        "the running holder must be the exact scope blocker"
    );
    assert_eq!(pairs(&running), [("tsk_disjoint", "agt_2_free")]);

    // End just the run. The holder task is still Todo and its lease is intact.
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            let row = unit
                .get(EntityKind::Run, "run_holder")?
                .expect("holder run");
            let Entity::Run(mut run) = row.entity else {
                panic!("expected the holder run");
            };
            run.status = RunStatus::Succeeded;
            run.finished_at = Some("2025-01-01T00:00:01.000Z".into());
            unit.update(Entity::Run(run), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();

    let (draining, view, _, _) = tapped_tick(storage, 1, 0, 3).await;
    assert_eq!(
        pairs(&draining),
        [
            ("tsk_overlap", "agt_1_holder"),
            ("tsk_disjoint", "agt_2_free")
        ],
        "draining must release the scope to the overlapping candidate"
    );
    assert!(
        draining.held.is_empty(),
        "the leased holder must stay out of candidate evaluation: {draining:?}"
    );
    assert_eq!(
        view.leases,
        [lease_view(
            "tsk_holder",
            "agt_1_holder",
            LeasePhase::Draining,
            false
        )]
    );
    let snapshot = storage.read(caller()).await.unwrap();
    assert_eq!(snapshot.read_leases().await.unwrap(), [lease]);
}

/// Every task, agent and run as stored, with its position and revision.
async fn stored_rows(storage: &dyn TickStore) -> Vec<Record> {
    let snapshot = storage.read(caller()).await.unwrap();
    rows_in_snapshot(snapshot.as_ref()).await
}

async fn rows_in_snapshot(snapshot: &dyn ReadSnapshot) -> Vec<Record> {
    let tasks = Filter::Tasks {
        status: None,
        goal: None,
    };
    let runs = Filter::Runs {
        task: None,
        agent: None,
        finished_since: None,
    };
    let mut rows = Vec::new();
    for filter in [tasks, Filter::Agents, runs] {
        let page = ReadSnapshot::list(snapshot, &filter, &PageRequest::default())
            .await
            .unwrap();
        assert!(page.next_cursor.is_none(), "one page holds {filter:?}");
        rows.extend(page.items);
    }
    rows
}

async fn set_scope(storage: &dyn TickStore, id: &'static str, scope: &'static str) {
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let row = unit.get(EntityKind::Task, id)?.expect("task to update");
            let Entity::Task(mut task) = row.entity else {
                panic!("expected task {id}");
            };
            task.scope = Some(vec![scope.into()]);
            unit.update(Entity::Task(task), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();
}

/// Nothing holds a task at the start, so only a pair decided earlier in the same
/// tick can keep the overlapping task back. That task is stored on the first page
/// of tasks and the winner on the last.
async fn a_scope_taken_in_a_tick_blocks_a_later_task_before_any_claim(storage: &dyn TickStore) {
    let scoped = |id: &str, priority, scope: &str| Task {
        priority,
        scope: Some(vec![scope.into()]),
        ..task(id, Todo)
    };
    seed(
        storage,
        vec![
            scoped("tsk_overlap", 3, "synthetic/src/api/**"),
            scoped("tsk_later", 4, "synthetic/tests/**"),
            scoped("tsk_aside", 2, "synthetic/docs/**"),
            scoped("tsk_winner", 1, "synthetic/src/**"),
        ],
        ["agt_1", "agt_2", "agt_3", "agt_4"].map(agent).into(),
    )
    .await;
    let seeded = stored_rows(storage).await;

    // One row a page. `tsk_aside` is also taken before the overlapping task and
    // its id sorts below the winner's, so the blocker is not merely the lowest
    // id taken. An agent and a slot stay free.
    let (first, view, reads, _) = tapped_tick(storage, 1, 0, 4).await;
    assert_eq!(reads, [4 + 4, 1, 0, 1], "four task and four agent pages");
    assert!(view.leases.is_empty(), "{:?}", view.leases);
    assert_eq!(
        view.tasks
            .iter()
            .map(|t| t.task.id.as_str())
            .collect::<Vec<_>>(),
        ["tsk_overlap", "tsk_later", "tsk_aside", "tsk_winner"]
    );
    assert_eq!(
        pairs(&first),
        [
            ("tsk_winner", "agt_1"),
            ("tsk_aside", "agt_2"),
            ("tsk_later", "agt_3")
        ]
    );
    assert_eq!(
        first.held,
        [Held {
            task_id: "tsk_overlap".into(),
            reason: HoldReason::ScopeOverlap {
                blocker: "tsk_winner".into()
            }
        }]
    );

    // The decision claims and rotates nothing, so the next tick repeats it.
    assert_eq!(stored_rows(storage).await, seeded);
    let snapshot = storage.read(caller()).await.unwrap();
    assert!(snapshot.read_leases().await.unwrap().is_empty());
    drop(snapshot);
    let (repeated, _, _, _) = tapped_tick(storage, 1, 0, 4).await;
    assert_eq!(repeated, first);

    // Control: only the scope of the held task differs.
    set_scope(storage, "tsk_overlap", "synthetic/tools/**").await;
    let (control, _, _, _) = tapped_tick(storage, 1, 0, 4).await;
    assert_eq!(
        pairs(&control),
        [
            ("tsk_winner", "agt_1"),
            ("tsk_aside", "agt_2"),
            ("tsk_overlap", "agt_3"),
            ("tsk_later", "agt_4")
        ]
    );
    assert!(control.held.is_empty(), "{control:?}");
    set_scope(storage, "tsk_overlap", "synthetic/src/api/**").await;

    // Contrast: the first pair stored as a running holder. The same task waits
    // for the same blocker, now for its lease, and the holder is no candidate.
    put_runs(
        storage,
        vec![run("run_winner", "tsk_winner", "agt_1", RunStatus::Running)],
    )
    .await;
    claim(storage, "tsk_winner", "agt_1", "run_winner").await;
    let (leased, view, reads, _) = tapped_tick(storage, 1, 0, 4).await;
    assert_eq!(reads, [4 + 4, 1, 1, 1]);
    assert_eq!(
        view.leases,
        [lease_view(
            "tsk_winner",
            "agt_1",
            LeasePhase::Running,
            false
        )]
    );
    assert_eq!(leased.held, first.held);
    assert_eq!(
        pairs(&leased),
        [("tsk_aside", "agt_2"), ("tsk_later", "agt_3")]
    );
}

async fn a_named_assignee_waits_for_its_leased_agent_across_pages_until_its_run_drains(
    storage: &dyn TickStore,
) {
    // The pinned task names its agent, not its id, and outranks the control. An
    // idle alternative sorts before the named agent, so a fallback would take it.
    seed(
        storage,
        vec![
            Task {
                priority: 1,
                assignee: Some("synthetic-named".into()),
                ..task("tsk_1_pinned", Todo)
            },
            Task {
                priority: 3,
                ..task("tsk_2_holder", Todo)
            },
            Task {
                priority: 2,
                ..task("tsk_3_control", Todo)
            },
        ],
        vec![
            Agent {
                name: "synthetic-alternative".into(),
                ..agent("agt_1_alternative")
            },
            Agent {
                name: "synthetic-named".into(),
                ..agent("agt_2_named")
            },
            Agent {
                name: "synthetic-spare".into(),
                ..agent("agt_3_spare")
            },
        ],
    )
    .await;
    put_runs(
        storage,
        vec![run(
            "run_holder",
            "tsk_2_holder",
            "agt_2_named",
            RunStatus::Running,
        )],
    )
    .await;
    let lease = claim(storage, "tsk_2_holder", "agt_2_named", "run_holder").await;

    // One row per page puts the pinned task, the holder, the alternative and the
    // named agent on separate pages. After the control, an agent and a slot
    // are still free, so only the lease keeps the pinned task waiting.
    let (running, view, reads, _) = tapped_tick(storage, 1, 0, 3).await;
    assert_eq!(reads, [3 + 3, 1, 1, 1], "three task and three agent pages");
    assert_eq!(
        view.leases,
        [lease_view(
            "tsk_2_holder",
            "agt_2_named",
            LeasePhase::Running,
            false
        )]
    );
    assert_eq!(
        pairs(&running),
        [("tsk_3_control", "agt_1_alternative")],
        "the pinned task waits for its agent while the control runs on a free one"
    );
    assert!(
        running.held.is_empty(),
        "a busy assignee is a wait, not a hold: {running:?}"
    );

    // End just the run. Nothing else changes, so the lease is still held.
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            let row = unit
                .get(EntityKind::Run, "run_holder")?
                .expect("holder run");
            let Entity::Run(mut run) = row.entity else {
                panic!("expected the holder run");
            };
            run.status = RunStatus::Succeeded;
            run.finished_at = Some("2025-01-01T00:00:01.000Z".into());
            unit.update(Entity::Run(run), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();

    let (draining, view, _, _) = tapped_tick(storage, 1, 0, 3).await;
    assert_eq!(
        view.leases,
        [lease_view(
            "tsk_2_holder",
            "agt_2_named",
            LeasePhase::Draining,
            false
        )]
    );
    assert_eq!(
        pairs(&draining),
        [
            ("tsk_1_pinned", "agt_2_named"),
            ("tsk_3_control", "agt_1_alternative")
        ],
        "the drained agent is the exact one the pinned task names"
    );
    let snapshot = storage.read(caller()).await.unwrap();
    assert_eq!(snapshot.read_leases().await.unwrap(), [lease]);
}

async fn a_dependent_waits_for_every_prerequisite_across_pages_whatever_their_order(
    storage: &dyn TickStore,
) {
    // Both dependents sit between their prerequisites, so each prerequisite is on
    // a different page from the dependent and from the other prerequisite. They
    // list the same two prerequisites in opposite orders, so neither a rule that
    // reads the first or the last one, nor one that accepts any finished one, can
    // match both. The control depends on nothing.
    seed(
        storage,
        vec![
            task("tsk_pre_done", Done),
            Task {
                priority: 2,
                depends_on: vec!["tsk_pre_done".into(), "tsk_pre_failed".into()],
                ..task("tsk_2_done_first", Todo)
            },
            Task {
                priority: 3,
                depends_on: vec!["tsk_pre_failed".into(), "tsk_pre_done".into()],
                ..task("tsk_3_failed_first", Todo)
            },
            task("tsk_pre_failed", Failed),
            Task {
                priority: 1,
                ..task("tsk_1_control", Todo)
            },
        ],
        vec![agent("agt_1"), agent("agt_2"), agent("agt_3")],
    )
    .await;

    // Five task pages and three agent pages. Agents and slots stay free, so only
    // the prerequisites keep the dependents waiting.
    let (waiting, view, reads, _) = tapped_tick(storage, 1, 0, 3).await;
    assert_eq!(
        reads,
        [5 + 3, 1, 0, 1],
        "five task and three agent pages, no run to look up"
    );
    assert_eq!(view.tasks.len(), 5, "the view lists tasks of every status");
    assert_eq!(
        pairs(&waiting),
        [("tsk_1_control", "agt_1")],
        "one finished and one failed prerequisite hold the dependent in either order"
    );
    assert!(
        waiting.held.is_empty(),
        "an unmet prerequisite is a wait, not a hold: {waiting:?}"
    );

    // The finished prerequisite is cancelled and the failed one is done: the one
    // that is not done now comes first for one dependent and last for the other.
    set_status(storage, "tsk_pre_done", Cancelled).await;
    set_status(storage, "tsk_pre_failed", Done).await;
    let (crossed, _, _, _) = tapped_tick(storage, 1, 0, 3).await;
    assert_eq!(
        pairs(&crossed),
        [("tsk_1_control", "agt_1")],
        "the last prerequisite to finish does not release a dependent alone"
    );
    assert!(
        crossed.held.is_empty(),
        "a crossed prerequisite is a wait, not a hold: {crossed:?}"
    );

    // Only the final prerequisite to become done releases both, in priority order.
    set_status(storage, "tsk_pre_done", Done).await;
    let (released, _, _, _) = tapped_tick(storage, 1, 0, 3).await;
    assert_eq!(
        pairs(&released),
        [
            ("tsk_1_control", "agt_1"),
            ("tsk_2_done_first", "agt_2"),
            ("tsk_3_failed_first", "agt_3")
        ],
        "both dependents start once every prerequisite is done"
    );
    assert!(released.held.is_empty(), "{released:?}");
}

/// A peer's agent advertising exactly these capabilities, named so a task can
/// pin it. A local agent's are the host's, whatever its row holds (#1228).
fn capable(id: &str, name: &str, capabilities: &[&str]) -> Agent {
    Agent {
        name: name.into(),
        capabilities: capabilities.iter().map(|cap| (*cap).into()).collect(),
        ..remote_agent(id)
    }
}

async fn a_task_needing_several_capabilities_waits_for_one_agent_holding_all_of_them(
    storage: &dyn TickStore,
) {
    // Both tasks need three capabilities. Of the agents in store order, the first
    // holds two of them, the second another two, the third none, and the complete
    // one is last, so that no agent before it can take either task and a rule that
    // reads a part of the list, or accepts any of it, would pick an earlier agent.
    // The pinned task outranks the automatic one, so a fallback would take the
    // complete agent first. The control needs nothing.
    let needs = || -> Vec<String> {
        ["cap:gpu", "cap:ssd", "cap:net"]
            .iter()
            .map(|label| (*label).into())
            .collect()
    };
    seed(
        storage,
        vec![
            Task {
                priority: 1,
                assignee: Some("synthetic-gpu-ssd".into()),
                labels: needs(),
                ..task("tsk_1_pinned", Todo)
            },
            Task {
                priority: 2,
                labels: needs(),
                ..task("tsk_2_auto", Todo)
            },
            Task {
                priority: 3,
                ..task("tsk_3_control", Todo)
            },
        ],
        vec![
            capable("agt_1_gpu_ssd", "synthetic-gpu-ssd", &["gpu", "ssd"]),
            capable("agt_2_ssd_net", "synthetic-ssd-net", &["ssd", "net"]),
            capable("agt_3_plain", "synthetic-plain", &[]),
        ],
    )
    .await;

    // One row per page puts every task and every agent on its own page. No agent
    // is complete. Agents and slots stay free, so only the capabilities keep both
    // tasks waiting, and no agent they could use is taken by the control.
    let (partial, view, reads, _) = tapped_tick(storage, 1, 0, 4).await;
    assert_eq!(reads, [3 + 3, 1, 0, 1], "three task and three agent pages");
    assert_eq!(
        view.agents
            .iter()
            .map(|a| (a.agent.id.as_str(), a.agent.capabilities.clone()))
            .collect::<Vec<_>>(),
        [
            ("agt_1_gpu_ssd", vec!["gpu".to_owned(), "ssd".to_owned()]),
            ("agt_2_ssd_net", vec!["ssd".to_owned(), "net".to_owned()]),
            ("agt_3_plain", Vec::new()),
        ],
        "the view keeps each agent's capabilities across pages"
    );
    assert_eq!(
        pairs(&partial),
        [("tsk_3_control", "agt_1_gpu_ssd")],
        "two agents with two of the three capabilities each take neither task"
    );
    assert!(
        partial.held.is_empty(),
        "missing capabilities are a wait, not a hold: {partial:?}"
    );

    // The complete agent arrives on a later page. The automatic task goes to it
    // and not to either earlier agent. The pinned task still names a partial agent,
    // so it waits rather than move to the complete one that is idle.
    seed(
        storage,
        Vec::new(),
        vec![capable(
            "agt_4_complete",
            "synthetic-complete",
            &["net", "extra", "gpu", "ssd"],
        )],
    )
    .await;
    let (complete, _, reads, _) = tapped_tick(storage, 1, 0, 4).await;
    assert_eq!(reads, [3 + 4, 1, 0, 1], "three task and four agent pages");
    assert_eq!(
        pairs(&complete),
        [
            ("tsk_2_auto", "agt_4_complete"),
            ("tsk_3_control", "agt_1_gpu_ssd")
        ],
        "the complete agent takes the automatic task, the named partial one waits"
    );
    assert!(complete.held.is_empty(), "{complete:?}");

    // The named agent gains the last capability. Nothing else changes, so that is
    // what releases the pinned task, on the agent it names. The complete agent
    // stays for the automatic task, and the control moves to the next free agent.
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            let row = unit
                .get(EntityKind::Agent, "agt_1_gpu_ssd")?
                .expect("agent to update");
            let Entity::Agent(mut agent) = row.entity else {
                panic!("expected the agent");
            };
            agent.capabilities.push("net".into());
            unit.update(Entity::Agent(agent), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();
    let (granted, _, _, _) = tapped_tick(storage, 1, 0, 4).await;
    assert_eq!(
        pairs(&granted),
        [
            ("tsk_1_pinned", "agt_1_gpu_ssd"),
            ("tsk_2_auto", "agt_4_complete"),
            ("tsk_3_control", "agt_2_ssd_net")
        ],
        "the named agent takes its task once it holds every capability"
    );
    assert!(granted.held.is_empty(), "{granted:?}");
}

async fn a_pinned_snapshot_keeps_its_leases_and_retries_across_a_later_write(
    storage: &dyn TickStore,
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

    struct ScriptedClock {
        readings_ms: [u64; 10],
        reads: AtomicUsize,
    }

    impl MonotonicClock for &ScriptedClock {
        fn now(&self) -> Duration {
            let read = self.reads.fetch_add(1, Ordering::SeqCst);
            Duration::from_millis(*self.readings_ms.get(read).expect("extra clock read"))
        }
    }

    // Distinct durations expose a retained sample even with identical counts.
    let clock = ScriptedClock {
        readings_ms: [10, 17, 30, 41, 50, 63, 70, 89, 100, 123],
        reads: AtomicUsize::new(0),
    };
    let capture = Capture::default();
    let mut measured = MeasuredTick::new(capture.clone(), &clock);
    let pinned = storage.tick_snapshot(caller()).await.unwrap();
    let before = measured
        .tick_snapshot(pinned.as_ref(), 0, TickSettings::default())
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
    assert!(before.held.is_empty());
    let pinned_sample = measured.last().unwrap();
    let pinned_counts = [(Todo, 1), (InProgress, 2), (Retrying, 2), (Review, 0)];
    assert_eq!(open_counts(pinned_sample), pinned_counts);
    assert_eq!(pinned_sample.duration, Duration::from_millis(7));
    assert_eq!(clock.reads.load(Ordering::SeqCst), 2);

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
    set_status(storage, "tsk_held", Done).await;

    // The snapshot taken first still holds the state it had.
    let tap = Tap::of(pinned.as_ref());
    let after = measured
        .tick_snapshot(&tap, 0, TickSettings::default())
        .await
        .unwrap();
    assert_eq!(after, before);
    assert_eq!(capture.view(), before_view);
    assert_eq!(clock.reads.load(Ordering::SeqCst), 4);
    let sample = measured.last().unwrap();
    assert_eq!(open_counts(sample), pinned_counts);
    assert_eq!(sample.duration, Duration::from_millis(11));

    // Each omission is valid on its own terms: an empty lease list or an
    // empty first retry page with no continuation. The tick accepts either.
    // The fixture's expected identities and assignments expose the omission.
    let mut no_leases = Tap::of(pinned.as_ref());
    no_leases.reshape_leases = Some(Vec::clear);
    let without_leases = measured
        .tick_snapshot(&no_leases, 0, TickSettings::default())
        .await
        .unwrap();
    let mut expected = before_view.clone();
    expected.leases.clear();
    assert_eq!(capture.view(), expected);
    assert_eq!(pairs(&without_leases), [("tsk_control", "agt_first")]);
    assert!(without_leases.held.is_empty());
    let sample = measured.last().unwrap();
    assert_eq!(open_counts(sample), pinned_counts);
    assert_eq!(sample.duration, Duration::from_millis(13));
    assert_eq!(clock.reads.load(Ordering::SeqCst), 6);

    let mut no_retries = Tap::of(pinned.as_ref());
    no_retries.reshape_retries = Some(|_, page| {
        page.rows.clear();
        page.next = None;
    });
    let without_retries = measured
        .tick_snapshot(&no_retries, 0, TickSettings::default())
        .await
        .unwrap();
    let mut expected = before_view;
    expected.retries.clear();
    assert_eq!(capture.view(), expected);
    assert_eq!(pairs(&without_retries), [("tsk_waits", "agt_second")]);
    assert!(without_retries.held.is_empty());
    let sample = measured.last().unwrap();
    assert_eq!(open_counts(sample), pinned_counts);
    assert_eq!(sample.duration, Duration::from_millis(19));
    assert_eq!(clock.reads.load(Ordering::SeqCst), 8);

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
    assert!(fresh.held.is_empty());
    let fresh_sample = measured.last().unwrap();
    assert_eq!(
        open_counts(fresh_sample),
        [(Todo, 1), (InProgress, 1), (Retrying, 2), (Review, 0)]
    );
    assert_eq!(fresh_sample.duration, Duration::from_millis(23));
    assert_eq!(clock.reads.load(Ordering::SeqCst), 10);
}

/// A good tick first, then one over `tap`; afterwards the sample is the good
/// tick's and the clock was not read for the failed one.
async fn refused_snapshot_tick(
    storage: &dyn TickStore,
    configure: impl FnOnce(&mut Tap<'_>),
) -> StoredInputError {
    let clock = Shared::default();
    let mut measured = MeasuredTick::new(LegacyScheduler, clock.clone()).with_page_limit(2);
    snapshot_tick(storage, &mut measured, 1_000, 3)
        .await
        .unwrap();
    let sample = measured.last().cloned().unwrap();
    assert_eq!(clock.reads(), 2);

    let snapshot = storage.tick_snapshot(caller()).await.unwrap();
    let mut tap = Tap::of(snapshot.as_ref());
    configure(&mut tap);
    let error = measured
        .tick_snapshot(&tap, 1_000, TickSettings::default())
        .await
        .expect_err("the tick must be refused");
    assert_eq!(measured.last(), Some(&sample), "no partial sample");
    assert_eq!(clock.reads(), 2, "an undecided tick reads no clock");
    error
}

/// A page of retries that names a next page holds a row at least: the walk is
/// told where to continue and how far, so an empty page that still names one is
/// refused wherever it falls. The seeded retries are `c` at 5,000, `b` at 6,000
/// and `a` at 7,000, read one to a page, so the second page holds `b` and names
/// the page of `a`. The check on the first page alone would pass that page,
/// continue after it and decide the tick without `b`.
async fn an_empty_continuing_retry_page_after_a_valid_prefix_is_refused(storage: &dyn TickStore) {
    seed_reserved_agent_and_waiting_retries(storage).await;
    let capture = Capture::default();
    let clock = Shared::default();
    let mut measured = MeasuredTick::new(capture.clone(), clock.clone()).with_page_limit(1);

    // The control: the same walk with the second page as stored. It reads the
    // three pages of retries, decides and records the tick.
    let snapshot = storage.tick_snapshot(caller()).await.unwrap();
    let whole = Tap::of(snapshot.as_ref());
    let decision = measured
        .tick_snapshot(&whole, 1_000, TickSettings::default())
        .await
        .unwrap();
    assert_eq!(whole.reads()[3], 3, "one retry to a page, three pages");
    assert_eq!(
        capture.view().retries,
        [
            wait("tsk_wait_c", 5_000),
            wait("tsk_wait_b", 6_000),
            wait("tsk_wait_a", 7_000)
        ]
    );
    assert_eq!(pairs(&decision), [("tsk_control", "agt_other")]);
    assert_eq!(clock.reads(), 2);
    let sample = measured.last().cloned().expect("the control's sample");

    // The second page loses its row and keeps the cursor to the third.
    let mut emptied = Tap::of(snapshot.as_ref());
    emptied.reshape_retries = Some(|call, page| {
        if call == 2 {
            assert!(page.next.is_some(), "the second page names the third");
            page.rows.clear();
        }
    });
    let error = measured
        .tick_snapshot(&emptied, 1_000, TickSettings::default())
        .await
        .expect_err("an empty page that names a next page must be refused");
    assert!(
        matches!(
            error,
            StoredInputError::Incomplete {
                list: "retries",
                defect: Defect::EmptyPage,
            }
        ),
        "{error:?}"
    );
    assert_eq!(emptied.reads()[3], 2, "the walk stops at the empty page");
    assert!(!capture.decided(), "the refused tick decides nothing");
    assert_eq!(clock.reads(), 2, "the refused tick reads no clock");
    assert_eq!(measured.last(), Some(&sample), "the last good sample stays");
}

async fn a_short_retry_page_with_a_matching_cursor_refuses_the_tick(storage: &dyn TickStore) {
    seed_reserved_agent_and_waiting_retries(storage).await;
    let capture = Capture::default();
    let clock = Shared::default();
    let mut measured = MeasuredTick::new(capture.clone(), clock.clone()).with_page_limit(2);
    let snapshot = storage
        .tick_snapshot(caller())
        .await
        .expect("a tick snapshot");
    let whole = Tap::of(snapshot.as_ref());
    let decision = measured
        .tick_snapshot(&whole, 1_000, TickSettings::default())
        .await
        .expect("a short terminal page is valid");
    assert_eq!(whole.reads()[3], 2);
    assert_eq!(capture.view().retries.len(), 3);
    assert_eq!(pairs(&decision), [("tsk_control", "agt_other")]);
    let sample = measured
        .last()
        .cloned()
        .expect("the complete tick was sampled");
    let clock_reads = clock.reads();

    let mut short = Tap::of(snapshot.as_ref());
    short.reshape_retries = Some(|call, page| {
        if call == 1 {
            page.rows.remove(0);
            assert_eq!(
                page.next.as_ref(),
                Some(&RetryCursor::after(&retry("tsk_wait_b", 6_000)))
            );
            assert_eq!(page.rows[0].task, "tsk_wait_b");
        }
    });
    let error = measured
        .tick_snapshot(&short, 1_000, TickSettings::default())
        .await
        .expect_err("a continuing page must be full even with the correct cursor");
    assert!(
        matches!(
            error,
            StoredInputError::Incomplete {
                list: "retries",
                defect: Defect::Count { total: 2, read: 1 },
            }
        ),
        "{error:?}"
    );
    assert_eq!(short.reads()[3], 1, "the missing row stops the walk");
    assert!(
        !capture.decided(),
        "the shortened view never reaches the scheduler"
    );
    assert_eq!(clock.reads(), clock_reads);
    assert_eq!(measured.last(), Some(&sample));
}

async fn a_failed_lease_run_or_retry_read_decides_and_records_nothing(storage: &dyn TickStore) {
    seed_reserved_agent_and_waiting_retries(storage).await;
    for (read, call, list) in [
        (Read::Leases, 1, "leases"),
        (Read::Run, 1, "runs"),
        (Read::Retries, 1, "retries"),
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
    let snapshot = storage.tick_snapshot(caller()).await.unwrap();
    let mut tap = Tap::of(snapshot.as_ref());
    tap.fail = Some((Read::Retries, 1));
    assert!(
        measured
            .tick_snapshot(&tap, 0, TickSettings::default())
            .await
            .is_err()
    );
    assert!(measured.last().is_none());
    assert_eq!(clock.reads(), 0);
    assert_eq!(tap.retries.load(Ordering::SeqCst), 1);
    assert_eq!(tap.retry_rows.load(Ordering::SeqCst), 0);
}

async fn a_failed_retry_continuation_discards_the_partial_tick(storage: &dyn TickStore) {
    let capture = Capture::default();
    let clock = Shared::default();
    let mut measured = MeasuredTick::new(capture.clone(), clock.clone()).with_page_limit(2);
    snapshot_tick(storage, &mut measured, 1_000, 3)
        .await
        .unwrap();
    assert!(capture.view().tasks.is_empty());
    let sample = measured.last().cloned().unwrap();
    let clock_reads = clock.reads();

    // The real first page contains c and b in due order. A complete tick could
    // schedule the control, and publishing counts now would change the sample.
    seed_reserved_agent_and_waiting_retries(storage).await;
    let snapshot = storage.tick_snapshot(caller()).await.unwrap();
    let mut fresh = MeasuredTick::new(capture.clone(), clock.clone()).with_page_limit(2);
    for (measured, last) in [(&mut measured, Some(&sample)), (&mut fresh, None)] {
        let mut tap = Tap::of(snapshot.as_ref());
        tap.fail_retry_after = Some(RetryCursor::after(&retry("tsk_wait_b", 6_000)));

        let result = measured
            .tick_snapshot(&tap, 1_000, TickSettings::default())
            .await;
        assert_eq!(tap.retries.load(Ordering::SeqCst), 2, "one continuation");
        assert_eq!(
            tap.retry_rows.load(Ordering::SeqCst),
            2,
            "two rows returned before the failure"
        );
        // This backend error is injected only for the exact expected cursor.
        match result {
            Err(StoredInputError::Read {
                list: "retries",
                source:
                    StoreError::Backend(orch_core::Error::Domain(orch_domain::DomainError::Other(
                        message,
                    ))),
            }) => assert_eq!(message, CONTINUATION_FAILURE),
            other => panic!("expected the retry continuation store error, got {other:?}"),
        }
        assert!(!capture.decided(), "no decision from a partial view");
        assert_eq!(measured.last(), last, "leave the sample unchanged");
        assert_eq!(
            clock.reads(),
            clock_reads,
            "no timing reads on the failed tick"
        );
    }
}

/// Three held leases, each with a run of its own, an agent that holds none, and
/// two controls: a complete tick gives the free agent the first control, and a
/// view that lost any lease would hand out a held agent.
const HELD: [(&str, &str, &str); 3] = [
    ("tsk_held_a", "agt_1_held", "run_held_a"),
    ("tsk_held_b", "agt_2_held", "run_held_b"),
    ("tsk_held_c", "agt_3_held", "run_held_c"),
];

async fn seed_three_held_leases_and_a_free_agent(storage: &dyn TickStore) {
    let mut tasks: Vec<Task> = HELD.map(|(id, ..)| task(id, InProgress)).into();
    tasks.extend([task("tsk_control_1", Todo), task("tsk_control_2", Todo)]);
    let mut agents: Vec<Agent> = HELD.map(|(_, id, _)| agent(id)).into();
    agents.push(agent("agt_4_free"));
    seed(storage, tasks, agents).await;
    put_runs(
        storage,
        HELD.map(|(task, agent, id)| {
            let status = if id == "run_held_b" {
                RunStatus::Preparing
            } else {
                RunStatus::Running
            };
            run(id, task, agent, status)
        })
        .into(),
    )
    .await;
    for (task, agent, run) in HELD {
        claim(storage, task, agent, run).await;
    }
}

async fn a_second_run_lookup_failure_discards_the_partial_leases(storage: &dyn TickStore) {
    let capture = Capture::default();
    let clock = Shared::default();
    // The sample that stands is the empty store's: a tick that recorded anything
    // of the three leases would replace it.
    let mut prior = MeasuredTick::new(capture.clone(), clock.clone()).with_page_limit(2);
    snapshot_tick(storage, &mut prior, 1_000, 5).await.unwrap();
    assert!(capture.view().leases.is_empty());
    let sample = prior.last().cloned().unwrap();

    seed_three_held_leases_and_a_free_agent(storage).await;
    let snapshot = storage.tick_snapshot(caller()).await.unwrap();

    // The same snapshot, whole: every lookup finds its run, and the tick decides.
    let mut whole = MeasuredTick::new(capture.clone(), clock.clone()).with_page_limit(2);
    let tap = Tap::of(snapshot.as_ref());
    let decision = whole
        .tick_snapshot(&tap, 1_000, TickSettings::default())
        .await
        .unwrap();
    assert_eq!(pairs(&decision), [("tsk_control_1", "agt_4_free")]);
    assert_eq!(capture.view().leases.len(), 3);
    let looked = tap.looked_up();
    assert_eq!(looked.len(), 3, "one lookup for each lease");
    assert!(looked.iter().all(|(_, answer)| *answer == Looked::Found));
    let mut ids: Vec<_> = looked.iter().map(|(id, _)| id.as_str()).collect();
    ids.sort();
    ids.dedup();
    assert_eq!(ids, ["run_held_a", "run_held_b", "run_held_c"]);
    let complete = whole.last().cloned().unwrap();
    assert_ne!(
        open_counts(&complete),
        open_counts(&sample),
        "a complete tick changes the sample"
    );
    let reads = clock.reads();

    // The second lookup, whichever lease it serves, meets a backend error.
    let mut fresh = MeasuredTick::new(capture.clone(), clock.clone()).with_page_limit(2);
    for (measured, last) in [(&mut prior, Some(&sample)), (&mut fresh, None)] {
        let mut tap = Tap::of(snapshot.as_ref());
        tap.run_lookup = Some((2, RunLookup::Fails));
        let result = measured
            .tick_snapshot(&tap, 1_000, TickSettings::default())
            .await;

        let looked = tap.looked_up();
        assert_eq!(
            looked.iter().map(|(_, answer)| *answer).collect::<Vec<_>>(),
            [Looked::Found, Looked::Failed],
            "a lookup that found its run, then one that failed, and no more"
        );
        assert_ne!(looked[0].0, looked[1].0, "two distinct runs");
        match result {
            Err(StoredInputError::Read {
                list: "runs",
                source:
                    StoreError::Backend(orch_core::Error::Domain(orch_domain::DomainError::Other(
                        message,
                    ))),
            }) => assert_eq!(message, RUN_LOOKUP_FAILURE),
            other => panic!("expected the run lookup store error, got {other:?}"),
        }
        assert!(!capture.decided(), "no decision from a partial view");
        assert_eq!(measured.last(), last, "leave the sample unchanged");
        assert_eq!(clock.reads(), reads, "no timing reads on the failed tick");
    }

    // The same second lookup finding no run is a bare claim, not a failure: the
    // tick is complete, it decides, and the claim holds no agent, so its agent
    // is the one the first control takes.
    let mut bare = MeasuredTick::new(capture.clone(), clock.clone()).with_page_limit(2);
    let mut tap = Tap::of(snapshot.as_ref());
    tap.run_lookup = Some((2, RunLookup::Absent));
    let decision = bare
        .tick_snapshot(&tap, 1_000, TickSettings::default())
        .await
        .unwrap();
    let looked = tap.looked_up();
    assert_eq!(
        looked.iter().map(|(_, answer)| *answer).collect::<Vec<_>>(),
        [Looked::Found, Looked::Absent, Looked::Found]
    );
    let (bare_task, bare_agent, _) = *HELD.iter().find(|(_, _, id)| *id == looked[1].0).unwrap();
    assert_eq!(
        pairs(&decision),
        [
            ("tsk_control_1", bare_agent),
            ("tsk_control_2", "agt_4_free")
        ]
    );
    let claimed: Vec<_> = capture
        .view()
        .leases
        .into_iter()
        .filter(|lease| lease.phase == LeasePhase::Claimed)
        .map(|lease| lease.task_id)
        .collect();
    assert_eq!(claimed, [bare_task], "only the lease with no run is bare");
    assert_eq!(open_counts(bare.last().unwrap()), open_counts(&complete));
    assert_eq!(clock.reads(), reads + 2, "a decided tick reads the clock");
}

/// A retry names a task once. The same task at a strictly later deadline keeps a
/// single page in strictly rising `(deadline, task)` order, so only the check on
/// the task alone can refuse it: a check on the `(task, deadline)` pair would
/// pass it. The seeded retries are `c` at 5,000, `b` at 6,000 and `a` at 7,000,
/// read in pages of two.
async fn a_task_repeated_at_a_later_deadline_in_one_page_is_refused(storage: &dyn TickStore) {
    seed_reserved_agent_and_waiting_retries(storage).await;
    let capture = Capture::default();
    let clock = Shared::default();
    let mut measured = MeasuredTick::new(capture.clone(), clock.clone()).with_page_limit(2);

    // The control reads the stored pages unchanged. Each task appears once,
    // and the tick is decided and recorded.
    let snapshot = storage.tick_snapshot(caller()).await.unwrap();
    let distinct = Tap::of(snapshot.as_ref());
    let decision = measured
        .tick_snapshot(&distinct, 1_000, TickSettings::default())
        .await
        .unwrap();
    assert_eq!(distinct.reads()[3], 2, "both pages of retries are read");
    assert_eq!(
        capture.view().retries,
        [
            wait("tsk_wait_c", 5_000),
            wait("tsk_wait_b", 6_000),
            wait("tsk_wait_a", 7_000)
        ]
    );
    assert_eq!(pairs(&decision), [("tsk_control", "agt_other")]);
    assert_eq!(clock.reads(), 2);
    let sample = measured.last().cloned().expect("the control's sample");

    // Repeat the second row's task at the first deadline, keeping both
    // deadlines and the tail row that supplies the cursor intact.
    let mut repeated = Tap::of(snapshot.as_ref());
    repeated.reshape_retries = Some(|call, page| {
        if call == 1 {
            page.rows[0].task = "tsk_wait_b".into();
        }
    });
    let error = measured
        .tick_snapshot(&repeated, 1_000, TickSettings::default())
        .await
        .expect_err("a task named twice in one page must be refused");
    assert!(
        matches!(
            error,
            StoredInputError::Incomplete {
                list: "retries",
                defect: Defect::Repeated(ref id),
            } if id == "tsk_wait_b"
        ),
        "{error:?}"
    );
    assert!(!capture.decided(), "the refused tick decides nothing");
    assert_eq!(clock.reads(), 2, "the refused tick reads no clock");
    assert_eq!(measured.last(), Some(&sample), "the last good sample stays");
}

async fn an_incomplete_lease_or_retry_set_decides_and_records_nothing(storage: &dyn TickStore) {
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
                page.rows[0] = deadline("tsk_wait_c", 5_000);
            }
        });
    })
    .await;
    assert_eq!(
        incomplete(error),
        ("retries", Defect::Repeated("tsk_wait_c".into()))
    );

    // The first page says the walk goes on after a row it did not return.
    let error = refused_snapshot_tick(storage, |tap| {
        tap.reshape_retries = Some(|call, page| {
            if call == 1 {
                page.next = Some(RetryCursor::after(&retry("tsk_wait_a", 7_000)));
            }
        });
    })
    .await;
    assert_eq!(incomplete(error), ("retries", Defect::NotContinued));

    // The cursor ties the last row's deadline but names another task.
    let error = refused_snapshot_tick(storage, |tap| {
        tap.reshape_retries = Some(|call, page| {
            if call == 1 {
                page.next = Some(RetryCursor {
                    due_at: 6_000,
                    task: "tsk_wait_z".into(),
                });
            }
        });
    })
    .await;
    assert_eq!(incomplete(error), ("retries", Defect::NotContinued));

    // The cursor names the last row's task at another deadline.
    let error = refused_snapshot_tick(storage, |tap| {
        tap.reshape_retries = Some(|call, page| {
            if call == 1 {
                page.next = Some(RetryCursor {
                    due_at: 5_000,
                    task: "tsk_wait_b".into(),
                });
            }
        });
    })
    .await;
    assert_eq!(incomplete(error), ("retries", Defect::NotContinued));

    // The page that was promised is empty and ends the walk.
    let error = refused_snapshot_tick(storage, |tap| {
        tap.reshape_retries = Some(|call, page| {
            if call == 2 {
                page.rows.clear();
            }
        });
    })
    .await;
    assert_eq!(incomplete(error), ("retries", Defect::PromisedPageEmpty));

    // A page of three rows for a limit of two.
    let error = refused_snapshot_tick(storage, |tap| {
        tap.reshape_retries = Some(|call, page| {
            if call == 1 {
                page.rows.push(deadline("tsk_extra", 9_000));
            }
        });
    })
    .await;
    assert_eq!(
        incomplete(error),
        ("retries", Defect::OverLimit { limit: 2, rows: 3 })
    );
}

/// Evidence that agrees with the contract is accepted: an empty store of
/// retries, deadlines tied across a page boundary, and a last page of exactly
/// the limit.
async fn consistent_retry_evidence_is_accepted(storage: &dyn TickStore) {
    seed(
        storage,
        vec![
            retrying("tsk_wait_a"),
            retrying("tsk_wait_b"),
            retrying("tsk_wait_c"),
            retrying("tsk_wait_d"),
        ],
        vec![agent("agt_one")],
    )
    .await;
    let capture = Capture::default();
    let clock = Shared::default();
    let mut measured = MeasuredTick::new(capture.clone(), clock.clone()).with_page_limit(2);

    // No retry at all: one empty page that ends the walk.
    let snapshot = storage.tick_snapshot(caller()).await.unwrap();
    let tap = Tap::of(snapshot.as_ref());
    measured
        .tick_snapshot(&tap, 1_000, TickSettings::default())
        .await
        .unwrap();
    assert!(capture.view().retries.is_empty());
    assert_eq!(tap.retry_cost(), (0, 0));
    assert_eq!(tap.reads()[3], 1);

    // Three rows tied on one deadline over a page of two, then a last page of
    // exactly two rows.
    put_retries(
        storage,
        vec![
            retry("tsk_wait_a", 5_000),
            retry("tsk_wait_b", 5_000),
            retry("tsk_wait_c", 5_000),
            retry("tsk_wait_d", 6_000),
        ],
    )
    .await;
    let snapshot = storage.tick_snapshot(caller()).await.unwrap();
    let tap = Tap::of(snapshot.as_ref());
    measured
        .tick_snapshot(&tap, 1_000, TickSettings::default())
        .await
        .unwrap();
    assert_eq!(
        capture.view().retries,
        [
            wait("tsk_wait_a", 5_000),
            wait("tsk_wait_b", 5_000),
            wait("tsk_wait_c", 5_000),
            wait("tsk_wait_d", 6_000),
        ]
    );
    assert_eq!(tap.reads()[3], 2, "two pages, and no empty page after them");
    assert_eq!(clock.reads(), 4);
}

async fn equal_deadline_retries_must_be_in_task_id_order_across_pages(storage: &dyn TickStore) {
    const DEADLINE: i64 = 5_000;
    seed(
        storage,
        vec![
            retrying("tsk_wait_a"),
            retrying("tsk_wait_b"),
            task("tsk_control", Todo),
        ],
        vec![agent("agt_free")],
    )
    .await;
    put_retries(
        storage,
        vec![retry("tsk_wait_b", DEADLINE), retry("tsk_wait_a", DEADLINE)],
    )
    .await;

    let capture = Capture::default();
    let clock = Shared::default();
    let mut measured = MeasuredTick::new(capture.clone(), clock.clone()).with_page_limit(1);
    let snapshot = storage.tick_snapshot(caller()).await.unwrap();
    let ordered = Tap::of(snapshot.as_ref());
    let decision = measured
        .tick_snapshot(&ordered, DEADLINE - 1, TickSettings::default())
        .await
        .unwrap();
    assert_eq!(ordered.reads()[3], 2, "one retry per page");
    assert_eq!(
        capture.view().retries,
        [wait("tsk_wait_a", DEADLINE), wait("tsk_wait_b", DEADLINE)]
    );
    assert_eq!(pairs(&decision), [("tsk_control", "agt_free")]);
    let sample = measured.last().cloned().expect("the ordered tick's sample");
    assert_eq!(clock.reads(), 2);

    let mut inverted = Tap::of(snapshot.as_ref());
    // Present a cursor consistent with the transposed first row, while
    // reading the second page at the adapter's original resume position.
    inverted.retry_cursor_for_read = Some(|cursor| {
        assert_eq!(*cursor, RetryCursor::after(&retry("tsk_wait_b", DEADLINE)));
        RetryCursor::after(&retry("tsk_wait_a", DEADLINE))
    });
    inverted.reshape_retries = Some(|call, page| {
        assert_eq!(page.rows.len(), 1);
        let (original, replacement) = if call == 1 {
            ("tsk_wait_a", "tsk_wait_b")
        } else {
            ("tsk_wait_b", "tsk_wait_a")
        };
        assert_eq!(page.rows[0], deadline(original, DEADLINE));
        if call == 1 {
            assert_eq!(page.next, Some(cursor_of(&page.rows[0])));
            page.rows[0].task = replacement.into();
            page.next = Some(cursor_of(&page.rows[0]));
        } else {
            assert!(page.next.is_none());
            page.rows[0].task = replacement.into();
        }
    });
    let error = measured
        .tick_snapshot(&inverted, DEADLINE - 1, TickSettings::default())
        .await
        .expect_err("the inverted retry tie must be refused");
    assert!(
        matches!(
            error,
            StoredInputError::Incomplete {
                list: "retries",
                defect: Defect::OutOfOrder(ref id),
            } if id == "tsk_wait_a"
        ),
        "{error:?}"
    );
    assert_eq!(inverted.reads()[3], 2);
    assert!(!capture.decided(), "the refused tick decides nothing");
    assert_eq!(clock.reads(), 2, "the refused tick reads no clock");
    assert_eq!(measured.last(), Some(&sample), "the last good sample stays");
}

// ── Large and unreadable retry diagnostics (F2) ─────────────────────────────
//
// A stored tick needs only the task and the deadline of a retry, and reads
// nothing else of it. A diagnostic is not limited in size: above 64 KiB it
// lives in a blob object. These cases pin that every row is read once, in
// pages, and that a diagnostic that cannot be read fails the readers that ask
// for it and holds back no tick.

const INLINE_MAX: usize = MAX_RETRY_ERROR_BYTES;

/// An ASCII diagnostic of exactly `bytes` bytes. `tag` opens it, so that no two
/// share a stored object.
fn diagnostic(tag: usize, bytes: usize) -> String {
    let head = format!("{tag:06}:");
    format!("{head}{}", "x".repeat(bytes - head.len()))
}

fn retry_row(task: &str, due_at: i64, error: String) -> Retry {
    Retry {
        task: task.into(),
        attempt: 1,
        due_at,
        error,
    }
}

/// The task of every assignment in the decision, in task id order.
fn assigned(decision: &Decision) -> Vec<&str> {
    let mut tasks: Vec<&str> = decision
        .assignments
        .iter()
        .map(|pair| pair.task_id.as_str())
        .collect();
    tasks.sort();
    tasks
}

/// One tick of `storage` over a fresh snapshot behind a [`Tap`], pages of
/// `page_limit`: the decision, the view it was made of and the tap's counts.
async fn tapped_tick(
    storage: &dyn TickStore,
    page_limit: usize,
    now_ms: i64,
    max_local_runs: usize,
) -> (Decision, SchedulerView, [usize; 4], (usize, usize)) {
    let capture = Capture::default();
    let mut measured =
        MeasuredTick::new(capture.clone(), Shared::default()).with_page_limit(page_limit);
    put_run_cap(storage, &max_local_runs.to_string()).await;
    let snapshot = storage.tick_snapshot(caller()).await.unwrap();
    let tap = Tap::of(snapshot.as_ref());
    let decision = measured
        .tick_snapshot(&tap, now_ms, TickSettings::default())
        .await
        .unwrap();
    assert_eq!(
        open_counts(measured.last().unwrap()),
        stored_open_counts(storage).await,
        "the sample counts the tasks of the store"
    );
    (decision, capture.view(), tap.reads(), tap.retry_cost())
}

/// Seven retries whose diagnostics are all large: one is exactly at the inline
/// limit, one a byte past it, one is three limits long, one is a MiB, and one is
/// multibyte, so that its length in characters is half its length in bytes. The
/// deadlines include the epoch, ties, neighbouring milliseconds and a far
/// future, and none follows the order of the tasks.
fn large_retry_rows() -> Vec<Retry> {
    vec![
        retry_row("tsk_a", 6_000, diagnostic(1, INLINE_MAX + 1)),
        retry_row("tsk_b", 5_000, diagnostic(2, INLINE_MAX + 1_000)),
        retry_row("tsk_c", 5_001, diagnostic(3, 3 * INLINE_MAX)),
        retry_row("tsk_d", 5_000, "é".repeat(40_000)),
        retry_row("tsk_e", 0, diagnostic(5, INLINE_MAX)),
        retry_row("tsk_f", 6_000, diagnostic(6, 1 << 20)),
        retry_row("tsk_g", 4_000_000_000_000, diagnostic(7, INLINE_MAX + 1)),
    ]
}

/// The seven tasks of [`large_retry_rows`], a control and eight free agents.
async fn seed_large_retries(storage: &dyn TickStore) {
    let mut tasks: Vec<Task> = ["a", "b", "c", "d", "e", "f", "g"]
        .iter()
        .map(|t| retrying(&format!("tsk_{t}")))
        .collect();
    tasks.push(task("tsk_control", Todo));
    let agents = (1..=8).map(|n| agent(&format!("agt_{n}"))).collect();
    seed(storage, tasks, agents).await;
    put_retries(storage, large_retry_rows()).await;
}

async fn large_paginated_diagnostics_keep_exact_deadlines_and_due_decisions(
    storage: &dyn TickStore,
) {
    seed_large_retries(storage).await;
    let rows = large_retry_rows();
    let multibyte = rows.iter().find(|r| r.task == "tsk_d").unwrap();
    assert_eq!(multibyte.error.chars().count() * 2, multibyte.error.len());
    // Earliest deadline first, ties by task; pages of three: e b d | c a f | g.
    let waits = [
        wait("tsk_e", 0),
        wait("tsk_b", 5_000),
        wait("tsk_d", 5_000),
        wait("tsk_c", 5_001),
        wait("tsk_a", 6_000),
        wait("tsk_f", 6_000),
        wait("tsk_g", 4_000_000_000_000),
    ];
    let far = 4_000_000_000_000;
    let due_at: [(i64, &[&str]); 7] = [
        // Only the epoch has passed.
        (4_999, &["tsk_control", "tsk_e"]),
        // A deadline equal to the tick time is due: 1.0's `now >= due_at`.
        (5_000, &["tsk_b", "tsk_control", "tsk_d", "tsk_e"]),
        (5_001, &["tsk_b", "tsk_c", "tsk_control", "tsk_d", "tsk_e"]),
        (5_999, &["tsk_b", "tsk_c", "tsk_control", "tsk_d", "tsk_e"]),
        (
            6_000,
            &[
                "tsk_a",
                "tsk_b",
                "tsk_c",
                "tsk_control",
                "tsk_d",
                "tsk_e",
                "tsk_f",
            ],
        ),
        (
            far - 1,
            &[
                "tsk_a",
                "tsk_b",
                "tsk_c",
                "tsk_control",
                "tsk_d",
                "tsk_e",
                "tsk_f",
            ],
        ),
        (
            far,
            &[
                "tsk_a",
                "tsk_b",
                "tsk_c",
                "tsk_control",
                "tsk_d",
                "tsk_e",
                "tsk_f",
                "tsk_g",
            ],
        ),
    ];
    for (now_ms, due) in due_at {
        let (decision, view, reads, cost) = tapped_tick(storage, 3, now_ms, 8).await;
        assert_eq!(view.retries, waits, "every deadline, at {now_ms}");
        assert_eq!(view.now_ms, now_ms);
        assert_eq!(assigned(&decision), due, "due at {now_ms}");
        // Eight tasks and eight agents over pages of three, the lease read, no
        // run, and the seven retries in three pages.
        assert_eq!(reads, [3 + 3, 1, 0, 3], "reads at {now_ms}");
        // Each row once, and no page bigger than its three rows.
        assert_eq!(cost, (7, 3), "retry cost at {now_ms}");
    }
}

async fn the_default_page_reads_a_hundred_retry_deadlines_at_a_time(storage: &dyn TickStore) {
    let ids: Vec<String> = (0..101).map(|n| format!("tsk_{n:03}")).collect();
    seed(
        storage,
        ids.iter().map(|id| retrying(id)).collect(),
        vec![agent("agt_only")],
    )
    .await;
    // The task that is first in dispatch order is the last to wait.
    let rows: Vec<Retry> = ids
        .iter()
        .enumerate()
        .map(|(n, id)| retry_row(id, 2_000 - n as i64, diagnostic(n, INLINE_MAX + 1)))
        .collect();
    put_retries(storage, rows).await;

    for (now_ms, first) in [
        (1_899, None),
        (1_900, Some("tsk_100")),
        (1_949, Some("tsk_051")),
        (1_950, Some("tsk_050")),
        (2_000, Some("tsk_000")),
    ] {
        let capture = Capture::default();
        let mut measured = MeasuredTick::new(capture.clone(), Shared::default());
        let snapshot = storage.tick_snapshot(caller()).await.unwrap();
        let tap = Tap::of(snapshot.as_ref());
        let decision = measured
            .tick_snapshot(&tap, now_ms, TickSettings::default())
            .await
            .unwrap();
        let view = capture.view();
        assert_eq!(view.retries.len(), 101);
        assert_eq!(
            view.retries.first(),
            Some(&wait("tsk_100", 1_900)),
            "earliest deadline first"
        );
        assert_eq!(view.retries.last(), Some(&wait("tsk_000", 2_000)));
        assert!(
            view.retries
                .windows(2)
                .all(|w| w[0].due_at_ms + 1 == w[1].due_at_ms),
            "every deadline, in order"
        );
        let expected: Vec<_> = first.map(|t| (t, "agt_only")).into_iter().collect();
        assert_eq!(pairs(&decision), expected, "due at {now_ms}");
        // 101 tasks in two pages, one agent page, one lease read and the 101
        // retries in the store's default page of 100 and one more.
        assert_eq!(tap.reads(), [2 + 1, 1, 0, 2], "reads at {now_ms}");
        assert_eq!(
            tap.retry_cost(),
            (101, 100),
            "each row once, a hundred to the page, at {now_ms}"
        );
    }
}

async fn the_largest_retry_page_pages_a_thousand_and_one_rows(storage: &dyn TickStore) {
    let ids: Vec<String> = (0..1_001).map(|n| format!("tsk_{n:04}")).collect();
    seed(
        storage,
        ids.iter().map(|id| retrying(id)).collect(),
        vec![agent("agt_only")],
    )
    .await;
    let rows: Vec<Retry> = ids
        .iter()
        .enumerate()
        .map(|(n, id)| retry_row(id, 11_000 - n as i64, format!("synthetic {n:04}")))
        .collect();
    put_retries(storage, rows).await;
    for (now_ms, first) in [
        (9_999, None),
        (10_000, Some("tsk_1000")),
        (10_500, Some("tsk_0500")),
    ] {
        let (decision, view, reads, cost) = tapped_tick(storage, 1_000, now_ms, 3).await;
        assert_eq!(view.retries.len(), 1_001);
        assert_eq!(view.retries[0], wait("tsk_1000", 10_000));
        assert_eq!(view.retries[1_000], wait("tsk_0000", 11_000));
        let expected: Vec<_> = first.map(|t| (t, "agt_only")).into_iter().collect();
        assert_eq!(pairs(&decision), expected, "due at {now_ms}");
        // 1,001 tasks in two pages, one agent page, the lease read, and the
        // retries in the most a page may hold and one more.
        assert_eq!(reads, [2 + 1, 1, 0, 2], "reads at {now_ms}");
        assert_eq!(cost, (1_001, 1_000), "at {now_ms}");
    }
}

#[derive(Clone, Copy, Debug)]
enum Damage {
    Missing,
    Corrupt,
    Short,
}

/// The one object of `root` that holds exactly `bytes`, wherever the store keeps
/// its blobs.
fn object_of(root: &Path, bytes: &[u8]) -> PathBuf {
    let name = BlobHash::of(bytes).to_string();
    let mut found = Vec::new();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                dirs.push(path);
            } else if path.file_name().is_some_and(|n| n == name.as_str()) {
                found.push(path);
            }
        }
    }
    assert_eq!(found.len(), 1, "one object named {name}: {found:?}");
    found.remove(0)
}

fn damage(path: &Path, how: Damage, original: &[u8]) {
    match how {
        Damage::Missing => std::fs::remove_file(path).unwrap(),
        Damage::Corrupt => std::fs::write(path, vec![b'y'; original.len()]).unwrap(),
        Damage::Short => std::fs::write(path, &original[..original.len() - 1]).unwrap(),
    }
}

/// Five large diagnostics in pages of two (1 2 | 3 4 | 5), all waiting, one of
/// them damaged in the object store. The diagnostic reader meets the damage.
/// The tick does not, whichever page the row is on: it opens no object, decides
/// over every deadline, records its sample and the unrelated task starts.
async fn an_unreadable_diagnostic_holds_back_no_tick_and_no_healthy_start(
    storage: &dyn TickStore,
    root: &Path,
) {
    seed(
        storage,
        (1..=5)
            .map(|n| retrying(&format!("tsk_{n}")))
            .chain([task("tsk_control", Todo)])
            .collect(),
        vec![agent("agt_1"), agent("agt_2")],
    )
    .await;
    let rows: Vec<Retry> = (1..=5)
        .map(|n| {
            retry_row(
                &format!("tsk_{n}"),
                7_000 + n as i64,
                diagnostic(n, INLINE_MAX + 1),
            )
        })
        .collect();
    put_retries(storage, rows.clone()).await;
    let waits: Vec<RetryWait> = (1..=5)
        .map(|n| wait(&format!("tsk_{n}"), 7_000 + n as i64))
        .collect();

    for how in [Damage::Missing, Damage::Corrupt, Damage::Short] {
        // The page the damaged row is on: rows 1 2 | 3 4 | 5.
        for victim in [0, 3, 4] {
            let label = format!("{how:?} row {}", victim + 1);
            let original = rows[victim].error.as_bytes();
            let path = object_of(root, original);
            damage(&path, how, original);
            let snapshot = storage
                .read(caller())
                .await
                .expect("a synthetic fixture step");
            assert!(
                snapshot.read_retries(None, 100).await.is_err(),
                "{label}: the diagnostic reader meets the damage"
            );
            drop(snapshot);

            let capture = Capture::default();
            let clock = Shared::default();
            let mut measured = MeasuredTick::new(capture.clone(), clock.clone()).with_page_limit(2);
            let decision = snapshot_tick(storage, &mut measured, 6_000, 3)
                .await
                .unwrap_or_else(|error| panic!("{label}: {error}"));
            assert_eq!(capture.view().retries, waits, "{label}");
            assert_eq!(assigned(&decision), ["tsk_control"], "{label}");
            assert!(measured.last().is_some(), "{label}");
            assert_eq!(clock.reads(), 2, "{label}");

            std::fs::create_dir_all(path.parent().expect("a synthetic fixture step"))
                .expect("a synthetic fixture step");
            std::fs::write(&path, original).expect("a synthetic fixture step");
        }
    }

    // And the healthy task does start, with a damaged row after page one.
    let original = rows[4].error.as_bytes();
    let path = object_of(root, original);
    damage(&path, Damage::Missing, original);
    let desk = admit(storage);
    let selection = choose(&desk, Request::Tick, 6_000).await.expect("a pair");
    assert_eq!(chosen(&selection), ("tsk_control", "agt_1"));
    let started = attempt(&desk, selection, "run_control").await;
    assert!(
        matches!(started, ClaimAttempt::Claimed { .. }),
        "{started:?}"
    );
}

// ── Retry decisions carried through a claim (T14) ───────────────────────────

const DUE: i64 = 5_000;

/// The daemon's provider of one test, with the store under test it was bound to.
struct Desk<'a> {
    provider: Provider<&'a dyn TickStore>,
    store: &'a dyn TickStore,
}

fn admit_as(storage: &dyn TickStore, owner: Caller, policy: AdmissionPolicy) -> Desk<'_> {
    Desk {
        provider: Provider::bind(storage, owner, policy).expect("an owner"),
        store: storage,
    }
}

fn admit(storage: &dyn TickStore) -> Desk<'_> {
    admit_as(storage, caller(), AdmissionPolicy::new())
}

/// New facts for the bound owner, which the provider takes.
async fn refresh(desk: &Desk<'_>, policy: AdmissionPolicy) -> Result<(), StoreError> {
    let outcome = desk.provider.refresh(&caller(), policy).await?;
    assert_eq!(outcome, Refresh::Fenced);
    Ok(())
}

/// One pair chosen from a fresh snapshot, read one row to a page.
async fn choose(
    desk: &Desk<'_>,
    request: Request,
    now_ms: i64,
) -> Option<Selection<LegacyScheduler>> {
    desk.provider
        .select(LegacyScheduler, 1, request, now_ms)
        .await
        .unwrap()
}

/// The pair a tick at the deadline gives.
async fn due_pair(desk: &Desk<'_>) -> Selection<LegacyScheduler> {
    choose(desk, Request::Tick, DUE).await.expect("a pair")
}

fn chosen(selection: &Selection<LegacyScheduler>) -> (&str, &str) {
    let pair = selection.pair();
    (&pair.task_id, &pair.agent_id)
}

async fn attempt(
    desk: &Desk<'_>,
    selection: Selection<LegacyScheduler>,
    run: &str,
) -> ClaimAttempt {
    attempt_as(desk, selection, caller(), run).await
}

async fn attempt_as(
    desk: &Desk<'_>,
    selection: Selection<LegacyScheduler>,
    caller: Caller,
    run: &str,
) -> ClaimAttempt {
    let clock = Arc::new(FixedClock::at(DUE));
    desk.provider
        .claim(selection, caller, run.into(), clock)
        .await
        .unwrap()
}

/// Every row a claim could write.
async fn claimable_state(storage: &dyn TickStore) -> (Vec<Record>, Vec<Lease>, Vec<Retry>) {
    claimable_state_for(storage, caller()).await
}

async fn claimable_state_for(
    storage: &dyn TickStore,
    caller: Caller,
) -> (Vec<Record>, Vec<Lease>, Vec<Retry>) {
    let snapshot = storage.read(caller).await.unwrap();
    let rows = rows_in_snapshot(snapshot.as_ref()).await;
    let leases = snapshot.read_leases().await.unwrap();
    let retries = snapshot.read_retries(None, 100).await.unwrap().rows;
    (rows, leases, retries)
}

fn agent_rows(rows: &[Record]) -> Vec<&Record> {
    rows.iter()
        .filter(|row| row.entity.kind() == EntityKind::Agent)
        .collect()
}

async fn release(storage: &dyn TickStore, lease: Lease) {
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            unit.release_lease(&lease.task, &lease.lineage, lease.epoch)
        })
        .await
        .unwrap();
}

/// Two tied retries, `tsk_b` stored ahead of `tsk_a`, and two tied agents.
async fn seed_tied_retries(storage: &dyn TickStore) {
    seed(
        storage,
        vec![retrying("tsk_b"), retrying("tsk_a")],
        vec![agent("agt_1"), agent("agt_2")],
    )
    .await;
    put_retries(storage, vec![retry("tsk_b", DUE), retry("tsk_a", DUE)]).await;
}

/// The retry walk returns `a` then `b`; the claim takes the scheduler's stored
/// order instead, one pair at a time.
async fn tied_deadlines_are_claimed_one_by_one_in_stored_order(storage: &dyn TickStore) {
    seed_tied_retries(storage).await;
    let desk = admit(storage);
    assert!(choose(&desk, Request::Tick, DUE - 1).await.is_none());
    let agents_before = stored_rows(storage).await;

    let first = due_pair(&desk).await;
    assert_eq!(chosen(&first), ("tsk_b", "agt_1"));
    let ClaimAttempt::Claimed { task, run, lease } = attempt(&desk, first, "run_b").await else {
        panic!("the first claim was not made");
    };
    let (Entity::Task(task), Entity::Run(run)) = (task.entity, run.entity) else {
        panic!("a claim returns its task and its run");
    };
    assert_eq!((task.status, task.attempts), (InProgress, 2));
    assert_eq!(task.assignee.as_deref(), Some("agt_1"));
    assert_eq!((run.status, run.attempt), (RunStatus::Preparing, 2));
    let held = [&lease.task, &lease.agent, &lease.run];
    assert_eq!(held, ["tsk_b", "agt_1", "run_b"]);
    assert_eq!(lease.epoch, 1);
    let (rows, leases, retries) = claimable_state(storage).await;
    assert_eq!(leases, [lease]);
    assert_eq!(retries, [retry("tsk_a", DUE)], "only the claimed row left");
    // The claim saves no agent, so the order of tied agents is still the finish's.
    assert_eq!(agent_rows(&rows), agent_rows(&agents_before));

    let second = due_pair(&desk).await;
    assert_eq!(chosen(&second), ("tsk_a", "agt_2"));
    assert!(matches!(
        attempt(&desk, second, "run_a").await,
        ClaimAttempt::Claimed { .. }
    ));
    assert!(choose(&desk, Request::Tick, DUE).await.is_none());
}

/// Forwards the real store's selection reads, with a malformed first deadline cursor
/// and a list of goals that ends at its first page.
struct MalformedRetrySnapshot(Box<dyn TickSnapshot>);

#[async_trait]
impl TickSnapshot for MalformedRetrySnapshot {
    fn rows(&self) -> &dyn ReadSnapshot {
        self
    }

    async fn retry_deadlines(
        &self,
        after: Option<&RetryCursor>,
        limit: usize,
    ) -> Result<RetryDeadlinePage, StoreError> {
        let mut page = self.0.retry_deadlines(after, limit).await?;
        if after.is_none()
            && let Some(next) = page.next.as_mut()
        {
            next.task = "tsk_zzz".into();
        }
        Ok(page)
    }
}

#[async_trait]
impl ReadSnapshot for MalformedRetrySnapshot {
    fn caller(&self) -> &Caller {
        self.0.rows().caller()
    }

    async fn get(&self, kind: EntityKind, id: &str) -> Result<Option<Record>, StoreError> {
        self.0.rows().get(kind, id).await
    }

    async fn list(&self, filter: &Filter, page: &PageRequest) -> Result<Page<Record>, StoreError> {
        let mut rows = self.0.rows().list(filter, page).await?;
        if matches!(filter, Filter::Goals { .. }) {
            rows.next_cursor = None;
        }
        Ok(rows)
    }
}

#[async_trait]
impl RetryRead for MalformedRetrySnapshot {
    async fn read_retry(&self, task: &str) -> Result<Option<Retry>, StoreError> {
        self.0.rows().read_retry(task).await
    }

    async fn read_due_retries(&self, now_ms: i64, limit: usize) -> Result<Vec<Retry>, StoreError> {
        self.0.rows().read_due_retries(now_ms, limit).await
    }

    async fn read_retries(
        &self,
        after: Option<&RetryCursor>,
        limit: usize,
    ) -> Result<RetryPage, StoreError> {
        self.0.rows().read_retries(after, limit).await
    }
}

#[async_trait]
impl LeaseRead for MalformedRetrySnapshot {
    async fn read_lease(&self, task: &str) -> Result<Option<Lease>, StoreError> {
        self.0.rows().read_lease(task).await
    }

    async fn read_agent_lease(&self, agent: &str) -> Result<Option<Lease>, StoreError> {
        self.0.rows().read_agent_lease(agent).await
    }

    async fn read_leases(&self) -> Result<Vec<Lease>, StoreError> {
        self.0.rows().read_leases().await
    }
}

impl ExpiryRead for MalformedRetrySnapshot {}

#[async_trait]
impl FinishRead for MalformedRetrySnapshot {
    async fn read_run_usage(&self, _: &str) -> Result<Option<RunUsage>, StoreError> {
        Err(StoreError::Unrepresentable)
    }

    async fn read_run_result(&self, _: &str) -> Result<Option<RunResult>, StoreError> {
        Err(StoreError::Unrepresentable)
    }

    async fn read_totals(&self) -> Result<ProjectTotals, StoreError> {
        Err(StoreError::Unrepresentable)
    }
}

#[async_trait]
impl IntentRead for MalformedRetrySnapshot {
    async fn read_intent(&self, _: u64) -> Result<Option<Intent>, StoreError> {
        Err(StoreError::Unrepresentable)
    }

    async fn read_pending_intents(&self, _: u64, _: usize) -> Result<Vec<Intent>, StoreError> {
        Err(StoreError::Unrepresentable)
    }
}

#[async_trait]
impl AttentionRead for MalformedRetrySnapshot {
    async fn read_attention(&self, _: u64) -> Result<Option<Attention>, StoreError> {
        Err(StoreError::Unrepresentable)
    }

    async fn read_attention_page(
        &self,
        _: AttentionFilter,
        _: Option<&AttentionCursor>,
        _: usize,
    ) -> Result<AttentionPage, StoreError> {
        Err(StoreError::Unrepresentable)
    }
}

#[async_trait]
impl EventRead for MalformedRetrySnapshot {
    async fn read_events(
        &self,
        _: &str,
        _: u64,
        _: usize,
    ) -> Result<Vec<SequencedEvent>, StoreError> {
        Err(StoreError::Unrepresentable)
    }

    async fn read_events_tail(&self, _: &str, _: usize) -> Result<Vec<SequencedEvent>, StoreError> {
        Err(StoreError::Unrepresentable)
    }

    async fn read_event_gaps(&self, _: &str) -> Result<Vec<EventGap>, StoreError> {
        Err(StoreError::Unrepresentable)
    }
}

#[async_trait]
impl RetryTextRead for MalformedRetrySnapshot {
    async fn read_retry_text(
        &self,
        _: Option<&RetryCursor>,
        _: usize,
        _: Box<dyn RetryTextSink>,
        _: CancellationToken,
    ) -> stream::Result<RetryTextPage> {
        Err(stream::RetryStreamError::Resource)
    }
}

/// The real store, whose snapshots are [`MalformedRetrySnapshot`]s.
struct MalformedRetries<'a>(&'a dyn TickStore);

#[async_trait]
impl TickStore for MalformedRetries<'_> {
    async fn tick_snapshot(&self, caller: Caller) -> Result<Box<dyn TickSnapshot>, StoreError> {
        Ok(Box::new(MalformedRetrySnapshot(
            self.0.tick_snapshot(caller).await?,
        )))
    }
}

#[async_trait]
impl Storage for MalformedRetries<'_> {
    async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>, StoreError> {
        self.0.read(caller).await
    }

    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> Result<(), StoreError> {
        self.0.write(caller, lane, work).await
    }

    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn orch_core::store::CommitEvidence>,
    ) -> Result<(), StoreError> {
        self.0
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}

/// A walk that cannot be trusted gives no selection, so there is nothing to claim.
async fn a_malformed_continuation_refuses_selection_without_writing(storage: &dyn TickStore) {
    seed_tied_retries(storage).await;
    let before = claimable_state(storage).await;
    let malformed = MalformedRetries(storage);
    let desk = admit(&malformed);

    let refused = desk
        .provider
        .select(LegacyScheduler, 1, Request::Tick, DUE)
        .await;
    let Err(StoredInputError::Incomplete { list, defect }) = refused else {
        panic!("selection did not propagate the malformed retry page");
    };
    assert_eq!((list, defect), ("retries", Defect::NotContinued));
    assert_eq!(claimable_state(storage).await, before);
}

/// A raced claim lost cleanly: it read the winner's rows, or SQLite's claims
/// lane refused it at admission. No variant names that refusal, so it is the
/// domain error with exactly this message. An error that only mentions the
/// word is a failure.
fn lost_the_race(result: &Result<ClaimAttempt, StoreError>) -> bool {
    match result {
        Ok(ClaimAttempt::Stale) => true,
        Err(StoreError::Backend(orch_core::Error::Domain(orch_domain::DomainError::Other(
            message,
        )))) => message == "overloaded",
        _ => false,
    }
}

#[test]
fn only_a_typed_overload_or_a_stale_answer_counts_as_a_lost_race() {
    let failed = |error: orch_core::Error| Err(StoreError::Backend(error));
    assert!(lost_the_race(&Ok(ClaimAttempt::Stale)));
    assert!(lost_the_race(&failed(orch_core::Error::other(
        "overloaded"
    ))));

    let held = Lease {
        task: "tsk_b".into(),
        agent: "agt_1".into(),
        run: "run_one".into(),
        lineage: "synthetic".into(),
        epoch: 1,
        expires_at: DUE + LEASE_MS,
    };
    let lookalikes = [
        Ok(ClaimAttempt::Held(held)),
        Ok(ClaimAttempt::Unauthorized),
        failed(orch_core::Error::io(
            "overloaded",
            "synthetic",
            std::io::ErrorKind::Other.into(),
        )),
        failed(orch_core::Error::other("writer overloaded")),
        failed(orch_core::Error::invalid_arguments("overloaded")),
        Err(StoreError::Unrepresentable),
    ];
    for result in lookalikes {
        assert!(!lost_the_race(&result), "{result:?}");
    }
}

/// Two claims of the same pair, raced, and a third after them: one grant.
async fn competing_claims_of_one_pair_grant_it_once(storage: &dyn TickStore) {
    seed_tied_retries(storage).await;
    let desk = admit(storage);
    let (one, two) = (due_pair(&desk).await, due_pair(&desk).await);
    let late = due_pair(&desk).await;
    assert_eq!(chosen(&one), chosen(&two));
    let clock: Arc<dyn Clock> = Arc::new(FixedClock::at(DUE));
    let results = tokio::join!(
        desk.provider
            .claim(one, caller(), "run_one".into(), Arc::clone(&clock)),
        desk.provider.claim(two, caller(), "run_two".into(), clock)
    );
    assert!(
        matches!(&results, (Ok(ClaimAttempt::Claimed { .. }), other)
            | (other, Ok(ClaimAttempt::Claimed { .. })) if lost_the_race(other)),
        "{results:?}"
    );
    refused(&desk, late, stale).await;
    let (rows, leases, retries) = claimable_state(storage).await;
    assert_eq!((leases.len(), leases[0].epoch), (1, 1));
    assert_eq!(retries, [retry("tsk_a", DUE)]);
    let attempts: Vec<u32> = rows
        .iter()
        .filter_map(|row| match &row.entity {
            Entity::Task(task) => Some(task.attempts),
            _ => None,
        })
        .collect();
    assert_eq!(attempts, [2, 1], "one attempt spent, on tsk_b");
    let runs = rows
        .iter()
        .filter(|row| row.entity.kind() == EntityKind::Run)
        .count();
    assert_eq!(runs, 1);
}

/// The claim must write nothing and answer as `refused` says.
async fn refused(
    desk: &Desk<'_>,
    selection: Selection<LegacyScheduler>,
    refused: fn(&ClaimAttempt) -> bool,
) {
    let storage = desk.store;
    let before = claimable_state(storage).await;
    let result = attempt(desk, selection, "run_refused").await;
    assert!(refused(&result), "{result:?}");
    assert_eq!(claimable_state(storage).await, before);
}

fn stale(result: &ClaimAttempt) -> bool {
    matches!(result, ClaimAttempt::Stale)
}

/// Each change below lands after the selection. All but the first leave the
/// chosen task's own row as it was, so only the claim's second reading of the
/// rules, or the agent's revision, can see them.
async fn a_claim_rechecks_the_deadline_and_the_rules_in_its_unit(storage: &dyn TickStore) {
    let mut chosen_task = retrying("tsk_r");
    chosen_task.depends_on = vec!["tsk_dep".into()];
    chosen_task.scope = Some(vec!["src/**".into()]);
    let mut scoped = task("tsk_other", Review);
    scoped.scope = Some(vec!["src/**".into()]);
    seed(
        storage,
        vec![
            chosen_task,
            task("tsk_dep", Done),
            scoped,
            task("tsk_busy", Review),
        ],
        vec![agent("agt_1"), agent("agt_2")],
    )
    .await;
    put_retries(storage, vec![retry("tsk_r", DUE)]).await;
    let desk = admit(storage);

    // The task is saved again, eligible as before.
    let selection = due_pair(&desk).await;
    set_status(storage, "tsk_r", Retrying).await;
    refused(&desk, selection, stale).await;

    // The retry is put back further than the tick time.
    let selection = due_pair(&desk).await;
    put_retries(storage, vec![retry("tsk_r", DUE + 1)]).await;
    refused(&desk, selection, stale).await;
    put_retries(storage, vec![retry("tsk_r", DUE)]).await;

    // A dependency is reopened.
    let selection = due_pair(&desk).await;
    set_status(storage, "tsk_dep", Review).await;
    refused(&desk, selection, stale).await;
    set_status(storage, "tsk_dep", Done).await;

    // A lease takes the scope.
    let selection = due_pair(&desk).await;
    let lease = claim(storage, "tsk_other", "agt_2", "run_scope").await;
    refused(&desk, selection, stale).await;
    release(storage, lease).await;

    // A running run takes the only local slot.
    put_run_cap(storage, "1").await;
    let one_slot = admit(storage);
    let selection = due_pair(&one_slot).await;
    let launch = choose(
        &one_slot,
        Request::Launch {
            task_id: "tsk_r".into(),
            override_retry_wait: true,
        },
        DUE,
    )
    .await
    .expect("an override");
    put_runs(
        storage,
        vec![run("run_busy", "tsk_busy", "agt_2", RunStatus::Running)],
    )
    .await;
    let lease = claim(storage, "tsk_busy", "agt_2", "run_busy").await;
    refused(&one_slot, selection, stale).await;
    refused(&one_slot, launch, stale).await;
    release(storage, lease).await;
    put_run_cap(storage, "5").await;

    // A lease with no run yet holds the agent in the lease port alone.
    let selection = due_pair(&desk).await;
    let lease = claim(storage, "tsk_busy", "agt_1", "run_unrecorded").await;
    refused(
        &desk,
        selection,
        |result| matches!(result, ClaimAttempt::Held(lease) if lease.task == "tsk_busy"),
    )
    .await;
    release(storage, lease).await;

    // The chosen agent is saved and moves behind the one it was tied with.
    let selection = due_pair(&desk).await;
    assert_eq!(chosen(&selection), ("tsk_r", "agt_1"));
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            let row = unit.get(EntityKind::Agent, "agt_1")?.expect("agent");
            unit.move_to_end(EntityKind::Agent, "agt_1", row.revision)?;
            Ok(())
        })
        .await
        .unwrap();
    refused(&desk, selection, stale).await;
    let next = due_pair(&desk).await;
    assert_eq!(chosen(&next), ("tsk_r", "agt_2"));
    assert!(matches!(
        attempt(&desk, next, "run_r").await,
        ClaimAttempt::Claimed { .. }
    ));
}

/// An explicit launch may start a retry before it is due. That is all it
/// overrides: the budget still holds and the rest is still rechecked.
async fn an_explicit_override_skips_the_deadline_alone(storage: &dyn TickStore) {
    let mut spent = retrying("tsk_spent");
    spent.attempts = spent.max_attempts;
    seed(
        storage,
        vec![retrying("tsk_wait"), spent],
        vec![agent("agt_1")],
    )
    .await;
    put_retries(storage, vec![retry("tsk_wait", 2 * DUE)]).await;
    let launch = |task: &str, override_retry_wait| Request::Launch {
        task_id: task.into(),
        override_retry_wait,
    };
    let desk = admit(storage);
    let early = choose(&desk, launch("tsk_wait", false), DUE).await;
    assert!(early.is_none());
    let spent = choose(&desk, launch("tsk_spent", true), DUE).await;
    assert!(spent.is_none());

    let selection = choose(&desk, launch("tsk_wait", true), DUE)
        .await
        .expect("an override");
    put_retries(storage, vec![retry("tsk_wait", 3 * DUE)]).await;
    let ClaimAttempt::Claimed { task, .. } = attempt(&desk, selection, "run_early").await else {
        panic!("the override was not claimed");
    };
    let Entity::Task(task) = task.entity else {
        panic!("a claim returns its task");
    };
    assert_eq!(task.attempts, 2, "an override never resets the budget");
    assert!(claimable_state(storage).await.2.is_empty());
}

async fn claim_inline_retry_without_a_fact(storage: &dyn TickStore, error: String) {
    const TASK: &str = "tsk_inline";
    const AGENT: &str = "agt_inline";
    const RUN: &str = "run_inline";

    seed(storage, vec![retrying(TASK)], vec![agent(AGENT)]).await;
    let retry = retry_row(TASK, DUE, error);
    put_retries(storage, vec![retry.clone()]).await;
    {
        let snapshot = storage
            .read(caller())
            .await
            .expect("snapshot before the claim");
        assert_eq!(
            snapshot
                .read_retry(TASK)
                .await
                .expect("read the seeded retry"),
            Some(retry),
            "the full diagnostic and deadline survived the seed commit"
        );
    }
    let point = storage
        .transaction(caller(), Lane::Entities, |unit| unit.retry_point(TASK))
        .await
        .expect("read the committed retry point in a writer unit");
    assert_eq!(point, Some((DUE, None)), "the diagnostic is proved inline");

    let desk = admit_as(
        storage,
        caller(),
        AdmissionPolicy {
            dispatch: false,
            ..AdmissionPolicy::new()
        },
    );
    let selection = choose(
        &desk,
        Request::Launch {
            task_id: TASK.into(),
            override_retry_wait: false,
        },
        DUE,
    )
    .await
    .expect("the inline retry is due");
    assert_eq!(chosen(&selection), (TASK, AGENT));
    let ClaimAttempt::Claimed { run, lease, .. } = attempt(&desk, selection, RUN).await else {
        panic!("the inline retry was not claimed");
    };
    let Entity::Run(claimed_run) = &run.entity else {
        panic!("a claim returns its run");
    };
    assert_eq!(
        (
            claimed_run.id.as_str(),
            claimed_run.task_id.as_str(),
            claimed_run.agent_id.as_str()
        ),
        (RUN, TASK, AGENT)
    );
    assert_eq!(
        (claimed_run.status, claimed_run.attempt),
        (RunStatus::Preparing, 2)
    );
    assert_eq!(
        (
            lease.task.as_str(),
            lease.agent.as_str(),
            lease.run.as_str()
        ),
        (TASK, AGENT, RUN)
    );

    let snapshot = storage
        .read(caller())
        .await
        .expect("snapshot after the claim");
    assert_eq!(
        snapshot
            .get(EntityKind::Run, RUN)
            .await
            .expect("read the committed run"),
        Some(*run)
    );
    assert_eq!(
        snapshot
            .read_lease(TASK)
            .await
            .expect("read the committed lease"),
        Some(lease)
    );
    assert_eq!(
        snapshot
            .read_retry(TASK)
            .await
            .expect("check for the deleted retry"),
        None
    );
    let attention = snapshot
        .read_attention_page(AttentionFilter::All, None, 1)
        .await
        .expect("read attention after the claim");
    assert_eq!(
        attention.items.len(),
        0,
        "inline deletion writes zero facts"
    );
}

async fn a_claim_deleting_a_proved_inline_retry_records_no_fact(storage: &dyn TickStore) {
    claim_inline_retry_without_a_fact(storage, "synthetic inline diagnostic".into()).await;
}

async fn a_claim_deleting_a_maximum_escaped_inline_retry_records_no_fact(storage: &dyn TickStore) {
    claim_inline_retry_without_a_fact(storage, "\0".repeat(INLINE_MAX)).await;
}

/// #876: a claim that deletes an unproved diagnostic reports it in its own unit,
/// a unit that fails writes neither, and a diagnostic lost after the selection
/// does not hold the task. The wait each claim applied is its report's gate.
async fn a_claim_reports_the_unproved_retry_it_deletes(storage: &dyn TickStore, root: &Path) {
    seed(
        storage,
        vec![
            retrying("tsk_due"),
            retrying("tsk_waits"),
            task("tsk_todo", Todo),
        ],
        vec![agent("agt_1"), agent("agt_2"), agent("agt_3")],
    )
    .await;
    let lost = diagnostic(1, INLINE_MAX + 1);
    put_retries(
        storage,
        vec![
            retry_row("tsk_due", DUE, lost.clone()),
            retry_row("tsk_waits", 2 * DUE, diagnostic(2, INLINE_MAX + 1)),
            retry_row("tsk_todo", 2 * DUE, diagnostic(3, INLINE_MAX + 1)),
        ],
    )
    .await;
    let launch = |task: &str, override_retry_wait| Request::Launch {
        task_id: task.into(),
        override_retry_wait,
    };
    let reports = async || {
        let snapshot = storage.read(caller()).await.unwrap();
        snapshot
            .read_attention_page(AttentionFilter::All, None, 10)
            .await
            .unwrap()
            .items
            .into_iter()
            .map(|row| (row.opened_at, row.facts))
            .collect::<Vec<_>>()
    };

    let before = claimable_state(storage).await;
    let failing = WriterProbe::new(storage, |work| {
        Box::new(move |unit| {
            work(unit)?;
            Err(orch_core::Error::other(LATE_FAILURE).into())
        })
    });
    let desk = admit(&failing);
    let selection = choose(&desk, launch("tsk_due", false), DUE)
        .await
        .expect("a due retry");
    let clock = Arc::new(FixedClock::at(DUE));
    let error = desk
        .provider
        .claim(selection, caller(), "run_failed".into(), clock)
        .await
        .expect_err("the unit failed");
    assert!(error.to_string().contains(LATE_FAILURE), "{error}");
    assert_eq!(claimable_state(storage).await, before);
    assert_eq!(reports().await, []);

    let desk = admit(storage);
    let mut expected = Vec::new();
    for (task_id, override_retry_wait, gate) in [
        ("tsk_due", false, DeadlineGate::Elapsed),
        ("tsk_waits", true, DeadlineGate::Bypassed),
        ("tsk_todo", false, DeadlineGate::Bypassed),
    ] {
        let selection = choose(&desk, launch(task_id, override_retry_wait), DUE)
            .await
            .expect("a pair");
        if task_id == "tsk_due" {
            // Lost between the selection, which reads it, and the claim.
            damage(
                &object_of(root, lost.as_bytes()),
                Damage::Missing,
                lost.as_bytes(),
            );
        }
        let run_id = format!("run_{task_id}");
        let ClaimAttempt::Claimed { lease, .. } = attempt(&desk, selection, &run_id).await else {
            panic!("{task_id} was not claimed");
        };
        expected.push((
            DUE,
            AttentionFacts::RetryDiagnosticDeleted {
                task: task_id.into(),
                route: RetryDeletionRoute::LocalClaim,
                due_at: if task_id == "tsk_due" { DUE } else { 2 * DUE },
                gate,
                class: DiagnosticClass::UnverifiedExternal,
                operation: RetryOperation::Claim {
                    run: run_id,
                    attempt: if task_id == "tsk_todo" { 1 } else { 2 },
                    epoch: lease.epoch,
                },
            },
        ));
        assert_eq!(reports().await, expected, "{task_id}");
    }
}

/// Wrap the callback without replacing the real store or its transaction.
struct WriterProbe<'a, F> {
    inner: &'a dyn TickStore,
    wrap: F,
}

impl<'a, F: Fn(WriteWork) -> WriteWork> WriterProbe<'a, F> {
    fn new(inner: &'a dyn TickStore, wrap: F) -> Self {
        Self { inner, wrap }
    }
}

const LATE_FAILURE: &str = "synthetic failure before commit";

#[async_trait]
impl<F: Fn(WriteWork) -> WriteWork + Send + Sync> TickStore for WriterProbe<'_, F> {
    async fn tick_snapshot(&self, caller: Caller) -> Result<Box<dyn TickSnapshot>, StoreError> {
        self.inner.tick_snapshot(caller).await
    }
}

#[async_trait]
impl<F: Fn(WriteWork) -> WriteWork + Send + Sync> Storage for WriterProbe<'_, F> {
    async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>, StoreError> {
        self.inner.read(caller).await
    }

    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> Result<(), StoreError> {
        self.inner.write(caller, lane, (self.wrap)(work)).await
    }

    /// The daemon's own work, its admission replacements, is not wrapped.
    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn orch_core::store::CommitEvidence>,
    ) -> Result<(), StoreError> {
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}

/// Lease, run, retry removal and task go in one unit: failing at its end undoes
/// all of them, the epoch included.
async fn a_claim_is_one_unit(storage: &dyn TickStore) {
    seed_tied_retries(storage).await;
    let before = claimable_state(storage).await;
    let writes = Arc::new(AtomicUsize::new(0));
    let failing = WriterProbe::new(storage, |work| {
        let first = writes.fetch_add(1, Ordering::SeqCst) == 0;
        Box::new(move |unit| {
            work(unit)?;
            if first {
                return Err(orch_core::Error::other(LATE_FAILURE).into());
            }
            Ok(())
        })
    });
    let desk = admit(&failing);
    let selection = due_pair(&desk).await;
    let clock = Arc::new(FixedClock::at(DUE));
    let error = desk
        .provider
        .claim(selection, caller(), "run_lost".into(), clock)
        .await
        .expect_err("the unit failed");
    assert!(error.to_string().contains(LATE_FAILURE), "{error}");
    assert_eq!(writes.load(Ordering::SeqCst), 1);
    assert_eq!(claimable_state(storage).await, before);

    let selection = due_pair(&desk).await;
    let ClaimAttempt::Claimed { lease, .. } = attempt(&desk, selection, "run_kept").await else {
        panic!("the claim after the failure was not made");
    };
    assert_eq!(lease.epoch, 1, "the failed claim used no epoch");
}

const LOST_ANSWER: &str = "synthetic answer lost after commit";

/// A store that commits its first request write and then loses the answer.
struct LostAnswer<'a> {
    inner: &'a dyn TickStore,
    writes: AtomicUsize,
}

#[async_trait]
impl TickStore for LostAnswer<'_> {
    async fn tick_snapshot(&self, caller: Caller) -> Result<Box<dyn TickSnapshot>, StoreError> {
        self.inner.tick_snapshot(caller).await
    }
}

#[async_trait]
impl Storage for LostAnswer<'_> {
    async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>, StoreError> {
        self.inner.read(caller).await
    }

    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> Result<(), StoreError> {
        let first = self.writes.fetch_add(1, Ordering::SeqCst) == 0;
        self.inner.write(caller, lane, work).await?;
        if first {
            return Err(orch_core::Error::other(LOST_ANSWER).into());
        }
        Ok(())
    }

    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn orch_core::store::CommitEvidence>,
    ) -> Result<(), StoreError> {
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}

/// The claim committed and its answer did not come back. Nothing claims again by
/// itself: the rows, read by the run id the caller chose, say what happened, and
/// the pair is not granted a second time.
async fn a_claim_whose_answer_is_lost_is_settled_by_reading_the_rows(storage: &dyn TickStore) {
    seed_tied_retries(storage).await;
    let lost = LostAnswer {
        inner: storage,
        writes: AtomicUsize::new(0),
    };
    let desk = admit(&lost);
    let (selection, other) = (due_pair(&desk).await, due_pair(&desk).await);
    let clock = Arc::new(FixedClock::at(DUE));
    let error = desk
        .provider
        .claim(selection, caller(), "run_lost".into(), clock)
        .await
        .expect_err("the answer was lost");
    assert!(error.to_string().contains(LOST_ANSWER), "{error}");
    assert_eq!(lost.writes.load(Ordering::SeqCst), 1, "not tried again");

    let snapshot = storage.read(caller()).await.unwrap();
    let lease = snapshot
        .read_lease("tsk_b")
        .await
        .unwrap()
        .expect("a lease");
    assert_eq!((lease.run.as_str(), lease.epoch), ("run_lost", 1));
    let run = snapshot.get(EntityKind::Run, "run_lost").await.unwrap();
    let Some(Entity::Run(run)) = run.map(|row| row.entity) else {
        panic!("the claimed run is stored");
    };
    assert_eq!(run.status, RunStatus::Preparing);
    // A lease alone would refuse a second grant with the task left half done,
    // so the rest of the claim is read from the same snapshot.
    let task = snapshot.get(EntityKind::Task, "tsk_b").await.unwrap();
    let Some(Entity::Task(task)) = task.map(|row| row.entity) else {
        panic!("the claimed task is stored");
    };
    assert_eq!(
        (task.status, task.attempts, task.assignee.as_deref()),
        (InProgress, 2, Some("agt_1"))
    );
    assert_eq!(
        (
            run.id.as_str(),
            run.task_id.as_str(),
            run.agent_id.as_str(),
            run.attempt,
        ),
        ("run_lost", "tsk_b", "agt_1", 2)
    );
    let bound = Lease {
        task: "tsk_b".into(),
        agent: "agt_1".into(),
        run: "run_lost".into(),
        lineage: lease.lineage.clone(),
        epoch: 1,
        expires_at: DUE + LEASE_MS,
    };
    assert_eq!(lease, bound);
    assert_eq!(
        snapshot.read_agent_lease("agt_1").await.unwrap(),
        Some(bound)
    );
    assert_eq!(claimable_state(storage).await.2, [retry("tsk_a", DUE)]);

    // The other selection of the same pair is spent for nothing, and the next
    // one is of the task that is left.
    refused(&desk, other, stale).await;
    let next = due_pair(&desk).await;
    assert_eq!(chosen(&next), ("tsk_a", "agt_2"));
    assert!(granted(&attempt(&desk, next, "run_next").await));
}

/// Move time only after entry to the real writer, beyond the lifetime a
/// grant based on selection time would have had.
async fn a_delayed_claim_uses_the_shifted_retry_deadline_and_writer_time(storage: &dyn TickStore) {
    seed(storage, vec![retrying("tsk_r")], vec![agent("agt_1")]).await;
    put_retries(storage, vec![retry("tsk_r", DUE)]).await;
    let clock = Arc::new(FixedClock::at(DUE));
    let writer_now = Arc::new(AtomicI64::new(DUE));
    let writer = WriterProbe::new(storage, |work| {
        let (clock, now) = (Arc::clone(&clock), Arc::clone(&writer_now));
        Box::new(move |unit| {
            clock.set_ms(now.load(Ordering::SeqCst));
            work(unit)
        })
    });
    let desk = admit(&writer);
    let before_due = due_pair(&desk).await;
    let due = due_pair(&desk).await;
    let shifted = DUE + LEASE_MS + 1;
    put_retries(storage, vec![retry("tsk_r", shifted)]).await;
    let before = claimable_state(storage).await;

    for (selection, now_ms) in [(before_due, shifted - 1), (due, shifted)] {
        clock.set_ms(DUE);
        writer_now.store(now_ms, Ordering::SeqCst);
        let claim = stage(
            "the delayed claim on the writer",
            desk.provider
                .claim(selection, caller(), "run_delayed".into(), clock.clone()),
        )
        .await
        .unwrap();
        if now_ms < shifted {
            assert!(stale(&claim), "{claim:?}");
            assert_eq!(claimable_state(storage).await, before);
            continue;
        }
        let ClaimAttempt::Claimed { task, run, lease } = claim else {
            panic!("the retry is due at the writer's clock: {claim:?}");
        };
        assert_eq!(lease.epoch, 1);
        assert_eq!(lease.expires_at, shifted + LEASE_MS);
        let Entity::Task(task) = task.entity else {
            panic!("expected task");
        };
        let Entity::Run(run) = run.entity else {
            panic!("expected run");
        };
        assert_eq!(task.updated_at, iso_from_epoch_ms(shifted));
        assert_eq!(run.started_at, task.updated_at);
        assert!(claimable_state(storage).await.2.is_empty());
    }
}

async fn a_goal_paused_after_selection_refuses_tick_and_explicit_override(storage: &dyn TickStore) {
    let mut chosen_task = retrying("tsk_r");
    chosen_task.goal_id = Some("goal_work".into());
    seed(storage, vec![chosen_task], vec![agent("agt_1")]).await;
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            unit.create(Entity::Goal(Box::new(Goal {
                id: "goal_work".into(),
                title: "Synthetic goal".into(),
                description: String::new(),
                status: GoalStatus::Active,
                assignee: None,
                created_at: iso_from_epoch_ms(DUE),
                updated_at: None,
            })))?;
            Ok(())
        })
        .await
        .unwrap();
    put_retries(storage, vec![retry("tsk_r", DUE)]).await;
    let desk = admit(storage);
    let tick = due_pair(&desk).await;
    let launch = choose(
        &desk,
        Request::Launch {
            task_id: "tsk_r".into(),
            override_retry_wait: true,
        },
        DUE,
    )
    .await
    .expect("an override");
    put_retries(storage, vec![retry("tsk_r", DUE + 1)]).await;
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            let row = unit.get(EntityKind::Goal, "goal_work")?.expect("goal");
            let Entity::Goal(mut goal) = row.entity else {
                panic!("expected goal");
            };
            goal.status = GoalStatus::Paused;
            unit.update(Entity::Goal(goal), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();

    // At the new deadline, the pause alone should refuse the tick.
    let before = claimable_state(storage).await;
    let clock = Arc::new(FixedClock::at(DUE + 1));
    let tick = desk
        .provider
        .claim(tick, caller(), "run_tick".into(), clock)
        .await
        .unwrap();
    assert!(stale(&tick), "{tick:?}");
    assert_eq!(claimable_state(storage).await, before);
    refused(&desk, launch, stale).await;
}

async fn a_claim_refuses_a_different_project_or_caller_before_opening_the_writer(
    storage: &dyn TickStore,
) {
    seed_tied_retries(storage).await;
    let before = claimable_state(storage).await;
    let writer = WriterProbe::new(storage, |_| panic!("a different caller reached the writer"));
    let mut project = caller();
    project.project = "other-project".into();
    let mut owner = caller();
    owner.principal = Principal::Owner {
        identity: "other-owner".into(),
    };
    let mut worker = caller();
    worker.principal = Principal::Worker {
        identity: "test-worker".into(),
    };
    let workers = Provider::bind(storage, worker.clone(), AdmissionPolicy::new());
    assert!(workers.is_none(), "only an owner is bound");
    let desk = admit(&writer);
    for other in [project, owner, worker] {
        let selection = due_pair(&desk).await;
        let clock = Arc::new(FixedClock::at(DUE));
        let result = desk
            .provider
            .claim(selection, other, "run_refused".into(), clock)
            .await
            .unwrap();
        assert!(unauthorized(&result), "{result:?}");
        assert_eq!(claimable_state(storage).await, before);
    }
}

// ── Claims bound to the daemon's admission (#1057) ──────────────────────────

fn unauthorized(result: &ClaimAttempt) -> bool {
    matches!(result, ClaimAttempt::Unauthorized)
}

fn granted(result: &ClaimAttempt) -> bool {
    matches!(result, ClaimAttempt::Claimed { .. })
}

fn launch(task: &str) -> Request {
    Request::Launch {
        task_id: task.into(),
        override_retry_wait: true,
    }
}

/// `tsk_r` with a goal and a scope, a second task `tsk_busy` that holds
/// nothing, and two tied agents.
async fn seed_admission(storage: &dyn TickStore) {
    let mut chosen_task = retrying("tsk_r");
    chosen_task.goal_id = Some("goal_work".into());
    chosen_task.scope = Some(vec!["src/**".into()]);
    seed(
        storage,
        vec![chosen_task, task("tsk_busy", Review)],
        vec![agent("agt_1"), agent("agt_2")],
    )
    .await;
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            unit.create(Entity::Goal(Box::new(Goal {
                id: "goal_work".into(),
                title: "Synthetic goal".into(),
                description: String::new(),
                status: GoalStatus::Active,
                assignee: None,
                created_at: iso_from_epoch_ms(DUE),
                updated_at: None,
            })))?;
            Ok(())
        })
        .await
        .unwrap();
    put_retries(storage, vec![retry("tsk_r", DUE)]).await;
}

/// A replacement of the daemon's facts, and what can be selected after it.
struct Change {
    name: &'static str,
    policy: AdmissionPolicy,
    tick_after: bool,
    launch_after: bool,
}

fn changes() -> Vec<Change> {
    let change = |name, edit: fn(&mut AdmissionPolicy), tick_after, launch_after| {
        let mut policy = AdmissionPolicy::new();
        edit(&mut policy);
        Change {
            name,
            policy,
            tick_after,
            launch_after,
        }
    };
    vec![
        change("generation rollover", |_| {}, true, true),
        change(
            "pause policy",
            |p| {
                p.tick.paused_goals.insert("goal_work".into());
            },
            false,
            false,
        ),
        change(
            "controller",
            |p| p.tick.controller = Some("ctl_next".into()),
            true,
            true,
        ),
        change("dispatch off", |p| p.dispatch = false, false, true),
        change("launch denied", |p| p.explicit_launch = false, true, false),
        change("disk floor", |p| p.below_disk_floor = true, false, false),
    ]
}

/// A selection is spent on the admission it was made under. Replacing that,
/// for any reason, refuses it; the replacement's facts then decide what can be
/// selected again.
async fn a_replaced_admission_refuses_the_selection(storage: &dyn TickStore) {
    seed_admission(storage).await;
    let desk = admit(storage);
    let open = || AdmissionPolicy::new();
    for change in changes() {
        refresh(&desk, open()).await.unwrap();
        let tick = due_pair(&desk).await;
        let explicit = choose(&desk, launch("tsk_r"), DUE).await.expect("a launch");
        refresh(&desk, change.policy).await.unwrap();
        let before = claimable_state(storage).await;
        for selection in [tick, explicit] {
            let result = attempt(&desk, selection, "run_stale").await;
            assert!(stale(&result), "{}: {result:?}", change.name);
        }
        assert_eq!(claimable_state(storage).await, before, "{}", change.name);
        let tick = choose(&desk, Request::Tick, DUE).await;
        assert_eq!(tick.is_some(), change.tick_after, "{}", change.name);
        let explicit = choose(&desk, launch("tsk_r"), DUE).await;
        assert_eq!(explicit.is_some(), change.launch_after, "{}", change.name);
    }

    // The unchanged control: one grant, the first of the epoch and the budget.
    refresh(&desk, open()).await.unwrap();
    let (first, second) = (due_pair(&desk).await, due_pair(&desk).await);
    let ClaimAttempt::Claimed { task, lease, .. } = attempt(&desk, first, "run_once").await else {
        panic!("the unchanged control was not granted");
    };
    let Entity::Task(task) = task.entity else {
        panic!("expected task");
    };
    assert_eq!(
        (lease.epoch, task.attempts),
        (1, 2),
        "no refusal spent either"
    );
    refused(&desk, second, stale).await;
}

/// A selection belongs to one admission: neither another one over the same
/// store nor a retired one grants it.
async fn another_or_a_retired_admission_grants_nothing(storage: &dyn TickStore) {
    seed_admission(storage).await;
    let (desk, restarted) = (admit(storage), admit(storage));
    let before = claimable_state(storage).await;
    let carried = due_pair(&desk).await;
    refused(&restarted, carried, stale).await;

    let held = due_pair(&desk).await;
    desk.provider.retire().await.unwrap();
    refused(&desk, held, stale).await;
    assert!(choose(&desk, Request::Tick, DUE).await.is_none());
    assert_eq!(claimable_state(storage).await, before);
    let next = due_pair(&restarted).await;
    assert!(granted(&attempt(&restarted, next, "run_next").await));
}

async fn put_run_cap(storage: &dyn TickStore, value: &str) {
    let value = value.to_owned();
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let entry = Entity::Config(ConfigEntry {
                key: "run_cap".into(),
                value,
            });
            match unit.get(EntityKind::Config, "run_cap")? {
                Some(row) => unit.update(entry, row.revision)?,
                None => unit.create(entry)?,
            };
            Ok(())
        })
        .await
        .unwrap();
}

/// The writer counts the leases it finds against the project limit. The lease
/// here has no run, so it holds no local slot and no agent: the limit alone
/// refuses.
async fn capacity_is_recounted_by_the_writer(storage: &dyn TickStore) {
    seed_admission(storage).await;
    let desk = admit(storage);

    // The owner's stored cap, consumed after the selection.
    put_run_cap(storage, "1").await;
    let selection = due_pair(&desk).await;
    let lease = claim(storage, "tsk_busy", "agt_2", "run_other").await;
    refused(&desk, selection, stale).await;
    assert!(choose(&desk, Request::Tick, DUE).await.is_none());
    release(storage, lease).await;

    // The owner's stored cap, reduced after the selection.
    let selection = due_pair(&desk).await;
    put_run_cap(storage, "0").await;
    refused(&desk, selection, stale).await;

    // A cap that cannot be read is a storage error, not a refusal.
    put_run_cap(storage, "1").await;
    let selection = due_pair(&desk).await;
    put_run_cap(storage, "not a number").await;
    let before = claimable_state(storage).await;
    let clock = Arc::new(FixedClock::at(DUE));
    let error = desk
        .provider
        .claim(selection, caller(), "run_unread".into(), clock)
        .await
        .expect_err("an unreadable cap");
    assert!(matches!(error, StoreError::Unrepresentable), "{error:?}");
    let error = desk
        .provider
        .select(LegacyScheduler, 1, Request::Tick, DUE)
        .await
        .expect_err("an unreadable cap");
    assert!(
        matches!(
            error,
            StoredInputError::Read {
                list: "run_cap",
                source: StoreError::Unrepresentable
            }
        ),
        "{error:?}"
    );
    assert_eq!(claimable_state(storage).await, before);

    put_run_cap(storage, "1").await;
    let selection = due_pair(&desk).await;
    assert!(granted(&attempt(&desk, selection, "run_capped").await));
}

/// `count` tasks in progress and their agents, none of which a tick chooses.
async fn seed_holders(storage: &dyn TickStore, count: usize) {
    seed(
        storage,
        (0..count)
            .map(|n| task(&format!("tsk_held{n:02}"), InProgress))
            .collect(),
        (0..count)
            .map(|n| Agent {
                status: AgentStatus::Disabled,
                ..agent(&format!("agt_held{n:02}"))
            })
            .collect(),
    )
    .await;
}

/// The run of the `n`-th holder, preparing and running in turn, and its lease.
async fn hold(storage: &dyn TickStore, n: usize) -> Lease {
    let (task, agent) = (format!("tsk_held{n:02}"), format!("agt_held{n:02}"));
    let id = format!("run_held{n:02}");
    let status = [RunStatus::Preparing, RunStatus::Running][n % 2];
    put_runs(storage, vec![run(&id, &task, &agent, status)]).await;
    claim(storage, &task, &agent, &id).await
}

/// `limit` runs in progress refuse a claim, both of an earlier selection and of
/// a new one; one fewer grants it. The project's limit alone decides (T21-O1).
async fn claim_at_the_project_limit(storage: &dyn TickStore, limit: usize) {
    seed_admission(storage).await;
    seed_holders(storage, limit).await;
    for n in 0..limit - 1 {
        hold(storage, n).await;
    }
    let desk = admit(storage);
    let selection = due_pair(&desk).await;
    let last = hold(storage, limit - 1).await;
    refused(&desk, selection, stale).await;
    assert!(choose(&desk, Request::Tick, DUE).await.is_none());
    assert!(choose(&desk, launch("tsk_r"), DUE).await.is_none());

    release(storage, last).await;
    let selection = due_pair(&desk).await;
    let before = claimable_state(storage).await;
    assert!(granted(&attempt(&desk, selection, "run_last").await));
    // The comparison `refused` makes does see a grant.
    assert_ne!(claimable_state(storage).await, before);
}

async fn an_absent_project_limit_is_six(storage: &dyn TickStore) {
    claim_at_the_project_limit(storage, 6).await;
    let snapshot = storage.read(caller()).await.unwrap();
    let stored = snapshot.get(EntityKind::Config, "run_cap").await.unwrap();
    assert_eq!(stored, None, "no claim writes the default");
}

async fn a_stored_project_limit_of_six_is_six(storage: &dyn TickStore) {
    put_run_cap(storage, "6").await;
    claim_at_the_project_limit(storage, 6).await;
}

async fn a_stored_project_limit_of_two_is_not_raised_to_six(storage: &dyn TickStore) {
    put_run_cap(storage, "2").await;
    claim_at_the_project_limit(storage, 2).await;
}

async fn a_stored_project_limit_of_twelve_is_not_cut_to_six(storage: &dyn TickStore) {
    put_run_cap(storage, "12").await;
    claim_at_the_project_limit(storage, 12).await;
}

/// The seventh run: refused with nothing stored, granted once twelve is stored,
/// under the same admission, and refused again when the limit is lowered
/// between the selection and the claim.
async fn a_seventh_run_follows_the_stored_limit(storage: &dyn TickStore) {
    seed_admission(storage).await;
    seed_holders(storage, 6).await;
    for n in 0..6 {
        hold(storage, n).await;
    }
    let desk = admit(storage);
    assert!(choose(&desk, Request::Tick, DUE).await.is_none());
    assert!(choose(&desk, launch("tsk_r"), DUE).await.is_none());

    put_run_cap(storage, "12").await;
    let selection = due_pair(&desk).await;
    put_run_cap(storage, "6").await;
    refused(&desk, selection, stale).await;

    put_run_cap(storage, "12").await;
    let selection = due_pair(&desk).await;
    assert!(granted(&attempt(&desk, selection, "run_seventh").await));
    assert_eq!(claimable_state(storage).await.1.len(), 7);
}

/// With every local place taken a peer's agent is still chosen and claimed, on
/// a tick and on an explicit launch, and its run takes no place (T21-O1).
async fn the_limit_never_refuses_a_peers_agent(storage: &dyn TickStore) {
    seed(
        storage,
        vec![
            task("tsk_held", InProgress),
            task("tsk_1", Todo),
            task("tsk_2", Todo),
        ],
        vec![
            Agent {
                status: AgentStatus::Disabled,
                ..agent("agt_1_held")
            },
            agent("agt_2_local"),
            remote_agent("agt_3_peer"),
        ],
    )
    .await;
    put_runs(
        storage,
        vec![run(
            "run_held",
            "tsk_held",
            "agt_1_held",
            RunStatus::Running,
        )],
    )
    .await;
    let local = claim(storage, "tsk_held", "agt_1_held", "run_held").await;
    put_run_cap(storage, "1").await;
    let desk = admit(storage);
    let explicit = choose(&desk, launch("tsk_2"), DUE).await.expect("a pair");
    assert_eq!(chosen(&explicit), ("tsk_2", "agt_3_peer"));
    let selection = due_pair(&desk).await;
    assert_eq!(chosen(&selection), ("tsk_1", "agt_3_peer"));
    assert!(granted(&attempt(&desk, selection, "run_peer").await));
    // The local place is taken and the peer's agent is busy.
    assert!(choose(&desk, Request::Tick, DUE).await.is_none());

    release(storage, local).await;
    let selection = due_pair(&desk).await;
    assert_eq!(chosen(&selection), ("tsk_2", "agt_2_local"));
    assert!(granted(&attempt(&desk, selection, "run_local").await));
}

/// Each project's limit is its own: another project's zero holds nothing back.
async fn another_projects_limit_holds_nothing_back(storage: &dyn TickStore) {
    seed_admission(storage).await;
    let other = Caller {
        project: "other-project".into(),
        ..caller()
    };
    storage
        .transaction(other, Lane::Entities, |unit| {
            unit.create(Entity::Config(ConfigEntry {
                key: "run_cap".into(),
                value: "0".into(),
            }))?;
            Ok(())
        })
        .await
        .unwrap();
    let desk = admit(storage);
    let selection = due_pair(&desk).await;
    assert!(granted(&attempt(&desk, selection, "run_own").await));
}

/// A row deleted and made again under its id has the old revision. The claim
/// must still tell the two apart, for the task and for the agent.
async fn a_row_replaced_at_an_equal_revision_is_refused(storage: &dyn TickStore) {
    seed(storage, vec![task("tsk_w", Todo)], vec![agent("agt_1")]).await;
    let desk = admit(storage);
    for (kind, id) in [(EntityKind::Task, "tsk_w"), (EntityKind::Agent, "agt_1")] {
        let selection = due_pair(&desk).await;
        let (old, new) = storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let old = unit.get(kind, id)?.expect("row");
                unit.delete(kind, id, old.revision)?;
                let new = unit.create(old.entity.clone())?;
                Ok((old, new))
            })
            .await
            .unwrap();
        assert_eq!((&old.entity, old.revision), (&new.entity, new.revision));
        refused(&desk, selection, stale).await;
    }
    let selection = due_pair(&desk).await;
    assert!(granted(&attempt(&desk, selection, "run_w").await));
}

/// Start checks that no row of the chosen pair shows.
async fn the_writer_rechecks_the_goal_and_scopes_in_progress(storage: &dyn TickStore) {
    seed_admission(storage).await;
    set_scope(storage, "tsk_busy", "src/**").await;
    let desk = admit(storage);

    // Overlapping work goes in progress with no lease to show for it.
    let selection = due_pair(&desk).await;
    set_status(storage, "tsk_busy", InProgress).await;
    refused(&desk, selection, stale).await;
    set_status(storage, "tsk_busy", Review).await;

    // The goal the selection saw is gone. A later selection sees that and,
    // as in 1.0, a deleted goal holds nothing back.
    let selection = due_pair(&desk).await;
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            let row = unit.get(EntityKind::Goal, "goal_work")?.expect("goal");
            unit.delete(EntityKind::Goal, "goal_work", row.revision)
        })
        .await
        .unwrap();
    refused(&desk, selection, stale).await;
    let selection = due_pair(&desk).await;
    assert!(granted(&attempt(&desk, selection, "run_r").await));
}

/// Every row a claim of `tsk_r` could write, read one at a time:
/// [`claimable_state`] needs every task on one page. A refused run is named
/// `run_refused`, and either of the two agents could have held it.
async fn claim_rows(storage: &dyn TickStore) -> impl PartialEq + std::fmt::Debug {
    let snapshot = storage.read(caller()).await.unwrap();
    let mut rows = Vec::new();
    for (kind, id) in [
        (EntityKind::Task, "tsk_r"),
        (EntityKind::Agent, "agt_1"),
        (EntityKind::Agent, "agt_2"),
        (EntityKind::Run, "run_refused"),
    ] {
        rows.push(snapshot.get(kind, id).await.unwrap());
    }
    let runs = Filter::Runs {
        task: None,
        agent: None,
        finished_since: None,
    };
    let runs = ReadSnapshot::list(snapshot.as_ref(), &runs, &PageRequest::default())
        .await
        .unwrap();
    (
        rows,
        runs,
        snapshot.read_retry("tsk_r").await.unwrap(),
        snapshot.read_lease("tsk_r").await.unwrap(),
        snapshot.read_agent_lease("agt_1").await.unwrap(),
        snapshot.read_agent_lease("agt_2").await.unwrap(),
        snapshot.read_leases().await.unwrap(),
    )
}

/// The ids on each page of the tasks in progress, as the claiming writer pages
/// them for its scope check: the default request, followed to its end.
async fn pages_in_progress(storage: &dyn TickStore) -> Vec<Vec<String>> {
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            let filter = Filter::Tasks {
                status: Some(InProgress),
                goal: None,
            };
            let mut request = PageRequest::default();
            let mut pages = Vec::new();
            loop {
                let page = unit.list(&filter, &request)?;
                let ids = page.items.iter().map(|row| row.entity.id().to_owned());
                pages.push(ids.collect::<Vec<_>>());
                match page.next_cursor {
                    Some(cursor) => request.cursor = Some(cursor),
                    None => return Ok(pages),
                }
            }
        })
        .await
        .unwrap()
}

/// The writer pages the tasks in progress, so an overlapping one stored behind a
/// full page of disjoint ones must still refuse the claim. Nothing leases it:
/// the writer's scope check is all that stands in the way.
async fn an_overlapping_task_in_progress_beyond_the_first_page_refuses_the_claim(
    storage: &dyn TickStore,
) {
    let scoped = |id: &str, status, scope: &str| Task {
        scope: Some(vec![scope.into()]),
        ..task(id, status)
    };
    let chosen_task = Task {
        scope: Some(vec!["src/**".into()]),
        ..retrying("tsk_r")
    };
    let mut tasks = vec![chosen_task];
    // Equal in status and update time, so stored order pages them.
    let disjoint: Vec<String> = (0..100).map(|n| format!("tsk_docs_{n:03}")).collect();
    tasks.extend(disjoint.iter().map(|id| scoped(id, InProgress, "docs/**")));
    tasks.push(scoped("tsk_overlap", Review, "src/api/**"));
    seed(storage, tasks, vec![agent("agt_1"), agent("agt_2")]).await;
    put_retries(storage, vec![retry("tsk_r", DUE)]).await;
    let desk = admit(storage);
    // The default page size, so the selection does not read a task at a time.
    let pick = async || {
        desk.provider
            .select(LegacyScheduler, 100, Request::Tick, DUE)
            .await
            .unwrap()
            .expect("a pair")
    };

    let selection = pick().await;
    assert_eq!(chosen(&selection), ("tsk_r", "agt_1"));
    set_status(storage, "tsk_overlap", InProgress).await;
    assert_eq!(
        pages_in_progress(storage).await,
        [disjoint.clone(), vec!["tsk_overlap".to_owned()]],
        "the blocker is the only task behind the first page"
    );
    let before = claim_rows(storage).await;
    let result = attempt(&desk, selection, "run_refused").await;
    assert!(stale(&result), "{result:?}");
    assert_eq!(claim_rows(storage).await, before);

    // Only the blocker leaves; the hundred disjoint tasks stay in progress.
    set_status(storage, "tsk_overlap", Review).await;
    assert_eq!(pages_in_progress(storage).await, [disjoint]);
    let selection = pick().await;
    let ClaimAttempt::Claimed { lease, .. } = attempt(&desk, selection, "run_r").await else {
        panic!("nothing overlapping is in progress");
    };
    assert_eq!(lease.epoch, 1, "the refused claim used no epoch");
}

/// Parks one unit between its work and its commit.
struct Park {
    entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    go: Mutex<std::sync::mpsc::Receiver<()>>,
}

impl Park {
    /// The park, the news that its unit is in it and the way to let it go.
    fn new() -> (
        Arc<Self>,
        tokio::sync::oneshot::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (entered, parked) = tokio::sync::oneshot::channel();
        let (go, held) = std::sync::mpsc::channel();
        let park = Arc::new(Self {
            entered: Mutex::new(Some(entered)),
            go: Mutex::new(held),
        });
        (park, parked, go)
    }

    fn wait(&self) {
        let entered = self.entered.lock().unwrap().take().expect("one unit");
        entered.send(()).expect("the test is waiting");
        let go = self.go.lock().unwrap();
        go.recv_timeout(Duration::from_secs(20)).expect("released");
    }
}

/// A replacement or a retirement returns only after a claim already on the
/// writer has committed, also when the claim's caller has stopped waiting.
async fn replacement_during_a_claim(storage: &dyn TickStore, abandoned: bool, retire: bool) {
    seed_tied_retries(storage).await;
    let (park, parked, go) = Park::new();
    let writer = WriterProbe::new(storage, |work| {
        let park = Arc::clone(&park);
        Box::new(move |unit| {
            work(unit)?;
            park.wait();
            Ok(())
        })
    });
    let desk = admit(&writer);
    let selection = due_pair(&desk).await;
    let mut claiming = Box::pin(desk.provider.claim(
        selection,
        caller(),
        "run_parked".into(),
        Arc::new(FixedClock::at(DUE)),
    ));
    tokio::select! {
        result = &mut claiming => panic!("the claim did not park: {result:?}"),
        entered = parked => entered.unwrap(),
    }
    let claiming = (!abandoned).then_some(claiming);
    let mut replacing = Box::pin(async {
        if retire {
            desk.provider.retire().await
        } else {
            refresh(&desk, AdmissionPolicy::new()).await
        }
    });
    let early = tokio::time::timeout(Duration::from_millis(200), &mut replacing).await;
    assert!(early.is_err(), "replaced while a grant was uncommitted");
    go.send(()).unwrap();
    replacing.await.unwrap();
    let (_, leases, _) = claimable_state(storage).await;
    assert_eq!(leases.len(), 1, "the grant is committed first");
    if let Some(claiming) = claiming {
        assert!(granted(&claiming.await.unwrap()));
    }
}

async fn a_replacement_waits_for_a_claim_on_the_writer(storage: &dyn TickStore) {
    replacement_during_a_claim(storage, false, false).await;
}

async fn a_replacement_waits_for_an_abandoned_claim(storage: &dyn TickStore) {
    replacement_during_a_claim(storage, true, false).await;
}

async fn a_retirement_waits_for_a_claim_on_the_writer(storage: &dyn TickStore) {
    replacement_during_a_claim(storage, false, true).await;
}

/// Bounds one stage of a claim held open, so that a stage which cannot finish
/// fails by its name.
async fn stage<T>(name: &str, work: impl Future<Output = T>) -> T {
    let limit = Duration::from_secs(20);
    tokio::time::timeout(limit, work)
        .await
        .unwrap_or_else(|_| panic!("{name} did not finish within {limit:?}"))
}

/// A store whose request writes wait, outside the writer, until released.
struct Delayed<'a> {
    inner: &'a dyn TickStore,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[async_trait]
impl TickStore for Delayed<'_> {
    async fn tick_snapshot(&self, caller: Caller) -> Result<Box<dyn TickSnapshot>, StoreError> {
        self.inner.tick_snapshot(caller).await
    }
}

#[async_trait]
impl Storage for Delayed<'_> {
    async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>, StoreError> {
        self.inner.read(caller).await
    }

    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> Result<(), StoreError> {
        self.entered.notify_one();
        self.release.notified().await;
        self.inner.write(caller, lane, work).await
    }

    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn orch_core::store::CommitEvidence>,
    ) -> Result<(), StoreError> {
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}

/// The admission is asked about on the writer: a claim that entered the store
/// before a replacement or a retirement, and reaches the writer after it
/// returned, is stale.
async fn a_claim_reaching_the_writer_too_late(storage: &dyn TickStore, retire: bool) {
    seed_tied_retries(storage).await;
    let delayed = Delayed {
        inner: storage,
        entered: Default::default(),
        release: Default::default(),
    };
    let desk = admit(&delayed);
    let selection = due_pair(&desk).await;
    let before = claimable_state(storage).await;
    let mut claiming = Box::pin(desk.provider.claim(
        selection,
        caller(),
        "run_late".into(),
        Arc::new(FixedClock::at(DUE)),
    ));
    stage("the claim reaching its write", async {
        tokio::select! {
            result = &mut claiming => panic!("the claim did not wait: {result:?}"),
            () = delayed.entered.notified() => {}
        }
    })
    .await;
    // A fence queued behind the parked write would never take its turn.
    if retire {
        stage("the retirement's fence", desk.provider.retire())
            .await
            .unwrap();
    } else {
        stage(
            "the replacement's fence",
            refresh(&desk, AdmissionPolicy::new()),
        )
        .await
        .unwrap();
    }
    delayed.release.notify_one();
    let result = stage("the released claim", claiming).await.unwrap();
    assert!(stale(&result), "{result:?}");
    assert_eq!(claimable_state(storage).await, before);
}

async fn a_claim_reaching_the_writer_after_a_replacement_is_stale(storage: &dyn TickStore) {
    a_claim_reaching_the_writer_too_late(storage, false).await;
}

async fn a_claim_reaching_the_writer_after_a_retirement_is_stale(storage: &dyn TickStore) {
    a_claim_reaching_the_writer_too_late(storage, true).await;
}

/// A store whose daemon writes fail: a replacement cannot be fenced.
struct Unfenced<'a>(&'a dyn TickStore);

#[async_trait]
impl TickStore for Unfenced<'_> {
    async fn tick_snapshot(&self, caller: Caller) -> Result<Box<dyn TickSnapshot>, StoreError> {
        self.0.tick_snapshot(caller).await
    }
}

#[async_trait]
impl Storage for Unfenced<'_> {
    async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>, StoreError> {
        self.0.read(caller).await
    }

    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> Result<(), StoreError> {
        self.0.write(caller, lane, work).await
    }

    async fn write_daemon_owned(
        &self,
        _: Caller,
        _: Lane,
        _: WriteWork,
        _: Arc<dyn orch_core::store::CommitEvidence>,
    ) -> Result<(), StoreError> {
        Err(orch_core::Error::other(LATE_FAILURE).into())
    }
}

/// A replacement that cannot be fenced leaves nothing admitted.
async fn an_unfenced_replacement_leaves_admission_closed(storage: &dyn TickStore) {
    seed_tied_retries(storage).await;
    let unfenced = Unfenced(storage);
    let desk = admit(&unfenced);
    let selection = due_pair(&desk).await;
    let error = refresh(&desk, AdmissionPolicy::new())
        .await
        .expect_err("not fenced");
    assert!(error.to_string().contains(LATE_FAILURE), "{error}");
    let before = claimable_state(storage).await;
    let result = attempt(&desk, selection, "run_closed").await;
    assert!(stale(&result), "{result:?}");
    assert!(choose(&desk, Request::Tick, DUE).await.is_none());
    assert_eq!(claimable_state(storage).await, before);
}

/// How one daemon-owned write of a [`Fences`] store goes.
enum Fence {
    /// Refused before its work runs.
    Refused,
    /// Its work runs, then its unit fails and is rolled back.
    RolledBack,
    /// The store's own, once the test opens it.
    Held(tokio::sync::oneshot::Receiver<()>),
    /// Its work runs, then parks its unit before commit.
    Parked(Arc<Park>),
}

/// A store whose daemon-owned writes, which are an admission's fences, go as
/// scripted in the order they are asked for, and past the script as the
/// store's own.
struct Fences<'a> {
    inner: &'a dyn TickStore,
    script: Mutex<VecDeque<Fence>>,
}

impl<'a> Fences<'a> {
    fn new(inner: &'a dyn TickStore) -> Self {
        let script = Mutex::default();
        Self { inner, script }
    }

    fn next(&self, fence: Fence) {
        self.script.lock().unwrap().push_back(fence);
    }

    /// Hold the next unscripted fence until the returned sender opens it.
    fn hold(&self) -> tokio::sync::oneshot::Sender<()> {
        let (open, held) = tokio::sync::oneshot::channel();
        self.next(Fence::Held(held));
        open
    }
}

#[async_trait]
impl TickStore for Fences<'_> {
    async fn tick_snapshot(&self, caller: Caller) -> Result<Box<dyn TickSnapshot>, StoreError> {
        self.inner.tick_snapshot(caller).await
    }
}

#[async_trait]
impl Storage for Fences<'_> {
    async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>, StoreError> {
        self.inner.read(caller).await
    }

    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> Result<(), StoreError> {
        self.inner.write(caller, lane, work).await
    }

    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn orch_core::store::CommitEvidence>,
    ) -> Result<(), StoreError> {
        let fence = self.script.lock().unwrap().pop_front();
        let work: WriteWork = match fence {
            None => work,
            Some(Fence::Refused) => return Err(orch_core::Error::other(LATE_FAILURE).into()),
            Some(Fence::RolledBack) => Box::new(move |unit| {
                work(unit)?;
                Err(orch_core::Error::other(LATE_FAILURE).into())
            }),
            Some(Fence::Held(open)) => {
                open.await.expect("the test opens the fence");
                work
            }
            Some(Fence::Parked(park)) => Box::new(move |unit| {
                work(unit)?;
                park.wait();
                Ok(())
            }),
        };
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}

/// Whether the admission gives a tick pair and an explicit launch pair.
async fn selectable(desk: &Desk<'_>) -> (bool, bool) {
    let tick = choose(desk, Request::Tick, DUE).await.is_some();
    let launch = choose(desk, launch("tsk_b"), DUE).await.is_some();
    (tick, launch)
}

/// Facts that admit a tick and no explicit launch.
fn ticks_alone() -> AdmissionPolicy {
    let mut policy = AdmissionPolicy::new();
    policy.explicit_launch = false;
    policy
}

/// Facts that admit an explicit launch and no tick.
fn launches_alone() -> AdmissionPolicy {
    let mut policy = AdmissionPolicy::new();
    policy.dispatch = false;
    policy
}

/// The unchanged control: a fenced replacement admits again and grants once.
async fn a_fenced_replacement_grants_once(desk: &Desk<'_>) {
    refresh(desk, AdmissionPolicy::new()).await.unwrap();
    let (first, second) = (due_pair(desk).await, due_pair(desk).await);
    let ClaimAttempt::Claimed { lease, .. } = attempt(desk, first, "run_fenced").await else {
        panic!("the fenced replacement did not grant");
    };
    assert_eq!(lease.epoch, 1, "no refusal spent one");
    refused(desk, second, stale).await;
}

/// The fence's work runs and its unit does not commit: its facts stay out.
async fn a_rolled_back_fence_admits_nothing(storage: &dyn TickStore) {
    seed_tied_retries(storage).await;
    let fences = Fences::new(storage);
    let desk = admit(&fences);
    let selection = due_pair(&desk).await;
    fences.next(Fence::RolledBack);
    let error = refresh(&desk, AdmissionPolicy::new())
        .await
        .expect_err("not fenced");
    assert!(error.to_string().contains(LATE_FAILURE), "{error}");
    let before = claimable_state(storage).await;
    assert_eq!(selectable(&desk).await, (false, false), "rolled back");
    refused(&desk, selection, stale).await;
    assert_eq!(claimable_state(storage).await, before);
    a_fenced_replacement_grants_once(&desk).await;
}

/// Of two overlapping replacements the newer one's facts are admitted, after
/// its own fence has succeeded and not under the older one's, whichever of the
/// two settles first.
async fn a_replacement_is_admitted_by_its_own_fence(storage: &dyn TickStore) {
    seed_tied_retries(storage).await;
    let fences = Fences::new(storage);
    let desk = admit(&fences);

    let (open_older, open_newer) = (fences.hold(), fences.hold());
    let mut older = Box::pin(refresh(&desk, ticks_alone()));
    let mut newer = Box::pin(refresh(&desk, launches_alone()));
    assert!(futures::poll!(older.as_mut()).is_pending());
    assert!(futures::poll!(newer.as_mut()).is_pending());
    open_older.send(()).unwrap();
    older.await.unwrap();
    assert_eq!(selectable(&desk).await, (false, false), "not yet fenced");
    open_newer.send(()).unwrap();
    newer.await.unwrap();
    assert_eq!(selectable(&desk).await, (false, true));

    let open_older = fences.hold();
    let mut older = Box::pin(refresh(&desk, launches_alone()));
    assert!(futures::poll!(older.as_mut()).is_pending());
    refresh(&desk, ticks_alone()).await.unwrap();
    assert_eq!(selectable(&desk).await, (true, false));
    open_older.send(()).unwrap();
    older.await.unwrap();
    assert_eq!(selectable(&desk).await, (true, false), "superseded");
    a_fenced_replacement_grants_once(&desk).await;
}

/// The newer replacement cannot be fenced. The older one's fence, settling
/// afterwards, admits neither.
async fn a_failed_newer_replacement_leaves_admission_closed(storage: &dyn TickStore) {
    seed_tied_retries(storage).await;
    let fences = Fences::new(storage);
    let desk = admit(&fences);
    let selection = due_pair(&desk).await;
    let open_older = fences.hold();
    fences.next(Fence::Refused);
    let mut older = Box::pin(refresh(&desk, ticks_alone()));
    assert!(futures::poll!(older.as_mut()).is_pending());
    refresh(&desk, launches_alone())
        .await
        .expect_err("not fenced");
    open_older.send(()).unwrap();
    older.await.unwrap();
    let before = claimable_state(storage).await;
    assert_eq!(selectable(&desk).await, (false, false), "neither");
    refused(&desk, selection, stale).await;
    assert_eq!(claimable_state(storage).await, before);
    a_fenced_replacement_grants_once(&desk).await;
}

/// The caller goes while its fence is on the writer. The fence still commits,
/// and nobody is left to have seen it succeed: nothing is admitted.
async fn an_abandoned_replacement_admits_nothing(storage: &dyn TickStore) {
    seed_tied_retries(storage).await;
    let fences = Fences::new(storage);
    let desk = admit(&fences);
    let selection = due_pair(&desk).await;
    let (park, parked, go) = Park::new();
    fences.next(Fence::Parked(park));
    let mut replacing = Box::pin(refresh(&desk, AdmissionPolicy::new()));
    tokio::select! {
        result = &mut replacing => panic!("the fence did not park: {result:?}"),
        entered = parked => entered.unwrap(),
    }
    drop(replacing);
    go.send(()).unwrap();
    // A later unit of the fence's lane runs after the fence has settled.
    storage
        .transaction(caller(), Lane::Claims, |_| Ok(()))
        .await
        .unwrap();
    let before = claimable_state(storage).await;
    assert_eq!(selectable(&desk).await, (false, false), "abandoned");
    refused(&desk, selection, stale).await;
    assert_eq!(claimable_state(storage).await, before);
    a_fenced_replacement_grants_once(&desk).await;
}

/// A retired admission selects and grants nothing; a new one over the store,
/// which a new store generation gets, grants once.
async fn stays_retired(desk: &Desk<'_>, held: Selection<LegacyScheduler>) {
    let storage = desk.store;
    let before = claimable_state(storage).await;
    assert_eq!(selectable(desk).await, (false, false), "reopened");
    refused(desk, held, stale).await;
    assert_eq!(claimable_state(storage).await, before);
    let next = admit(storage);
    let selection = due_pair(&next).await;
    assert!(granted(&attempt(&next, selection, "run_next").await));
}

/// A policy refresh that arrives after retirement.
async fn a_refresh_after_retirement_does_not_reopen_it(storage: &dyn TickStore) {
    seed_tied_retries(storage).await;
    let desk = admit(storage);
    let held = due_pair(&desk).await;
    desk.provider.retire().await.unwrap();
    refresh(&desk, AdmissionPolicy::new()).await.unwrap();
    stays_retired(&desk, held).await;
}

/// A policy refresh that arrives while retirement waits for the writer, with a
/// fence of its own that succeeds or one that does not.
async fn a_refresh_during_retirement(storage: &dyn TickStore, fenced: bool) {
    seed_tied_retries(storage).await;
    let fences = Fences::new(storage);
    let desk = admit(&fences);
    let held = due_pair(&desk).await;
    let open_retirement = fences.hold();
    if !fenced {
        fences.next(Fence::Refused);
    }
    let mut retiring = Box::pin(desk.provider.retire());
    assert!(futures::poll!(retiring.as_mut()).is_pending());
    let refreshed = refresh(&desk, AdmissionPolicy::new()).await;
    assert_eq!(refreshed.is_ok(), fenced, "{refreshed:?}");
    open_retirement.send(()).unwrap();
    retiring.await.unwrap();
    stays_retired(&desk, held).await;
}

async fn a_refresh_during_retirement_does_not_reopen_it(storage: &dyn TickStore) {
    a_refresh_during_retirement(storage, true).await;
}

async fn retirement_publishes_no_unfenced_refresh(storage: &dyn TickStore) {
    a_refresh_during_retirement(storage, false).await;
}

// ── One bound authority and the stored pauses (#1057) ──────────────────────

type Bound<'a> = Provider<&'a dyn TickStore>;

fn bound(storage: &dyn TickStore) -> Bound<'_> {
    Provider::bind(storage, caller(), AdmissionPolicy::new()).expect("an owner")
}

async fn bound_choice(
    provider: &Bound<'_>,
    request: Request,
) -> Option<Selection<LegacyScheduler>> {
    provider
        .select(LegacyScheduler, 1, request, DUE)
        .await
        .unwrap()
}

async fn bound_pair(provider: &Bound<'_>) -> Selection<LegacyScheduler> {
    bound_choice(provider, Request::Tick).await.expect("a pair")
}

async fn spend(
    provider: &Bound<'_>,
    selection: Selection<LegacyScheduler>,
    caller: Caller,
    run: &str,
) -> ClaimAttempt {
    let clock = Arc::new(FixedClock::at(DUE));
    provider
        .claim(selection, caller, run.into(), clock)
        .await
        .unwrap()
}

/// Callers that differ from [`caller`] in one way each.
fn strangers() -> [Caller; 4] {
    let other = |principal| Caller {
        principal,
        ..caller()
    };
    [
        Caller {
            project: "other-project".into(),
            ..caller()
        },
        other(Principal::Owner {
            identity: "other-owner".into(),
        }),
        other(Principal::Worker {
            identity: "test".into(),
        }),
        other(Principal::Task {
            identity: "test".into(),
            task: "tsk_r".into(),
            run: "run_synthetic".into(),
            lineage: "synthetic".into(),
            epoch: 1,
        }),
    ]
}

/// Neither binding nor a refresh takes another authority, and a refused one
/// leaves the facts and the generation alone.
async fn a_provider_stays_with_its_owner_and_project(storage: &dyn TickStore) {
    seed_admission(storage).await;
    let provider = bound(storage);
    let held = bound_pair(&provider).await;
    let before = claimable_state(storage).await;
    let mut shut = AdmissionPolicy::new();
    shut.dispatch = false;
    shut.explicit_launch = false;

    for stranger in strangers() {
        if !matches!(stranger.principal, Principal::Owner { .. }) {
            let other = Provider::bind(storage, stranger.clone(), AdmissionPolicy::new());
            assert!(other.is_none(), "{stranger:?}");
        }
        let refresh = provider.refresh(&stranger, shut.clone()).await.unwrap();
        assert_eq!(refresh, Refresh::Unauthorized, "{stranger:?}");
        // Still selectable under the old facts, and not claimable by them.
        let selection = bound_pair(&provider).await;
        let claim = spend(&provider, selection, stranger, "run_stranger").await;
        assert!(unauthorized(&claim), "{claim:?}");
    }
    assert_eq!(claimable_state(storage).await, before);

    let claim = spend(&provider, held, caller(), "run_held").await;
    assert!(granted(&claim), "{claim:?}");
}

/// A refresh, another provider over the store and a retirement each end what
/// was selected before. The one grant after them has one typed loser and moves
/// no agent.
async fn a_provider_grants_only_its_current_generation(storage: &dyn TickStore) {
    seed_admission(storage).await;
    let provider = bound(storage);
    let before = claimable_state(storage).await;

    // Equal facts are still a new generation.
    let held = bound_pair(&provider).await;
    let refresh = provider.refresh(&caller(), AdmissionPolicy::new()).await;
    assert_eq!(refresh.unwrap(), Refresh::Fenced);
    let claim = spend(&provider, held, caller(), "run_old").await;
    assert!(stale(&claim), "{claim:?}");

    // A lowered project limit reaches the old selection and the next one, with
    // no refresh.
    let held = bound_pair(&provider).await;
    put_run_cap(storage, "0").await;
    let claim = spend(&provider, held, caller(), "run_over").await;
    assert!(stale(&claim), "{claim:?}");
    assert!(bound_choice(&provider, Request::Tick).await.is_none());
    put_run_cap(storage, "5").await;

    // Another provider over the same store, as after a restart.
    let held = bound_pair(&provider).await;
    let restarted = bound(storage);
    let claim = spend(&restarted, held, caller(), "run_carried").await;
    assert!(stale(&claim), "{claim:?}");

    let held = bound_pair(&provider).await;
    provider.retire().await.unwrap();
    let claim = spend(&provider, held, caller(), "run_retired").await;
    assert!(stale(&claim), "{claim:?}");
    assert!(bound_choice(&provider, Request::Tick).await.is_none());
    assert_eq!(claimable_state(storage).await, before);

    let (first, second) = (bound_pair(&restarted).await, bound_pair(&restarted).await);
    let claim = spend(&restarted, first, caller(), "run_next").await;
    assert!(granted(&claim), "{claim:?}");
    let claim = spend(&restarted, second, caller(), "run_lost").await;
    assert!(stale(&claim), "{claim:?}");
    let after = claimable_state(storage).await;
    assert_eq!(agent_rows(&after.0), agent_rows(&before.0));
}

/// Goals paused in the store are passed over at selection, though the daemon's
/// facts name none of them, so the work behind them is still chosen. Two paused
/// goals span two pages of one. The goal made last comes first in the goal
/// order, so the pages do not follow the stored positions. The same list cut
/// short gives no selection.
async fn stored_pauses_do_not_hold_back_the_next_task(storage: &dyn TickStore) {
    seed_admission(storage).await;
    let mut also = task("tsk_also", Todo);
    also.goal_id = Some("goal_also".into());
    seed(storage, vec![also, task("tsk_free", Todo)], Vec::new()).await;
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            unit.create(Entity::Goal(Box::new(Goal {
                id: "goal_also".into(),
                title: "Synthetic goal".into(),
                description: String::new(),
                status: GoalStatus::Paused,
                assignee: None,
                created_at: iso_from_epoch_ms(DUE),
                updated_at: Some(iso_from_epoch_ms(DUE)),
            })))?;
            let row = unit.get(EntityKind::Goal, "goal_work")?.expect("goal");
            let Entity::Goal(mut goal) = row.entity else {
                panic!("expected goal");
            };
            goal.status = GoalStatus::Paused;
            unit.update(Entity::Goal(goal), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();
    let provider = bound(storage);

    for paused in ["tsk_r", "tsk_also"] {
        let choice = bound_choice(&provider, launch(paused)).await;
        assert!(choice.is_none(), "{paused}");
    }
    let cut = MalformedRetries(storage);
    let refused = admit(&cut)
        .provider
        .select(LegacyScheduler, 1, Request::Tick, DUE)
        .await;
    let Err(StoredInputError::Incomplete { list, defect }) = refused else {
        panic!("a short list of paused goals gave a selection");
    };
    assert_eq!(
        (list, defect),
        ("goals", Defect::Count { total: 2, read: 1 })
    );
    let selection = bound_pair(&provider).await;
    assert_eq!(selection.pair().task_id, "tsk_free");
    let claim = spend(&provider, selection, caller(), "run_free").await;
    assert!(granted(&claim), "{claim:?}");
}

/// A selection another provider made arrives with the caller it was made for.
/// The receiving provider holds that caller to its own binding, so another
/// project's or owner's takes no turn on its writer. Under the same owner and
/// project the carried selection is stale, and the provider's own is granted.
async fn a_foreign_selection_takes_no_turn_on_the_receiving_writer(storage: &dyn TickStore) {
    seed_admission(storage).await;
    let provider = bound(storage);
    let writes = AtomicUsize::new(0);
    let counted = WriterProbe::new(storage, |work| {
        writes.fetch_add(1, Ordering::SeqCst);
        work
    });
    let before = claimable_state(storage).await;

    let [other_project, other_owner, ..] = strangers();
    for other in [other_project, other_owner] {
        let receiver = Provider::bind(
            &counted as &dyn TickStore,
            other.clone(),
            AdmissionPolicy::new(),
        )
        .expect("an owner");
        // The selection's own caller, and then the receiver's.
        for presented in [caller(), other.clone()] {
            let held = bound_pair(&provider).await;
            let claim = spend(&receiver, held, presented, "run_foreign").await;
            assert!(unauthorized(&claim), "{other:?}: {claim:?}");
        }
        assert_eq!(writes.load(Ordering::SeqCst), 0, "{other:?}");
    }
    assert_eq!(claimable_state(storage).await, before);

    let receiver = bound(&counted);
    let held = bound_pair(&provider).await;
    let claim = spend(&receiver, held, caller(), "run_carried").await;
    assert!(stale(&claim), "{claim:?}");
    assert_eq!(writes.load(Ordering::SeqCst), 1);
    assert_eq!(claimable_state(storage).await, before);

    let own = bound_pair(&receiver).await;
    let claim = spend(&receiver, own, caller(), "run_own").await;
    assert!(granted(&claim), "{claim:?}");
    assert_eq!(writes.load(Ordering::SeqCst), 2);
}

// ── One pass planned without claiming (#1057) ──────────────────────────────

/// Nothing to pass over.
static NOTHING: BTreeSet<String> = BTreeSet::new();

/// What a pass of `origin` samples when it knows of no controller, no full disk
/// and nothing to pass over.
fn pass_of(origin: Origin) -> Pass<'static> {
    Pass {
        origin,
        controller: None,
        below_disk_floor: false,
        skip_tasks: &NOTHING,
        skip_agents: &NOTHING,
    }
}

const ORIGINS: [Origin; 3] = [Origin::Automatic, Origin::Owner, Origin::Batch(7)];

fn names<const N: usize>(ids: [&str; N]) -> BTreeSet<String> {
    ids.map(String::from).into()
}

/// The open policy with one fact changed.
fn open_but(edit: fn(&mut AdmissionPolicy)) -> AdmissionPolicy {
    let mut policy = AdmissionPolicy::new();
    edit(&mut policy);
    policy
}

async fn plan(desk: &Desk<'_>, request: Request, pass: &Pass<'_>) -> Planned {
    desk.provider
        .plan(LegacyScheduler, 1, request, pass, DUE)
        .await
        .expect("the stored inputs are complete")
}

/// The decision of a plan that was admitted.
async fn decided(desk: &Desk<'_>, request: Request, pass: &Pass<'_>) -> Decision {
    match plan(desk, request, pass).await {
        Planned::Decided(decision) => decision,
        Planned::NotAdmitted => panic!("the plan was not admitted"),
    }
}

/// The saved switch holds back the daemon's own loop and nobody else.
async fn the_switch_holds_back_only_the_automatic_origin(storage: &dyn TickStore) {
    seed(storage, vec![task("tsk_1", Todo)], vec![agent("agt_1")]).await;
    let desk = admit_as(storage, caller(), open_but(|p| p.dispatch = false));
    for request in [Request::Tick, launch("tsk_1")] {
        let automatic = plan(&desk, request.clone(), &pass_of(Origin::Automatic)).await;
        assert_eq!(automatic, Planned::NotAdmitted, "{request:?}");
        for origin in [Origin::Owner, Origin::Batch(7)] {
            let decision = decided(&desk, request.clone(), &pass_of(origin)).await;
            assert_eq!(
                pairs(&decision),
                [("tsk_1", "agt_1")],
                "{origin:?} {request:?}"
            );
        }
    }

    // The control: with the switch on the automatic loop plans the same pair.
    refresh(&desk, AdmissionPolicy::new())
        .await
        .expect("a refresh");
    for request in [Request::Tick, launch("tsk_1")] {
        let decision = decided(&desk, request, &pass_of(Origin::Automatic)).await;
        assert_eq!(pairs(&decision), [("tsk_1", "agt_1")]);
    }

    // The launch fact still holds back a launch, and no tick.
    refresh(&desk, open_but(|p| p.explicit_launch = false))
        .await
        .expect("a refresh");
    for origin in ORIGINS {
        let launched = plan(&desk, launch("tsk_1"), &pass_of(origin)).await;
        assert_eq!(launched, Planned::NotAdmitted, "{origin:?}");
        let ticked = decided(&desk, Request::Tick, &pass_of(origin)).await;
        assert_eq!(pairs(&ticked), [("tsk_1", "agt_1")], "{origin:?}");
    }
}

/// Either the pass's sample or the admitted fact refuses every origin.
async fn a_full_disk_holds_back_every_origin(storage: &dyn TickStore) {
    seed(storage, vec![task("tsk_1", Todo)], vec![agent("agt_1")]).await;
    let desk = admit(storage);
    let full = admit_as(storage, caller(), open_but(|p| p.below_disk_floor = true));
    for origin in ORIGINS {
        for request in [Request::Tick, launch("tsk_1")] {
            let sampled = Pass {
                below_disk_floor: true,
                ..pass_of(origin)
            };
            let refused = plan(&desk, request.clone(), &sampled).await;
            assert_eq!(refused, Planned::NotAdmitted, "{origin:?} {request:?}");
            // A healthy sample does not override what was admitted.
            let refused = plan(&full, request.clone(), &pass_of(origin)).await;
            assert_eq!(refused, Planned::NotAdmitted, "{origin:?} {request:?}");
            let healthy = decided(&desk, request, &pass_of(origin)).await;
            assert_eq!(pairs(&healthy), [("tsk_1", "agt_1")], "{origin:?}");
        }
    }
}

/// A passed-over task gives up its pair and takes no run slot with it.
async fn a_skipped_task_leaves_its_agent_and_its_slot_to_the_next(storage: &dyn TickStore) {
    seed(
        storage,
        vec![task("tsk_a", Todo), task("tsk_b", Todo)],
        vec![agent("agt_x")],
    )
    .await;
    put_run_cap(storage, "1").await;
    let desk = admit(storage);
    let all = decided(&desk, Request::Tick, &pass_of(Origin::Automatic)).await;
    assert_eq!(pairs(&all), [("tsk_a", "agt_x")]);

    let skip = names(["tsk_a"]);
    let skipping = Pass {
        skip_tasks: &skip,
        ..pass_of(Origin::Automatic)
    };
    let next = decided(&desk, Request::Tick, &skipping).await;
    assert_eq!(pairs(&next), [("tsk_b", "agt_x")]);
    let launched = decided(&desk, launch("tsk_a"), &skipping).await;
    assert_eq!(launched, Decision::default());
}

async fn a_skipped_prerequisite_still_holds_its_dependent(storage: &dyn TickStore) {
    seed(
        storage,
        vec![
            task("tsk_a", Todo),
            Task {
                depends_on: vec!["tsk_a".into()],
                ..task("tsk_b", Todo)
            },
            task("tsk_c", Todo),
        ],
        vec![agent("agt_1"), agent("agt_2")],
    )
    .await;
    let desk = admit(storage);
    let all = decided(&desk, Request::Tick, &pass_of(Origin::Automatic)).await;
    assert_eq!(pairs(&all), [("tsk_a", "agt_1"), ("tsk_c", "agt_2")]);

    let skip = names(["tsk_a"]);
    let skipping = Pass {
        skip_tasks: &skip,
        ..pass_of(Origin::Automatic)
    };
    let rest = decided(&desk, Request::Tick, &skipping).await;
    assert_eq!(pairs(&rest), [("tsk_c", "agt_1")]);
}

async fn a_skipped_task_holds_no_scope(storage: &dyn TickStore) {
    let scoped = |id: &str, scope: &str| Task {
        scope: Some(vec![scope.into()]),
        ..task(id, Todo)
    };
    seed(
        storage,
        vec![
            scoped("tsk_a", "synthetic/src/**"),
            scoped("tsk_b", "synthetic/src/api/**"),
        ],
        vec![agent("agt_1"), agent("agt_2")],
    )
    .await;
    let desk = admit(storage);
    let all = decided(&desk, Request::Tick, &pass_of(Origin::Automatic)).await;
    assert_eq!(pairs(&all), [("tsk_a", "agt_1")]);
    assert_eq!(
        all.held,
        [Held {
            task_id: "tsk_b".into(),
            reason: HoldReason::ScopeOverlap {
                blocker: "tsk_a".into()
            }
        }]
    );

    let skip = names(["tsk_a"]);
    let skipping = Pass {
        skip_tasks: &skip,
        ..pass_of(Origin::Automatic)
    };
    let rest = decided(&desk, Request::Tick, &skipping).await;
    assert_eq!(pairs(&rest), [("tsk_b", "agt_1")]);
    assert!(rest.held.is_empty(), "{rest:?}");
}

/// A passed-over agent is given nothing, a task that names it waits, and the
/// lease it holds is still read as its own.
async fn a_skipped_agent_is_given_nothing_and_still_names_its_lease(storage: &dyn TickStore) {
    seed(
        storage,
        vec![
            task("tsk_held", InProgress),
            Task {
                priority: 1,
                assignee: Some("agt_1".into()),
                ..task("tsk_pinned", Todo)
            },
            task("tsk_free", Todo),
        ],
        vec![agent("agt_0"), agent("agt_1"), agent("agt_2")],
    )
    .await;
    put_runs(
        storage,
        vec![run("run_held", "tsk_held", "agt_0", RunStatus::Running)],
    )
    .await;
    claim(storage, "tsk_held", "agt_0", "run_held").await;
    let desk = admit(storage);
    let all = decided(&desk, Request::Tick, &pass_of(Origin::Automatic)).await;
    assert_eq!(
        pairs(&all),
        [("tsk_pinned", "agt_1"), ("tsk_free", "agt_2")]
    );

    let skip = names(["agt_0", "agt_1"]);
    let skipping = Pass {
        skip_agents: &skip,
        ..pass_of(Origin::Automatic)
    };
    let rest = decided(&desk, Request::Tick, &skipping).await;
    assert_eq!(pairs(&rest), [("tsk_free", "agt_2")]);
}

/// The controller of the pass decides which inbound mirrors may start, not the
/// one the admitted facts were bound with.
async fn a_mirror_is_planned_only_for_the_controller_of_the_pass(storage: &dyn TickStore) {
    let mirror = Task {
        labels: vec!["remote-ctl:ctl-1".into()],
        ..task("tsk_mirror", Todo)
    };
    seed(storage, vec![mirror], vec![agent("agt_1")]).await;
    let bound_with = open_but(|p| p.tick.controller = Some("ctl-1".into()));
    for policy in [bound_with, AdmissionPolicy::new()] {
        let desk = admit_as(storage, caller(), policy);
        for (live, planned) in [(None, false), (Some("ctl-2"), false), (Some("ctl-1"), true)] {
            let sampled = Pass {
                controller: live.map(String::from),
                ..pass_of(Origin::Owner)
            };
            let decision = decided(&desk, Request::Tick, &sampled).await;
            let expected: &[(&str, &str)] = if planned {
                &[("tsk_mirror", "agt_1")]
            } else {
                &[]
            };
            assert_eq!(pairs(&decision), expected, "{live:?}");
        }
    }
}

async fn a_plan_keeps_every_pair_and_every_hold(storage: &dyn TickStore) {
    let spent = Task {
        attempts: 3,
        max_attempts: 3,
        ..task("tsk_spent", Retrying)
    };
    seed(
        storage,
        vec![spent, task("tsk_1", Todo), task("tsk_2", Todo)],
        vec![agent("agt_1"), agent("agt_2")],
    )
    .await;
    put_retries(storage, vec![retry("tsk_spent", DUE)]).await;
    let desk = admit(storage);
    let decision = decided(&desk, Request::Tick, &pass_of(Origin::Automatic)).await;
    assert_eq!(pairs(&decision), [("tsk_1", "agt_1"), ("tsk_2", "agt_2")]);
    assert_eq!(
        decision.held,
        [Held {
            task_id: "tsk_spent".into(),
            reason: HoldReason::FinalFailureUnrecorded
        }]
    );
}

async fn a_retired_or_unowned_provider_plans_nothing(storage: &dyn TickStore) {
    seed(storage, vec![task("tsk_1", Todo)], vec![agent("agt_1")]).await;
    let desk = admit(storage);
    let before = decided(&desk, Request::Tick, &pass_of(Origin::Owner)).await;
    assert_eq!(pairs(&before), [("tsk_1", "agt_1")]);

    desk.provider.retire().await.expect("a retirement");
    for origin in ORIGINS {
        for request in [Request::Tick, launch("tsk_1")] {
            let planned = plan(&desk, request, &pass_of(origin)).await;
            assert_eq!(planned, Planned::NotAdmitted, "{origin:?}");
        }
    }
    let [_, _, worker, of_a_task] = strangers();
    for other in [worker, of_a_task] {
        let provider = Provider::bind(storage, other, AdmissionPolicy::new());
        assert!(provider.is_none(), "only an owner is bound");
    }
}

async fn planning_changes_no_row(storage: &dyn TickStore) {
    seed_admission(storage).await;
    let desk = admit(storage);
    let before = claimable_state(storage).await;
    let first = decided(&desk, Request::Tick, &pass_of(Origin::Automatic)).await;
    assert_eq!(pairs(&first), [("tsk_r", "agt_1")]);
    let skip = names(["tsk_r"]);
    let skipping = Pass {
        skip_tasks: &skip,
        ..pass_of(Origin::Owner)
    };
    decided(&desk, launch("tsk_r"), &skipping).await;
    assert_eq!(claimable_state(storage).await, before);

    // The comparison does see a row written through storage.
    set_status(storage, "tsk_busy", InProgress).await;
    assert_ne!(claimable_state(storage).await, before);
}

/// A plan reads the view a selection reads: a lease with no run still takes a
/// place under the project's limit, and a stored pause holds its tasks back.
async fn a_plan_keeps_the_limit_and_the_pauses_of_a_selection(storage: &dyn TickStore) {
    seed_admission(storage).await;
    put_run_cap(storage, "1").await;
    let desk = admit(storage);
    let lease = claim(storage, "tsk_busy", "agt_2", "run_bare").await;
    let full = decided(&desk, Request::Tick, &pass_of(Origin::Automatic)).await;
    assert!(full.assignments.is_empty(), "{full:?}");
    release(storage, lease).await;
    let free = decided(&desk, Request::Tick, &pass_of(Origin::Automatic)).await;
    assert_eq!(pairs(&free), [("tsk_r", "agt_1")]);

    storage
        .transaction(caller(), Lane::Entities, |unit| {
            let row = unit.get(EntityKind::Goal, "goal_work")?.expect("goal");
            let Entity::Goal(mut goal) = row.entity else {
                panic!("expected goal");
            };
            goal.status = GoalStatus::Paused;
            unit.update(Entity::Goal(goal), row.revision)?;
            Ok(())
        })
        .await
        .expect("the goal is paused");
    let paused = decided(&desk, Request::Tick, &pass_of(Origin::Automatic)).await;
    assert!(paused.assignments.is_empty(), "{paused:?}");
}

// ── A peer's lease with no agent row (#1377) ───────────────────────────────

const FAR: &str = "agt_far@synthetic-peer";

/// A task sent to a peer's agent that this store never holds a row of: the
/// task, its run and its lease, and beside them, when `associated`, the peer
/// association the outbound claim writes.
async fn send_to_a_peer(storage: &dyn TickStore, associated: bool) {
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let sent = Task {
                attempts: 1,
                ..task("tsk_sent", InProgress)
            };
            unit.create(Entity::Task(Box::new(sent)))?;
            let far = run("run_sent", "tsk_sent", FAR, RunStatus::Running);
            unit.create(Entity::Run(Box::new(far)))?;
            let new = NewLease {
                task: "tsk_sent".into(),
                agent: FAR.into(),
                run: "run_sent".into(),
            };
            let ClaimOutcome::Granted(lease) = unit.claim_lease(&new, 0)? else {
                panic!("the peer's claim was refused");
            };
            if associated {
                let session = unit.begin_restart_session()?;
                let reservation = PeerReservation {
                    lease,
                    session: session.sequence,
                    controller_id: "synthetic-controller".into(),
                    alias: "synthetic-peer".into(),
                    execution_key: "run_sent".into(),
                };
                let outcome = unit.reserve_peer(&session, &reservation)?;
                assert_eq!(outcome, ReservationOutcome::Created);
            }
            Ok(())
        })
        .await
        .expect("the task is sent");
}

/// Only SQLite records a peer association. The snapshot and the writer judge
/// the lease apart: the selection is made before the lease exists.
#[tokio::test]
async fn a_peers_lease_with_no_agent_row_takes_no_local_place() {
    let root = tempfile::tempdir().expect("a temporary folder");
    let storage = sqlite(root.path());
    seed(
        &storage,
        vec![task("tsk_waits", Todo)],
        vec![agent("agt_local")],
    )
    .await;
    put_run_cap(&storage, "1").await;
    let desk = admit(&storage);
    let held = choose(&desk, Request::Tick, DUE).await.expect("a pair");
    send_to_a_peer(&storage, true).await;

    let decision = decided(&desk, Request::Tick, &pass_of(Origin::Automatic)).await;
    assert_eq!(pairs(&decision), [("tsk_waits", "agt_local")]);
    let result = attempt(&desk, held, "run_local").await;
    assert!(granted(&result), "{result:?}");

    let snapshot = storage.read(caller()).await.expect("a snapshot");
    let row = snapshot.get(EntityKind::Agent, FAR).await.expect("a read");
    assert_eq!(row, None, "no agent row was ever stored");
    drop(snapshot);
    storage.close().await.expect("the store closes");
}

/// The control of #1377: without its association the same lease has no known
/// locality, at the snapshot or on the writer.
async fn a_lease_of_no_known_locality_refuses_the_plan_and_the_claim(storage: &dyn TickStore) {
    seed(
        storage,
        vec![task("tsk_waits", Todo)],
        vec![agent("agt_local")],
    )
    .await;
    put_run_cap(storage, "5").await;
    let desk = admit(storage);
    let held = choose(&desk, Request::Tick, DUE).await.expect("a pair");
    send_to_a_peer(storage, false).await;

    let planned = desk
        .provider
        .plan(
            LegacyScheduler,
            1,
            Request::Tick,
            &pass_of(Origin::Automatic),
            DUE,
        )
        .await;
    let Err(StoredInputError::Incomplete { list, defect }) = planned else {
        panic!("a lease of no known locality gave a plan: {planned:?}");
    };
    assert_eq!(
        (list, defect),
        ("leases", Defect::UnknownAgent("tsk_sent".into()))
    );
    refused(&desk, held, stale).await;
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

mod a_reopened_store_claims_only_in_the_current_project_and_generation {
    use super::*;

    async fn scenario<S: TickStore>(open: impl Fn() -> S, close: impl AsyncFn(S)) {
        let first = caller();
        let second = Caller {
            project: "other-project".into(),
            ..first.clone()
        };
        let storage = open();
        let task = retrying("tsk_shared");
        let agent = agent("agt_shared");
        for project in [first.clone(), second.clone()] {
            let task = task.clone();
            let agent = agent.clone();
            storage
                .transaction(project, Lane::Entities, move |unit| {
                    unit.create(Entity::Task(Box::new(task)))?;
                    unit.create(Entity::Agent(Box::new(agent)))?;
                    unit.put_retry(&retry("tsk_shared", DUE))
                })
                .await
                .unwrap();
        }
        let original = claimable_state_for(&storage, first.clone()).await;
        let other = claimable_state_for(&storage, second.clone()).await;
        // Both projects have eligible rows with the same IDs, revisions and positions.
        assert_eq!(original, other);

        let old_admission = admit(&storage);
        let carried = due_pair(&old_admission).await;
        let crossed = due_pair(&old_admission).await;
        let retired = due_pair(&old_admission).await;
        old_admission.provider.retire().await.unwrap();
        assert!(choose(&old_admission, Request::Tick, DUE).await.is_none());
        refused(&old_admission, retired, stale).await;
        drop(old_admission);
        close(storage).await;

        let storage = open();
        // The same owner and project: the new generation alone refuses it.
        let reopened = admit(&storage);
        let stale_result = attempt(&reopened, carried, "run_stale").await;
        assert!(stale(&stale_result), "{stale_result:?}");

        let admission = admit_as(&storage, second.clone(), AdmissionPolicy::new());
        // Another project's provider takes no selection of the first one.
        let crossed_over = attempt_as(&admission, crossed, first.clone(), "run_crossed").await;
        assert!(unauthorized(&crossed_over), "{crossed_over:?}");

        // Only the project differs from the caller bound to this fresh selection.
        let wrong_project = attempt_as(
            &admission,
            due_pair(&admission).await,
            first.clone(),
            "run_wrong",
        )
        .await;
        assert!(unauthorized(&wrong_project), "{wrong_project:?}");
        assert_eq!(claimable_state_for(&storage, first.clone()).await, original);
        assert_eq!(claimable_state_for(&storage, second.clone()).await, other);

        let selection = due_pair(&admission).await;
        assert_eq!(chosen(&selection), ("tsk_shared", "agt_shared"));
        let result = attempt_as(&admission, selection, second.clone(), "run_fresh").await;
        let ClaimAttempt::Claimed { task, run, lease } = result else {
            panic!("the fresh selection must be granted: {result:?}");
        };
        let Entity::Task(claimed_task) = &task.entity else {
            panic!("expected the claimed task");
        };
        let Entity::Run(preparing_run) = &run.entity else {
            panic!("expected the preparing run");
        };
        assert_eq!(
            (claimed_task.status, claimed_task.attempts),
            (InProgress, 2)
        );
        assert_eq!(
            (preparing_run.id.as_str(), preparing_run.status),
            ("run_fresh", RunStatus::Preparing)
        );
        assert_eq!(
            (
                lease.task.as_str(),
                lease.agent.as_str(),
                lease.run.as_str(),
                lease.epoch
            ),
            ("tsk_shared", "agt_shared", "run_fresh", 1),
        );
        assert_eq!(claimable_state_for(&storage, first).await, original);
        let (rows, leases, retries) = claimable_state_for(&storage, second).await;
        assert_eq!(rows.len(), 3);
        assert!(rows.contains(&task));
        assert!(rows.contains(&run));
        assert_eq!(agent_rows(&rows), agent_rows(&other.0));
        assert_eq!(leases, [lease]);
        assert!(retries.is_empty());
        assert!(choose(&admission, Request::Tick, DUE).await.is_none());
        close(storage).await;
    }

    #[tokio::test]
    async fn on_files() {
        let root = tempfile::tempdir().unwrap();
        scenario(
            || FileTicks::new(root.path()),
            async |storage| drop(storage),
        )
        .await;
    }

    #[tokio::test]
    async fn on_sqlite() {
        let root = tempfile::tempdir().unwrap();
        scenario(
            || sqlite(root.path()),
            async |storage| storage.close().await.unwrap(),
        )
        .await;
    }
}

macro_rules! on_both_stores {
    ($($scenario:ident),+ $(,)?) => {$(
        mod $scenario {
            use super::*;

            #[tokio::test]
            async fn on_files() {
                let root = tempfile::tempdir().unwrap();
                super::$scenario(&FileTicks::new(root.path())).await;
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
    an_empty_continuing_retry_page_after_a_valid_prefix_is_refused,
    a_short_retry_page_with_a_matching_cursor_refuses_the_tick,
    lease_phase_and_locality_come_from_the_same_snapshot,
    a_failed_run_drains_while_its_task_stays_held,
    a_timed_out_run_drains_while_its_task_stays_held,
    a_cancelled_run_drains_while_its_task_stays_held,
    a_running_scope_blocks_across_pages_until_its_run_drains,
    a_scope_taken_in_a_tick_blocks_a_later_task_before_any_claim,
    a_named_assignee_waits_for_its_leased_agent_across_pages_until_its_run_drains,
    a_dependent_waits_for_every_prerequisite_across_pages_whatever_their_order,
    a_task_needing_several_capabilities_waits_for_one_agent_holding_all_of_them,
    a_pinned_snapshot_keeps_its_leases_and_retries_across_a_later_write,
    a_failed_lease_run_or_retry_read_decides_and_records_nothing,
    a_failed_retry_continuation_discards_the_partial_tick,
    a_second_run_lookup_failure_discards_the_partial_leases,
    an_incomplete_lease_or_retry_set_decides_and_records_nothing,
    consistent_retry_evidence_is_accepted,
    equal_deadline_retries_must_be_in_task_id_order_across_pages,
    large_paginated_diagnostics_keep_exact_deadlines_and_due_decisions,
    the_default_page_reads_a_hundred_retry_deadlines_at_a_time,
    the_largest_retry_page_pages_a_thousand_and_one_rows,
    a_task_repeated_at_a_later_deadline_in_one_page_is_refused,
    tied_deadlines_are_claimed_one_by_one_in_stored_order,
    a_malformed_continuation_refuses_selection_without_writing,
    competing_claims_of_one_pair_grant_it_once,
    an_overlapping_task_in_progress_beyond_the_first_page_refuses_the_claim,
    a_claim_rechecks_the_deadline_and_the_rules_in_its_unit,
    an_explicit_override_skips_the_deadline_alone,
    a_claim_deleting_a_proved_inline_retry_records_no_fact,
    a_claim_deleting_a_maximum_escaped_inline_retry_records_no_fact,
    a_claim_is_one_unit,
    a_claim_whose_answer_is_lost_is_settled_by_reading_the_rows,
    a_delayed_claim_uses_the_shifted_retry_deadline_and_writer_time,
    a_goal_paused_after_selection_refuses_tick_and_explicit_override,
    a_claim_refuses_a_different_project_or_caller_before_opening_the_writer,
    a_replaced_admission_refuses_the_selection,
    another_or_a_retired_admission_grants_nothing,
    capacity_is_recounted_by_the_writer,
    an_absent_project_limit_is_six,
    a_stored_project_limit_of_six_is_six,
    a_stored_project_limit_of_two_is_not_raised_to_six,
    a_stored_project_limit_of_twelve_is_not_cut_to_six,
    a_seventh_run_follows_the_stored_limit,
    the_limit_never_refuses_a_peers_agent,
    another_projects_limit_holds_nothing_back,
    a_row_replaced_at_an_equal_revision_is_refused,
    the_writer_rechecks_the_goal_and_scopes_in_progress,
    a_replacement_waits_for_a_claim_on_the_writer,
    a_replacement_waits_for_an_abandoned_claim,
    an_unfenced_replacement_leaves_admission_closed,
    a_retirement_waits_for_a_claim_on_the_writer,
    a_claim_reaching_the_writer_after_a_replacement_is_stale,
    a_claim_reaching_the_writer_after_a_retirement_is_stale,
    a_rolled_back_fence_admits_nothing,
    a_replacement_is_admitted_by_its_own_fence,
    a_failed_newer_replacement_leaves_admission_closed,
    an_abandoned_replacement_admits_nothing,
    a_refresh_after_retirement_does_not_reopen_it,
    a_refresh_during_retirement_does_not_reopen_it,
    retirement_publishes_no_unfenced_refresh,
    a_provider_stays_with_its_owner_and_project,
    a_provider_grants_only_its_current_generation,
    stored_pauses_do_not_hold_back_the_next_task,
    a_foreign_selection_takes_no_turn_on_the_receiving_writer,
    the_switch_holds_back_only_the_automatic_origin,
    a_full_disk_holds_back_every_origin,
    a_skipped_task_leaves_its_agent_and_its_slot_to_the_next,
    a_skipped_prerequisite_still_holds_its_dependent,
    a_skipped_task_holds_no_scope,
    a_skipped_agent_is_given_nothing_and_still_names_its_lease,
    a_mirror_is_planned_only_for_the_controller_of_the_pass,
    a_plan_keeps_every_pair_and_every_hold,
    a_retired_or_unowned_provider_plans_nothing,
    planning_changes_no_row,
    a_plan_keeps_the_limit_and_the_pauses_of_a_selection,
    a_lease_of_no_known_locality_refuses_the_plan_and_the_claim,
);

/// Scenarios that also damage the stored objects under `root`.
macro_rules! on_both_stores_with_root {
    ($($scenario:ident),+ $(,)?) => {$(
        mod $scenario {
            use super::*;

            #[tokio::test]
            async fn on_files() {
                let root = tempfile::tempdir().unwrap();
                super::$scenario(&FileTicks::new(root.path()), root.path()).await;
            }

            #[tokio::test]
            async fn on_sqlite() {
                let root = tempfile::tempdir().unwrap();
                let storage = sqlite(root.path());
                super::$scenario(&storage, root.path()).await;
                storage.close().await.unwrap();
            }
        }
    )+};
}

on_both_stores_with_root!(
    an_unreadable_diagnostic_holds_back_no_tick_and_no_healthy_start,
    a_claim_reports_the_unproved_retry_it_deletes,
);

#[path = "scheduler_stored/capability_change.rs"]
mod capability_change;

// ── The capability a local agent is read with (#1228) ───────────────────────

/// A local agent is picked and claimed by the host's capability, not by the list
/// its row holds, after the store is shut and opened again. A peer's agent keeps
/// its advertisement, and the stored rows of both are as they were (R142).
mod a_local_agent_is_picked_and_claimed_by_the_host_capability_after_a_reopen {
    use orch_infra::storage::agent::host_capability;

    use super::*;

    const STORED: &str = "synthetic-stored";
    const PEER: &str = "synthetic-peer-cap";

    fn needing(id: &str, priority: i64, capability: &str) -> Task {
        Task {
            priority,
            labels: vec![format!("cap:{capability}")],
            ..task(id, Todo)
        }
    }

    async fn scenario<S: TickStore>(open: impl Fn() -> S, close: impl AsyncFn(S)) {
        let host = host_capability();
        let local = Agent {
            capabilities: vec![STORED.into()],
            ..agent("agt_1_local")
        };
        let peer = capable("agt_2_peer", "agt_2_peer", &[PEER]);
        let storage = open();
        seed(
            &storage,
            vec![
                needing("tsk_1_stored", 1, STORED),
                needing("tsk_2_host", 2, &host),
                needing("tsk_3_peer", 3, PEER),
            ],
            vec![local, peer],
        )
        .await;
        let before = claimable_state(&storage).await;
        close(storage).await;

        let storage = open();
        let (decision, view, _, _) = tapped_tick(&storage, 1, DUE, 5).await;
        assert_eq!(
            view.agents
                .iter()
                .map(|a| (a.agent.id.as_str(), a.agent.capabilities.clone()))
                .collect::<Vec<_>>(),
            [
                ("agt_1_local", vec![host]),
                ("agt_2_peer", vec![PEER.to_owned()]),
            ]
        );
        assert_eq!(
            pairs(&decision),
            [("tsk_2_host", "agt_1_local"), ("tsk_3_peer", "agt_2_peer")],
            "the stored capability of a local agent takes no task"
        );

        let desk = admit(&storage);
        let unmatched = Request::Launch {
            task_id: "tsk_1_stored".into(),
            override_retry_wait: false,
        };
        assert!(choose(&desk, unmatched, DUE).await.is_none());
        let selection = due_pair(&desk).await;
        assert_eq!(chosen(&selection), ("tsk_2_host", "agt_1_local"));
        assert_eq!(
            claimable_state(&storage).await,
            before,
            "a tick and a selection write nothing"
        );
        // The claim reads the agent again on the writer and asks the same rules.
        let result = attempt(&desk, selection, "run_host").await;
        assert!(granted(&result), "{result:?}");
        let (rows, _, _) = claimable_state(&storage).await;
        assert_eq!(agent_rows(&rows), agent_rows(&before.0));
        close(storage).await;
    }

    #[tokio::test]
    async fn on_files() {
        let root = tempfile::tempdir().unwrap();
        scenario(
            || FileTicks::new(root.path()),
            async |storage| drop(storage),
        )
        .await;
    }

    #[tokio::test]
    async fn on_sqlite() {
        let root = tempfile::tempdir().unwrap();
        scenario(
            || sqlite(root.path()),
            async |storage| storage.close().await.unwrap(),
        )
        .await;
    }
}

// ── Tied rotation across a refused claim and reopens (R56) ──────────────────

/// One stored sequence: the measured snapshot tick picks, the engine's claim
/// reserves, the atomic finish saves the agent, and the store is shut and opened
/// again. `tied_agents_rotate_across_page_boundaries` above moves the agent by
/// hand on one open store; here only the finish moves it, one claim is refused
/// first, and every decision after a finish comes from a reopened store.
mod tied_rotation_survives_a_refused_claim_and_reopens {
    use orch_core::RunUsage;
    use orch_core::store::finish::{
        AgentFinish, FinishOutcome, RunFinish, RunOutcome, TaskFinish, TotalsDelta,
    };
    use orch_domain::AgentStatus;
    use orch_engine::orchestrator::claim_v2::{self, ClaimRequest, ClaimResult, Refusal};

    use super::*;

    /// Every agent as stored: id, position and revision, in stored order.
    async fn agents(storage: &dyn TickStore) -> Vec<(String, u64, Revision)> {
        let snapshot = storage.read(caller()).await.unwrap();
        let page = ReadSnapshot::list(snapshot.as_ref(), &Filter::Agents, &PageRequest::default())
            .await
            .unwrap();
        assert!(page.next_cursor.is_none(), "one page holds every agent");
        page.items
            .into_iter()
            .map(|row| (row.entity.id().to_owned(), row.position, row.revision))
            .collect()
    }

    fn ids(agents: &[(String, u64, Revision)]) -> Vec<&str> {
        agents.iter().map(|(id, _, _)| id.as_str()).collect()
    }

    /// Every run as stored, by id: id, task, agent, status and attempt.
    async fn runs(storage: &dyn TickStore) -> Vec<(String, String, String, RunStatus, u32)> {
        let snapshot = storage.read(caller()).await.unwrap();
        let every_run = Filter::Runs {
            task: None,
            agent: None,
            finished_since: None,
        };
        let page = ReadSnapshot::list(snapshot.as_ref(), &every_run, &PageRequest::default())
            .await
            .unwrap();
        assert!(page.next_cursor.is_none(), "one page holds every run");
        let mut runs: Vec<_> = page
            .items
            .into_iter()
            .map(|row| {
                let Entity::Run(run) = row.entity else {
                    panic!("the run list holds runs")
                };
                (run.id, run.task_id, run.agent_id, run.status, run.attempt)
            })
            .collect();
        runs.sort_by(|a, b| a.0.cmp(&b.0));
        runs
    }

    async fn record(storage: &dyn TickStore, kind: EntityKind, id: &str) -> Record {
        let snapshot = storage.read(caller()).await.unwrap();
        ReadSnapshot::get(snapshot.as_ref(), kind, id)
            .await
            .unwrap()
            .expect("the record is stored")
    }

    async fn leases(storage: &dyn TickStore) -> Vec<Lease> {
        let snapshot = storage.tick_snapshot(caller()).await.unwrap();
        TickSource::leases(snapshot.as_ref()).await.unwrap()
    }

    /// A new `MeasuredTick` over one snapshot, two rows a page, and the claim
    /// request for its only pair with the revisions that snapshot holds.
    async fn pick(storage: &dyn TickStore, run: &str) -> ClaimRequest {
        let snapshot = storage.tick_snapshot(caller()).await.unwrap();
        let tap = Tap::of(snapshot.as_ref());
        let mut measured = MeasuredTick::new(LegacyScheduler, Shared::default()).with_page_limit(2);
        let decision = measured
            .tick_snapshot(&tap, 0, TickSettings::default())
            .await
            .unwrap();
        assert_eq!(tap.reads()[0], 2 + 3, "pages of tasks and of agents");
        let [pair] = decision.assignments.as_slice() else {
            panic!("expected one assignment, got {decision:?}");
        };
        let revision = async |kind, id: &str| {
            ReadSnapshot::get(snapshot.rows(), kind, id)
                .await
                .unwrap()
                .expect("a chosen record is stored")
                .revision
        };
        ClaimRequest {
            task_id: pair.task_id.clone(),
            task_revision: revision(EntityKind::Task, &pair.task_id).await,
            agent_id: pair.agent_id.clone(),
            agent_revision: revision(EntityKind::Agent, &pair.agent_id).await,
            run_id: run.into(),
            now_ms: 0,
        }
    }

    /// The run ends cancelled and the task returns to `todo`. The agent stays
    /// idle with one more run and no success or failure, so the scores stay
    /// tied. The finish saves the agent, and that save moves it to the end.
    async fn finish(storage: &dyn TickStore, lease: Lease) {
        let outcome = storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let task = unit.get(EntityKind::Task, &lease.task)?.expect("task");
                let agent = unit.get(EntityKind::Agent, &lease.agent)?.expect("agent");
                let (Entity::Task(mut next_task), Entity::Agent(mut next_agent)) =
                    (task.entity, agent.entity)
                else {
                    panic!("kinds")
                };
                next_task.status = Todo;
                next_task.assignee = None;
                next_agent.status = AgentStatus::Idle;
                next_agent.current_task = None;
                next_agent.stats.total_runs += 1;
                unit.finish_run(
                    &RunFinish {
                        run: lease.run,
                        lineage: lease.lineage,
                        epoch: lease.epoch,
                        outcome: RunOutcome {
                            status: RunStatus::Cancelled,
                            finished_at: "2025-01-01T00:00:01.000Z".into(),
                            error: None,
                            error_kind: None,
                            tokens: None,
                        },
                        usage: RunUsage::default(),
                        result: None,
                        task: Some(TaskFinish {
                            next: *next_task,
                            expected: task.revision,
                        }),
                        agent: Some(AgentFinish {
                            next: *next_agent,
                            expected: agent.revision,
                        }),
                        retry: None,
                        totals: TotalsDelta {
                            runs: 1,
                            ..Default::default()
                        },
                        remove_workspace: false,
                    },
                    0,
                )
            })
            .await
            .unwrap();
        assert!(matches!(outcome, FinishOutcome::Finished(_)), "{outcome:?}");
    }

    async fn scenario<S: TickStore>(open: impl Fn() -> S, shut: impl AsyncFn(S)) {
        let storage = open();
        // Pages of two: the dispatchable task is on the second page, and every
        // tied agent is beyond the first. No id order gives b, a, c.
        let disabled = |id: &str| Agent {
            status: AgentStatus::Disabled,
            ..agent(id)
        };
        seed(
            &storage,
            vec![
                task("tsk_done_1", Done),
                task("tsk_done_2", Done),
                task("tsk_work", Todo),
            ],
            vec![
                disabled("agt_off_1"),
                disabled("agt_off_2"),
                agent("agt_b"),
                agent("agt_a"),
                agent("agt_c"),
            ],
        )
        .await;
        let seeded = agents(&storage).await;
        assert_eq!(
            ids(&seeded),
            ["agt_off_1", "agt_off_2", "agt_b", "agt_a", "agt_c"]
        );

        // Another holder takes the chosen agent between the tick and the claim.
        let request = pick(&storage, "run_refused").await;
        assert_eq!(request.agent_id, "agt_b");
        let rival = claim(&storage, "tsk_done_1", "agt_b", "run_rival").await;
        let task_before = record(&storage, EntityKind::Task, "tsk_work").await;
        let refused = claim_v2::claim(&storage, caller(), request).await.unwrap();
        assert_eq!(refused, ClaimResult::Refused(Refusal::Held(rival.clone())));
        assert_eq!(agents(&storage).await, seeded, "a refusal rotates nothing");
        assert_eq!(
            record(&storage, EntityKind::Task, "tsk_work").await,
            task_before,
            "a refusal spends no attempt"
        );
        assert_eq!(runs(&storage).await, [], "a refusal starts no run");
        assert_eq!(leases(&storage).await, std::slice::from_ref(&rival));
        storage
            .transaction(caller(), Lane::Claims, move |unit| {
                unit.release_lease(&rival.task, &rival.lineage, rival.epoch)
            })
            .await
            .unwrap();
        shut(storage).await;
        let mut storage = open();
        assert_eq!(agents(&storage).await, seeded, "reopened after the refusal");

        // The agent chosen, then the order of the tied agents after its finish.
        let turns = [
            ("agt_b", ["agt_a", "agt_c", "agt_b"]),
            ("agt_a", ["agt_c", "agt_b", "agt_a"]),
            ("agt_c", ["agt_b", "agt_a", "agt_c"]),
            ("agt_b", ["agt_a", "agt_c", "agt_b"]),
        ];
        let mut finished = Vec::new();
        for (attempt, (chosen, tied_after)) in (1..).zip(turns) {
            let run = format!("run_{attempt}");
            let before = agents(&storage).await;
            let request = pick(&storage, &run).await;
            assert_eq!(request.agent_id, chosen, "turn {attempt}");

            let ClaimResult::Reserved { lease, .. } =
                claim_v2::claim(&storage, caller(), request).await.unwrap()
            else {
                panic!("turn {attempt}: the claim is granted")
            };
            assert_eq!(
                (lease.task.as_str(), lease.agent.as_str(), &lease.run),
                ("tsk_work", chosen, &run)
            );
            assert_eq!(leases(&storage).await, std::slice::from_ref(&lease));
            assert_eq!(agents(&storage).await, before, "a claim rotates nothing");
            let row = |status| {
                let ids = (run.clone(), "tsk_work".to_owned(), chosen.to_owned());
                (ids.0, ids.1, ids.2, status, attempt)
            };
            let mut expected_runs = finished.clone();
            expected_runs.push(row(RunStatus::Preparing));
            assert_eq!(runs(&storage).await, expected_runs);

            finish(&storage, lease).await;
            finished.push(row(RunStatus::Cancelled));
            let after = agents(&storage).await;
            assert_eq!(
                ids(&after),
                [&["agt_off_1", "agt_off_2"][..], &tied_after[..]].concat(),
                "turn {attempt}: the 1.0 order"
            );
            let others = |rows: &[(String, u64, Revision)]| {
                rows.iter()
                    .filter(|(id, _, _)| id != chosen)
                    .cloned()
                    .collect::<Vec<_>>()
            };
            assert_eq!(others(&after), others(&before), "only {chosen} is written");

            shut(storage).await;
            storage = open();
            assert_eq!(agents(&storage).await, after, "turn {attempt}: reopened");
            assert_eq!(runs(&storage).await, finished, "turn {attempt}: reopened");
            assert_eq!(leases(&storage).await, [], "turn {attempt}: reopened");
        }
        assert_eq!(pick(&storage, "run_next").await.agent_id, "agt_a");
        shut(storage).await;
    }

    #[tokio::test]
    async fn on_files() {
        let root = tempfile::tempdir().unwrap();
        let shut = async |storage| drop(storage);
        scenario(|| FileTicks::new(root.path()), shut).await;
    }

    #[tokio::test]
    async fn on_sqlite() {
        let root = tempfile::tempdir().unwrap();
        // Closing releases the data directory, so the next open is a real one.
        let shut = async |storage: SqliteStorage| storage.close().await.unwrap();
        scenario(|| sqlite(root.path()), shut).await;
    }
}
