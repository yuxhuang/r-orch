//! R39 on a running finish: a task that fails for good takes its dependents
//! with it in the same unit, past any leased one, or the finish is held.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

use orch_core::{
    RunUsage,
    store::{
        CommitEvidence, Filter, PageRequest, ReadSnapshot, Record, StorageExt, WriteWork,
        finish::{ProjectTotals, RunResult},
        intents::{Intent, IntentPayload},
        leases::{Lease, NewLease},
    },
};

use super::owner::{Disposition, Owner, Report};
use super::owner_tests::{CommitFault, spool, synthetic_sqlite};
use super::tests::seed_for;
use super::*;
use crate::{
    container::{
        diagnostic_fixture::Fixture,
        finish_spool::{
            self,
            port::{FinishSpool, FinishTraversal, RetryObservation},
        },
    },
    events::EventBus,
};

const ROOT: &str = "root";
const REASON: &str = "dependency failed permanently";
/// AP8's synthetic dependent count, beside the 28-task chain that fills it.
const DEPENDENTS: usize = 34;

fn caller() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "daemon".into(),
        },
    }
}

fn dependent(id: &str, status: TaskStatus, depends_on: &[&str]) -> Entity {
    let mut task = orch_core::test_support::make_task();
    task.id = id.into();
    task.status = status;
    task.assignee = None;
    task.depends_on = depends_on.iter().map(|id| (*id).into()).collect();
    Entity::Task(Box::new(task))
}

async fn write<F>(storage: &dyn Storage, work: F)
where
    F: FnOnce(&mut dyn UnitOfWork) -> Result<()> + Send + 'static,
{
    storage
        .transaction(caller(), Lane::Entities, work)
        .await
        .unwrap();
}

/// A running task on its last attempt, with its supervisor's failed finish.
async fn last_attempt(storage: &dyn Storage) -> FinishRecord {
    let mut record = seed_for(storage, "p", "run_a_root", ROOT, "agt_root").await;
    record.policy.max_attempts = record.policy.attempt;
    record.policy.retry = None;
    record
}

/// 34 live dependents of the root, every terminal barrier, a task behind each
/// barrier and one unrelated task.
async fn graph(storage: &dyn Storage) -> BTreeSet<String> {
    use TaskStatus::{Cancelled, Done, Failed, Retrying, Review, Todo};
    let mut rows = vec![
        ("a".to_owned(), Todo, vec![ROOT.to_owned()]),
        ("b".into(), Todo, vec![ROOT.into()]),
        // A diamond and a duplicated edge.
        ("c".into(), Todo, vec!["a".into(), "b".into()]),
        ("d".into(), Todo, vec![ROOT.into(), ROOT.into()]),
        ("retrying".into(), Retrying, vec!["c".into()]),
        ("review".into(), Review, vec!["d".into()]),
    ];
    for n in 0..28 {
        let parent = if n == 0 {
            ROOT.into()
        } else {
            format!("chain{:02}", n - 1)
        };
        rows.push((format!("chain{n:02}"), Todo, vec![parent]));
    }
    let reached: BTreeSet<String> = rows.iter().map(|row| row.0.clone()).collect();
    assert_eq!(reached.len(), DEPENDENTS);
    for (id, status, parent) in [
        ("done", Done, ROOT),
        ("cancelled", Cancelled, ROOT),
        ("failed", Failed, "a"),
        ("behind_done", Todo, "done"),
        ("behind_cancelled", Todo, "cancelled"),
        ("behind_failed", Todo, "failed"),
    ] {
        rows.push((id.into(), status, vec![parent.into()]));
    }
    rows.push(("sibling".into(), Todo, vec![]));
    write(storage, move |unit| {
        for (id, status, depends_on) in rows {
            let depends_on: Vec<&str> = depends_on.iter().map(String::as_str).collect();
            unit.create(dependent(&id, status, &depends_on))?;
        }
        unit.put_retry(&Retry {
            task: "retrying".into(),
            attempt: 2,
            due_at: 0,
            error: "synthetic retry".into(),
        })?;
        // A removal left from before this finish.
        unit.add_intent(
            &IntentPayload::WorkspaceRemove {
                task: "sibling".into(),
            },
            0,
        )?;
        Ok(())
    })
    .await;
    reached
}

/// Every row a finish and its cascade could write.
#[derive(Debug, PartialEq)]
struct State {
    tasks: BTreeMap<String, Record>,
    runs: Vec<Record>,
    agents: Vec<Record>,
    retries: Vec<Retry>,
    leases: Vec<Lease>,
    intents: Vec<Intent>,
    usage: Option<RunUsage>,
    result: Option<RunResult>,
    totals: ProjectTotals,
}

impl State {
    fn task(&self, id: &str) -> &orch_domain::Task {
        let Entity::Task(task) = &self.tasks[id].entity else {
            panic!("expected task")
        };
        task
    }

    fn failed(&self, id: &str) -> bool {
        self.task(id).status == TaskStatus::Failed
    }

    /// The tasks a pending `workspace.remove` names, one entry per intent.
    fn removals(&self) -> Vec<&str> {
        let mut tasks: Vec<_> = self
            .intents
            .iter()
            .map(|intent| match &intent.payload {
                IntentPayload::WorkspaceRemove { task } => task.as_str(),
                other => panic!("unexpected intent {other:?}"),
            })
            .collect();
        tasks.sort();
        tasks
    }
}

async fn all(view: &dyn ReadSnapshot, filter: Filter) -> Vec<Record> {
    let mut page = PageRequest::default();
    let mut rows = Vec::new();
    loop {
        let next = view.list(&filter, &page).await.unwrap();
        rows.extend(next.items);
        let Some(cursor) = next.next_cursor else {
            return rows;
        };
        page.cursor = Some(cursor);
    }
}

async fn pending_intents(view: &dyn ReadSnapshot) -> Vec<Intent> {
    let mut intents: Vec<Intent> = Vec::new();
    loop {
        let after = intents.last().map_or(0, |intent| intent.id);
        let next = view.read_pending_intents(after, 1000).await.unwrap();
        if next.is_empty() {
            return intents;
        }
        intents.extend(next);
    }
}

async fn state(storage: &dyn Storage) -> State {
    let view = storage.read(caller()).await.unwrap();
    let view = view.as_ref();
    let tasks: BTreeMap<String, Record> = all(
        view,
        Filter::Tasks {
            status: None,
            goal: None,
        },
    )
    .await
    .into_iter()
    .map(|row| (row.entity.id().to_owned(), row))
    .collect();
    let mut retries = Vec::new();
    for id in tasks.keys() {
        retries.extend(view.read_retry(id).await.unwrap());
    }
    State {
        runs: all(
            view,
            Filter::Runs {
                task: None,
                agent: None,
            },
        )
        .await,
        agents: all(view, Filter::Agents).await,
        retries,
        leases: view.read_leases().await.unwrap(),
        intents: pending_intents(view).await,
        usage: view.read_run_usage("run_a_root").await.unwrap(),
        result: view.read_run_result("run_a_root").await.unwrap(),
        totals: view.read_totals().await.unwrap(),
        tasks,
    }
}

/// `after` is `before` with the root and every task of `reached` failed by one
/// cascade, and nothing else about any task changed.
fn assert_cascaded(before: &State, after: &State, reached: &BTreeSet<String>) {
    for (id, row) in &after.tasks {
        if id == ROOT || reached.contains(id) {
            assert!(after.failed(id), "{id}");
            assert_eq!(row.revision, before.tasks[id].revision.next().unwrap());
        } else {
            assert_eq!(row, &before.tasks[id], "{id}");
        }
    }
    assert!(after.retries.is_empty());
    let kept = before.leases.iter().filter(|lease| lease.task != ROOT);
    assert_eq!(after.leases, kept.cloned().collect::<Vec<_>>());
    let mut removals = before.removals();
    removals.extend(reached.iter().map(String::as_str));
    removals.sort();
    assert_eq!(after.removals(), removals);
    assert_eq!((after.totals.runs, after.totals.tasks_failed), (1, 1));
}

/// Each task of `reached` is announced once as failed and once as cascaded.
fn assert_announced(events: &[OrchestratorEvent], reached: &BTreeSet<String>) {
    let mut failed = Vec::new();
    let mut cascaded = Vec::new();
    for event in events {
        match event {
            OrchestratorEvent::TaskStatusChanged {
                task_id,
                to: TaskStatus::Failed,
                ..
            } => failed.push(task_id.clone()),
            OrchestratorEvent::TaskCascadeFailed {
                task_id,
                failed_dependency_id,
                reason,
            } => {
                assert_eq!(
                    (failed_dependency_id.as_str(), reason.as_str()),
                    (ROOT, REASON)
                );
                cascaded.push(task_id.clone());
            }
            other => panic!("unexpected event {other:?}"),
        }
    }
    let expected: Vec<_> = reached.iter().cloned().collect();
    failed.sort();
    cascaded.sort();
    assert_eq!(failed, expected);
    assert_eq!(cascaded, expected);
}

/// Fails the unit after its callback has staged everything.
struct LateFailure(Arc<dyn Storage>);

#[async_trait::async_trait]
impl Storage for LateFailure {
    async fn read(&self, c: Caller) -> Result<Box<dyn ReadSnapshot>> {
        self.0.read(c).await
    }
    async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> Result<()> {
        panic!("a finish is a daemon-owned write")
    }
    async fn write_daemon_owned(
        &self,
        c: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> Result<()> {
        self.0
            .write_daemon_owned(
                c,
                lane,
                Box::new(move |unit| {
                    work(unit)?;
                    Err(StoreError::Backend(orch_core::Error::other(
                        "injected after the last write",
                    )))
                }),
                evidence,
            )
            .await
    }
}

/// Rolls the unit back once, then lets the same record through.
async fn rolled_back_then_finished(f: &Fixture, record: &FinishRecord) -> Attempt {
    let before = state(f.storage.as_ref()).await;
    let late = LateFailure(f.storage.clone());
    assert!(
        finish_unit(&late, caller(), record.clone(), false)
            .await
            .is_err()
    );
    assert_eq!(state(f.storage.as_ref()).await, before);
    finish_unit(f.storage.as_ref(), caller(), record.clone(), false)
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn permanent_failure_and_its_cascade_are_one_transaction() {
    for kind in ["file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let s = f.storage.as_ref();
        let record = last_attempt(s).await;
        let reached = graph(s).await;
        let before = state(s).await;

        let attempt = rolled_back_then_finished(&f, &record).await;

        assert!(
            matches!(attempt.outcome, FinishOutcome::Finished(_)),
            "{kind}"
        );
        assert_announced(&attempt.events, &reached);
        let after = state(s).await;
        assert_cascaded(&before, &after, &reached);
        assert_eq!(after.usage, Some(record.usage.clone()));
        assert_eq!(
            after.result.as_ref().map(|result| result.summary.as_str()),
            record.result.as_deref()
        );

        // The same record again neither cascades nor announces.
        let again = finish_unit(s, caller(), record.clone(), false)
            .await
            .unwrap()
            .unwrap();
        assert!(!matches!(again.outcome, FinishOutcome::Finished(_)));
        assert!(again.events.is_empty());
        assert_eq!(state(s).await, after, "{kind}");
    }
}

#[tokio::test]
async fn a_cascade_over_1000_rows_is_still_one_transaction() {
    for kind in ["file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let s = f.storage.as_ref();
        let record = last_attempt(s).await;
        write(s, |unit| {
            // A cycle through every row, with the root edge duplicated.
            for n in 0..1001 {
                let previous = format!("dep{:04}", if n == 0 { 1000 } else { n - 1 });
                unit.create(dependent(
                    &format!("dep{n:04}"),
                    TaskStatus::Todo,
                    &[ROOT, ROOT, previous.as_str()],
                ))?;
            }
            // One in the middle is leased, so the unit passes it over.
            unit.claim_lease(
                &NewLease {
                    task: "dep0500".into(),
                    agent: "agt_owned".into(),
                    run: "run_owned".into(),
                },
                0,
            )?;
            Ok(())
        })
        .await;
        let reached: BTreeSet<String> = (0..1001)
            .filter(|&n| n != 500)
            .map(|n| format!("dep{n:04}"))
            .collect();
        let before = state(s).await;

        let attempt = rolled_back_then_finished(&f, &record).await;

        assert_announced(&attempt.events, &reached);
        assert_cascaded(&before, &state(s).await, &reached);
    }
}

#[tokio::test]
async fn only_a_running_task_that_fails_for_good_cascades() {
    use TaskStatus::{Cancelled, Failed, Retrying, Review};
    for (case, expected) in [
        ("retried", Retrying),
        ("succeeded", Review),
        ("cancelled", Cancelled),
        ("not_running", Retrying),
        ("failed_earlier", Failed),
    ] {
        for kind in ["file", "sqlite"] {
            let f = Fixture::new(kind).await;
            let s = f.storage.as_ref();
            let mut record = last_attempt(s).await;
            match case {
                // A task stored as `retrying` needs the observation too.
                "retried" | "not_running" => {
                    record.policy.max_attempts = 3;
                    record.policy.retry = Some(RetryObservation {
                        next_attempt: 2,
                        base_delay_ms: 20,
                        max_delay_ms: 100,
                        sampled_delay_ms: 20,
                        due_at_ms: 1020,
                    });
                }
                "succeeded" => {
                    record.outcome.status = RunStatus::Succeeded;
                    record.outcome.error = None;
                    record.outcome.error_kind = None;
                }
                "cancelled" => record.outcome.status = RunStatus::Cancelled,
                _ => {}
            }
            write(s, move |unit| {
                unit.create(dependent("a", TaskStatus::Todo, &[ROOT]))?;
                if matches!(case, "not_running" | "failed_earlier") {
                    let row = unit.get(EntityKind::Task, ROOT)?.unwrap();
                    let Entity::Task(mut task) = row.entity else {
                        panic!("expected task")
                    };
                    task.status = expected;
                    unit.update(Entity::Task(task), row.revision)?;
                }
                Ok(())
            })
            .await;
            let before = state(s).await;

            let attempt = finish_unit(s, caller(), record, false)
                .await
                .unwrap()
                .unwrap();

            assert!(matches!(attempt.outcome, FinishOutcome::Finished(_)));
            assert!(attempt.events.is_empty(), "{case} {kind}");
            let after = state(s).await;
            assert_eq!(after.task(ROOT).status, expected, "{case} {kind}");
            assert_eq!(after.tasks["a"], before.tasks["a"], "{case} {kind}");
            assert!(after.intents.is_empty(), "{case} {kind}");
        }
    }
}

/// A dependent no `workspace.remove` intent can name, between one that could
/// fail on its own and one behind it.
const UNNAMEABLE: &str = "not one name";

async fn unnameable_dependent(storage: &dyn Storage) {
    write(storage, |unit| {
        unit.create(dependent("free", TaskStatus::Todo, &[ROOT]))?;
        unit.create(dependent(UNNAMEABLE, TaskStatus::Todo, &["free"]))?;
        unit.create(dependent("behind", TaskStatus::Todo, &[UNNAMEABLE]))?;
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_dependent_that_cannot_fail_holds_the_whole_finish() {
    for kind in ["file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let s = f.storage.as_ref();
        let record = last_attempt(s).await;
        unnameable_dependent(s).await;
        let before = state(s).await;

        let held = finish_unit(s, caller(), record.clone(), false).await;

        assert!(matches!(held, Ok(None)), "{kind}");
        assert_eq!(state(s).await, before, "{kind}");
        assert!(matches!(
            finish_attempt_guarded(s, caller(), record, false).await,
            Err(StoreError::StaleEpoch)
        ));
        assert_eq!(state(s).await, before, "{kind}");
    }
}

/// Collects what a bus announces.
fn listen() -> (Arc<EventBus>, Arc<Mutex<Vec<OrchestratorEvent>>>) {
    let bus = Arc::new(EventBus::new());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let collected = seen.clone();
    let _ = bus.on_any(move |event| collected.lock().unwrap().push(event.clone()));
    (bus, seen)
}

/// Recovery passes until the report answers claims, as the coordinator runs
/// them: a pass that retires an entry asks for one more.
async fn replayed(owner: &Arc<Owner>) -> Report {
    for _ in 0..4 {
        let report = owner.recover().await.unwrap();
        if report.claims_allowed() || report.recovery_required {
            return report;
        }
    }
    panic!("recovery never answered");
}

async fn spooled(spool: &dyn FinishSpool) -> bool {
    let step = spool.traverse(&FinishTraversal::default()).await.unwrap();
    step.entry.is_some()
}

/// The root, a dependent running under its own lease and a task behind it.
async fn leased_dependent(storage: &dyn Storage) -> (FinishRecord, FinishRecord) {
    let root = last_attempt(storage).await;
    let dep = seed_for(storage, "p", "run_b_dep", "a", "agt_dep").await;
    write(storage, |unit| {
        let row = unit.get(EntityKind::Task, "a")?.unwrap();
        let Entity::Task(mut task) = row.entity else {
            panic!("expected task")
        };
        task.depends_on = vec![ROOT.into()];
        unit.update(Entity::Task(task), row.revision)?;
        unit.create(dependent("child", TaskStatus::Todo, &["a"]))?;
        Ok(())
    })
    .await;
    (root, dep)
}

/// What the run of the leased dependent `a` owns.
fn leased_rows(state: &State) -> impl PartialEq + std::fmt::Debug {
    let row = |rows: &[Record], id: &str| {
        let found = rows.iter().find(|row| row.entity.id() == id);
        found.expect(id).clone()
    };
    (
        state.tasks["a"].clone(),
        row(&state.runs, "run_b_dep"),
        row(&state.agents, "agt_dep"),
        state.leases.iter().find(|l| l.task == "a").cloned(),
        state.retries.iter().find(|r| r.task == "a").cloned(),
    )
}

#[tokio::test]
async fn a_leased_dependent_is_walked_through_and_left_as_it_was() {
    use TaskStatus::{Done, InProgress, Todo};
    for kind in ["file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let s = f.storage.as_ref();
        let (root, _) = leased_dependent(s).await;
        write(s, |unit| {
            // A retry row the cascade must not take from the leased task.
            unit.put_retry(&Retry {
                task: "a".into(),
                attempt: 2,
                due_at: 0,
                error: "synthetic retry".into(),
            })?;
            // Reached through the leased task and beside it.
            unit.create(dependent("both", Todo, &["a", ROOT]))?;
            // In progress with no lease: no run's authority to keep.
            unit.create(dependent("loose", InProgress, &[ROOT]))?;
            // A terminal task behind the leased one is still a barrier.
            unit.create(dependent("finished", Done, &["a"]))?;
            unit.create(dependent("behind_finished", Todo, &["finished"]))?;
            Ok(())
        })
        .await;
        let reached: BTreeSet<String> = ["both", "child", "loose"].map(String::from).into();
        let before = state(s).await;

        let attempt = rolled_back_then_finished(&f, &root).await;

        assert_announced(&attempt.events, &reached);
        let after = state(s).await;
        assert!(after.failed(ROOT), "{kind}");
        assert_eq!(leased_rows(&after), leased_rows(&before), "{kind}");
        for (id, row) in &after.tasks {
            if reached.contains(id) {
                assert!(after.failed(id), "{id} {kind}");
            } else if id != ROOT {
                assert_eq!(row, &before.tasks[id], "{id} {kind}");
            }
        }
        assert_eq!(after.removals(), ["both", "child", "loose"], "{kind}");
    }
}

#[tokio::test]
async fn a_dependent_walked_through_exits_on_its_own() {
    use TaskStatus::{Failed, Retrying, Review};
    for (exit, expected) in [
        ("succeeded", Review),
        ("failed", Failed),
        ("retried", Retrying),
    ] {
        for kind in ["file", "sqlite"] {
            let f = Fixture::new(kind).await;
            let s = f.storage.as_ref();
            let (root, mut dep) = leased_dependent(s).await;
            finish_unit(s, caller(), root, false)
                .await
                .unwrap()
                .unwrap();
            let cascaded = state(s).await;
            assert!(cascaded.failed("child") && !cascaded.failed("a"));
            match exit {
                "succeeded" => {
                    dep.outcome.status = RunStatus::Succeeded;
                    dep.outcome.error = None;
                    dep.outcome.error_kind = None;
                }
                "failed" => {
                    dep.policy.max_attempts = dep.policy.attempt;
                    dep.policy.retry = None;
                }
                _ => {}
            }

            let attempt = finish_unit(s, caller(), dep, false).await.unwrap().unwrap();

            // Nothing behind it is left to fail a second time.
            assert!(attempt.events.is_empty(), "{exit} {kind}");
            let after = state(s).await;
            assert_eq!(after.task("a").status, expected, "{exit} {kind}");
            assert_eq!(after.tasks["child"], cascaded.tasks["child"]);
            assert!(after.leases.is_empty(), "{exit} {kind}");
            if expected == Retrying {
                // Its retry can be claimed by no dispatch: the dependency
                // failed.
                let mut free = after.task("a").clone();
                let blocked = free.clone();
                free.depends_on.clear();
                write(s, move |unit| {
                    assert!(!super::super::start::dispatch_policy(unit, &blocked)?);
                    assert!(super::super::start::dispatch_policy(unit, &free)?);
                    Ok(())
                })
                .await;
            }
        }
    }
}

#[tokio::test]
async fn a_held_finish_keeps_claims_closed_until_its_dependent_can_fail() {
    for kind in ["file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let s = f.storage.as_ref();
        let root = last_attempt(s).await;
        unnameable_dependent(s).await;
        let spool = spool(&f).await;
        let (bus, seen) = listen();
        let before = state(s).await;

        // Submitted, then offered again by a later pass and by a later Owner:
        // each holds it and writes nothing.
        for restarted in [false, true] {
            let owner = Owner::new(
                f.storage.clone(),
                spool.clone(),
                caller(),
                root.lineage.clone(),
            );
            owner.publish_to(bus.clone());
            if !restarted {
                assert!(owner.recover().await.unwrap().claims_allowed());
                assert_eq!(
                    owner.submit(root.clone()).await,
                    Ok(Disposition::RecoveryRequired)
                );
                let report = owner.report().await;
                assert!(report.recovery_required && !report.claims_allowed());
                // Its facts are durable: nothing is held only in memory.
                assert_eq!(report.unspooled, 0);
            }
            for _ in 0..2 {
                let report = owner.recover().await.unwrap();
                assert!(!report.claims_allowed(), "{kind}");
                assert!(report.recovery_required, "{kind}");
                assert!(spooled(spool.as_ref()).await, "{kind}");
            }
            assert_eq!(state(s).await, before, "{kind}");
            assert!(seen.lock().unwrap().is_empty());
            // Its spool entry keeps startup recovery from judging the run.
            assert!(owner.custody_free("run_a_root").await.is_none(), "{kind}");
            if !restarted {
                owner.shutdown().await.unwrap();
                continue;
            }

            // A direct edit stands in for the owner disposition, which is not
            // built yet.
            write(s, |unit| {
                let row = unit.get(EntityKind::Task, UNNAMEABLE)?.unwrap();
                let Entity::Task(mut task) = row.entity else {
                    panic!("expected task")
                };
                task.status = TaskStatus::Cancelled;
                unit.update(Entity::Task(task), row.revision).map(|_| ())
            })
            .await;
            let report = replayed(&owner).await;
            assert!(report.claims_allowed(), "{kind} {report:?}");
            assert!(!spooled(spool.as_ref()).await);
            replayed(&owner).await;
        }

        let after = state(s).await;
        assert!(after.failed(ROOT) && after.failed("free") && !after.failed("behind"));
        assert_eq!(after.removals(), ["free"]);
        let events = seen.lock().unwrap().clone();
        assert_announced(&events, &["free".to_owned()].into());
    }
}

#[tokio::test]
async fn a_held_finish_does_not_stop_the_pass_behind_it() {
    for kind in ["file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let s = f.storage.as_ref();
        let root = last_attempt(s).await;
        unnameable_dependent(s).await;
        let other = seed_for(s, "p", "run_b_dep", "other", "agt_dep").await;
        let spool = spool(&f).await;
        let lineage = root.lineage.clone();
        spool.persist(root).await.unwrap();
        spool.persist(other).await.unwrap();
        let owner = Owner::new(f.storage.clone(), spool, caller(), lineage);

        let report = replayed(&owner).await;

        assert!(!report.claims_allowed(), "{kind} {report:?}");
        let after = state(s).await;
        assert_eq!(after.task(ROOT).status, TaskStatus::InProgress);
        assert_eq!(after.task("other").status, TaskStatus::Retrying);
    }
}

#[tokio::test]
async fn an_unknown_sqlite_commit_cascades_and_announces_once() {
    for fault in [
        CommitFault::CommittedUnknown,
        CommitFault::RolledBackUnknown,
    ] {
        let (_root, data, sql, control) = synthetic_sqlite();
        let storage: Arc<dyn Storage> = Arc::new(sql);
        let record = last_attempt(storage.as_ref()).await;
        let reached = graph(storage.as_ref()).await;
        let before = state(storage.as_ref()).await;
        let (bus, seen) = listen();
        let owner = Owner::new(
            storage.clone(),
            finish_spool::open(data).await.unwrap(),
            caller(),
            record.lineage.clone(),
        );
        owner.publish_to(bus);
        assert!(owner.recover().await.unwrap().claims_allowed());

        control.arm(fault).unwrap();
        assert_eq!(owner.submit(record).await, Ok(Disposition::Committed));

        assert_announced(&seen.lock().unwrap(), &reached);
        assert_cascaded(&before, &state(storage.as_ref()).await, &reached);
        control.arm(fault).expect("the finish consumed the fault");
    }
}

#[tokio::test]
async fn a_finish_that_does_not_move_its_task_never_cascades() {
    for case in [
        "stale_epoch",
        "earlier_lineage",
        "run_only",
        "released_only",
        "absent_task",
    ] {
        for kind in ["file", "sqlite"] {
            let f = Fixture::new(kind).await;
            let s = f.storage.as_ref();
            let mut record = last_attempt(s).await;
            match case {
                "stale_epoch" => record.epoch += 1,
                "earlier_lineage" => record.lineage = "synthetic-earlier-lineage".into(),
                _ => {}
            }
            write(s, move |unit| {
                unit.create(dependent("a", TaskStatus::Todo, &[ROOT]))?;
                if matches!(case, "run_only" | "released_only") {
                    let row = unit.get(EntityKind::Run, "run_a_root")?.unwrap();
                    let Entity::Run(mut run) = row.entity else {
                        panic!("expected run")
                    };
                    run.status = RunStatus::Cancelled;
                    unit.update(Entity::Run(run), row.revision)?;
                }
                if case == "run_only" {
                    let lease = unit.get_lease(ROOT)?.unwrap();
                    unit.release_lease(ROOT, &lease.lineage, lease.epoch)?;
                }
                if case == "absent_task" {
                    let row = unit.get(EntityKind::Task, ROOT)?.unwrap();
                    unit.delete(EntityKind::Task, ROOT, row.revision)?;
                }
                Ok(())
            })
            .await;
            let before = state(s).await;

            let attempt = finish_unit(s, caller(), record, false)
                .await
                .unwrap()
                .unwrap();

            let answered = match &attempt.outcome {
                FinishOutcome::Finished(_) => "finished",
                FinishOutcome::RunOnly { .. } => "run_only",
                FinishOutcome::ReleasedOnly { .. } => "released_only",
                FinishOutcome::Refused(_) => "refused",
            };
            assert_eq!(
                answered,
                match case {
                    "stale_epoch" | "earlier_lineage" => "refused",
                    "run_only" => "run_only",
                    "released_only" => "released_only",
                    _ => "finished",
                },
                "{case} {kind}"
            );
            assert!(attempt.events.is_empty(), "{case} {kind}");
            let after = state(s).await;
            assert_eq!(after.tasks["a"], before.tasks["a"], "{case} {kind}");
            assert!(after.intents.is_empty(), "{case} {kind}");
        }
    }
}

#[tokio::test]
async fn concurrent_copies_of_one_finish_cascade_once() {
    for kind in ["file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let s = f.storage.as_ref();
        let record = last_attempt(s).await;
        let reached = graph(s).await;
        let before = state(s).await;

        let (first, second) = tokio::join!(
            finish_unit(s, caller(), record.clone(), false),
            finish_unit(s, caller(), record, false)
        );

        let events: Vec<_> = [first, second]
            .into_iter()
            .flat_map(|attempt| attempt.unwrap().unwrap().events)
            .collect();
        assert_announced(&events, &reached);
        assert_cascaded(&before, &state(s).await, &reached);
    }
}
