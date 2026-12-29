//! Storage-only controls for the saved-off refusal of the local dispatch entry (R44, step 7.10).
//!
//! The later joined proof has to show that a refused `dispatch` gives out nothing. These tests show
//! that the comparison it will use can fail: each writes, straight through storage, a change that
//! the entry must not make, and requires the comparison to name it. Nothing here calls dispatch,
//! builds an engine, starts a daemon or runs a process, so no refusal is proven by these tests.
//!
//! The saved switch exists only on SQLite; the file reference has no port for it. Its controls
//! cover the work rows alone. Each test makes its own invented project in a temporary folder.
#![cfg(target_os = "linux")]

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use orch_core::store::intents::{Intent, IntentPayload};
use orch_core::store::leases::{ClaimOutcome, ClaimedRunOutcome, Lease, NewLease};
use orch_core::store::retries::Retry;
use orch_core::store::{
    Caller, Entity, EntityKind, Filter, Lane, PageRequest, Principal, Record, Storage, StorageExt,
    StoreError,
};
use orch_domain::{Run, TaskStatus};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{
    ConnectionRole, SavedDispatch, SavedDispatchStore, SqliteStorage, StorageOptions, Synchronous,
    open_connection,
};
use orch_infra::storage::v2::FileStorage;
use serde_json::json;

/// The waiting task a local dispatch would pick, and its idle agent.
const TASK: &str = "tsk_r44waiting";
const AGENT: &str = "agt_r44idle";
/// Unrelated work that is already under way, which no control may touch.
const OTHER_TASK: &str = "tsk_r44other";
const OTHER_AGENT: &str = "agt_r44other";
const OTHER_RUN: &str = "run_r44other";
const NEW_RUN: &str = "run_r44new";
const STAMP: &str = "2026-01-01T00:00:00.000Z";
const NOW: i64 = 1_767_225_600_000;
/// More ids than any control issues: the last one read must stay unissued.
const INTENT_IDS: u64 = 8;

fn caller(principal: Principal) -> Caller {
    Caller {
        project: "r44-local-fixture".into(),
        principal,
    }
}

fn owner() -> Caller {
    caller(Principal::Owner {
        identity: "fixture-owner".into(),
    })
}

/// A new private folder for one data directory.
struct Project {
    _temp: tempfile::TempDir,
    data: PathBuf,
}

impl Project {
    fn new() -> Self {
        let temp = tempfile::tempdir().expect("create a private R44 root");
        Self {
            data: temp.path().join("data"),
            _temp: temp,
        }
    }

    fn lock(&self) -> Arc<DataDir> {
        let holder = Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: STAMP.into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        };
        Arc::new(DataDir::acquire(&self.data, &holder).expect("lock the fresh data directory"))
    }

    /// The file reference holds its data directory weakly, so the caller keeps the lock.
    fn file(&self) -> (FileStorage, Arc<DataDir>) {
        let data = self.lock();
        let storage = FileStorage::native(&data).expect("open the file reference");
        (storage, data)
    }

    fn sqlite(&self) -> (SqliteStorage, Arc<DataDir>) {
        let data = self.lock();
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
            .expect("open the SQLite fixture");
        (storage, data)
    }
}

fn task(id: &str, status: TaskStatus, assignee: Option<&str>) -> Entity {
    Entity::Task(Box::new(
        serde_json::from_value(json!({
            "id": id, "title": "Invented R44 task", "description": "", "status": status,
            "priority": 2, "labels": [], "assignee": assignee, "attempts": 1, "max_attempts": 3,
            "workspace_mode": "shared", "created_at": STAMP, "updated_at": STAMP
        }))
        .expect("valid invented task"),
    ))
}

fn agent(id: &str, status: &str, current: Option<&str>) -> Entity {
    Entity::Agent(Box::new(
        serde_json::from_value(json!({
            "id": id, "name": id, "adapter": "shell", "status": status, "autonomous": true,
            "current_task": current, "config": {"command": "/synthetic/never-run"},
            "stats": {"tasks_completed": 0, "tasks_failed": 0, "total_runs": 0,
                      "total_runtime_ms": 0}
        }))
        .expect("valid invented agent"),
    ))
}

fn run(id: &str, task: &str, agent: &str) -> Run {
    serde_json::from_value(json!({
        "id": id, "task_id": task, "agent_id": agent, "attempt": 2, "status": "preparing",
        "started_at": STAMP, "workspace_path": "", "prompt": ""
    }))
    .expect("valid invented run")
}

fn retry(task: &str, due_at: i64) -> Retry {
    Retry {
        task: task.into(),
        attempt: 2,
        due_at,
        error: "invented prior failure".into(),
    }
}

/// A waiting task with a due retry beside unrelated work holding its own run, lease and intent.
async fn seed(store: &dyn Storage) {
    store
        .transaction(owner(), Lane::Entities, |unit| {
            unit.create(task(TASK, TaskStatus::Retrying, None))?;
            unit.create(agent(AGENT, "idle", None))?;
            unit.create(task(OTHER_TASK, TaskStatus::InProgress, Some(OTHER_AGENT)))?;
            unit.create(agent(OTHER_AGENT, "running", Some(OTHER_TASK)))?;
            unit.create(Entity::Run(Box::new(run(
                OTHER_RUN,
                OTHER_TASK,
                OTHER_AGENT,
            ))))?;
            let claimed = unit.claim_lease(
                &NewLease {
                    task: OTHER_TASK.into(),
                    agent: OTHER_AGENT.into(),
                    run: OTHER_RUN.into(),
                },
                NOW,
            )?;
            assert!(matches!(claimed, ClaimOutcome::Granted(_)));
            unit.add_intent(
                &IntentPayload::ProcessStart {
                    run: OTHER_RUN.into(),
                },
                NOW,
            )?;
            unit.put_retry(&retry(TASK, NOW))?;
            unit.put_retry(&retry(OTHER_TASK, NOW + 1_000))?;
            Ok(())
        })
        .await
        .expect("commit the invented rows");
}

/// Every durable row a local dispatch would write.
#[derive(Debug, PartialEq)]
struct Work {
    tasks: Vec<Record>,
    agents: Vec<Record>,
    runs: Vec<Record>,
    retries: Vec<Retry>,
    leases: Vec<Lease>,
    /// Finished intents too, which the pending list would leave out.
    intents: Vec<Intent>,
    /// What a claim of the waiting task would get now. A claim that was made and released leaves
    /// no lease row, only a later epoch here.
    next_claim: ClaimOutcome,
}

impl Work {
    async fn read(store: &dyn Storage) -> Self {
        let view = store.read(owner()).await.expect("read the fixture");
        let mut pages = Vec::new();
        for filter in [
            Filter::Tasks {
                status: None,
                goal: None,
            },
            Filter::Agents,
            Filter::Runs {
                task: None,
                agent: None,
                finished_since: None,
            },
        ] {
            let page = view
                .list(&filter, &PageRequest::default())
                .await
                .expect("list the fixture rows");
            assert!(page.next_cursor.is_none(), "fixture exceeded one page");
            pages.push(page.items);
        }
        let [tasks, agents, runs] = pages.try_into().expect("three entity pages");
        let retries = view
            .read_retries(None, 100)
            .await
            .expect("read the retries");
        assert!(retries.next.is_none(), "fixture exceeded one retry page");
        let leases = view.read_leases().await.expect("read the leases");
        let mut intents = Vec::new();
        for id in 1..=INTENT_IDS {
            if let Some(intent) = view.read_intent(id).await.expect("read an intent") {
                assert!(id < INTENT_IDS, "fixture reached the intent bound");
                intents.push(intent);
            }
        }
        drop(view);
        Self {
            tasks,
            agents,
            runs,
            retries: retries.rows,
            leases,
            intents,
            next_claim: next_claim(store).await,
        }
    }

    /// The parts that differ; a refused dispatch must leave this empty.
    fn changed_from(&self, before: &Self) -> BTreeSet<&'static str> {
        [
            ("tasks", self.tasks != before.tasks),
            ("agents", self.agents != before.agents),
            ("runs", self.runs != before.runs),
            ("retries", self.retries != before.retries),
            ("leases", self.leases != before.leases),
            ("intents", self.intents != before.intents),
            ("next_claim", self.next_claim != before.next_claim),
        ]
        .into_iter()
        .filter_map(|(part, differs)| differs.then_some(part))
        .collect()
    }

    fn assert_unrelated_untouched(&self, before: &Self) {
        for (rows, earlier, id) in [
            (&self.tasks, &before.tasks, OTHER_TASK),
            (&self.agents, &before.agents, OTHER_AGENT),
            (&self.runs, &before.runs, OTHER_RUN),
        ] {
            let was = earlier.iter().find(|row| row.entity.id() == id);
            assert!(was.is_some(), "{id} was not seeded");
            assert_eq!(rows.iter().find(|row| row.entity.id() == id), was);
        }
        let retry = |work: &Self| {
            work.retries
                .iter()
                .find(|row| row.task == OTHER_TASK)
                .cloned()
        };
        let lease = |work: &Self| {
            work.leases
                .iter()
                .find(|row| row.task == OTHER_TASK)
                .cloned()
        };
        assert!(retry(before).is_some() && lease(before).is_some());
        assert_eq!(retry(self), retry(before));
        assert_eq!(lease(self), lease(before));
        assert_eq!(before.intents.len(), 1);
        assert_eq!(self.intents.first(), before.intents.first());
    }
}

/// Claim the waiting task and roll the claim back, which consumes no epoch.
async fn next_claim(store: &dyn Storage) -> ClaimOutcome {
    let seen = Arc::new(Mutex::new(None));
    let kept = seen.clone();
    let rolled_back = store
        .transaction(owner(), Lane::Claims, move |unit| {
            let outcome = unit.claim_lease(
                &NewLease {
                    task: TASK.into(),
                    agent: "agt_r44probe".into(),
                    run: "run_r44probe".into(),
                },
                NOW,
            )?;
            *kept.lock().expect("keep the probe") = Some(outcome);
            Err::<(), _>(StoreError::Unrepresentable)
        })
        .await;
    assert!(matches!(rolled_back, Err(StoreError::Unrepresentable)));
    seen.lock()
        .expect("read the probe")
        .take()
        .expect("the probe claimed")
}

/// One write that a refused local dispatch must not make.
#[derive(Debug, Clone, Copy)]
enum Forbidden {
    Run,
    Claim,
    ReleasedClaim,
    ConsumedRetry,
    Intent,
    /// Everything a successful local dispatch of the waiting task writes.
    WholeStart,
}

impl Forbidden {
    const ALL: [Self; 6] = [
        Self::Run,
        Self::Claim,
        Self::ReleasedClaim,
        Self::ConsumedRetry,
        Self::Intent,
        Self::WholeStart,
    ];

    fn expected(self) -> BTreeSet<&'static str> {
        let parts: &[&str] = match self {
            Self::Run => &["runs"],
            Self::Claim => &["leases", "next_claim"],
            Self::ReleasedClaim => &["next_claim"],
            Self::ConsumedRetry => &["retries"],
            Self::Intent => &["intents"],
            Self::WholeStart => &[
                "tasks",
                "agents",
                "runs",
                "retries",
                "leases",
                "intents",
                "next_claim",
            ],
        };
        parts.iter().copied().collect()
    }

    async fn write(self, store: &dyn Storage) {
        store
            .transaction(owner(), Lane::Claims, move |unit| {
                let lease = NewLease {
                    task: TASK.into(),
                    agent: AGENT.into(),
                    run: NEW_RUN.into(),
                };
                match self {
                    Self::Run => {
                        unit.create(Entity::Run(Box::new(run(NEW_RUN, TASK, AGENT))))?;
                    }
                    Self::Claim => {
                        unit.claim_lease(&lease, NOW)?;
                    }
                    Self::ReleasedClaim => {
                        let ClaimOutcome::Granted(granted) = unit.claim_lease(&lease, NOW)? else {
                            panic!("the waiting task was already held")
                        };
                        unit.release_lease(TASK, &granted.lineage, granted.epoch)?;
                    }
                    Self::ConsumedRetry => {
                        assert!(unit.delete_retry(TASK)?, "no retry to consume");
                    }
                    Self::Intent => {
                        unit.add_intent(
                            &IntentPayload::WorkspaceRemove { task: TASK.into() },
                            NOW,
                        )?;
                    }
                    Self::WholeStart => {
                        let claimed = unit.allocate_claimed_run(run(NEW_RUN, TASK, AGENT), NOW)?;
                        assert!(matches!(claimed, ClaimedRunOutcome::Granted { .. }));
                        unit.add_intent(
                            &IntentPayload::ProcessStart {
                                run: NEW_RUN.into(),
                            },
                            NOW,
                        )?;
                        assert!(unit.delete_retry(TASK)?, "no retry to consume");
                        let row = unit.get(EntityKind::Task, TASK)?.expect("the waiting task");
                        unit.update(
                            task(TASK, TaskStatus::InProgress, Some(AGENT)),
                            row.revision,
                        )?;
                        let row = unit.get(EntityKind::Agent, AGENT)?.expect("the idle agent");
                        unit.update(agent(AGENT, "running", Some(TASK)), row.revision)?;
                    }
                }
                Ok(())
            })
            .await
            .expect("commit the forbidden write");
    }
}

/// Seed, show that reading alone changes nothing, then write and compare.
async fn assert_detects(store: &dyn Storage, forbidden: Forbidden) {
    seed(store).await;
    let before = Work::read(store).await;
    assert_eq!(
        Work::read(store).await.changed_from(&before),
        BTreeSet::new(),
        "reading changed the fixture"
    );

    forbidden.write(store).await;

    let after = Work::read(store).await;
    assert_eq!(
        after.changed_from(&before),
        forbidden.expected(),
        "{forbidden:?}"
    );
    after.assert_unrelated_untouched(&before);
}

fn switch(storage: &SqliteStorage) -> SavedDispatchStore {
    storage
        .saved_dispatch(owner())
        .expect("bind the owner switch")
}

async fn saved(storage: &SqliteStorage) -> SavedDispatch {
    switch(storage)
        .current()
        .await
        .expect("read the switch")
        .expect("a saved switch")
}

#[tokio::test]
async fn r44_local_storage_oracle_detects_forbidden_writes_on_file() {
    for forbidden in Forbidden::ALL {
        let project = Project::new();
        let (store, _data) = project.file();
        assert_detects(&store, forbidden).await;
    }
}

#[tokio::test]
async fn r44_local_storage_oracle_detects_forbidden_writes_on_sqlite() {
    for forbidden in Forbidden::ALL {
        let project = Project::new();
        let (store, _data) = project.sqlite();
        switch(&store).save(false).await.expect("save off");
        let off = saved(&store).await;
        assert!(!off.enabled);

        assert_detects(&store, forbidden).await;

        assert_eq!(saved(&store).await, off, "{forbidden:?} moved the switch");
        store.close().await.expect("close the fixture writer");
    }
}

#[tokio::test]
async fn r44_local_storage_oracle_detects_a_moved_switch_on_sqlite() {
    let project = Project::new();
    let (store, _data) = project.sqlite();
    seed(&store).await;
    switch(&store).save(false).await.expect("save off");
    let off = saved(&store).await;
    let work = Work::read(&store).await;

    switch(&store).save(true).await.expect("override to on");
    let on = saved(&store).await;
    assert!(on.enabled);
    assert_ne!(on, off);
    switch(&store).save(false).await.expect("save off again");
    let again = saved(&store).await;
    assert!(!again.enabled);
    assert_ne!(again, off, "a switch moved there and back looks untouched");

    assert_eq!(
        Work::read(&store).await.changed_from(&work),
        BTreeSet::new()
    );
    store.close().await.expect("close the fixture writer");
}

#[tokio::test]
async fn r44_local_storage_work_survives_reopen_on_file() {
    let project = Project::new();
    let before = {
        let (store, _data) = project.file();
        seed(&store).await;
        Work::read(&store).await
    };

    let (store, _data) = project.file();
    assert_eq!(Work::read(&store).await, before);
}

#[tokio::test]
async fn r44_local_storage_off_and_work_survive_reopen_on_sqlite() {
    let project = Project::new();
    let (before, off) = {
        let (store, _data) = project.sqlite();
        seed(&store).await;
        switch(&store).save(false).await.expect("save off");
        let kept = (Work::read(&store).await, saved(&store).await);
        store.close().await.expect("close the fixture writer");
        kept
    };

    let (store, _data) = project.sqlite();
    assert_eq!(saved(&store).await, off);
    assert_eq!(switch(&store).load().await.expect("read off"), Some(false));
    assert_eq!(Work::read(&store).await, before);
    store.close().await.expect("close the reopened writer");
}

/// The later proof expects an override by anyone but the owner to be refused with both the switch
/// and the work as they were. Storage gives such a caller no handle at all.
#[tokio::test]
async fn r44_local_storage_gives_no_switch_to_a_worker_or_a_task() {
    let project = Project::new();
    let (store, _data) = project.sqlite();
    seed(&store).await;
    switch(&store).save(false).await.expect("save off");
    let off = saved(&store).await;
    let work = Work::read(&store).await;

    for principal in [
        Principal::Worker {
            identity: "fixture-worker".into(),
        },
        Principal::Task {
            identity: "fixture-task".into(),
            task: OTHER_TASK.into(),
            run: OTHER_RUN.into(),
            lineage: "invented".into(),
            epoch: 1,
        },
    ] {
        assert!(matches!(
            store.saved_dispatch(caller(principal)),
            Err(StoreError::Unrepresentable)
        ));
    }

    assert_eq!(saved(&store).await, off);
    assert_eq!(
        Work::read(&store).await.changed_from(&work),
        BTreeSet::new()
    );
    store.close().await.expect("close the fixture writer");
}

/// The later proof expects a dispatch over an unreadable switch to be refused. This is the
/// unreadable state it starts from: no read answers, and no save repairs it unasked.
#[tokio::test]
async fn r44_local_storage_damaged_switch_fails_reads_and_saves() {
    let project = Project::new();
    let (store, data) = project.sqlite();
    seed(&store).await;
    switch(&store).save(false).await.expect("save off");
    let work = Work::read(&store).await;
    let connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the fixture database");
    assert_eq!(
        connection
            .execute(
                "UPDATE daemon_config SET value = 'bad' WHERE key = 'dispatch'",
                [],
            )
            .expect("damage the invented switch"),
        1
    );

    let owned = switch(&store);
    for error in [
        owned.load().await.expect_err("load a damaged switch"),
        owned.current().await.expect_err("read a damaged switch"),
        owned.save(true).await.expect_err("save over damage"),
        owned.save(false).await.expect_err("save over damage"),
    ] {
        assert!(
            matches!(
                error,
                StoreError::Backend(ref cause)
                    if cause.to_string().contains("damaged saved dispatch state")
            ),
            "{error:?}"
        );
    }

    let value: String = connection
        .query_row(
            "SELECT value FROM daemon_config WHERE key = 'dispatch'",
            [],
            |row| row.get(0),
        )
        .expect("read the damaged row");
    assert_eq!(value, "bad");
    drop(connection);
    assert_eq!(
        Work::read(&store).await.changed_from(&work),
        BTreeSet::new()
    );
    store.close().await.expect("close the fixture writer");
}
