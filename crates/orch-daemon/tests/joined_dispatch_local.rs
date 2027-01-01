//! Hosted Linux proofs of the saved dispatch state at the local entries (R44, step 7.10).
//!
//! The storage-only controls write changes that a refusal must not make and require the same work
//! comparison to name them. Only the joined tests build the inactive runtime and call dispatch.
//! Those that reach a start run a bootstrap that records itself and exits, so no agent ever runs.
//! Each runtime of the step 7.10 cases takes one request, and they read and write the database
//! only while no runtime lives.
//!
//! The saved switch exists only on SQLite; the file reference has no port for it. Its controls
//! cover the work rows alone. Each test makes its own invented project in a temporary folder.
//!
//! The `r157_local_*` cases are the reservation outcomes of issue 157 at the same local entries.
#![cfg(target_os = "linux")]

use std::collections::BTreeSet;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use orch_core::clock::{Clock, iso_from_epoch_ms};

use orch_core::store::intents::{Intent, IntentPayload};
use orch_core::store::leases::{ClaimOutcome, ClaimedRunOutcome, Lease, NewLease};
use orch_core::store::request_keys::RequestScope;
use orch_core::store::retries::Retry;
use orch_core::store::{
    Caller, Entity, EntityKind, Filter, Lane, PageRequest, Principal, Record, Storage, StorageExt,
    StoreError, UnitOfWork,
};
use orch_domain::{Run, RunStatus, TaskStatus};
use orch_engine::container::{
    EngineSeams, NativeCompletion, NativeDispatch, NativeRuntime, NativeStop,
};
use orch_engine::joined_controls::{Book, Controls};
use orch_engine::maintenance::dispatch::DispatchReason;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::process::EnvSnapshot;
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
/// The bound on one whole joined proof, under the 60 s at which the draft profile stops a test.
const CASE: Duration = Duration::from_secs(50);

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
    temp: tempfile::TempDir,
    data: PathBuf,
}

impl Project {
    fn new() -> Self {
        let temp = tempfile::tempdir().expect("create a private R44 root");
        Self {
            data: temp.path().join("data"),
            temp,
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
    agent_with_command(id, status, current, "/synthetic/never-run")
}

fn agent_with_command(id: &str, status: &str, current: Option<&str>, command: &str) -> Entity {
    Entity::Agent(Box::new(
        serde_json::from_value(json!({
            "id": id, "name": id, "adapter": "shell", "status": status, "autonomous": true,
            "current_task": current, "config": {"command": command},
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

fn seed_waiting(unit: &mut dyn UnitOfWork, command: &str) -> Result<(), StoreError> {
    unit.create(task(TASK, TaskStatus::Retrying, None))?;
    unit.create(agent_with_command(AGENT, "idle", None, command))?;
    unit.put_retry(&retry(TASK, NOW))
}

/// A waiting task with a due retry beside unrelated work holding its own run, lease and intent.
async fn seed(store: &dyn Storage) {
    store
        .transaction(owner(), Lane::Entities, |unit| {
            seed_waiting(unit, "/synthetic/never-run")?;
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
                    Self::WholeStart => write_whole_start(unit)?,
                }
                Ok(())
            })
            .await
            .expect("commit the forbidden write");
    }
}

/// Everything a successful local start of the waiting task writes, bar its receipt.
fn write_whole_start(unit: &mut dyn UnitOfWork) -> Result<(), StoreError> {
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
    Ok(())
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

async fn write_fixture_program(root: &Path, name: &str, program: &[u8]) -> PathBuf {
    let path = root.join(name);
    tokio::fs::write(&path, program)
        .await
        .expect("write the fixture program");
    tokio::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700))
        .await
        .expect("make the fixture program executable");
    path
}

#[tokio::test]
async fn r44_local_fresh_dispatch_is_refused_without_work_when_saved_off() {
    let project = Project::new();
    let root = project.temp.path().join("project");
    tokio::fs::create_dir_all(root.join(".orchestry"))
        .await
        .expect("create the invented project");
    let image = write_fixture_program(
        &root,
        "fixture-bootstrap",
        b"#!/bin/sh\nset -eu\nprintf 'started\\n' >> \"$0.starts\"\nexit 97\n",
    )
    .await;
    let agent_program = write_fixture_program(
        &root,
        "fake-agent",
        b"#!/bin/sh\nset -eu\nprintf 'started\\n' >> \"$0.starts\"\n",
    )
    .await;
    write_fixture_program(&root, "bash", b"#!/bin/sh\nexec /bin/sh -c \"$2\"\n").await;
    let program_path = agent_program.to_str().expect("UTF-8 fake agent path");
    let command = format!("exec '{}'", program_path.replace('\'', "'\\''"));

    // No orphaned runs or holds for startup recovery to settle in this case.
    let (store, data) = project.sqlite();
    store
        .transaction(owner(), Lane::Entities, move |unit| {
            seed_waiting(unit, &command)
        })
        .await
        .expect("seed one due retry and its idle local agent");
    switch(&store).save(false).await.expect("save off");
    let off = saved(&store).await;
    assert!(!off.enabled, "the fixture must persist off");
    let before = Work::read(&store).await;
    assert!(matches!(before.next_claim, ClaimOutcome::Granted(_)));
    store.close().await.expect("close the seed writer");
    drop(store);

    let runtime = tokio::time::timeout(
        Duration::from_secs(30),
        NativeRuntime::build(
            root.clone(),
            data,
            owner(),
            image,
            EnvSnapshot {
                base: vec![
                    ("HOME".into(), root.clone().into_os_string()),
                    ("PATH".into(), root.clone().into_os_string()),
                ],
                forced: vec![],
            },
            EngineSeams {
                global_config_path: Some(root.join("global.yml")),
                claude_prompt_directory: Some(root.join("claude-prompts")),
                ..Default::default()
            },
        ),
    )
    .await
    .expect("build the inactive runtime within the test bound")
    .expect("build over the seeded SQLite project");
    let controls = Arc::new(Controls::new(Instant::now));
    let startup = runtime
        .serve_dispatch(controls.clone(), false, None, None)
        .await
        .expect("serve the persisted switch without an override");
    controls.step(Book::activate);

    let answer = tokio::time::timeout(Duration::from_secs(30), async {
        runtime
            .dispatch(NativeDispatch {
                task: TASK.into(),
                agent: AGENT.into(),
                key: "r44-local-fresh-off".into(),
                explicit: false,
            })
            .await?
            .wait()
            .await
    })
    .await;

    let mut stop = runtime.stop();
    let stopped = stop
        .wait()
        .await
        .as_ref()
        .expect("close the inactive runtime");
    assert_eq!(stopped.failed, 0, "{stopped:?}");
    assert_eq!(stopped.restart_remaining, 0, "{stopped:?}");
    assert!(stopped.workspace_outstanding.is_empty(), "{stopped:?}");

    let completion = answer
        .expect("settle the local request within the test bound")
        .expect("receive a decided local dispatch result");
    assert!(!startup.enabled, "the served switch must be off");
    assert_eq!(startup.reason, DispatchReason::Saved);
    assert_eq!(
        completion.block_kind(),
        Some("switched_off"),
        "{completion:?}"
    );
    assert!(
        !tokio::fs::try_exists(root.join("fake-agent.starts"))
            .await
            .expect("check the fake agent marker"),
        "the refused dispatch ran the fake agent"
    );
    assert!(
        !tokio::fs::try_exists(root.join("fixture-bootstrap.starts"))
            .await
            .expect("check the bootstrap marker"),
        "the refused dispatch executed the fixture bootstrap"
    );

    let (store, _data) = project.sqlite();
    assert_eq!(
        Work::read(&store).await.changed_from(&before),
        BTreeSet::new()
    );
    assert_eq!(
        saved(&store).await,
        off,
        "the saved switch or its revision changed"
    );
    store.close().await.expect("close the reopened writer");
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

/// The columns of a stored request receipt that a proof can name in advance.
#[derive(Debug, PartialEq)]
struct Stored {
    identity: String,
    project: String,
    scope_run: String,
    epoch: i64,
    key: String,
    operation: String,
    state: String,
    result: Option<String>,
    truncated: bool,
}

/// One row of the request receipts, whole, so that a rewritten one compares unequal.
#[derive(Debug, PartialEq)]
struct Receipt {
    stored: Stored,
    request_hash: String,
    created_at: i64,
    expires_at: i64,
}

/// The receipt of one start: the owner's `key`, holding `run`.
fn owner_start(key: &str, run: &str) -> Stored {
    Stored {
        identity: "fixture-owner".into(),
        project: "r44-local-fixture".into(),
        scope_run: String::new(),
        epoch: 0,
        key: key.into(),
        operation: "run.start".into(),
        state: "done".into(),
        result: Some(run.into()),
        truncated: false,
    }
}

fn stored(receipts: &[Receipt]) -> Vec<&Stored> {
    receipts.iter().map(|receipt| &receipt.stored).collect()
}

/// Every request receipt on file. The port shows none outside the writer's own transaction, and a
/// lookup there needs the request hash, so the rows are read as they are.
fn receipts(data: &DataDir) -> Vec<Receipt> {
    let connection = open_connection(data, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open the fixture database to read");
    let mut statement = connection
        .prepare(
            "SELECT identity_id, project_id, run_id, epoch, key, op, state, result, \
             result_truncated, req_sha256, created_at, expires_at \
             FROM request_keys ORDER BY identity_id, project_id, run_id, epoch, key",
        )
        .expect("prepare the receipt read");
    statement
        .query_map([], |row| {
            Ok(Receipt {
                stored: Stored {
                    identity: row.get(0)?,
                    project: row.get(1)?,
                    scope_run: row.get(2)?,
                    epoch: row.get(3)?,
                    key: row.get(4)?,
                    operation: row.get(5)?,
                    state: row.get(6)?,
                    result: row.get(7)?,
                    truncated: row.get(8)?,
                },
                request_hash: row.get(9)?,
                created_at: row.get(10)?,
                expires_at: row.get(11)?,
            })
        })
        .expect("read the receipts")
        .map(|row| row.expect("read one receipt"))
        .collect()
}

/// The joined proofs name the started run through the receipts on file. No receipt, another run,
/// a receipt under another key and one more beside the start must each read differently.
#[tokio::test]
async fn r44_local_storage_receipts_show_a_missing_wrong_or_extra_run() {
    const KEY: &str = "r44-local-control-key";
    const OTHER_KEY: &str = "r44-local-control-refused";
    let cases: [(&[(&str, &str)], bool); 5] = [
        (&[], false),
        (&[(KEY, OTHER_RUN)], false),
        (&[(OTHER_KEY, NEW_RUN)], false),
        (&[(KEY, NEW_RUN), (OTHER_KEY, NEW_RUN)], false),
        (&[(KEY, NEW_RUN)], true),
    ];
    let expected = owner_start(KEY, NEW_RUN);

    for (written, matches) in cases {
        let project = Project::new();
        let (store, data) = project.sqlite();
        for &(key, run) in written {
            let scope = RequestScope::of(&owner(), key).expect("a well-formed key");
            store
                .transaction(owner(), Lane::Claims, move |unit| {
                    unit.store_request_key(&scope, "run.start", &"a".repeat(64), run, NOW)
                })
                .await
                .expect("store an invented receipt");
        }
        store.close().await.expect("close the fixture writer");

        let on_file = receipts(&data);
        assert_eq!(
            stored(&on_file) == [&expected],
            matches,
            "{written:?} read as {on_file:?}"
        );
    }
}

/// Between runtimes the joined proofs read and write through the fixture, taking the data
/// directory's lock anew each time. The unreadable case relies on those reads working over a
/// damaged switch row. No runtime is built here.
#[tokio::test]
async fn r44_local_storage_fixture_reads_a_damaged_switch_between_locks() {
    let seeded = Seeded::new(true).await;
    seeded.assert_untouched().await;
    let (value, revision) = seeded.switch_row();

    seeded.write_switch_value("bad");
    seeded.assert_untouched().await;
    assert_eq!(seeded.switch_row(), ("bad".into(), revision));

    seeded.write_switch_value(&value);
    assert_eq!(seeded.saved_switch().await, seeded.switch);
    seeded.assert_comparison_sees_writes().await;
}

/// The proofs below ask a joined SQLite runtime for work, so they are for hosted CI only.
fn require_hosted_local_proof() {
    assert_eq!(
        std::env::var("GITHUB_ACTIONS").as_deref(),
        Ok("true"),
        "joined local dispatch proof requires hosted CI"
    );
}

async fn within_case<T>(proof: impl Future<Output = T>) -> T {
    tokio::time::timeout(CASE, proof)
        .await
        .expect("finish the whole proof within its bound")
}

/// Put one request to a built runtime. No refusal to admit it is retried: each runtime takes one
/// request only, so no earlier job can still hold the task.
async fn request(runtime: &NativeRuntime, key: &str, by_owner: bool) -> NativeCompletion {
    request_as(runtime, key, by_owner, false).await
}

fn local_request(agent: &str, key: &str, explicit: bool) -> NativeDispatch {
    NativeDispatch {
        task: TASK.into(),
        agent: agent.into(),
        key: key.into(),
        explicit,
    }
}

async fn request_as(
    runtime: &NativeRuntime,
    key: &str,
    by_owner: bool,
    explicit: bool,
) -> NativeCompletion {
    let request = local_request(AGENT, key, explicit);
    let admitted = if by_owner {
        runtime.dispatch_for_owner(&owner(), request).await
    } else {
        runtime.dispatch(request).await
    };
    admitted
        .unwrap_or_else(|error| panic!("the local request was not admitted: {error:?}"))
        .wait()
        .await
        .expect("receive a decided local dispatch result")
}

async fn stop_cleanly(mut stop: NativeStop) {
    let stopped = stop.wait().await.as_ref().expect("close the runtime");
    assert_eq!(stopped.failed, 0, "{stopped:?}");
    assert_eq!(stopped.restart_remaining, 0, "{stopped:?}");
    assert!(stopped.workspace_outstanding.is_empty(), "{stopped:?}");
}

/// The work and the receipts on file at one moment with no runtime alive.
#[derive(Debug)]
struct OnFile {
    work: Work,
    receipts: Vec<Receipt>,
}

/// One invented project with a saved switch and a waiting task, before any runtime is built.
///
/// A runtime holds the data directory's exclusive lock until its stop has ended. Every read and
/// write of this fixture takes that lock, so none can run beside a live runtime.
struct Seeded {
    project: Project,
    root: PathBuf,
    image: PathBuf,
    /// One line for each start of the bootstrap image.
    witness: PathBuf,
    switch: SavedDispatch,
    before: Work,
    /// The clock of every runtime built from here on; the system clock when unset.
    clock: Option<Arc<PinnedClock>>,
}

impl Seeded {
    async fn new(enabled: bool) -> Self {
        Self::with_rows(enabled, seed_waiting).await
    }

    /// `rows` receives the fake agent's command.
    async fn with_rows(
        enabled: bool,
        rows: impl FnOnce(&mut dyn UnitOfWork, &str) -> Result<(), StoreError> + Send + 'static,
    ) -> Self {
        let project = Project::new();
        let root = project.temp.path().join("project");
        tokio::fs::create_dir_all(root.join(".orchestry"))
            .await
            .expect("create the invented project");
        let recorder = write_fixture_program(
            &root,
            "fixture-recorder",
            b"#!/bin/sh\nset -eu\nprintf 'started\\n' >> \"$0.starts\"\nexit 97\n",
        )
        .await;
        // The engine runs the image through a close-on-exec descriptor, which a shell cannot
        // open again. The image therefore only names the recorder as its interpreter.
        let interpreter = format!("#!{}\n", recorder.to_str().expect("UTF-8 recorder path"));
        assert!(
            interpreter.len() < 256,
            "the kernel would cut the line short"
        );
        let image = write_fixture_program(&root, "fixture-image", interpreter.as_bytes()).await;
        let agent_program = write_fixture_program(
            &root,
            "fake-agent",
            b"#!/bin/sh\nset -eu\nprintf 'started\\n' >> \"$0.starts\"\n",
        )
        .await;
        write_fixture_program(&root, "bash", b"#!/bin/sh\nexec /bin/sh -c \"$2\"\n").await;
        let program_path = agent_program.to_str().expect("UTF-8 fake agent path");
        let command = format!("exec '{}'", program_path.replace('\'', "'\\''"));

        let (store, _data) = project.sqlite();
        store
            .transaction(owner(), Lane::Entities, move |unit| rows(unit, &command))
            .await
            .expect("seed the invented task and its idle local agent");
        switch(&store).save(enabled).await.expect("save the switch");
        let kept = saved(&store).await;
        assert_eq!(kept.enabled, enabled);
        let before = Work::read(&store).await;
        assert!(matches!(before.next_claim, ClaimOutcome::Granted(_)));
        assert!(before.runs.is_empty() && before.leases.is_empty() && before.intents.is_empty());
        store.close().await.expect("close the seed writer");

        Self {
            witness: root.join("fixture-recorder.starts"),
            project,
            root,
            image,
            switch: kept,
            before,
            clock: None,
        }
    }

    /// The built runtime, never served, so each request reads the saved row.
    async fn build(&self) -> NativeRuntime {
        NativeRuntime::build(
            self.root.clone(),
            self.project.lock(),
            owner(),
            self.image.clone(),
            EnvSnapshot {
                base: vec![
                    ("HOME".into(), self.root.clone().into_os_string()),
                    ("PATH".into(), self.root.clone().into_os_string()),
                ],
                forced: vec![],
            },
            self.seams(),
        )
        .await
        .expect("build over the seeded SQLite project")
    }

    fn seams(&self) -> EngineSeams {
        let mut seams = EngineSeams {
            global_config_path: Some(self.root.join("global.yml")),
            claude_prompt_directory: Some(self.root.join("claude-prompts")),
            ..Default::default()
        };
        if let Some(clock) = &self.clock {
            seams.clock = clock.clone();
        }
        seams
    }

    /// One runtime for one request that must give out no work, so its stop has to be clean.
    async fn ask_without_start(&self, key: &str, by_owner: bool) -> NativeCompletion {
        self.ask_without_start_as(key, by_owner, false).await
    }

    async fn ask_without_start_as(
        &self,
        key: &str,
        by_owner: bool,
        explicit: bool,
    ) -> NativeCompletion {
        let runtime = self.build().await;
        let completion = request_as(&runtime, key, by_owner, explicit).await;
        stop_cleanly(runtime.stop()).await;
        completion
    }

    /// One runtime for one request that starts. Its stop is recorded and not required to be
    /// clean: until the ordered Stop is repaired (step S3) it can report a lost run where no
    /// output was lost. It must still give the data directory back, or the next read fails.
    async fn ask_to_start(&self, key: &str, by_owner: bool) -> NativeCompletion {
        self.ask_to_start_as(key, by_owner, false).await
    }

    async fn ask_to_start_as(&self, key: &str, by_owner: bool, explicit: bool) -> NativeCompletion {
        let runtime = self.build().await;
        let completion = request_as(&runtime, key, by_owner, explicit).await;
        let mut stop = runtime.stop();
        let result = stop.wait().await;
        eprintln!("joined local proof stop result: {result:?}");
        completion
    }

    async fn on_file(&self) -> OnFile {
        let (store, data) = self.project.sqlite();
        let work = Work::read(&store).await;
        let receipts = receipts(&data);
        store.close().await.expect("close the observing writer");
        OnFile { work, receipts }
    }

    async fn saved_switch(&self) -> SavedDispatch {
        let (store, _data) = self.project.sqlite();
        let kept = saved(&store).await;
        store.close().await.expect("close the observing writer");
        kept
    }

    /// The raw switch row, which no switch read answers once it is damaged.
    fn switch_row(&self) -> (String, i64) {
        let data = self.project.lock();
        let connection = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
            .expect("open the fixture database to read");
        connection
            .query_row(
                "SELECT value, revision FROM daemon_config WHERE key = 'dispatch'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("read the raw invented switch")
    }

    fn write_switch_value(&self, value: &str) {
        let data = self.project.lock();
        let connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open the fixture database");
        assert_eq!(
            connection
                .execute(
                    "UPDATE daemon_config SET value = ?1 WHERE key = 'dispatch'",
                    [value],
                )
                .expect("write the invented switch"),
            1
        );
    }

    async fn starts(&self) -> usize {
        match tokio::fs::read_to_string(&self.witness).await {
            Ok(lines) => {
                assert!(
                    lines.lines().all(|line| line == "started"),
                    "invalid bootstrap witness: {lines:?}"
                );
                lines.lines().count()
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
            Err(error) => panic!("read the bootstrap witness: {error}"),
        }
    }

    async fn assert_agent_never_ran(&self) {
        assert!(
            !tokio::fs::try_exists(self.root.join("fake-agent.starts"))
                .await
                .expect("check the fake agent marker"),
            "the fake agent ran"
        );
    }

    /// Nothing but refusals so far: no work, no receipt and no start.
    async fn assert_untouched(&self) {
        let now = self.on_file().await;
        assert_eq!(now.work.changed_from(&self.before), BTreeSet::new());
        assert_eq!(now.receipts, [], "a refusal left a receipt");
        assert_eq!(self.starts().await, 0, "the refusal started the bootstrap");
        self.assert_agent_never_ran().await;
    }

    /// One start was made and settled: one run of the waiting task, failed by the bootstrap's
    /// exit, its lease released, the key's receipt naming that run, and one recorded bootstrap
    /// start. Returns the rows and the run's id.
    async fn assert_one_start(&self, completion: &NativeCompletion, key: &str) -> (OnFile, String) {
        assert!(
            !completion.blocked() && !completion.replayed() && !completion.failed(),
            "{completion:?}"
        );
        let after = self.on_file().await;
        let [row] = after.work.runs.as_slice() else {
            panic!("expected one run, got {:?}", after.work.runs);
        };
        let Entity::Run(run) = &row.entity else {
            panic!("expected a run, got {row:?}");
        };
        assert_eq!((run.task_id.as_str(), run.agent_id.as_str()), (TASK, AGENT));
        assert_eq!(run.status, RunStatus::Failed, "{run:?}");
        assert!(after.work.leases.is_empty(), "{:?}", after.work.leases);
        let run = run.id.clone();
        assert_eq!(stored(&after.receipts), [&owner_start(key, &run)]);
        assert_eq!(self.starts().await, 1);
        self.assert_agent_never_ran().await;
        (after, run)
    }

    /// Build and stop once with no request, so that whatever a restart itself settles is done
    /// before the rows that a later request must leave alone are taken. It may not add, drop or
    /// rewrite a run or a receipt, take a lease or start anything.
    async fn restart_idle(&self, after: &OnFile) -> OnFile {
        stop_cleanly(self.build().await.stop()).await;
        let settled = self.on_file().await;
        assert_eq!(settled.work.runs, after.work.runs);
        assert!(settled.work.leases.is_empty(), "{:?}", settled.work.leases);
        assert_eq!(settled.receipts, after.receipts);
        assert_eq!(self.starts().await, 1);
        settled
    }

    /// Since `settled` nothing was written: the same rows, the same receipts and the one start.
    async fn assert_unchanged_since(&self, settled: &OnFile) {
        let now = self.on_file().await;
        assert_eq!(now.work.changed_from(&settled.work), BTreeSet::new());
        assert_eq!(now.receipts, settled.receipts, "the receipts changed");
        assert_eq!(self.starts().await, 1);
        self.assert_agent_never_ran().await;
    }

    /// The comparison that the refusals rest on must see a run, a lease and an intent. These
    /// writes spoil the fixture, so they come last.
    async fn assert_comparison_sees_writes(&self) {
        let (store, _data) = self.project.sqlite();
        for forbidden in [Forbidden::Run, Forbidden::Claim, Forbidden::Intent] {
            let before = Work::read(&store).await;
            forbidden.write(&store).await;
            assert_eq!(
                Work::read(&store).await.changed_from(&before),
                forbidden.expected(),
                "{forbidden:?}"
            );
        }
        store.close().await.expect("close the control writer");
    }
}

#[tokio::test]
async fn r44_local_owner_start_passes_while_saved_off_and_automatic_stays_refused() {
    require_hosted_local_proof();
    within_case(async {
        let seeded = Seeded::new(false).await;
        let key = "r44-local-owner-override";

        let refused = seeded.ask_without_start(key, false).await;
        assert_eq!(refused.block_kind(), Some("switched_off"), "{refused:?}");
        seeded.assert_untouched().await;

        // The same key: the refusal left no receipt for the owner's request to replay.
        let owned = seeded.ask_to_start(key, true).await;
        let (after, _) = seeded.assert_one_start(&owned, key).await;
        let settled = seeded.restart_idle(&after).await;

        let still = seeded
            .ask_without_start("r44-local-after-owner", false)
            .await;
        assert_eq!(still.block_kind(), Some("switched_off"), "{still:?}");
        seeded.assert_unchanged_since(&settled).await;
        assert_eq!(
            seeded.saved_switch().await,
            seeded.switch,
            "the saved switch or its revision changed"
        );

        seeded.assert_comparison_sees_writes().await;
    })
    .await;
}

#[tokio::test]
async fn r44_local_unreadable_switch_refuses_owner_and_automatic() {
    require_hosted_local_proof();
    within_case(async {
        // Saved on: an entry that overlooked the damage would have work to start.
        let seeded = Seeded::new(true).await;
        let (value, revision) = seeded.switch_row();
        seeded.write_switch_value("bad");

        // One key for both: neither refusal may leave a receipt for the next request to replay.
        for by_owner in [false, true] {
            let refused = seeded
                .ask_without_start("r44-local-damaged-row", by_owner)
                .await;
            assert_eq!(
                refused.block_kind(),
                Some("switch_unreadable"),
                "by owner {by_owner}: {refused:?}"
            );
            assert_eq!(
                seeded.switch_row(),
                ("bad".into(), revision),
                "dispatch changed the damaged row, by owner {by_owner}"
            );
            seeded.assert_untouched().await;
        }

        seeded.write_switch_value(&value);
        assert_eq!(seeded.saved_switch().await, seeded.switch);
        seeded.assert_comparison_sees_writes().await;
    })
    .await;
}

#[tokio::test]
async fn r44_local_saved_on_starts_once_and_replays_after_off() {
    require_hosted_local_proof();
    within_case(async {
        let seeded = Seeded::new(true).await;
        let key = "r44-local-claim-then-off";

        let started = seeded.ask_to_start(key, false).await;
        let (after, run) = seeded.assert_one_start(&started, key).await;

        let (store, data) = seeded.project.sqlite();
        switch(&store).save(false).await.expect("save off");
        let off = saved(&store).await;
        assert!(!off.enabled);
        store.close().await.expect("close the switch writer");
        drop((store, data));
        let settled = seeded.restart_idle(&after).await;

        // A later runtime has only the stored receipt to answer from. The public completion
        // shows the run it replays through its derived Debug and in no other way.
        let replayed = seeded.ask_without_start(key, false).await;
        assert!(replayed.replayed(), "{replayed:?}");
        assert_eq!(
            format!("{replayed:?}"),
            format!("Completion(Ok(Replay(Some({run:?}))))"),
            "the replay did not return the first run"
        );
        let refused = seeded
            .ask_without_start("r44-local-new-after-off", false)
            .await;
        assert_eq!(refused.block_kind(), Some("switched_off"), "{refused:?}");
        seeded.assert_unchanged_since(&settled).await;
        assert_eq!(seeded.saved_switch().await, off);

        seeded.assert_comparison_sees_writes().await;
    })
    .await;
}

#[tokio::test]
async fn r44_local_shutdown_seal_refuses_a_fresh_start() {
    require_hosted_local_proof();
    within_case(async {
        // Saved on, so that the seal refuses and not the switch.
        let seeded = Seeded::new(true).await;

        for by_owner in [false, true] {
            let runtime = seeded.build().await;
            let admitted = tokio::time::Instant::now();
            runtime.seal(admitted);
            let refused = request(&runtime, "r44-local-after-seal", by_owner).await;
            assert_eq!(
                refused.block_kind(),
                Some("shutting_down"),
                "by owner {by_owner}: {refused:?}"
            );
            stop_cleanly(runtime.stop_admitted(admitted)).await;
            seeded.assert_untouched().await;
        }

        assert_eq!(seeded.saved_switch().await, seeded.switch);
        seeded.assert_comparison_sees_writes().await;
    })
    .await;
}

// Issue 157: the reservation outcomes a local caller sees.

const SECOND_AGENT: &str = "agt_r157second";

/// A clock that moves only when a case moves it, handed to the built runtime.
struct PinnedClock(AtomicI64);

impl PinnedClock {
    fn at(now_ms: i64) -> Arc<Self> {
        Arc::new(Self(AtomicI64::new(now_ms)))
    }

    fn set(&self, now_ms: i64) {
        self.0.store(now_ms, Ordering::SeqCst);
    }
}

impl Clock for PinnedClock {
    fn now_ms(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }

    fn now_iso(&self) -> String {
        iso_from_epoch_ms(self.now_ms())
    }
}

/// Makes SQLite refuse the last write of a start, its receipt.
fn refuse_receipts(data: &DataDir) {
    open_connection(data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the fixture database")
        .execute_batch(
            "CREATE TRIGGER r157_refuse_receipt BEFORE INSERT ON request_keys \
             BEGIN SELECT RAISE(ABORT, 'r157 synthetic receipt failure'); END",
        )
        .expect("install the invented write failure");
}

fn allow_receipts(data: &DataDir) {
    open_connection(data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the fixture database")
        .execute_batch("DROP TRIGGER r157_refuse_receipt")
        .expect("remove the invented write failure");
}

/// One task assigned to nobody, beside one idle agent.
fn seed_one_task(
    unit: &mut dyn UnitOfWork,
    command: &str,
    status: TaskStatus,
    attempts: u32,
    labels: &[&str],
) -> Result<(), StoreError> {
    let row = serde_json::from_value(json!({
        "id": TASK, "title": "Invented #157 task", "description": "", "status": status,
        "priority": 2, "labels": labels, "attempts": attempts, "max_attempts": 3,
        "workspace_mode": "shared", "created_at": STAMP, "updated_at": STAMP
    }))
    .expect("valid invented task");
    unit.create(Entity::Task(Box::new(row)))?;
    unit.create(agent_with_command(AGENT, "idle", None, command))?;
    Ok(())
}

fn only_task(work: &Work) -> &orch_domain::Task {
    let [row] = work.tasks.as_slice() else {
        panic!("expected one task, got {:?}", work.tasks);
    };
    let Entity::Task(task) = &row.entity else {
        panic!("expected a task, got {row:?}");
    };
    task
}

fn only_run(work: &Work) -> &Run {
    let [row] = work.runs.as_slice() else {
        panic!("expected one run, got {:?}", work.runs);
    };
    let Entity::Run(run) = &row.entity else {
        panic!("expected a run, got {row:?}");
    };
    run
}

impl Seeded {
    /// What the owner's approval does to the fixture: the label goes.
    async fn release_approval(&self) {
        let (store, _data) = self.project.sqlite();
        store
            .transaction(owner(), Lane::Entities, |unit| {
                let row = unit.get(EntityKind::Task, TASK)?.expect("the held task");
                let Entity::Task(mut task) = row.entity else {
                    panic!("expected a task");
                };
                task.labels.clear();
                unit.update(Entity::Task(task), row.revision)?;
                Ok(())
            })
            .await
            .expect("release the held task");
        store.close().await.expect("close the approving writer");
    }
}

/// The control behind the rollback proof: the invented failure refuses the receipt, and one
/// transaction of a whole start then leaves nothing behind.
#[tokio::test]
async fn r157_local_storage_refused_receipt_rolls_back_the_whole_start_on_sqlite() {
    const KEY: &str = "r157-local-control-key";
    let project = Project::new();
    let (store, data) = project.sqlite();
    seed(&store).await;
    let before = Work::read(&store).await;
    let reached = Arc::new(AtomicBool::new(false));
    let start = || {
        let scope = RequestScope::of(&owner(), KEY).expect("a well-formed key");
        let reached = reached.clone();
        store.transaction(owner(), Lane::Claims, move |unit| {
            write_whole_start(unit)?;
            reached.store(true, Ordering::SeqCst);
            unit.store_request_key(&scope, "run.start", &"a".repeat(64), NEW_RUN, NOW)
        })
    };

    refuse_receipts(&data);
    let error = start()
        .await
        .expect_err("the receipt write must be refused");
    // The port hides SQLite's words, so the flag shows where the unit failed.
    assert!(matches!(error, StoreError::Backend(_)), "{error:?}");
    assert!(
        reached.load(Ordering::SeqCst),
        "the unit failed before its receipt write"
    );
    assert_eq!(
        Work::read(&store).await.changed_from(&before),
        BTreeSet::new()
    );
    assert_eq!(receipts(&data), []);

    allow_receipts(&data);
    start()
        .await
        .expect("the same writes commit without the failure");
    assert_eq!(
        Work::read(&store).await.changed_from(&before),
        Forbidden::WholeStart.expected()
    );
    assert_eq!(stored(&receipts(&data)), [&owner_start(KEY, NEW_RUN)]);
    store.close().await.expect("close the fixture writer");
}

#[tokio::test]
async fn r157_local_awaiting_approval_task_starts_only_after_the_label_goes() {
    require_hosted_local_proof();
    within_case(async {
        let seeded = Seeded::with_rows(true, |unit, command| {
            seed_one_task(unit, command, TaskStatus::Todo, 0, &["awaiting-approval"])
        })
        .await;
        let key = "r157-local-approval";

        for by_owner in [false, true] {
            let refused = seeded.ask_without_start(key, by_owner).await;
            assert_eq!(
                refused.block_kind(),
                Some("unavailable"),
                "by owner {by_owner}: {refused:?}"
            );
            seeded.assert_untouched().await;
        }

        // Nothing but the label changes, and the same key then starts.
        seeded.release_approval().await;
        let started = seeded.ask_to_start(key, false).await;
        seeded.assert_one_start(&started, key).await;
    })
    .await;
}

#[tokio::test]
async fn r157_local_awaiting_approval_rerun_is_refused_without_a_budget_reset() {
    require_hosted_local_proof();
    within_case(async {
        let seeded = Seeded::with_rows(true, |unit, command| {
            seed_one_task(unit, command, TaskStatus::Failed, 3, &["awaiting-approval"])
        })
        .await;
        let key = "r157-local-held-rerun";

        for by_owner in [false, true] {
            let refused = seeded.ask_without_start_as(key, by_owner, true).await;
            assert_eq!(
                refused.block_kind(),
                Some("unavailable"),
                "by owner {by_owner}: {refused:?}"
            );
            // The task row is compared whole, its three spent attempts included.
            seeded.assert_untouched().await;
        }

        seeded.release_approval().await;
        let started = seeded.ask_to_start_as(key, false, true).await;
        let (after, _) = seeded.assert_one_start(&started, key).await;
        assert_eq!(only_run(&after.work).attempt, 1);
    })
    .await;
}

#[tokio::test]
async fn r157_local_spent_retry_budget_fails_the_task_without_a_run_and_stays_refused() {
    require_hosted_local_proof();
    within_case(async {
        let seeded = Seeded::with_rows(true, |unit, command| {
            seed_one_task(unit, command, TaskStatus::Retrying, 3, &[])?;
            unit.put_retry(&retry(TASK, NOW))
        })
        .await;

        let exhausted = seeded.ask_without_start("r157-local-spent", false).await;
        assert_eq!(format!("{exhausted:?}"), "Completion(Ok(Exhausted(1)))");
        let after = seeded.on_file().await;
        assert_eq!(
            after.work.changed_from(&seeded.before),
            BTreeSet::from(["tasks", "retries"])
        );
        let task = only_task(&after.work);
        assert_eq!((task.status, task.attempts), (TaskStatus::Failed, 3));
        assert_eq!(after.work.retries, []);
        assert_eq!(after.receipts, [], "an exhaustion is not a start");

        let again = seeded
            .ask_without_start("r157-local-spent-again", false)
            .await;
        assert_eq!(again.block_kind(), Some("unavailable"), "{again:?}");
        let later = seeded.on_file().await;
        assert_eq!(later.work.changed_from(&after.work), BTreeSet::new());
        assert_eq!(later.receipts, []);
        assert_eq!(seeded.starts().await, 0);
        seeded.assert_agent_never_ran().await;
    })
    .await;
}

#[tokio::test]
async fn r157_local_explicit_rerun_of_a_spent_terminal_task_starts_on_a_fresh_budget() {
    require_hosted_local_proof();
    within_case(async {
        for status in [TaskStatus::Failed, TaskStatus::Cancelled] {
            let seeded = Seeded::with_rows(true, move |unit, command| {
                seed_one_task(unit, command, status, 3, &[])
            })
            .await;

            let refused = seeded
                .ask_without_start("r157-local-terminal-automatic", false)
                .await;
            assert_eq!(
                refused.block_kind(),
                Some("unavailable"),
                "{status:?}: {refused:?}"
            );
            seeded.assert_untouched().await;

            let key = "r157-local-terminal-rerun";
            let started = seeded.ask_to_start_as(key, false, true).await;
            let (after, _) = seeded.assert_one_start(&started, key).await;
            assert_eq!(only_run(&after.work).attempt, 1, "{status:?}");
            assert_eq!(only_task(&after.work).attempts, 1, "{status:?}");
        }
    })
    .await;
}

#[tokio::test]
async fn r157_local_supplied_clock_decides_the_retry_deadline_and_stamps_the_start() {
    require_hosted_local_proof();
    within_case(async {
        let mut seeded = Seeded::new(true).await;
        // The seeded retry is due at NOW.
        let clock = PinnedClock::at(NOW - 1);
        seeded.clock = Some(clock.clone());
        let key = "r157-local-clock";

        let early = seeded.ask_without_start(key, false).await;
        assert_eq!(early.block_kind(), Some("unavailable"), "{early:?}");
        seeded.assert_untouched().await;

        let at = NOW + 1_234;
        clock.set(at);
        let started = seeded.ask_to_start(key, false).await;
        let (after, _) = seeded.assert_one_start(&started, key).await;

        let stamp = iso_from_epoch_ms(at);
        assert_ne!(stamp, STAMP, "the stamp must differ from the seeded one");
        let run = only_run(&after.work);
        assert_eq!(run.started_at, stamp);
        assert_eq!(run.finished_at.as_ref(), Some(&stamp));
        assert_eq!(only_task(&after.work).updated_at, stamp);
        let [receipt] = after.receipts.as_slice() else {
            panic!("expected one receipt, got {:?}", after.receipts);
        };
        assert_eq!(receipt.created_at, at);
    })
    .await;
}

#[tokio::test]
async fn r157_local_second_dispatch_of_a_starting_task_never_starts_it_again() {
    require_hosted_local_proof();
    within_case(async {
        let seeded = Seeded::with_rows(true, |unit, command| {
            seed_waiting(unit, command)?;
            unit.create(agent_with_command(SECOND_AGENT, "idle", None, command))?;
            Ok(())
        })
        .await;
        let second_agent = |work: &Work| {
            work.agents
                .iter()
                .find(|row| row.entity.id() == SECOND_AGENT)
                .cloned()
        };
        let key = "r157-local-first";

        let runtime = seeded.build().await;
        let first = runtime
            .dispatch(local_request(AGENT, key, false))
            .await
            .expect("admit the first request");
        // Refused at admission while the first is registered, or blocked at the claim once it
        // has been collected: which one depends on how far the first got.
        match runtime
            .dispatch(local_request(SECOND_AGENT, "r157-local-second", false))
            .await
        {
            Err(error) => assert_eq!(error.to_string(), "lifecycle stopped or full"),
            Ok(job) => {
                let second = job.wait().await.expect("decide the second request");
                assert!(second.blocked(), "{second:?}");
            }
        }
        let first = first.wait().await.expect("decide the first request");
        let mut stop = runtime.stop();
        let result = stop.wait().await;
        eprintln!("joined local contention stop result: {result:?}");
        drop(stop);

        assert!(
            !first.blocked() && !first.replayed() && !first.failed(),
            "{first:?}"
        );
        let after = seeded.on_file().await;
        let run = only_run(&after.work);
        assert_eq!((run.task_id.as_str(), run.agent_id.as_str()), (TASK, AGENT));
        assert_eq!(stored(&after.receipts), [&owner_start(key, &run.id)]);
        assert!(after.work.leases.is_empty(), "{:?}", after.work.leases);
        assert_eq!(second_agent(&after.work), second_agent(&seeded.before));
        assert_eq!(seeded.starts().await, 1);
        seeded.assert_agent_never_ran().await;
    })
    .await;
}

#[tokio::test]
async fn r157_local_refused_receipt_write_rolls_back_and_the_same_key_starts_after() {
    require_hosted_local_proof();
    within_case(async {
        let seeded = Seeded::new(true).await;
        let key = "r157-local-rollback";
        refuse_receipts(&seeded.project.lock());

        // The claim's writes all precede the receipt, and the bootstrap never starts. The stop
        // after a failed start need not be clean, so this asks as a start does.
        let failed = seeded.ask_to_start(key, false).await;
        assert!(failed.failed(), "{failed:?}");
        // Rows, receipts and the epoch a claim would get are all as seeded.
        seeded.assert_untouched().await;

        allow_receipts(&seeded.project.lock());
        let started = seeded.ask_to_start(key, false).await;
        let (after, _) = seeded.assert_one_start(&started, key).await;
        assert_eq!(only_run(&after.work).attempt, 2);
    })
    .await;
}

#[tokio::test]
async fn r157_local_started_key_with_another_body_is_refused_without_work() {
    require_hosted_local_proof();
    within_case(async {
        let seeded = Seeded::new(true).await;
        let key = "r157-local-conflict";
        let started = seeded.ask_to_start(key, false).await;
        let (after, _) = seeded.assert_one_start(&started, key).await;
        let settled = seeded.restart_idle(&after).await;

        let runtime = seeded.build().await;
        let Err(error) = runtime.dispatch(local_request(AGENT, key, true)).await else {
            panic!("a changed body under a live key was admitted");
        };
        assert_eq!(
            error.to_string(),
            "start failed: start request key conflicts with an earlier body"
        );
        stop_cleanly(runtime.stop()).await;
        seeded.assert_unchanged_since(&settled).await;
    })
    .await;
}
