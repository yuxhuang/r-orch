//! Start, stop and start again of the joined whole: legacy guard, owner and peer
//! transport, over invented projects (E137, E641).
//!
//! Every test makes its own project and data directory in a temporary folder
//! and never gives work out. The killed-process tests start this test binary
//! again as the process they kill.
#![cfg(target_os = "linux")]

use std::ffi::OsString;
use std::future::Future;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use orch_core::RunUsage;
use orch_core::process::HeldProcessManager;
use orch_core::store::events::EventGap;
use orch_core::store::finish::{ProjectTotals, RunResult};
use orch_core::store::intents::{Intent, IntentPayload};
use orch_core::store::leases::restart::RestartSession;
use orch_core::store::leases::{ClaimOutcome, ClaimedRunOutcome, Lease, NewLease};
use orch_core::store::retries::Retry;
use orch_core::store::{
    Caller, Entity, EntityKind, Lane, Principal, Record, Storage, StorageExt, StoreError,
};
use orch_domain::{
    Agent, AgentStats, AgentStatus, Run, RunStatus, Task, TaskProof, TaskStatus, TokenUsage,
};
use orch_engine::container::{EngineSeams, NativeRuntime, NativeShutdown, NativeStop};
use orch_infra::data_dir::spool::{FinishPolicy, FinishRecordV2, FinishSpool, FinishUsage};
use orch_infra::data_dir::{DataDir, DataDirError, Holder, LegacyGuard, LockKind};
use orch_infra::process::EnvSnapshot;
use orch_infra::process::gate::SpawnWork;
use orch_infra::process::held::LinuxHeldProcessManager;
use orch_infra::sqlite::migrations::{DiskSpace, SCHEMA_VERSION, SHIPPED_STEPS, apply_migrations};
use orch_infra::sqlite::{
    ConnectionRole, SqliteStorage, StorageOptions, Synchronous, open_connection,
};
use orch_infra::storage::paths::Paths;
use orch_infra::storage::remote::FileRemoteStore;
use orch_peer::NativePeerRuntime;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

/// Longer than the 19 s bound of one stop.
const BOUND: Duration = Duration::from_secs(40);
/// How long a process that is meant to be killed lives if nothing kills it.
const ABANDONED: Duration = Duration::from_secs(120);
/// How far the database files grow before a held migration counts as written.
const SPILLED: u64 = 2 * 1024 * 1024;
/// The same for the held recovery, whose trigger writes 16 MiB.
const SPILLED_BY_TRIGGER: u64 = 8 * 1024 * 1024;

const CUT_ROOT: &str = "JOINED_CUT_ROOT";
const CUT_KIND: &str = "JOINED_CUT_KIND";
const CUT_ENTRY: &str = "child_process_entry_holds_a_start_open";

/// Appended to one shipped step. It writes 4 MiB past a ten page cache, so the
/// uncommitted step reaches the files, and then runs a statement with no end.
const ENDLESS_TAIL: &str = "
PRAGMA cache_size = 10;
PRAGMA cache_spill = 1;
CREATE TABLE test_cut(b BLOB);
WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < 64)
INSERT INTO test_cut SELECT zeroblob(65536) FROM r;
WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c)
INSERT INTO test_cut SELECT count(*) FROM c;
";

/// Holds the transaction that releases the last lease: it writes 16 MiB, which
/// shows in the files while uncommitted, and then runs a statement with no
/// practical end. Every earlier release commits as usual.
const HOLD_LAST_RELEASE: &str = "
CREATE TABLE test_cut_rows(i INTEGER);
WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < 10000)
INSERT INTO test_cut_rows SELECT i FROM r;
CREATE TABLE test_cut_pages(b BLOB);
CREATE TRIGGER test_cut AFTER DELETE ON leases
WHEN (SELECT count(*) FROM leases) = 0
BEGIN
    INSERT INTO test_cut_pages SELECT zeroblob(1048576) FROM test_cut_rows WHERE i <= 16;
    SELECT count(*) FROM test_cut_rows a, test_cut_rows b, test_cut_rows c;
END;
";

/// The shape of [`HOLD_LAST_RELEASE`] with a statement that ends, after a time
/// that is long beside the admission of a stop and short beside its bound.
const SLOW_LAST_RELEASE: &str = "
CREATE TABLE test_cut_rows(i INTEGER);
WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < 10000)
INSERT INTO test_cut_rows SELECT i FROM r;
CREATE TABLE test_cut_pages(b BLOB);
CREATE TRIGGER test_cut AFTER DELETE ON leases
WHEN (SELECT count(*) FROM leases) = 0
BEGIN
    INSERT INTO test_cut_pages SELECT zeroblob(1048576) FROM test_cut_rows WHERE i <= 16;
    SELECT count(*) FROM test_cut_rows a, test_cut_rows b WHERE b.i <= 4000;
END;
";

/// One invented task, agent and run that a lease binds together.
#[derive(Clone, Copy)]
struct Claim {
    task: &'static str,
    agent: &'static str,
    run: &'static str,
}

const FIRST: Claim = Claim {
    task: "tsk_whole_first",
    agent: "agt_whole_first",
    run: "run_whole_first",
};
const SECOND: Claim = Claim {
    task: "tsk_whole_second",
    agent: "agt_whole_second",
    run: "run_whole_second",
};

/// What the parked finish of the spool case says happened. Recovery can only
/// cancel a run, so success and these values can only come from that record.
const PARKED_AT: &str = "2026-01-01T00:01:00.000Z";
const PARKED_SUMMARY: &str = "invented parked summary";
const PARKED_RUNTIME_MS: u64 = 1_500;
const PARKED_TOKENS: TokenUsage = TokenUsage {
    input: 7,
    output: 5,
    reasoning: 0,
    total: 12,
    cache_read: 0,
    cache_write: 0,
};
/// Output lines that the parked finish knows were never stored.
const PARKED_LOSS: EventGap = EventGap {
    after_seq: 0,
    dropped: 3,
};

fn caller() -> Caller {
    Caller {
        project: "synthetic-joined-whole".into(),
        principal: Principal::Owner {
            identity: "fixture-owner".into(),
        },
    }
}

fn holder() -> Holder {
    Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic-whole-holder".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    }
}

/// Bounds a wait on a future that yields.
async fn within<T>(step: &str, work: impl Future<Output = T>) -> T {
    tokio::time::timeout(BOUND, work)
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {step}"))
}

fn task(id: &str) -> Task {
    serde_json::from_value(serde_json::json!({
        "id": id,
        "title": "Invented whole-start task",
        "description": "",
        "status": "todo",
        "priority": 2,
        "created_at": "2026-01-01T00:00:00.000Z",
        "updated_at": "2026-01-01T00:00:00.000Z",
        "attempts": 0,
        "max_attempts": 3,
        "workspace_mode": "shared"
    }))
    .expect("valid fixture task")
}

fn agent(id: &str) -> Agent {
    serde_json::from_value(serde_json::json!({
        "id": id,
        "name": id,
        "adapter": "shell",
        "status": "idle",
        "config": {"command": "exit 97"},
        "stats": {
            "tasks_completed": 0,
            "tasks_failed": 0,
            "total_runs": 0,
            "total_runtime_ms": 0
        }
    }))
    .expect("valid fixture agent")
}

fn task_of(record: &Record) -> &Task {
    match &record.entity {
        Entity::Task(task) => task,
        other => panic!("expected a task, read {other:?}"),
    }
}

fn agent_of(record: &Record) -> &Agent {
    match &record.entity {
        Entity::Agent(agent) => agent,
        other => panic!("expected an agent, read {other:?}"),
    }
}

fn run_of(record: &Record) -> &Run {
    match &record.entity {
        Entity::Run(run) => run,
        other => panic!("expected a run, read {other:?}"),
    }
}

/// An invented project below a temporary folder that the test owns.
struct Project {
    root: PathBuf,
}

/// The joined pieces in the order the stop takes them. The field order is also
/// the order a drop takes.
struct Whole {
    transport: NativePeerRuntime,
    owner: NativeRuntime,
    legacy_guard: LegacyGuard,
}

impl Whole {
    async fn stop(self) -> NativeShutdown {
        let Self {
            transport,
            owner,
            legacy_guard,
        } = self;
        within("transport shutdown", transport.shutdown()).await;
        let report = within("owner stop", async move {
            owner
                .stop()
                .wait()
                .await
                .as_ref()
                .expect("clean owner stop")
                .clone()
        })
        .await;
        drop(legacy_guard);
        report
    }
}

fn clean_stop(restart_remaining: usize) -> NativeShutdown {
    NativeShutdown {
        completed: 0,
        failed: 0,
        restart_remaining,
        workspace_outstanding: Vec::new(),
    }
}

impl Project {
    fn at(root: &Path) -> Self {
        Self {
            root: root.to_path_buf(),
        }
    }

    fn invent(root: &Path) -> Self {
        let project = Self::at(root);
        let state = project.paths().root();
        std::fs::create_dir_all(&state).expect("invented project marker");
        std::fs::write(state.join(".daemon-owner.lock"), b"").expect("invented legacy lock");
        std::fs::write(project.image(), b"#!/bin/sh\nexit 97\n").expect("inert fixture image");
        std::fs::set_permissions(project.image(), std::fs::Permissions::from_mode(0o700))
            .expect("mark the fixture image executable");
        project
    }

    fn dir(&self) -> PathBuf {
        self.root.join("project")
    }

    fn paths(&self) -> Paths {
        Paths::new(self.dir())
    }

    fn image(&self) -> PathBuf {
        self.dir().join("unused-image")
    }

    fn data(&self) -> PathBuf {
        self.root.join("data")
    }

    fn marker(&self) -> PathBuf {
        self.root.join("cut-reached")
    }

    fn mark(&self) {
        std::fs::write(self.marker(), b"").expect("publish the cut marker");
    }

    fn listener_status(&self) -> PathBuf {
        self.paths().remotes_dir().join("_listener.json")
    }

    fn listener_is_published(&self) -> bool {
        self.listener_status()
            .try_exists()
            .expect("check the listener status")
    }

    /// The database file and its log, as far as they exist.
    fn database_bytes(&self) -> u64 {
        ["orch.db", "orch.db-wal"]
            .iter()
            .filter_map(|name| std::fs::metadata(self.data().join(name)).ok())
            .map(|metadata| metadata.len())
            .sum()
    }

    fn lock(&self) -> Arc<DataDir> {
        Arc::new(DataDir::acquire(&self.data(), &holder()).expect("acquire the data directory"))
    }

    /// The data lock once every earlier holder has let go of it.
    async fn released_lock(&self) -> Arc<DataDir> {
        within("release of the data lock", async {
            loop {
                match DataDir::acquire(&self.data(), &holder()) {
                    Ok(data) => break Arc::new(data),
                    Err(DataDirError::Held(_)) => tokio::task::yield_now().await,
                    Err(error) => panic!("reacquire the data directory: {error}"),
                }
            }
        })
        .await
    }

    /// The legacy guard once every earlier holder has let go of it. A process
    /// forked elsewhere in this binary shares a lock until it execs.
    async fn released_guard(&self) -> LegacyGuard {
        within("release of the legacy guard", async {
            loop {
                match LegacyGuard::acquire(&self.paths().root()) {
                    Ok(guard) => break guard.expect("fixture lock file exists"),
                    Err(DataDirError::LegacyHeld) => tokio::task::yield_now().await,
                    Err(error) => panic!("reacquire the legacy guard: {error}"),
                }
            }
        })
        .await
    }

    fn assert_both_locks_held(&self) {
        assert!(matches!(
            LegacyGuard::acquire(&self.paths().root()),
            Err(DataDirError::LegacyHeld)
        ));
        assert!(matches!(
            DataDir::acquire(&self.data(), &holder()),
            Err(DataDirError::Held(_))
        ));
    }

    fn environment(&self) -> EnvSnapshot {
        EnvSnapshot {
            base: vec![("HOME".into(), self.dir().into_os_string())],
            forced: vec![],
        }
    }

    fn seams(&self) -> EngineSeams {
        EngineSeams {
            global_config_path: Some(self.dir().join("global.yml")),
            claude_prompt_directory: Some(self.dir().join("claude-prompts")),
            ..Default::default()
        }
    }

    async fn build(&self, data: Arc<DataDir>) -> orch_core::error::Result<NativeRuntime> {
        within(
            "owner build",
            NativeRuntime::build(
                self.dir(),
                data,
                caller(),
                self.image(),
                self.environment(),
                self.seams(),
            ),
        )
        .await
    }

    /// The error text of a start that must be refused.
    async fn refused_start(&self) -> String {
        let data = self.released_lock().await;
        match self.build(data).await {
            Ok(_) => panic!("the start was admitted"),
            Err(error) => error.to_string(),
        }
    }

    /// Guard, data lock, owner, transport: the order a whole start takes.
    async fn start(&self) -> Whole {
        let legacy_guard = self.released_guard().await;
        let data = self.released_lock().await;
        let owner = self.build(data).await.expect("build the fixture owner");
        let mut transport = within(
            "transport preparation",
            NativePeerRuntime::prepare_with_worker(
                owner.owner(),
                owner.take_issuer().expect("take the fixture issuer"),
                FileRemoteStore::new(self.paths()),
                self.listener_status(),
                "127.0.0.1:0",
            ),
        )
        .await
        .expect("prepare the fixture transport");
        let recovered = transport.take_recovered();
        assert!(recovered.is_empty(), "no fixture has a prior peer run");
        owner
            .install_transport(
                transport.bridge(),
                transport.execution_authority(),
                recovered,
            )
            .expect("install the fixture transport");
        transport.start();
        within("listener status publication", async {
            while !self.listener_is_published() {
                tokio::task::yield_now().await;
            }
        })
        .await;
        Whole {
            transport,
            owner,
            legacy_guard,
        }
    }

    async fn seed(&self, claims: &'static [Claim]) {
        let inspection = self.inspect().await;
        within(
            "seed transaction",
            inspection
                .0
                .transaction(caller(), Lane::Maintenance, move |unit| {
                    for claim in claims {
                        unit.create(Entity::Task(Box::new(task(claim.task))))?;
                        unit.create(Entity::Agent(Box::new(agent(claim.agent))))?;
                    }
                    Ok(())
                }),
        )
        .await
        .expect("store the invented tasks and agents");
        inspection.close().await;
    }

    /// Store the rows a run in progress leaves: its lease, the run and the
    /// task and agent that point at each other.
    async fn leave_running(&self, claim: Claim, pid: u32, process_start: Option<String>) {
        let workspace = self.dir().display().to_string();
        let inspection = self.inspect().await;
        within(
            "claim transaction",
            inspection
                .0
                .transaction(caller(), Lane::Maintenance, move |unit| {
                    let ClaimOutcome::Granted(lease) = unit.claim_lease(
                        &NewLease {
                            task: claim.task.into(),
                            agent: claim.agent.into(),
                            run: claim.run.into(),
                        },
                        0,
                    )?
                    else {
                        panic!("grant the fixture lease");
                    };
                    // A live run keeps its lease across restart, so discovery
                    // needs the original owner's verified local binding.
                    if process_start.is_some() {
                        let session = unit.begin_restart_session()?;
                        let evidence = orch_infra::clock::observe_local_process(pid)
                            .expect("observe the fixture process for its restart binding");
                        unit.reserve_restart_binding(&session, &lease, &evidence)?;
                    }
                    let row = unit
                        .get(EntityKind::Task, claim.task)?
                        .expect("seeded task");
                    let mut claimed = task_of(&row).clone();
                    claimed.status = TaskStatus::InProgress;
                    claimed.assignee = Some(claim.agent.into());
                    unit.update(Entity::Task(Box::new(claimed)), row.revision)?;
                    let row = unit
                        .get(EntityKind::Agent, claim.agent)?
                        .expect("seeded agent");
                    let mut busy = agent_of(&row).clone();
                    busy.status = AgentStatus::Running;
                    busy.current_task = Some(claim.task.into());
                    unit.update(Entity::Agent(Box::new(busy)), row.revision)?;
                    unit.create(Entity::Run(Box::new(Run {
                        id: claim.run.into(),
                        task_id: claim.task.into(),
                        agent_id: claim.agent.into(),
                        attempt: 1,
                        status: RunStatus::Running,
                        started_at: "2026-01-01T00:00:00.000Z".into(),
                        finished_at: None,
                        workspace_path: workspace,
                        prompt: "invented".into(),
                        pid: Some(pid),
                        process_start,
                        error: None,
                        error_kind: None,
                        tokens: None,
                    })))?;
                    Ok(())
                }),
        )
        .await
        .expect("store the invented run in progress");
        inspection.close().await;
    }

    /// Store a claimed run in progress: its lease, the run bound to the
    /// claim's epoch, and the task and agent that point at each other. Only a
    /// run bound this way takes a parked finish; the rows of `leave_running`
    /// are refused it and closed by recovery.
    async fn leave_claimed(&self, claim: Claim) -> Lease {
        let workspace = self.dir().display().to_string();
        let inspection = self.inspect().await;
        let lease = within(
            "claimed run transaction",
            inspection
                .0
                .transaction(caller(), Lane::Maintenance, move |unit| {
                    let run = Run {
                        id: claim.run.into(),
                        task_id: claim.task.into(),
                        agent_id: claim.agent.into(),
                        attempt: 1,
                        status: RunStatus::Running,
                        started_at: "2026-01-01T00:00:00.000Z".into(),
                        finished_at: None,
                        workspace_path: workspace,
                        prompt: "invented".into(),
                        pid: Some(4242),
                        process_start: None,
                        error: None,
                        error_kind: None,
                        tokens: None,
                    };
                    let ClaimedRunOutcome::Granted { lease, .. } =
                        unit.allocate_claimed_run(run, 0)?
                    else {
                        panic!("grant the fixture claim");
                    };
                    let row = unit
                        .get(EntityKind::Task, claim.task)?
                        .expect("seeded task");
                    let mut claimed = task_of(&row).clone();
                    claimed.status = TaskStatus::InProgress;
                    claimed.assignee = Some(claim.agent.into());
                    claimed.attempts = 1;
                    unit.update(Entity::Task(Box::new(claimed)), row.revision)?;
                    let row = unit
                        .get(EntityKind::Agent, claim.agent)?
                        .expect("seeded agent");
                    let mut busy = agent_of(&row).clone();
                    busy.status = AgentStatus::Running;
                    busy.current_task = Some(claim.task.into());
                    unit.update(Entity::Agent(Box::new(busy)), row.revision)?;
                    Ok(lease)
                }),
        )
        .await
        .expect("store the invented claimed run");
        inspection.close().await;
        lease
    }

    /// Leave a successful finish of `claim` parked as its owner leaves one:
    /// synced to the spool under the run's name and not yet in the database.
    async fn park_finish(&self, claim: Claim, lease: &Lease) {
        let data = self.released_lock().await;
        let spool = FinishSpool::open(data.root()).expect("open the finish spool");
        spool
            .write_checked(&FinishRecordV2 {
                project: caller().project,
                run: claim.run.into(),
                task: lease.task.clone(),
                agent: lease.agent.clone(),
                lineage: lease.lineage.clone(),
                epoch: lease.epoch,
                status: RunStatus::Succeeded,
                finished_at: PARKED_AT.into(),
                result: Some(PARKED_SUMMARY.into()),
                error: None,
                error_kind: None,
                tokens: Some(PARKED_TOKENS),
                usage: FinishUsage {
                    tokens_input: Some(7),
                    tokens_output: Some(5),
                    model: Some("invented-model".into()),
                    ..Default::default()
                },
                last_event_number: Some(PARKED_LOSS.dropped),
                event_gaps: vec![(PARKED_LOSS.after_seq, PARKED_LOSS.dropped)],
                policy: FinishPolicy {
                    attempt: 1,
                    max_attempts: 3,
                    task_autonomous: false,
                    remote_controlled: false,
                    approval_policy: None,
                    completion_override: None,
                    local_accounting: true,
                    runtime_ms: PARKED_RUNTIME_MS,
                    remove_workspace: false,
                    now_ms: 1_767_225_660_000,
                    retry: None,
                },
            })
            .expect("park the finish");
    }

    /// The names left in the finish spool.
    fn spooled_finishes(&self) -> Vec<OsString> {
        let mut names: Vec<_> = std::fs::read_dir(self.data().join("spool/finish"))
            .expect("list the finish spool")
            .map(|entry| entry.expect("a finish spool entry").file_name())
            .collect();
        names.sort();
        names
    }

    /// Read what these claims have settled to, and the restart session of the
    /// latest start.
    async fn settlement(&self, claims: &[Claim]) -> (Settlement, RestartSession) {
        let spooled = self.spooled_finishes();
        let inspection = self.inspect().await;
        let mut rows = Vec::new();
        for &claim in claims {
            rows.push(inspection.stored(claim).await);
        }
        let mut gaps = Vec::new();
        let mut usage = Vec::new();
        let mut results = Vec::new();
        let view = within("snapshot", inspection.0.read(caller()))
            .await
            .expect("read the fixture data");
        for claim in claims {
            gaps.push(
                within("gap read", view.read_event_gaps(claim.run))
                    .await
                    .expect("read the run gaps"),
            );
            usage.push(
                within("usage read", view.read_run_usage(claim.run))
                    .await
                    .expect("read the run usage"),
            );
            results.push(
                within("result read", view.read_run_result(claim.run))
                    .await
                    .expect("read the run result"),
            );
        }
        let totals = within("totals read", view.read_totals())
            .await
            .expect("read the project totals");
        drop(view);
        let settlement = Settlement {
            rows,
            gaps,
            usage,
            results,
            totals,
            leases: inspection.leases().await,
            pending: inspection.pending().await,
            spooled,
        };
        let session = inspection.session().await;
        inspection.close().await;
        (settlement, session)
    }

    /// One more clean start and stop of a settled project. It begins the next
    /// restart session, changes no row, gap or total, and owes nothing before
    /// or after. Returns what it found.
    async fn restart_settled(&self, claims: &[Claim]) -> Settlement {
        let (settled, earlier) = self.settlement(claims).await;
        assert_eq!(settled.leases, []);
        assert_eq!(settled.pending, []);
        assert_eq!(settled.spooled, Vec::<OsString>::new());

        assert_eq!(self.start().await.stop().await, clean_stop(0));

        let (again, later) = self.settlement(claims).await;
        assert_eq!(again, settled, "another start changed a settled project");
        assert_next_session(&earlier, &later);
        settled
    }

    /// Open the database while nothing else serves it.
    async fn inspect(&self) -> Inspection {
        let data = self.released_lock().await;
        Inspection(
            SqliteStorage::open(data, StorageOptions::default()).expect("open the fixture data"),
        )
    }

    /// The data lock as a composed start holds it: it carries the 1.0 guard,
    /// so both locks last as long as its last holder.
    async fn linked_lock(&self) -> Arc<DataDir> {
        drop(self.released_lock().await);
        let guard = self.released_guard().await;
        Arc::new(
            DataDir::acquire_linked_for_start(&self.data(), &holder(), Some(guard))
                .expect("acquire both start locks"),
        )
    }

    /// Undo the newest step and record a project, so that the next start
    /// upgrades the database and copies it first.
    async fn age_by_one_step(&self) {
        assert!(
            SHIPPED_STEPS[SCHEMA_VERSION - 1].contains("CREATE TABLE maintenance_jobs"),
            "the newest step changed: undo that one here"
        );
        let data = self.released_lock().await;
        open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open the database")
            .execute_batch(
                "DROP TABLE maintenance_jobs;
                 DELETE FROM schema_migrations WHERE version = 13;
                 PRAGMA user_version = 12;
                 INSERT OR IGNORE INTO projects(project_id,id,name,status,created_at,revision)
                 VALUES('synthetic-joined-whole','synthetic-joined-whole','synthetic','active',0,1);",
            )
            .expect("age the invented database");
    }

    /// Whether an upgrade has finished its copy of the old database. Only the
    /// migration path makes one, after its checks and before its first write.
    fn pre_migration_copy_exists(&self) -> bool {
        std::fs::read_dir(self.data().join("backups"))
            .expect("list the backups")
            .map(|entry| entry.expect("read a backup entry"))
            .any(|entry| {
                entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with("pre-migration-v")
                    && entry
                        .path()
                        .join("manifest.json")
                        .try_exists()
                        .expect("check the copy")
            })
    }

    /// The stored schema version and whether the table of a cut step exists.
    async fn schema(&self) -> (usize, i64, i64) {
        let data = self.released_lock().await;
        let connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open the database for its schema");
        let version = connection
            .pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))
            .expect("read the schema version");
        let count = |sql: &'static str| {
            connection
                .query_row(sql, [], |row| row.get::<_, i64>(0))
                .expect("count schema facts")
        };
        let cut = count("SELECT count(*) FROM sqlite_schema WHERE name = 'test_cut'");
        let recorded = match version {
            0 => 0,
            _ => count("SELECT count(*) FROM schema_migrations"),
        };
        (
            usize::try_from(version).expect("schema version fits"),
            recorded,
            cut,
        )
    }
}

struct Inspection(SqliteStorage);

/// The rows one claim binds together.
#[derive(Debug, PartialEq)]
struct Stored {
    task: Record,
    agent: Record,
    run: Option<Record>,
}

/// What a project holds for some claims: every row and record a finish writes,
/// and everything that could still be owed.
#[derive(Debug, PartialEq)]
struct Settlement {
    rows: Vec<Stored>,
    gaps: Vec<Vec<EventGap>>,
    usage: Vec<Option<RunUsage>>,
    results: Vec<Option<RunResult>>,
    totals: ProjectTotals,
    leases: Vec<Lease>,
    pending: Vec<Intent>,
    spooled: Vec<OsString>,
}

impl Inspection {
    async fn record(&self, kind: EntityKind, id: &str) -> Option<Record> {
        let view = within("snapshot", self.0.read(caller()))
            .await
            .expect("read the fixture data");
        within("row read", view.get(kind, id))
            .await
            .expect("read one row")
    }

    async fn stored(&self, claim: Claim) -> Stored {
        Stored {
            task: self
                .record(EntityKind::Task, claim.task)
                .await
                .expect("seeded task"),
            agent: self
                .record(EntityKind::Agent, claim.agent)
                .await
                .expect("seeded agent"),
            run: self.record(EntityKind::Run, claim.run).await,
        }
    }

    async fn leases(&self) -> Vec<Lease> {
        let view = within("snapshot", self.0.read(caller()))
            .await
            .expect("read the fixture data");
        within("lease read", view.read_leases())
            .await
            .expect("read the leases")
    }

    async fn pending(&self) -> Vec<Intent> {
        let view = within("snapshot", self.0.read(caller()))
            .await
            .expect("read the fixture data");
        within("intent read", view.read_pending_intents(0, 10))
            .await
            .expect("read the pending intents")
    }

    async fn session(&self) -> RestartSession {
        within(
            "restart session read",
            self.0.transaction(caller(), Lane::Maintenance, |unit| {
                unit.get_restart_session()
            }),
        )
        .await
        .expect("read the restart session")
        .expect("a start has begun a restart session")
    }

    async fn close(self) {
        within("inspection close", self.0.close())
            .await
            .expect("close the fixture data");
    }
}

async fn served_record(
    owner: &NativeRuntime,
    kind: EntityKind,
    id: &'static str,
) -> Option<Record> {
    within(
        "served read",
        owner.read(caller(), move |snapshot| {
            Box::pin(async move { snapshot.get(kind, id).await })
        }),
    )
    .await
    .expect("the owner admits the read")
    .expect("read one served row")
}

/// Stored as recovery leaves a run whose process is gone.
fn assert_recovered(stored: &Stored) {
    let run = run_of(stored.run.as_ref().expect("the run stays recorded"));
    assert_eq!(run.status, RunStatus::Cancelled);
    assert!(run.finished_at.is_some());
    assert_eq!(
        run.error.as_deref(),
        Some("supervised process ended; finish requires recovery")
    );
    assert_eq!(task_of(&stored.task).status, TaskStatus::Cancelled);
    let agent = agent_of(&stored.agent);
    assert_eq!(agent.status, AgentStatus::Idle);
    assert_eq!(agent.current_task, None);
}

fn assert_next_session(earlier: &RestartSession, later: &RestartSession) {
    assert_eq!(later.lineage, earlier.lineage);
    assert_eq!(later.sequence, earlier.sequence + 1);
    assert_eq!(later.previous, Some(earlier.sequence));
    assert_ne!(later.identity, earlier.identity);
}

/// Killed and reaped when dropped, so that a failed test leaves no process.
struct Reaped(Child);

impl Reaped {
    fn launch(root: &Path, executable: &Path, configure: impl FnOnce(&mut Command)) -> Self {
        let mut command = Command::new(executable);
        command
            .current_dir(root)
            .env_clear()
            .env("HOME", root)
            .env("TMPDIR", root)
            .stdin(Stdio::null())
            .stdout(Stdio::null());
        configure(&mut command);
        Self(command.spawn().expect("start the isolated fixture process"))
    }
}

impl Drop for Reaped {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[derive(Clone, Copy)]
enum Cut {
    Serving,
    FirstMigration,
    LastMigration,
    Recovery,
}

impl Cut {
    const ALL: [Self; 4] = [
        Self::Serving,
        Self::FirstMigration,
        Self::LastMigration,
        Self::Recovery,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::Serving => "serving",
            Self::FirstMigration => "first-migration",
            Self::LastMigration => "last-migration",
            Self::Recovery => "recovery",
        }
    }
}

/// Start the other half of a killed-process test and wait until it is held.
async fn process_held_at(project: &Project, cut: Cut) -> Reaped {
    let binary = std::env::current_exe().expect("this test binary");
    let mut child = Reaped::launch(&project.root, &binary, |command| {
        command
            .args([CUT_ENTRY, "--exact", "--nocapture"])
            .env(CUT_ROOT, &project.root)
            .env(CUT_KIND, cut.name());
    });
    within("the process to reach its cut", async {
        while !project.marker().try_exists().expect("check the cut marker") {
            let ended = child.0.try_wait().expect("check the held process");
            assert!(ended.is_none(), "ended before its cut: {ended:?}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    child
}

/// End the process with SIGKILL, which runs no destructor and no handler.
fn kill(mut child: Reaped) {
    child.0.kill().expect("kill the held process");
    let status = child.0.wait().expect("reap the killed process");
    assert_eq!(
        status.signal(),
        Some(9),
        "ended by something else: {status}"
    );
}

fn current_thread() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("child runtime")
}

fn hold_while_serving(project: &Project) {
    current_thread().block_on(async {
        let _whole = project.start().await;
        project.mark();
        std::future::pending::<()>().await;
    });
}

/// Run the shipped steps up to `cut`, then the step at `cut` with a tail that
/// never ends, through the production migration runner.
fn hold_inside_migration(project: &Project, cut: usize) {
    let data = project.lock();
    let mut connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the database to migrate");
    if cut > 0 {
        let space = DiskSpace::read(&data).expect("read the free space");
        apply_migrations(&data, &mut connection, &SHIPPED_STEPS[..cut], space)
            .expect("apply the earlier steps");
    }
    let endless = format!("{};\n{ENDLESS_TAIL}", SHIPPED_STEPS[cut]);
    let mut steps = SHIPPED_STEPS[..=cut].to_vec();
    steps[cut] = &endless;

    let written = project.database_bytes() + SPILLED;
    let watched = Project::at(&project.root);
    std::thread::spawn(move || {
        while watched.database_bytes() < written {
            std::thread::sleep(Duration::from_millis(10));
        }
        watched.mark();
    });
    let space = DiskSpace::read(&data).expect("read the free space");
    let ended = apply_migrations(&data, &mut connection, &steps, space);
    panic!("the endless step ended: {ended:?}");
}

/// Recover two dead runs with the second release held. Report once the first
/// release has committed and the held one has written into the files.
fn hold_inside_recovery(project: &Project) {
    let data = project.lock();
    let watched_data = data.clone();
    let watched = Project::at(&project.root);
    let written = project.database_bytes() + SPILLED_BY_TRIGGER;
    std::thread::spawn(move || {
        loop {
            if watched.database_bytes() >= written
                && let Ok(connection) =
                    open_connection(&watched_data, ConnectionRole::Reader, Synchronous::Normal)
                && connection
                    .query_row("SELECT count(*) FROM leases", [], |row| {
                        row.get::<_, i64>(0)
                    })
                    .is_ok_and(|leases| leases == 1)
            {
                watched.mark();
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    });
    current_thread().block_on(async {
        let ended = project.build(data).await;
        panic!("the held start returned: {:?}", ended.err());
    });
}

/// Not a proof of its own: the other half of the killed-process tests. It does
/// nothing unless one of them started it.
#[test]
fn child_process_entry_holds_a_start_open() {
    let (Some(root), Ok(kind)) = (std::env::var_os(CUT_ROOT), std::env::var(CUT_KIND)) else {
        return;
    };
    std::thread::spawn(|| {
        std::thread::sleep(ABANDONED);
        std::process::exit(98);
    });
    let project = Project::at(Path::new(&root));
    let cut = Cut::ALL
        .into_iter()
        .find(|cut| cut.name() == kind)
        .expect("a known cut");
    match cut {
        Cut::Serving => hold_while_serving(&project),
        Cut::FirstMigration => hold_inside_migration(&project, 0),
        Cut::LastMigration => hold_inside_migration(&project, SHIPPED_STEPS.len() - 1),
        Cut::Recovery => hold_inside_recovery(&project),
    }
}

#[tokio::test]
async fn stopped_project_starts_again_with_the_same_rows_and_the_next_restart_session() {
    let root = tempfile::tempdir().expect("private fixture root");
    let project = Project::invent(root.path());
    project.seed(&[FIRST]).await;

    let whole = project.start().await;
    let (sent, written) = std::sync::mpsc::channel();
    let attempt = within(
        "owner write",
        whole.owner.write(
            caller(),
            Box::new(move |unit| {
                let row = unit.create(Entity::Task(Box::new(task(SECOND.task))))?;
                sent.send(row).expect("report the written row");
                Ok(())
            }),
        ),
    )
    .await
    .expect("the owner admits the write");
    attempt.result.expect("the write committed");
    let written = written.try_recv().expect("the written row");
    let seeded = served_record(&whole.owner, EntityKind::Task, FIRST.task)
        .await
        .expect("seeded task");
    assert_eq!(whole.stop().await, clean_stop(0));
    assert!(!project.listener_is_published());

    let inspection = project.inspect().await;
    let first_session = inspection.session().await;
    inspection.close().await;

    let whole = project.start().await;
    for (id, row) in [(FIRST.task, &seeded), (SECOND.task, &written)] {
        assert_eq!(
            served_record(&whole.owner, EntityKind::Task, id)
                .await
                .as_ref(),
            Some(row),
            "{id} differs after the restart"
        );
    }
    assert_eq!(whole.stop().await, clean_stop(0));
    assert!(!project.listener_is_published());

    let inspection = project.inspect().await;
    assert_next_session(&first_session, &inspection.session().await);
    assert_eq!(inspection.leases().await, []);
    assert_eq!(inspection.pending().await, []);
    inspection.close().await;
    assert!(
        !project
            .paths()
            .workspaces_dir()
            .try_exists()
            .expect("check the workspace path")
    );
}

/// The build ends past the drain deadline, so it is parked and keeps the
/// directory until this process ends.
#[tokio::test]
async fn stop_over_a_held_begun_build_is_incomplete_and_keeps_the_directory() {
    let root = tempfile::tempdir().expect("private fixture root");
    let project = Project::invent(root.path());
    project.seed(&[FIRST]).await;
    let data = project.released_lock().await;
    let (entered, entry) = oneshot::channel();
    let (resume, release) = oneshot::channel::<()>();
    let build = NativeRuntime::build_checked(
        project.dir(),
        data.clone(),
        caller(),
        project.image(),
        project.environment(),
        project.seams(),
        move |_| async move {
            entered.send(()).expect("signal the held build");
            release.await.expect("release the held build");
            Ok(())
        },
    );
    let (ended, build_ended) = oneshot::channel();
    let build = async move {
        let built = build.await;
        // The stop parks in this same poll, before the test goes on.
        ended.send(()).expect("the test waits for the build");
        built
    };
    // Admitted 17 s ago, so the 19 s bound ends about 2 s from now.
    let admitted = tokio::time::Instant::now() - Duration::from_secs(17);
    let mut stop = NativeRuntime::stop_begun_build(data, admitted, build);
    within("the build to be held", entry)
        .await
        .expect("the build reached its check");

    let error = within("the bounded stop", stop.wait())
        .await
        .as_ref()
        .expect_err("a held build cannot stop cleanly");
    assert!(!error.directory_free);
    assert_eq!(error.settled, None);
    assert_eq!(
        error.storage.as_deref(),
        Some("stop incomplete at its bound, still waiting for the begun build")
    );
    assert!(matches!(
        DataDir::acquire(&project.data(), &holder()),
        Err(DataDirError::Held(_))
    ));

    resume.send(()).expect("the build is still owned");
    within("the held build to end", build_ended)
        .await
        .expect("the build runs on to its end");
    assert!(matches!(
        DataDir::acquire(&project.data(), &holder()),
        Err(DataDirError::Held(_))
    ));
}

/// Builds as the composer does, on a blocking thread, so that a build that
/// waits for the database does not hold the test.
fn begin_build(
    project: &Project,
    data: Arc<DataDir>,
) -> JoinHandle<orch_core::error::Result<NativeRuntime>> {
    let build = NativeRuntime::build(
        project.dir(),
        data,
        caller(),
        project.image(),
        project.environment(),
        project.seams(),
    );
    let handle = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || handle.block_on(build))
}

/// Admits a stop for a build that has begun, which keeps it.
fn stop_begun(
    data: Arc<DataDir>,
    begun: JoinHandle<orch_core::error::Result<NativeRuntime>>,
) -> NativeStop {
    NativeRuntime::stop_begun_build(data, tokio::time::Instant::now(), async move {
        begun.await.expect("the begun build is not dropped")
    })
}

/// The stop has no outcome while its build is held.
async fn assert_stop_pending(stop: &mut NativeStop) {
    assert!(
        tokio::time::timeout(Duration::from_millis(100), stop.wait())
            .await
            .is_err(),
        "the stop ended beside a held build"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_during_a_held_migration_finishes_it_and_then_stops() {
    let root = tempfile::tempdir().expect("private fixture root");
    let project = Project::invent(root.path());
    project.seed(&[FIRST]).await;
    project.age_by_one_step().await;
    assert!(
        !project.pre_migration_copy_exists(),
        "control: no upgrade has begun"
    );

    let data = project.linked_lock().await;
    // Another writer, so that the step cannot begin its transaction. It gives
    // up after the busy timeout of 5 s, which the hold stays far below.
    let holding = data.clone();
    let writer = open_connection(&holding, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the holding writer");
    writer
        .execute_batch("BEGIN IMMEDIATE")
        .expect("hold the write lock");
    let begun = begin_build(&project, data.clone());
    within("the migration to be entered", async {
        while !project.pre_migration_copy_exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;

    let mut stop = stop_begun(data, begun);
    assert_stop_pending(&mut stop).await;
    project.assert_both_locks_held();
    let version = writer
        .pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))
        .expect("read the schema version");
    assert_eq!(
        usize::try_from(version).expect("schema version fits"),
        SCHEMA_VERSION - 1
    );
    // Both at once: a directory still shared would fail the stop.
    drop(writer);
    drop(holding);

    let report = within("the stop after the migration", stop.wait())
        .await
        .as_ref()
        .expect("a clean stop")
        .clone();
    assert_eq!(report, clean_stop(0));
    assert!(!project.listener_is_published());
    let steps = i64::try_from(SCHEMA_VERSION).expect("schema version fits");
    assert_eq!(project.schema().await, (SCHEMA_VERSION, steps, 0));

    let whole = project.start().await;
    assert!(
        served_record(&whole.owner, EntityKind::Task, FIRST.task)
            .await
            .is_some()
    );
    assert_eq!(whole.stop().await, clean_stop(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_during_a_held_recovery_finishes_it_and_then_stops() {
    let root = tempfile::tempdir().expect("private fixture root");
    let project = Project::invent(root.path());
    assert_eq!(project.start().await.stop().await, clean_stop(0));
    project.seed(&[FIRST]).await;
    project.leave_running(FIRST, 4242, None).await;
    let inspection = project.inspect().await;
    let session = inspection.session().await;
    inspection.close().await;
    let data = project.released_lock().await;
    open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the database")
        .execute_batch(SLOW_LAST_RELEASE)
        .expect("slow the last release");
    drop(data);

    let data = project.linked_lock().await;
    let watching = data.clone();
    // The release is inside its transaction once its rows reach the files.
    let written = project.database_bytes() + SPILLED_BY_TRIGGER;
    let begun = begin_build(&project, data.clone());
    within("recovery to be inside its release", async {
        while project.database_bytes() < written {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;

    let mut stop = stop_begun(data, begun);
    // Read after T0: a lease still there was not released before it.
    let reader = open_connection(&watching, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open a reader");
    let leases = reader
        .query_row("SELECT count(*) FROM leases", [], |row| {
            row.get::<_, i64>(0)
        })
        .expect("count the leases");
    assert_eq!(leases, 1, "the release ended before the stop");
    drop(reader);
    drop(watching);
    assert_stop_pending(&mut stop).await;
    project.assert_both_locks_held();

    let report = within("the stop after recovery", stop.wait())
        .await
        .as_ref()
        .expect("a clean stop")
        .clone();
    assert_eq!(report, clean_stop(0));
    assert!(!project.listener_is_published());
    let inspection = project.inspect().await;
    assert_eq!(inspection.leases().await, []);
    assert_recovered(&inspection.stored(FIRST).await);
    let recovered = inspection.session().await;
    assert_next_session(&session, &recovered);
    inspection.close().await;

    assert_eq!(project.start().await.stop().await, clean_stop(0));
    let inspection = project.inspect().await;
    assert_next_session(&recovered, &inspection.session().await);
    inspection.close().await;
}

#[tokio::test]
async fn refused_start_leaves_a_dead_run_unrecovered_and_the_next_start_recovers_it() {
    let root = tempfile::tempdir().expect("private fixture root");
    let project = Project::invent(root.path());
    assert_eq!(project.start().await.stop().await, clean_stop(0));
    project.seed(&[FIRST]).await;
    // A recorded pid with no start identity never matches a live process.
    project.leave_running(FIRST, 4242, None).await;
    let inspection = project.inspect().await;
    let before = inspection.stored(FIRST).await;
    let leases = inspection.leases().await;
    let session = inspection.session().await;
    inspection.close().await;

    let data = project.released_lock().await;
    let refused = within(
        "refused start",
        NativeRuntime::build_checked(
            project.dir(),
            data,
            caller(),
            project.image(),
            project.environment(),
            project.seams(),
            |_| async {
                Err(orch_core::error::Error::other(
                    "start refused by the fixture",
                ))
            },
        ),
    )
    .await;
    assert_eq!(
        refused.err().map(|error| error.to_string()).as_deref(),
        Some("start refused by the fixture")
    );
    let inspection = project.inspect().await;
    assert_eq!(inspection.stored(FIRST).await, before);
    assert_eq!(inspection.leases().await, leases);
    assert_eq!(inspection.session().await, session);
    inspection.close().await;

    assert_eq!(project.start().await.stop().await, clean_stop(0));
    let inspection = project.inspect().await;
    assert_recovered(&inspection.stored(FIRST).await);
    assert_eq!(inspection.leases().await, []);
    inspection.close().await;

    let settled = project.restart_settled(&[FIRST]).await;
    assert_eq!(settled.gaps, [Vec::new()]);
}

#[tokio::test]
async fn start_that_cannot_recover_is_refused_again_and_changes_no_claimed_row() {
    let root = tempfile::tempdir().expect("private fixture root");
    let project = Project::invent(root.path());
    assert_eq!(project.start().await.stop().await, clean_stop(0));
    project.seed(&[FIRST]).await;
    let inspection = project.inspect().await;
    within(
        "pending start with no run",
        inspection
            .0
            .transaction(caller(), Lane::Maintenance, |unit| {
                unit.claim_lease(
                    &NewLease {
                        task: FIRST.task.into(),
                        agent: FIRST.agent.into(),
                        run: FIRST.run.into(),
                    },
                    0,
                )?;
                unit.add_intent(
                    &IntentPayload::ProcessStart {
                        run: FIRST.run.into(),
                    },
                    0,
                )?;
                Ok(())
            }),
    )
    .await
    .expect("store the unreadable start");
    let before = inspection.stored(FIRST).await;
    let leases = inspection.leases().await;
    let pending = inspection.pending().await;
    assert_eq!((leases.len(), pending.len()), (1, 1));
    inspection.close().await;

    for attempt in 1..=2 {
        assert_eq!(
            project.refused_start().await,
            StoreError::Unrepresentable.to_string(),
            "start {attempt}"
        );
    }

    let inspection = project.inspect().await;
    assert_eq!(inspection.stored(FIRST).await, before);
    assert_eq!(inspection.leases().await, leases);
    assert_eq!(inspection.pending().await, pending);
    inspection.close().await;
}

#[tokio::test]
async fn unreadable_database_refuses_the_start_and_is_left_as_it_was() {
    let root = tempfile::tempdir().expect("private fixture root");
    let project = Project::invent(root.path());
    drop(project.lock());
    let database = project.data().join("orch.db");
    let garbage = b"invented bytes that are no database\n".repeat(256);
    std::fs::write(&database, &garbage).expect("write an unreadable database");
    std::fs::set_permissions(&database, std::fs::Permissions::from_mode(0o600))
        .expect("keep the database private");
    let expected = SqliteStorage::open(project.released_lock().await, StorageOptions::default())
        .err()
        .expect("storage refuses the invented bytes")
        .to_string();

    assert_eq!(project.refused_start().await, expected);

    assert_eq!(
        std::fs::read(&database).expect("read the database back"),
        garbage
    );
    drop(project.released_lock().await);
}

#[tokio::test]
async fn newer_database_refuses_the_start_and_is_left_as_it_was() {
    let root = tempfile::tempdir().expect("private fixture root");
    let project = Project::invent(root.path());
    assert_eq!(project.start().await.stop().await, clean_stop(0));
    let data = project.released_lock().await;
    let connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the database");
    let newer = u32::try_from(SCHEMA_VERSION + 1).expect("schema version fits");
    connection
        .pragma_update(None, "user_version", newer)
        .expect("record a newer schema");
    let busy = connection
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
            row.get::<_, i64>(0)
        })
        .expect("move the log into the database");
    assert_eq!(busy, 0);
    drop(connection);
    drop(data);
    let database = project.data().join("orch.db");
    let before = std::fs::read(&database).expect("read the database");
    let expected = SqliteStorage::open(project.released_lock().await, StorageOptions::default())
        .err()
        .expect("storage refuses a newer schema")
        .to_string();

    assert_eq!(project.refused_start().await, expected);

    assert!(
        std::fs::read(&database).expect("read the database back") == before,
        "the refused start rewrote the newer database"
    );
    drop(project.released_lock().await);
}

#[tokio::test]
async fn panic_while_serving_releases_both_locks_and_the_next_start_serves() {
    let root = tempfile::tempdir().expect("private fixture root");
    let project = Project::invent(root.path());
    project.seed(&[FIRST]).await;
    let whole = project.start().await;
    project.assert_both_locks_held();

    let serving = tokio::spawn(async move {
        let _whole = whole;
        panic!("invented serving failure");
    });
    let ended: Result<(), tokio::task::JoinError> = within("the failed task", serving).await;
    assert!(ended.expect_err("the task panicked").is_panic());

    drop(project.released_guard().await);
    drop(project.released_lock().await);
    assert!(!project.listener_is_published());
    let whole = project.start().await;
    assert!(
        served_record(&whole.owner, EntityKind::Task, FIRST.task)
            .await
            .is_some()
    );
    assert_eq!(whole.stop().await, clean_stop(0));
}

#[tokio::test]
async fn killed_while_serving_holds_both_locks_until_death_and_the_next_start_serves() {
    let root = tempfile::tempdir().expect("private fixture root");
    let project = Project::invent(root.path());
    project.seed(&[FIRST]).await;
    let inspection = project.inspect().await;
    let before = inspection.stored(FIRST).await;
    inspection.close().await;

    let child = process_held_at(&project, Cut::Serving).await;
    project.assert_both_locks_held();
    kill(child);

    let whole = project.start().await;
    assert_eq!(
        served_record(&whole.owner, EntityKind::Task, FIRST.task).await,
        Some(before.task.clone())
    );
    assert_eq!(whole.stop().await, clean_stop(0));
    let inspection = project.inspect().await;
    assert_eq!(inspection.stored(FIRST).await, before);
    // One start in the killed process and one here.
    assert_eq!(inspection.session().await.sequence, 2);
    inspection.close().await;
}

/// A project with a run in progress whose recorded process is a live `sleep`.
async fn project_with_a_live_run(root: &Path, claims: &'static [Claim]) -> (Project, Reaped) {
    let project = Project::invent(root);
    assert_eq!(project.start().await.stop().await, clean_stop(0));
    project.seed(claims).await;
    let sleeper = Reaped::launch(&project.root, Path::new("/bin/sleep"), |command| {
        command.arg("600").stderr(Stdio::null());
    });
    let observer =
        LinuxHeldProcessManager::new(&project.image(), None, Arc::new(SpawnWork::default()), 1)
            .expect("process observer");
    let identity = observer
        .observe(sleeper.0.id())
        .expect("observe the invented worker")
        .expect("the invented worker is alive")
        .as_str()
        .to_owned();
    project
        .leave_running(claims[0], sleeper.0.id(), Some(identity))
        .await;
    (project, sleeper)
}

/// What a claim of this task for this agent is told. A grant is given back in
/// the same unit of work, so asking changes no lease.
async fn claim_answer(owner: &NativeRuntime, request: NewLease) -> ClaimOutcome {
    let (sent, answer) = std::sync::mpsc::channel();
    let attempt = within(
        "claim question",
        owner.write(
            caller(),
            Box::new(move |unit| {
                let claim = unit.claim_lease(&request, 0)?;
                if let ClaimOutcome::Granted(lease) = &claim {
                    unit.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
                }
                sent.send(claim).expect("report the claim");
                Ok(())
            }),
        ),
    )
    .await
    .expect("the owner admits the write");
    attempt.result.expect("the claim unit committed");
    answer.try_recv().expect("the claim answer")
}

/// Stored as a stop ends an identified survivor (E761): the run is cancelled
/// as a run whose process is gone, its lease is released, and an owned task
/// takes 1.0's shutdown result, a retry, instead of a cancellation.
fn assert_ended_by_the_stop(stored: &Stored) {
    let run = run_of(stored.run.as_ref().expect("the run stays recorded"));
    assert_eq!(run.status, RunStatus::Cancelled);
    assert!(run.finished_at.is_some());
    assert_eq!(
        run.error.as_deref(),
        Some("supervised process ended; finish requires recovery")
    );
    let ended = task_of(&stored.task);
    assert_eq!(ended.status, TaskStatus::Retrying);
    assert_eq!(ended.attempts, 0, "a stop spends no attempt");
    let agent = agent_of(&stored.agent);
    assert_eq!(agent.status, AgentStatus::Idle);
    assert_eq!(agent.current_task, None);
}

/// The retry row stored for `task`, if any.
async fn retry_of(inspection: &Inspection, task: &str) -> Option<Retry> {
    let view = within("snapshot", inspection.0.read(caller()))
        .await
        .expect("read the fixture data");
    within("retry read", view.read_retry(task))
        .await
        .expect("read the retry row")
}

#[tokio::test]
async fn run_with_a_live_process_is_kept_by_a_start_and_ended_by_the_stop() {
    let root = tempfile::tempdir().expect("private fixture root");
    let (project, mut sleeper) = project_with_a_live_run(root.path(), &[FIRST]).await;
    let inspection = project.inspect().await;
    let before = inspection.stored(FIRST).await;
    inspection.close().await;

    // A start signals nothing (R41): the live survivor keeps its run and its
    // process, and its lease still refuses its own task and agent.
    let whole = project.start().await;
    assert_eq!(
        served_record(&whole.owner, EntityKind::Run, FIRST.run).await,
        before.run.clone(),
        "the start wrote the kept run"
    );
    let answer = claim_answer(
        &whole.owner,
        NewLease {
            task: FIRST.task.into(),
            agent: FIRST.agent.into(),
            run: "run_kept_question".into(),
        },
    )
    .await;
    assert!(
        matches!(&answer, ClaimOutcome::Held(lease) if lease.run == FIRST.run),
        "{answer:?}"
    );
    assert!(
        sleeper.0.try_wait().expect("check the worker").is_none(),
        "the start ended the kept process"
    );

    // The stop of the daemon that owns the directory ends it (E761).
    assert_eq!(whole.stop().await, clean_stop(0));
    assert_eq!(
        sleeper
            .0
            .try_wait()
            .expect("check the worker")
            .expect("the stop ended the worker")
            .signal(),
        Some(15),
        "the stop did not ask the worker to end"
    );
    let inspection = project.inspect().await;
    assert_ended_by_the_stop(&inspection.stored(FIRST).await);
    assert_eq!(inspection.leases().await, []);
    let retry = retry_of(&inspection, FIRST.task)
        .await
        .expect("the owned task is retried");
    assert_eq!((retry.task.as_str(), retry.attempt), (FIRST.task, 1));
    inspection.close().await;

    // A later start finds nothing left to settle, and its stop changes nothing.
    let inspection = project.inspect().await;
    let after = inspection.stored(FIRST).await;
    inspection.close().await;
    assert_eq!(project.start().await.stop().await, clean_stop(0));
    let inspection = project.inspect().await;
    assert_eq!(inspection.stored(FIRST).await, after);
    assert_eq!(inspection.leases().await, []);
    assert_eq!(retry_of(&inspection, FIRST.task).await, Some(retry));
    inspection.close().await;
}

#[tokio::test]
async fn kept_run_blocks_claims_on_its_own_task_and_agent_only() {
    let root = tempfile::tempdir().expect("private fixture root");
    let (project, mut sleeper) = project_with_a_live_run(root.path(), &[FIRST, SECOND]).await;
    let whole = project.start().await;
    let request = |task: &str, agent: &str| NewLease {
        task: task.into(),
        agent: agent.into(),
        run: "run_whole_question".into(),
    };

    for (task, agent) in [(FIRST.task, SECOND.agent), (SECOND.task, FIRST.agent)] {
        let answer = claim_answer(&whole.owner, request(task, agent)).await;
        assert!(
            matches!(&answer, ClaimOutcome::Held(lease) if lease.run == FIRST.run),
            "{task} with {agent}: {answer:?}"
        );
    }
    let answer = claim_answer(&whole.owner, request(SECOND.task, SECOND.agent)).await;
    assert!(
        matches!(answer, ClaimOutcome::Granted(_)),
        "the other pair: {answer:?}"
    );

    // The stop ends the survivor it can identify, so nothing is left to report.
    assert_eq!(whole.stop().await, clean_stop(0));
    assert_eq!(
        sleeper
            .0
            .try_wait()
            .expect("check the worker")
            .expect("the stop ended the worker")
            .signal(),
        Some(15),
        "the stop did not ask the worker to end"
    );
}

#[tokio::test]
async fn kept_run_is_closed_by_the_first_start_after_its_process_ends() {
    let root = tempfile::tempdir().expect("private fixture root");
    let (project, sleeper) = project_with_a_live_run(root.path(), &[FIRST]).await;

    // The process ends before any stop: the next start is what closes the run,
    // by R41's own judgement, and nothing is left for that start's stop.
    drop(sleeper);
    assert_eq!(project.start().await.stop().await, clean_stop(0));

    let inspection = project.inspect().await;
    assert_recovered(&inspection.stored(FIRST).await);
    assert_eq!(inspection.leases().await, []);
    inspection.close().await;

    let settled = project.restart_settled(&[FIRST]).await;
    assert_eq!(settled.gaps, [Vec::new()]);
}

#[tokio::test]
async fn parked_finish_is_applied_by_the_next_start_and_not_again_by_the_one_after() {
    let root = tempfile::tempdir().expect("private fixture root");
    let project = Project::invent(root.path());
    assert_eq!(project.start().await.stop().await, clean_stop(0));
    project.seed(&[FIRST]).await;
    let lease = project.leave_claimed(FIRST).await;
    project.park_finish(FIRST, &lease).await;
    let (before, session) = project.settlement(&[FIRST]).await;
    assert_eq!(before.spooled.len(), 1);
    assert_eq!(before.leases, [lease]);
    assert_eq!(before.totals, ProjectTotals::default());

    assert_eq!(project.start().await.stop().await, clean_stop(0));

    let (applied, later) = project.settlement(&[FIRST]).await;
    assert_next_session(&session, &later);
    let seeded = &before.rows[0];
    let finished = &applied.rows[0];

    let mut task = task_of(&seeded.task).clone();
    task.status = TaskStatus::Review;
    task.updated_at = PARKED_AT.into();
    task.proof = Some(TaskProof {
        agent_summary: Some(PARKED_SUMMARY.into()),
        ..Default::default()
    });
    assert_eq!(
        finished.task,
        Record {
            entity: Entity::Task(Box::new(task)),
            revision: seeded.task.revision.next().expect("next revision"),
            position: seeded.task.position,
        }
    );

    // The agent is written and then moved to the end of the rotation.
    let mut agent = agent_of(&seeded.agent).clone();
    agent.status = AgentStatus::Idle;
    agent.current_task = None;
    agent.stats = AgentStats {
        tasks_completed: 1,
        tasks_failed: 0,
        total_runs: 1,
        total_runtime_ms: PARKED_RUNTIME_MS,
        tokens_used: Some(PARKED_TOKENS.total),
    };
    assert!(finished.agent.position > seeded.agent.position);
    assert_eq!(
        finished.agent,
        Record {
            entity: Entity::Agent(Box::new(agent)),
            revision: seeded
                .agent
                .revision
                .next()
                .and_then(|revision| revision.next())
                .expect("second revision"),
            position: finished.agent.position,
        }
    );

    let seeded_run = seeded.run.as_ref().expect("seeded run");
    let mut run = run_of(seeded_run).clone();
    run.status = RunStatus::Succeeded;
    run.finished_at = Some(PARKED_AT.into());
    run.tokens = Some(PARKED_TOKENS);
    assert_eq!(
        finished.run,
        Some(Record {
            entity: Entity::Run(Box::new(run)),
            revision: seeded_run.revision.next().expect("next revision"),
            position: seeded_run.position,
        })
    );

    assert_eq!(applied.gaps, [vec![PARKED_LOSS]]);
    assert_eq!(
        applied.usage,
        [Some(RunUsage {
            tokens_input: Some(7),
            tokens_output: Some(5),
            model: Some("invented-model".into()),
            ..Default::default()
        })]
    );
    assert_eq!(
        applied.results,
        [Some(RunResult {
            summary: PARKED_SUMMARY.into()
        })]
    );
    assert_eq!(
        applied.totals,
        ProjectTotals {
            runs: 1,
            tasks_completed: 1,
            runtime_ms: PARKED_RUNTIME_MS,
            tokens_input: Some(7),
            tokens_output: Some(5),
            ..Default::default()
        }
    );

    // Still the applied state, with no lease, intent or spooled finish left.
    assert_eq!(project.restart_settled(&[FIRST]).await, applied);
}

#[tokio::test]
async fn migration_killed_on_a_new_database_is_repeated_whole_by_the_next_start() {
    let root = tempfile::tempdir().expect("private fixture root");
    let project = Project::invent(root.path());

    let child = process_held_at(&project, Cut::FirstMigration).await;
    kill(child);
    assert_eq!(project.schema().await, (0, 0, 0));

    assert_eq!(project.start().await.stop().await, clean_stop(0));
    let steps = i64::try_from(SCHEMA_VERSION).expect("schema version fits");
    assert_eq!(project.schema().await, (SCHEMA_VERSION, steps, 0));
}

#[tokio::test]
async fn migration_killed_during_an_upgrade_keeps_the_old_version_until_the_next_start() {
    let root = tempfile::tempdir().expect("private fixture root");
    let project = Project::invent(root.path());

    let child = process_held_at(&project, Cut::LastMigration).await;
    kill(child);
    let earlier = SCHEMA_VERSION - 1;
    let recorded = i64::try_from(earlier).expect("schema version fits");
    assert_eq!(project.schema().await, (earlier, recorded, 0));

    assert_eq!(project.start().await.stop().await, clean_stop(0));
    assert_eq!(project.schema().await, (SCHEMA_VERSION, recorded + 1, 0));
}

#[tokio::test]
async fn recovery_killed_inside_its_second_release_is_finished_by_the_next_start() {
    let root = tempfile::tempdir().expect("private fixture root");
    let project = Project::invent(root.path());
    assert_eq!(project.start().await.stop().await, clean_stop(0));
    project.seed(&[FIRST, SECOND]).await;
    project.leave_running(FIRST, 4242, None).await;
    project.leave_running(SECOND, 4243, None).await;
    let inspection = project.inspect().await;
    let seeded = [
        inspection.stored(FIRST).await,
        inspection.stored(SECOND).await,
    ];
    let session = inspection.session().await;
    inspection.close().await;
    let data = project.released_lock().await;
    open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the database")
        .execute_batch(HOLD_LAST_RELEASE)
        .expect("hold the last release");
    drop(data);

    let child = process_held_at(&project, Cut::Recovery).await;
    kill(child);

    let data = project.released_lock().await;
    let connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the database");
    let uncommitted = connection
        .query_row("SELECT count(*) FROM test_cut_pages", [], |row| {
            row.get::<_, i64>(0)
        })
        .expect("count what the held release had written");
    assert_eq!(uncommitted, 0, "part of the killed transaction survived");
    connection
        .execute_batch(
            "DROP TRIGGER test_cut; DROP TABLE test_cut_pages; DROP TABLE test_cut_rows;",
        )
        .expect("remove the hold");
    drop(connection);
    drop(data);
    let inspection = project.inspect().await;
    let cut = [
        inspection.stored(FIRST).await,
        inspection.stored(SECOND).await,
    ];
    let kept = inspection.leases().await;
    let killed_session = inspection.session().await;
    inspection.close().await;
    assert_next_session(&session, &killed_session);
    // The recovery order is not fixed: one run is closed, the other untouched.
    let [open] = kept.as_slice() else {
        panic!("the cut left {} leases", kept.len());
    };
    let untouched = usize::from(open.run == SECOND.run);
    let closed = 1 - untouched;
    assert_eq!(cut[untouched], seeded[untouched]);
    assert_recovered(&cut[closed]);

    assert_eq!(project.start().await.stop().await, clean_stop(0));

    let inspection = project.inspect().await;
    let finished = [
        inspection.stored(FIRST).await,
        inspection.stored(SECOND).await,
    ];
    assert_eq!(finished[closed], cut[closed], "a recovered run was redone");
    assert_recovered(&finished[untouched]);
    assert_eq!(inspection.leases().await, []);
    assert_next_session(&killed_session, &inspection.session().await);
    inspection.close().await;

    let settled = project.restart_settled(&[FIRST, SECOND]).await;
    assert_eq!(settled.gaps, [Vec::new(), Vec::new()]);
}
