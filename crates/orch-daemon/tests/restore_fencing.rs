//! A restore gives no pair of restore lineage and epoch back (R77, R132), over the
//! public `restore_offline` entry. Neither a clock set back nor a database made
//! in an empty directory depends on time for its pair (R77), over storage with a
//! simulated clock. Both use an invented project in a temporary directory. No
//! daemon runs and nothing is dispatched. Linux, as the listener observation is.
//!
//! The D-1 cases at the end keep a parked refused finish through a restore that
//! declines, stops while it stages, or stops between its renames and is
//! abandoned. The refusal is a controlled unit: it applies the parked finish in
//! full and then refuses it as an invalid finish, so all of it rolls back.
//! "Restart" there is storage opened again in this process. No daemon starts, so
//! no case shows what a start does with a restore's scratch or how engine
//! recovery replays the parked record.
#![cfg(target_os = "linux")]

use orch_core::RunUsage;
use orch_core::clock::{Clock, iso_from_epoch_ms};
use orch_core::process::HeldProcessManager;
use orch_core::store::events::{AppendResult, SequencedEvent};
use orch_core::store::finish::{
    AgentFinish, FinishOutcome, FinishRefusal, RunFinish, RunOutcome, RunResult, TaskFinish,
    TotalsDelta,
};
use orch_core::store::leases::{ClaimOutcome, ClaimedRunOutcome, Lease, NewLease};
use orch_core::store::retries::Retry;
use orch_core::store::{Caller, Entity, EntityKind, Lane, Principal, StorageExt, StoreError};
use orch_daemon::{
    HeldFinishes, OfflinePlace, RestoreOutcome, RestorePreview, RestoreRequest, restore_offline,
};
use orch_domain::{AgentStatus, Run, RunEvent, RunEventType, RunStatus, TaskStatus};
use orch_infra::data_dir::spool::{FinishPolicy, FinishRecordV2, FinishSpool, FinishUsage};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::process::gate::SpawnWork;
use orch_infra::process::held::LinuxHeldProcessManager;
use orch_infra::sqlite::{
    ConnectionHandle, ConnectionRole, DeletionExclusion, SqliteStorage, StorageOptions,
    Synchronous, migrations::migrate, open_connection,
};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

/// Twenty-one characters, as a stored generation is.
const GENERATION: &str = "synthetic-generation1";
const STAMP: &str = "2026-01-01T00:00:00.000Z";
const NOW: i64 = 1_767_225_600_000;
const CENTURY_MS: i64 = 100 * 365 * 24 * 60 * 60 * 1000;
/// The work that holds a lease when the backup is made.
const TASK: &str = "tsk_fenced";
const AGENT: &str = "agt_fenced";
const RUN: &str = "run_fenced";
/// Work without a lease, which a restore leaves as it is.
const FREE_TASK: &str = "tsk_free";
const FREE_AGENT: &str = "agt_free";
const FREE_RUN: &str = "run_free";

fn caller() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "local_owner".into(),
        },
    }
}

fn holder() -> Holder {
    Holder {
        kind: LockKind::Restore,
        pid: std::process::id(),
        started_at: STAMP.into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    }
}

/// A clock that only the test moves. The system time is not touched.
struct SimulatedClock(AtomicI64);

impl SimulatedClock {
    fn set(&self, now_ms: i64) {
        self.0.store(now_ms, Ordering::SeqCst);
    }
}

impl Clock for SimulatedClock {
    fn now_ms(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }

    fn now_iso(&self) -> String {
        iso_from_epoch_ms(self.now_ms())
    }
}

/// The mode is set again, whatever the runner's umask is.
fn set_mode(path: &Path, mode: u32) {
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).expect("a fixture's mode");
}

fn private_dir(path: &Path) {
    fs::DirBuilder::new()
        .mode(0o700)
        .create(path)
        .expect("a synthetic directory");
    set_mode(path, 0o700);
}

fn task(id: &str, status: &str, assignee: Option<&str>) -> Entity {
    Entity::Task(Box::new(
        serde_json::from_value(json!({
            "id": id, "title": "Invented task", "description": "", "status": status,
            "priority": 2, "labels": [], "assignee": assignee, "attempts": 1, "max_attempts": 3,
            "workspace_mode": "shared", "created_at": STAMP, "updated_at": STAMP
        }))
        .expect("a valid invented task"),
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
        .expect("a valid invented agent"),
    ))
}

fn run(id: &str, task: &str, agent: &str) -> Run {
    serde_json::from_value(json!({
        "id": id, "task_id": task, "agent_id": agent, "attempt": 1, "status": "preparing",
        "started_at": STAMP, "workspace_path": "", "prompt": ""
    }))
    .expect("a valid invented run")
}

/// The storage as a daemon would hold it, without a daemon.
struct Open {
    storage: SqliteStorage,
    data: Arc<DataDir>,
}

impl Open {
    async fn close(self) {
        self.storage.close().await.expect("a closed storage");
        drop(self.data);
    }

    /// The one claim that makes a bound run, which a restore can close.
    async fn claim_run(&self) -> Lease {
        self.storage
            .transaction(caller(), Lane::Claims, |unit| {
                match unit.allocate_claimed_run(run(RUN, TASK, AGENT), NOW)? {
                    ClaimedRunOutcome::Granted { lease, .. } => Ok(lease),
                    ClaimedRunOutcome::Held(held) => panic!("held by {held:?}"),
                }
            })
            .await
            .expect("a claimed run")
    }

    async fn claim(&self) -> Lease {
        self.claim_at(NOW).await
    }

    async fn claim_at(&self, now_ms: i64) -> Lease {
        self.storage
            .transaction(caller(), Lane::Claims, move |unit| {
                let new = NewLease {
                    task: TASK.into(),
                    agent: AGENT.into(),
                    run: RUN.into(),
                };
                match unit.claim_lease(&new, now_ms)? {
                    ClaimOutcome::Granted(lease) => Ok(lease),
                    ClaimOutcome::Held(held) => panic!("held by {held:?}"),
                }
            })
            .await
            .expect("a claim")
    }

    async fn renew(&self, lineage: &str, epoch: u64) -> Result<Lease, StoreError> {
        self.renew_at(lineage, epoch, NOW + 1).await
    }

    async fn renew_at(&self, lineage: &str, epoch: u64, now_ms: i64) -> Result<Lease, StoreError> {
        let lineage = lineage.to_owned();
        self.storage
            .transaction(caller(), Lane::Claims, move |unit| {
                unit.renew_lease(TASK, &lineage, epoch, now_ms)
            })
            .await
    }

    async fn release(&self, lineage: &str, epoch: u64) -> Result<Lease, StoreError> {
        let lineage = lineage.to_owned();
        self.storage
            .transaction(caller(), Lane::Claims, move |unit| {
                unit.release_lease(TASK, &lineage, epoch)
            })
            .await
    }

    /// One event of the fenced run, under the given token.
    async fn append(&self, lineage: &str, epoch: u64) -> Result<AppendResult, StoreError> {
        let lineage = lineage.to_owned();
        let event = SequencedEvent {
            seq: 1,
            event: RunEvent {
                timestamp: STAMP.into(),
                event_type: RunEventType::AgentOutput,
                data: json!("invented output"),
            },
        };
        self.storage
            .transaction(caller(), Lane::Events, move |unit| {
                unit.append_events(RUN, &lineage, epoch, &[event])
            })
            .await
    }

    /// The fenced run's finish, as its supervisor would send it.
    async fn finish(&self, lineage: &str, epoch: u64) -> Result<FinishOutcome, StoreError> {
        let finish = RunFinish {
            run: RUN.into(),
            lineage: lineage.to_owned(),
            epoch,
            outcome: RunOutcome {
                status: RunStatus::Succeeded,
                finished_at: STAMP.into(),
                error: None,
                error_kind: None,
                tokens: None,
            },
            usage: RunUsage::default(),
            result: None,
            task: None,
            agent: None,
            retry: None,
            totals: TotalsDelta {
                runs: 1,
                ..TotalsDelta::default()
            },
            remove_workspace: false,
        };
        self.storage
            .transaction(caller(), Lane::Entities, move |unit| {
                unit.finish_run(&finish, NOW + 1)
            })
            .await
    }

    async fn leases(&self) -> Vec<Lease> {
        self.storage
            .transaction(caller(), Lane::Claims, |unit| unit.list_leases())
            .await
            .expect("the leases")
    }
}

/// Every row of every table, as its values' storage classes and literals.
type Rows = BTreeMap<String, Vec<String>>;

fn rows(conn: &ConnectionHandle<'_>) -> Rows {
    let texts = |sql: &str| -> Vec<String> {
        conn.prepare(sql)
            .expect("a query")
            .query_map([], |row| row.get(0))
            .expect("rows")
            .collect::<Result<_, _>>()
            .expect("texts")
    };
    texts("SELECT name FROM sqlite_schema WHERE type='table'")
        .into_iter()
        .map(|table| {
            let columns = texts(&format!("SELECT name FROM pragma_table_info('{table}')"));
            // `quote` ends a text at its first NUL, so such a text is read as
            // the hex of all its bytes.
            let row = columns
                .iter()
                .map(|c| {
                    format!(
                        "'{c}='||typeof(\"{c}\")||':'||CASE WHEN typeof(\"{c}\")='text'
                         AND instr(CAST(\"{c}\" AS BLOB),x'00')>0 THEN hex(\"{c}\")
                         ELSE quote(\"{c}\") END"
                    )
                })
                .collect::<Vec<_>>()
                .join("||'|'||");
            let mut found = texts(&format!("SELECT {row} FROM \"{table}\""));
            found.sort();
            (table, found)
        })
        .collect()
}

/// One project that 1.1 made, with a task that can be claimed and unrelated work.
struct Project {
    base: PathBuf,
    _temp: tempfile::TempDir,
}

impl Project {
    async fn new() -> Self {
        let temp = tempfile::tempdir().expect("a temporary directory");
        let base = temp.path().canonicalize().expect("its canonical path");
        set_mode(&base, 0o700);
        let project = base.join("project");
        private_dir(&project);
        private_dir(&project.join(".orchestry"));
        fs::write(project.join(".orch-project"), b"p\n").expect("the pointer file");
        set_mode(&project.join(".orch-project"), 0o600);

        let fixture = Self { base, _temp: temp };
        fixture.make_database();
        fixture.invent_work().await;
        fixture
    }

    /// The schema and the project's two rows, in a data directory that holds no
    /// database.
    fn make_database(&self) {
        let project = self.base.join("project");
        let data = Arc::new(DataDir::acquire(&self.data(), &holder()).expect("a new directory"));
        let mut conn =
            open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).expect("a writer");
        migrate(&data, &mut conn).expect("the schema");
        conn.execute(
            "INSERT INTO projects VALUES ('p','p','synthetic','active',0,1)",
            [],
        )
        .expect("the project row");
        conn.execute(
            "INSERT INTO daemon_config(key,value,revision) VALUES('project-directory',?1,1)",
            [project.to_str().expect("a text path")],
        )
        .expect("the recorded directory");
        drop(conn);
        drop(data);
    }

    async fn invent_work(&self) {
        let open = self.open();
        open.storage
            .transaction(caller(), Lane::Entities, |unit| {
                unit.create(task(TASK, "in_progress", Some(AGENT)))?;
                unit.create(agent(AGENT, "running", Some(TASK)))?;
                unit.create(task(FREE_TASK, "in_progress", Some(FREE_AGENT)))?;
                unit.create(agent(FREE_AGENT, "running", Some(FREE_TASK)))?;
                unit.create(Entity::Run(Box::new(run(FREE_RUN, FREE_TASK, FREE_AGENT))))?;
                for task in [TASK, FREE_TASK] {
                    unit.put_retry(&Retry {
                        task: task.into(),
                        attempt: 1,
                        due_at: NOW,
                        error: "invented prior failure".into(),
                    })?;
                }
                Ok(())
            })
            .await
            .expect("the invented work");
        open.close().await;
    }

    fn data(&self) -> PathBuf {
        self.base.join("data")
    }

    fn open(&self) -> Open {
        self.open_with(StorageOptions::default())
    }

    fn open_with_clock(&self, clock: Arc<dyn Clock>) -> Open {
        self.open_with(StorageOptions {
            clock,
            ..StorageOptions::default()
        })
    }

    fn open_with(&self, options: StorageOptions) -> Open {
        let data = Arc::new(DataDir::acquire(&self.data(), &holder()).expect("the directory"));
        let storage = SqliteStorage::open(data.clone(), options).expect("the storage");
        Open { storage, data }
    }

    /// Stores the task's counter as a claim would find it, with no claim made.
    fn store_next_epoch(&self, next: i64) {
        let data = DataDir::acquire(&self.data(), &holder()).expect("the data directory");
        let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("a connection");
        let written = conn
            .execute(
                "INSERT INTO task_epochs(project_id,task_id,next_epoch)
                 VALUES('p','tsk_fenced',?1)",
                [next],
            )
            .expect("the counter");
        assert_eq!(written, 1);
    }

    /// The live database, opened under the data directory's lock.
    fn rows(&self) -> Rows {
        let data = DataDir::acquire(&self.data(), &holder()).expect("the data directory");
        let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("a connection");
        rows(&conn)
    }

    fn value(&self, sql: &str) -> String {
        let data = DataDir::acquire(&self.data(), &holder()).expect("the data directory");
        let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("a connection");
        conn.query_row(sql, [], |row| row.get(0))
            .expect("one value")
    }

    fn lineage(&self) -> String {
        self.value("SELECT value FROM daemon_config WHERE key='lineage'")
    }

    async fn backup(&self, open: &Open) -> PathBuf {
        let worker = open.storage.clone();
        let made = tokio::task::spawn_blocking(move || {
            worker.backup(caller(), &DeletionExclusion::default(), GENERATION)
        })
        .await
        .expect("the backup's thread")
        .expect("a full backup");
        self.data().join("backups").join(made)
    }

    /// The outcome, and how many times the owner was asked.
    async fn restore(&self, backup: &Path, answer: bool) -> (RestoreOutcome, usize) {
        self.restore_with(backup, answer, false, &[]).await
    }

    /// [`Self::restore`] with `--stop-runs` and `--assume-stopped`.
    async fn restore_with(
        &self,
        backup: &Path,
        answer: bool,
        stop_runs: bool,
        assume_stopped: &[&str],
    ) -> (RestoreOutcome, usize) {
        let mut questions = 0;
        let outcome = self
            .restore_showing_with(backup, false, stop_runs, assume_stopped, &mut |preview| {
                if matches!(preview, RestorePreview::Question) {
                    questions += 1;
                }
                Ok(answer)
            })
            .await;
        (outcome, questions)
    }

    /// One restore whose disclosure and question go to `show`.
    async fn restore_showing(
        &self,
        backup: &Path,
        yes: bool,
        show: &mut dyn FnMut(RestorePreview<'_>) -> io::Result<bool>,
    ) -> RestoreOutcome {
        self.restore_showing_with(backup, yes, false, &[], show)
            .await
    }

    async fn restore_showing_with(
        &self,
        backup: &Path,
        yes: bool,
        stop_runs: bool,
        assume_stopped: &[&str],
        show: &mut dyn FnMut(RestorePreview<'_>) -> io::Result<bool>,
    ) -> RestoreOutcome {
        let place = OfflinePlace {
            project: self.base.join("project"),
            data_home: self.base.join("home"),
            data_dir: Some(self.data()),
            tmp_dir: self.base.join("tmp"),
            socket: None,
        };
        let request = RestoreRequest::Restore {
            backup: backup.to_owned(),
            yes,
            stop_runs,
            assume_stopped: assume_stopped.iter().map(|run| (*run).to_owned()).collect(),
        };
        restore_offline(place, request, show).await
    }

    /// The run records the process `sleeper`, or none.
    async fn record(&self, run: &'static str, sleeper: Option<&Sleeper>) {
        let process = sleeper.map(|sleeper| (sleeper.0.id(), sleeper.start()));
        let open = self.open();
        open.storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let record = unit.get(EntityKind::Run, run)?.expect("the run");
                let Entity::Run(mut found) = record.entity else {
                    panic!("not a run");
                };
                (found.pid, found.process_start) = process.unzip();
                unit.update(Entity::Run(found), record.revision)?;
                Ok(())
            })
            .await
            .expect("the recorded process");
        open.close().await;
    }

    async fn restored(&self, backup: &Path) -> RestoreOutcome {
        let (outcome, _) = self.restore(backup, true).await;
        assert_eq!(outcome.exit_code, 0, "{}", outcome.detail);
        outcome
    }

    /// A backup that holds enabled and not enabled identities and tokens. The
    /// live database then revokes one token and disables one identity, so a
    /// restore of the backup would re-enable both.
    async fn reenabling_backup(&self) -> PathBuf {
        self.add_identities_and_tokens();
        let open = self.open();
        open.storage
            .ensure_generation(caller())
            .await
            .expect("the copy ID");
        let backup = self.backup(&open).await;
        open.close().await;
        self.revoke_and_disable();
        backup
    }

    /// Rows written below storage, as no operation of this release makes them.
    fn add_identities_and_tokens(&self) {
        let data = DataDir::acquire(&self.data(), &holder()).expect("the data directory");
        let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("a connection");
        conn.execute_batch(
            "INSERT INTO identities(id,kind,name,enabled,created_at,disabled_at,revision) VALUES
               ('svc','service','Synthetic service',1,0,NULL,1),
               ('off','service','Disabled service',0,0,1,1);
             INSERT INTO identity_tokens(id,identity_id,token_sha256,created_at,revoked_at) VALUES
               ('tkn_kept','svc','hash-kept',0,NULL),
               ('tkn_later','local_worker','hash-later',0,NULL),
               ('tkn_live','svc','hash-live',0,NULL),
               ('tkn_revoked','svc','hash-revoked',0,7),
               ('tkn_of_off','off','hash-off',0,NULL);",
        )
        .expect("the synthetic rows");
    }

    /// Turns one listed token and one listed identity off, also below storage.
    fn revoke_and_disable(&self) {
        let data = DataDir::acquire(&self.data(), &holder()).expect("the data directory");
        let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("a connection");
        conn.execute_batch(
            "UPDATE identity_tokens SET revoked_at=9 WHERE id='tkn_kept';
             UPDATE identities SET enabled=0, disabled_at=9 WHERE id='local_worker';",
        )
        .expect("the synthetic rows");
    }

    /// Everything a restore may change: every row, the generation file, and the
    /// names in the data directory and in its backups.
    fn restorable(&self) -> (Rows, Vec<u8>, Vec<String>, Vec<String>) {
        let names = |dir: PathBuf| -> Vec<String> {
            let mut names: Vec<_> = fs::read_dir(dir)
                .expect("a directory")
                .map(|entry| entry.expect("an entry").file_name())
                .map(|name| name.into_string().expect("a text name"))
                .collect();
            names.sort();
            names
        };
        let rows = self.rows();
        (
            rows,
            fs::read(self.data().join("generation")).expect("the generation file"),
            names(self.data()),
            names(self.data().join("backups")),
        )
    }

    /// A claim, a backup that holds it, and a second claim of the same task that
    /// the backup never saw. Returns the backup and both leases.
    async fn claimed_twice(&self) -> (PathBuf, Lease, Lease) {
        let open = self.open();
        let first = open.claim_run().await;
        let backup = self.backup(&open).await;
        open.release(&first.lineage, first.epoch)
            .await
            .expect("the first holder releases");
        let second = open.claim().await;
        open.close().await;
        (backup, first, second)
    }
}

/// A child of the test's own, which leads its own process group as a run's
/// process does. It is killed and reaped when it is dropped.
struct Sleeper(Child);

impl Sleeper {
    fn new() -> Self {
        Self(
            Command::new("sleep")
                .env_clear()
                .env("PATH", "/usr/bin:/bin")
                .arg("600")
                .process_group(0)
                .spawn()
                .expect("a child that sleeps"),
        )
    }

    /// Its start identity, as the daemon records one. The observer launches
    /// nothing; any trusted executable serves as its image.
    fn start(&self) -> String {
        let image = std::env::current_exe().expect("the test's own executable");
        LinuxHeldProcessManager::new(&image, None, Arc::new(SpawnWork::default()), 1)
            .expect("a process observer")
            .observe(self.0.id())
            .expect("observe the child")
            .expect("the child is alive")
            .as_str()
            .to_owned()
    }

    fn running(&mut self) -> bool {
        self.0.try_wait().expect("its state").is_none()
    }

    /// The group existence probe includes zombies, so reap the owned leader
    /// concurrently with restore. Keep a deadline even if the test fails.
    fn reap_during_restore(mut self) -> tokio::task::JoinHandle<bool> {
        tokio::task::spawn_blocking(move || {
            let deadline = Instant::now() + Duration::from_secs(25);
            while self.running() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(5));
            }
            !self.running()
        })
    }
}

impl Drop for Sleeper {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn restore_refuses_while_a_recorded_process_is_alive() {
    let project = Project::new().await;
    let mut child = Sleeper::new();
    let open = project.open();
    open.claim_run().await;
    open.close().await;
    project.record(RUN, Some(&child)).await;
    let open = project.open();
    let backup = project.backup(&open).await;
    open.close().await;

    let before = project.rows();
    let (refused, questions) = project.restore(&backup, true).await;
    assert_eq!(refused.exit_code, 1, "{}", refused.detail);
    assert_eq!(questions, 0, "{}", refused.detail);
    for origin in ["database to be replaced", "backup"] {
        let named = format!(
            "process {} of run {RUN:?}, recorded in the {origin}, is alive",
            child.0.id()
        );
        assert!(refused.detail.contains(&named), "{}", refused.detail);
    }
    assert!(child.running());
    assert_eq!(project.rows(), before, "a refusal changes no row");
}

#[tokio::test]
async fn stop_runs_stops_only_what_the_replaced_state_records() {
    let project = Project::new().await;
    let (mut replaced, mut of_backup) = (Sleeper::new(), Sleeper::new());
    let mut bystander = Sleeper::new();
    let open = project.open();
    open.claim_run().await;
    open.close().await;
    project.record(FREE_RUN, Some(&of_backup)).await;
    let open = project.open();
    let backup = project.backup(&open).await;
    open.close().await;
    project.record(FREE_RUN, None).await;
    project.record(RUN, Some(&replaced)).await;

    // The backup's process refuses the restore, so nothing is stopped for it.
    let before = project.rows();
    let (refused, questions) = project.restore_with(&backup, true, true, &[]).await;
    assert_eq!(refused.exit_code, 1, "{}", refused.detail);
    assert_eq!(questions, 0, "{}", refused.detail);
    assert!(replaced.running() && of_backup.running() && bystander.running());
    assert_eq!(project.rows(), before, "a refusal changes no row");

    let (declined, questions) = project
        .restore_with(&backup, false, true, &[FREE_RUN])
        .await;
    assert_eq!(declined.exit_code, 1, "{}", declined.detail);
    assert_eq!(questions, 1, "{}", declined.detail);
    assert!(replaced.running(), "nothing is stopped without consent");

    let reaped = replaced.reap_during_restore();
    let (restored, _) = project.restore_with(&backup, true, true, &[FREE_RUN]).await;
    assert!(
        reaped.await.expect("the synthetic reaper"),
        "the recorded leader exited"
    );
    assert_eq!(restored.exit_code, 0, "{}", restored.detail);
    assert!(of_backup.running(), "only the backup records it");
    assert!(bystander.running(), "no state records it");
    assert_eq!(restored.ended_leases, Some(1));
}

#[tokio::test]
async fn a_process_only_the_backup_records_is_never_signalled() {
    let project = Project::new().await;
    let mut child = Sleeper::new();
    project.record(FREE_RUN, Some(&child)).await;
    let open = project.open();
    let backup = project.backup(&open).await;
    open.close().await;
    project.record(FREE_RUN, None).await;

    let before = project.rows();
    for stop_runs in [false, true] {
        let (refused, _) = project.restore_with(&backup, true, stop_runs, &[]).await;
        assert_eq!(refused.exit_code, 1, "{}", refused.detail);
        let named = format!(
            "restore refused: process {} of run {FREE_RUN:?}, recorded in the backup, is alive",
            child.0.id()
        );
        assert_eq!(refused.detail, named);
        assert!(child.running());
        assert_eq!(project.rows(), before, "a refusal changes no row");
    }
}

#[tokio::test]
async fn assume_stopped_lets_the_restore_proceed_for_the_named_run() {
    let project = Project::new().await;
    let (mut first, mut second) = (Sleeper::new(), Sleeper::new());
    let open = project.open();
    open.claim_run().await;
    open.close().await;
    project.record(RUN, Some(&first)).await;
    project.record(FREE_RUN, Some(&second)).await;
    let open = project.open();
    let backup = project.backup(&open).await;
    open.close().await;
    project.record(RUN, None).await;
    project.record(FREE_RUN, None).await;

    let (refused, _) = project.restore_with(&backup, true, false, &[RUN]).await;
    assert_eq!(refused.exit_code, 1, "{}", refused.detail);
    assert!(
        refused.detail.contains(FREE_RUN) && !refused.detail.contains(RUN),
        "{}",
        refused.detail
    );

    let (restored, _) = project
        .restore_with(&backup, true, false, &[RUN, FREE_RUN])
        .await;
    assert_eq!(restored.exit_code, 0, "{}", restored.detail);
    assert!(first.running() && second.running(), "nothing is signalled");
}

#[tokio::test]
async fn stop_runs_refuses_when_a_group_member_survives_its_leader() {
    let project = Project::new().await;
    let leader = Sleeper::new();
    let group = i32::try_from(leader.0.id()).expect("a process group id");
    let ready = project.base.join("member-ready");
    let mut member = Sleeper(
        Command::new("sh")
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .arg("-c")
            .arg("trap '' TERM; printf ready > \"$1\"; exec sleep 600")
            .arg("synthetic-member")
            .arg(&ready)
            .process_group(group)
            .spawn()
            .expect("a synthetic member of the leader's group"),
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while !ready.exists() && member.running() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        ready.exists() && member.running(),
        "the member ignores TERM"
    );

    let open = project.open();
    open.claim_run().await;
    let backup = project.backup(&open).await;
    open.close().await;
    project.record(RUN, Some(&leader)).await;
    let before = project.rows();
    let reaped = leader.reap_during_restore();

    let (refused, questions) = project.restore_with(&backup, true, true, &[]).await;

    assert!(
        reaped.await.expect("the synthetic reaper"),
        "the leader exited"
    );
    assert_eq!(questions, 1);
    assert_eq!(refused.exit_code, 1, "{}", refused.detail);
    assert!(
        refused
            .detail
            .contains(&format!("process group {group} of run {RUN:?}"))
            && refused
                .detail
                .contains("group exit unconfirmed; members remain"),
        "{}",
        refused.detail
    );
    assert!(
        member.running(),
        "no escalation could use the departed leader"
    );
    assert_eq!(
        project.rows(),
        before,
        "the refused restore keeps the replaced rows"
    );
    let (retry, questions) = project.restore_with(&backup, true, true, &[RUN]).await;
    assert_eq!(questions, 0);
    assert_eq!(retry.exit_code, 1, "{}", retry.detail);
    assert!(
        retry
            .detail
            .contains(&format!("process group {group} of run {RUN:?}"))
            && retry
                .detail
                .contains("still has members without its verified leader"),
        "{}",
        retry.detail
    );
    assert!(member.running(), "the retry has no signal authority");
    assert_eq!(project.rows(), before);
}

#[tokio::test]
async fn no_lineage_and_epoch_pair_is_reused_after_restore() {
    let project = Project::new().await;
    let (backup, first, second) = project.claimed_twice().await;
    // The copy ID that a start publishes, so that a decline has a file to keep.
    let open = project.open();
    open.storage
        .ensure_generation(caller())
        .await
        .expect("the copy ID");
    open.close().await;
    let file = project.data().join("generation");
    let held = fs::read(&file).expect("the generation file");
    assert_eq!(held.len(), GENERATION.len());

    let before = project.rows();
    let (declined, questions) = project.restore(&backup, false).await;
    assert_eq!(questions, 1, "{}", declined.detail);
    assert_eq!(declined.exit_code, 1, "{}", declined.detail);
    assert_eq!(declined.detail, "the restore was not confirmed");
    assert_eq!(declined.lineage, None);
    assert_eq!(declined.generation, None);
    assert_eq!(project.rows(), before, "a declined restore changes no row");
    assert_eq!(
        fs::read(&file).expect("the generation file"),
        held,
        "a declined restore leaves the generation file"
    );

    let mut granted = vec![first.clone(), second.clone()];
    let mut generations = Vec::new();
    for _ in 0..2 {
        let outcome = project.restored(&backup).await;
        let open = project.open();
        let lease = open.claim().await;
        open.close().await;
        assert_eq!(Some(&lease.lineage), outcome.lineage.as_ref());
        // The backup's counter is behind the second claim, so the number comes
        // back. Only the lineage keeps the two apart.
        assert_eq!(lease.epoch, second.epoch);
        generations.push(outcome.generation.expect("a new generation"));
        granted.push(lease);
    }

    let pairs: BTreeSet<_> = granted
        .iter()
        .map(|lease| (lease.lineage.clone(), lease.epoch))
        .collect();
    assert_eq!(pairs.len(), granted.len(), "a pair was granted twice");
    let lineages: BTreeSet<_> = granted.iter().map(|lease| &lease.lineage).collect();
    assert_eq!(lineages.len(), 3, "the first one and one for each restore");
    assert_ne!(generations[0], generations[1]);
    assert!(
        generations
            .iter()
            .all(|generation| generation != GENERATION)
    );
}

#[tokio::test]
async fn an_earlier_lineage_is_refused_after_a_restart() {
    let project = Project::new().await;
    let (backup, first, stale) = project.claimed_twice().await;
    project.restored(&backup).await;
    let open = project.open();
    let current = open.claim().await;
    open.close().await;
    assert_eq!(
        current.epoch, stale.epoch,
        "the stale holder's number is current"
    );
    assert_ne!(current.lineage, stale.lineage);

    let before = project.rows();
    let open = project.open();
    for epoch in [first.epoch, stale.epoch] {
        for refused in [
            open.renew(&stale.lineage, epoch).await,
            open.release(&stale.lineage, epoch).await,
        ] {
            assert!(
                matches!(refused, Err(StoreError::StaleEpoch)),
                "{refused:?}"
            );
        }
        let appended = open.append(&stale.lineage, epoch).await;
        assert!(
            matches!(appended, Err(StoreError::StaleEpoch)),
            "{appended:?}"
        );
        let finished = open.finish(&stale.lineage, epoch).await;
        assert!(
            matches!(
                finished,
                Ok(FinishOutcome::Refused(FinishRefusal::EarlierLineage))
            ),
            "{finished:?}"
        );
    }
    open.close().await;
    assert_eq!(project.rows(), before, "a refusal changes no row");

    let open = project.open();
    let renewed = open
        .renew(&current.lineage, current.epoch)
        .await
        .expect("the current holder still renews");
    assert_eq!(renewed.epoch, current.epoch);
    // The same append and finish are taken under the current lineage, and the
    // row comparison above sees what they write.
    let appended = open
        .append(&current.lineage, current.epoch)
        .await
        .expect("the current holder still appends");
    assert_eq!(appended.stored, 1);
    let finished = open.finish(&current.lineage, current.epoch).await;
    assert!(
        matches!(finished, Ok(FinishOutcome::ReleasedOnly { .. })),
        "{finished:?}"
    );
    open.close().await;
    let after = project.rows();
    assert_eq!(
        (before["run_events"].len(), after["run_events"].len()),
        (0, 1)
    );
    assert_eq!((before["leases"].len(), after["leases"].len()), (1, 0));
}

#[tokio::test]
async fn lineage_survives_a_normal_restart() {
    let project = Project::new().await;
    let open = project.open();
    let lease = open.claim_run().await;
    open.close().await;
    let lineage = project.lineage();
    assert_eq!(lease.lineage, lineage);

    let open = project.open();
    assert_eq!(open.leases().await, std::slice::from_ref(&lease));
    let renewed = open
        .renew(&lease.lineage, lease.epoch)
        .await
        .expect("the holder renews after a restart");
    open.close().await;
    assert_eq!(renewed.lineage, lineage);
    assert_eq!(project.lineage(), lineage, "reopening made no new lineage");

    // A second restart, then a later claim is fenced by the same lineage.
    let open = project.open();
    open.release(&lease.lineage, lease.epoch)
        .await
        .expect("a release");
    let next = open.claim().await;
    open.close().await;
    assert_eq!((&next.lineage, next.epoch), (&lineage, lease.epoch + 1));
    assert_eq!(project.lineage(), lineage);
}

#[tokio::test]
async fn a_clock_set_back_changes_no_epoch_and_no_lineage() {
    let project = Project::new().await;
    let lineage = project.lineage();
    let clock = Arc::new(SimulatedClock(AtomicI64::new(NOW)));

    let open = project.open_with_clock(clock.clone());
    let first = open.claim_at(clock.now_ms()).await;
    open.release(&first.lineage, first.epoch)
        .await
        .expect("the first holder releases");
    let held = open.claim_at(clock.now_ms()).await;
    open.close().await;

    // Back to the start of the Unix epoch, behind everything that is stored.
    clock.set(0);
    let open = project.open_with_clock(clock.clone());
    let renewed = open
        .renew_at(&held.lineage, held.epoch, clock.now_ms())
        .await
        .expect("the holder renews with the earlier clock");
    open.release(&renewed.lineage, renewed.epoch)
        .await
        .expect("the holder releases");
    let after = open.claim_at(clock.now_ms()).await;
    open.close().await;

    assert!(
        renewed.expires_at < held.expires_at,
        "the earlier clock did not reach storage"
    );
    let pairs = [&first, &held, &renewed, &after].map(|l| (l.lineage.as_str(), l.epoch));
    let kept = lineage.as_str();
    assert_eq!(pairs, [(kept, 1), (kept, 2), (kept, 2), (kept, 3)]);
    assert_eq!(project.lineage(), lineage);
}

#[tokio::test]
async fn the_next_epoch_is_the_stored_counter_whether_the_clock_is_behind_or_ahead() {
    let project = Project::new().await;
    // No claim has made this number: only the counter's row holds it.
    project.store_next_epoch(41);

    let open = project.open();
    let behind = open.claim_at(0).await;
    open.release(&behind.lineage, behind.epoch)
        .await
        .expect("a release");
    let ahead = open.claim_at(NOW + CENTURY_MS).await;
    open.close().await;

    assert_eq!((behind.epoch, ahead.epoch), (41, 42));
    assert_eq!(
        project
            .value("SELECT CAST(next_epoch AS TEXT) FROM task_epochs WHERE task_id='tsk_fenced'"),
        "43"
    );
}

/// Storage's own path for a new database. `orch db restore` needs a database to
/// replace, so this is not a restore.
#[tokio::test]
async fn a_database_made_in_an_empty_directory_starts_a_new_lineage() {
    let project = Project::new().await;
    let open = project.open();
    let lost = open.claim().await;
    open.close().await;

    // The project and its pointer stay; its data directory is a new, empty one.
    fs::rename(project.data(), project.base.join("lost")).expect("the old data directory");
    private_dir(&project.data());
    project.make_database();
    let lineage = project.lineage();
    assert_ne!(lineage, lost.lineage);
    project.invent_work().await;

    let open = project.open();
    let fresh = open.claim().await;
    let refused = open.renew(&lost.lineage, lost.epoch).await;
    open.close().await;

    // The number comes back, so only the lineage tells the two holders apart.
    assert_eq!((&fresh.lineage, fresh.epoch), (&lineage, lost.epoch));
    assert!(
        matches!(refused, Err(StoreError::StaleEpoch)),
        "{refused:?}"
    );
}

/// What one preview shows, as a line a test can compare.
fn line(preview: RestorePreview<'_>) -> String {
    match preview {
        RestorePreview::ReplacedRead => "replaced state read".into(),
        RestorePreview::Identity { id, marked_off, .. } => {
            format!("identity {id}, off in the replaced state: {marked_off:?}")
        }
        RestorePreview::Token {
            id,
            identity_id,
            marked_off,
            ..
        } => format!("token {id} of {identity_id}, off in the replaced state: {marked_off:?}"),
        RestorePreview::Workspaces(_) => "workspaces".into(),
        RestorePreview::Preapproval { .. } => "preapproval".into(),
        RestorePreview::HeldFinishes(_) => "held finishes".into(),
        RestorePreview::Shown => "shown".into(),
        RestorePreview::Question => "question".into(),
        other => format!("{other:?}"),
    }
}

/// R78 over the public entry: what is listed, and that the list comes before the
/// one question, which `--yes` answers without asking.
#[tokio::test]
async fn restore_lists_reenabled_identities_and_tokens() {
    const LISTED: [&str; 11] = [
        "replaced state read",
        "identity local_owner, off in the replaced state: Some(false)",
        "identity local_worker, off in the replaced state: Some(true)",
        "identity svc, off in the replaced state: Some(false)",
        "token tkn_kept of svc, off in the replaced state: Some(true)",
        "token tkn_later of local_worker, off in the replaced state: Some(true)",
        "token tkn_live of svc, off in the replaced state: Some(false)",
        "workspaces",
        "preapproval",
        "held finishes",
        "shown",
    ];
    for yes in [false, true] {
        let project = Project::new().await;
        let backup = project.reenabling_backup().await;
        let mut shown = Vec::new();
        let outcome = project
            .restore_showing(&backup, yes, &mut |preview| {
                shown.push(line(preview));
                Ok(true)
            })
            .await;
        assert_eq!(outcome.exit_code, 0, "--yes {yes}: {}", outcome.detail);
        let mut expected = LISTED.to_vec();
        if !yes {
            expected.push("question");
        }
        assert_eq!(shown, expected, "--yes {yes}");
    }
}

/// R78 over the public entry: a refused answer, an answer that cannot be read and
/// a list that cannot be shown each leave the project as it was.
#[tokio::test]
async fn restore_without_confirmation_changes_nothing() {
    let project = Project::new().await;
    let backup = project.reenabling_backup().await;
    let before = project.restorable();

    for (case, yes, fails_at) in [
        ("declined", false, None),
        ("unread answer", false, Some("question")),
        ("unshown list with --yes", true, Some("replaced state read")),
    ] {
        let mut reached = false;
        let outcome = project
            .restore_showing(&backup, yes, &mut |preview| {
                let line = line(preview);
                reached |= line == fails_at.unwrap_or("question");
                if fails_at == Some(line.as_str()) {
                    return Err(io::ErrorKind::BrokenPipe.into());
                }
                Ok(false)
            })
            .await;
        assert!(reached, "{case}: {}", outcome.detail);
        assert_eq!(outcome.exit_code, 1, "{case}: {}", outcome.detail);
        assert_eq!(outcome.lineage, None, "{case}");
        assert_eq!(project.restorable(), before, "{case}");
    }

    // The same restore, confirmed, changes what was compared.
    project.restored(&backup).await;
    let after = project.restorable();
    assert_ne!(after.0, before.0, "the rows");
    assert_ne!(after.1, before.1, "the generation file");
    assert_ne!(after.3, before.3, "the backups");
}

#[tokio::test]
async fn restored_leases_are_ended() {
    let project = Project::new().await;
    let open = project.open();
    open.claim_run().await;
    let dispatch = open
        .storage
        .saved_dispatch(caller())
        .expect("the owner's saved state");
    // Storage alone: no engine exists that could give work out.
    dispatch.save(true).await.expect("dispatch saved on");
    let backup = project.backup(&open).await;
    open.close().await;

    let outside = |rows: &Rows| -> Rows {
        rows.iter()
            .map(|(table, rows)| {
                let kept = rows
                    .iter()
                    .filter(|row| {
                        [FREE_TASK, FREE_AGENT, FREE_RUN]
                            .iter()
                            .any(|id| row.contains(&format!("'{id}'")))
                    })
                    .cloned()
                    .collect();
                (table.clone(), kept)
            })
            .collect()
    };
    let before = project.rows();
    assert!(outside(&before).values().any(|rows| !rows.is_empty()));
    assert_eq!(
        project.value("SELECT value FROM daemon_config WHERE key='dispatch'"),
        "on"
    );

    let outcome = project.restored(&backup).await;
    assert_eq!(outcome.ended_leases, Some(1));
    assert_eq!(outside(&project.rows()), outside(&before));
    for (sql, expected) in [
        ("SELECT CAST(count(*) AS TEXT) FROM leases", "0"),
        (
            "SELECT status||'|'||error||'|'||(finished_at IS NOT NULL) FROM runs
             WHERE id='run_fenced'",
            "cancelled|supervised process ended; finish requires recovery|1",
        ),
        (
            "SELECT status FROM tasks WHERE id='tsk_fenced'",
            "cancelled",
        ),
        (
            "SELECT status||'|'||(current_task IS NULL) FROM agents WHERE id='agt_fenced'",
            "idle|1",
        ),
        (
            "SELECT CAST(count(*) AS TEXT) FROM retry_queue WHERE task_id='tsk_fenced'",
            "0",
        ),
        (
            "SELECT json_extract(detail,'$.status')||'|'||json_extract(detail,'$.error')
             FROM entity_details WHERE family='run' AND entity_key='run_fenced'",
            "cancelled|supervised process ended; finish requires recovery",
        ),
        (
            "SELECT json_extract(detail,'$.status') FROM task_details WHERE task_id='tsk_fenced'",
            "cancelled",
        ),
        (
            "SELECT json_extract(detail,'$.status')||'|'
                ||(json_type(detail,'$.current_task') IS NULL)
             FROM entity_details WHERE family='agent' AND entity_key='agt_fenced'",
            "idle|1",
        ),
        (
            "SELECT value FROM daemon_config WHERE key='dispatch'",
            "off",
        ),
    ] {
        assert_eq!(project.value(sql), expected, "{sql}");
    }
}

const REFUSAL: &str = "synthetic dependent refusal";
const SUMMARY: &str = "invented parked summary";
/// The claim that both gates must refuse while the parked lease stands.
const SECOND_RUN: &str = "run_second";
/// The members that a restore moves (R138).
const MEMBERS: [&str; 7] = [
    "orch.db",
    "orch.db-wal",
    "orch.db-shm",
    "blobs",
    "repos",
    "spool",
    "generation",
];
const CUT_BASE: &str = "RESTORE_FENCING_CUT_BASE";
const CUT_BACKUP: &str = "RESTORE_FENCING_CUT_BACKUP";

/// Every entry below some names of a directory: a file with its bytes, a
/// directory with none.
type Tree = BTreeMap<PathBuf, Option<Vec<u8>>>;

fn add_entry(root: &Path, path: &Path, tree: &mut Tree) {
    let Ok(found) = fs::symlink_metadata(path) else {
        return;
    };
    let name = path.strip_prefix(root).expect("below the root").to_owned();
    if found.is_dir() {
        tree.insert(name, None);
        for entry in fs::read_dir(path).expect("a directory") {
            add_entry(root, &entry.expect("an entry").path(), tree);
        }
    } else {
        tree.insert(name, Some(fs::read(path).expect("a file")));
    }
}

fn members_below(root: &Path) -> Tree {
    let mut tree = Tree::new();
    for member in MEMBERS {
        add_entry(root, &root.join(member), &mut tree);
    }
    tree
}

/// Compares two trees and names the paths that differ, never their bytes.
#[track_caller]
fn assert_same_tree(actual: &Tree, expected: &Tree, context: &str) {
    let differing: BTreeSet<&PathBuf> = actual
        .keys()
        .chain(expected.keys())
        .filter(|name| actual.get(*name) != expected.get(*name))
        .collect();
    assert!(
        differing.is_empty(),
        "{context}: these paths differ: {differing:?}"
    );
}

fn names(dir: &Path) -> BTreeSet<String> {
    fs::read_dir(dir)
        .expect("a directory")
        .map(|entry| entry.expect("an entry").file_name())
        .map(|name| name.into_string().expect("a text name"))
        .collect()
}

/// What R138 names the scratch of a restore that stopped before its marker.
fn scratch(data: &Path) -> Vec<String> {
    let mut found: Vec<_> = names(data)
        .into_iter()
        .filter(|name| {
            name.starts_with("restore-staging-") || name.starts_with("restore-in-progress.tmp-")
        })
        .collect();
    for name in names(&data.join("backups")) {
        let path = data.join("backups").join(&name);
        if name.starts_with("pre-restore-") && names(&path).is_empty() {
            found.push(format!("backups/{name}"));
        }
    }
    found
}

/// Whether R138's marker stands.
fn marker_stands(data: &Path) -> bool {
    names(data).contains("restore-in-progress")
}

/// The entries of a tree that are, or are below, one of these members.
fn only(tree: &Tree, members: &[&str]) -> Tree {
    tree.iter()
        .filter(|(name, _)| members.iter().any(|member| name.starts_with(member)))
        .map(|(name, bytes)| (name.clone(), bytes.clone()))
        .collect()
}

/// A copy of a backup under its own name, which the test then damages.
fn copy_backup(backup: &Path, into: &Path) -> PathBuf {
    private_dir(into);
    let copy = into.join(backup.file_name().expect("its name"));
    let mut tree = Tree::new();
    add_entry(backup, backup, &mut tree);
    for (name, bytes) in tree {
        let path = copy.join(name);
        match bytes {
            None => private_dir(&path),
            Some(bytes) => {
                fs::write(&path, bytes).expect("a copied file");
                set_mode(&path, 0o600);
            }
        }
    }
    copy
}

/// A claimed run whose successful finish is synced to the spool and was refused
/// with a rollback, and a backup that holds the same claim (D-1, TV-1).
struct Parked {
    project: Project,
    backup: PathBuf,
    lease: Lease,
    /// The live rows and members at rest, before any restore command.
    rows: Rows,
    live: Tree,
}

impl Parked {
    async fn new() -> Self {
        let project = Project::new().await;
        let open = project.open();
        let lease = open.claim_run().await;
        let backup = project.backup(&open).await;
        FinishSpool::open(open.data.root())
            .expect("the finish spool")
            .write_checked(&parked_record(&lease))
            .expect("the parked finish");
        let refused = open.submit_parked(&lease, true).await;
        assert!(is_the_refusal(&refused), "{refused:?}");
        open.close().await;
        let rows = project.rows();
        let live = members_below(&project.data());
        Self {
            project,
            backup,
            lease,
            rows,
            live,
        }
    }

    fn data(&self) -> PathBuf {
        self.project.data()
    }

    /// TV-1's restart. Storage opens again and finds the exact lease and both
    /// claim gates closed. The parked finish still matches the claim in full, is
    /// refused the same way, and none of that writes a row or touches the parked
    /// bytes.
    async fn assert_fenced_after_restart(&self, case: &str) {
        let open = self.project.open();
        assert_eq!(
            open.leases().await,
            std::slice::from_ref(&self.lease),
            "{case}"
        );
        assert!(open.claim_gates_closed().await, "{case}");
        let refused = open.submit_parked(&self.lease, true).await;
        assert!(is_the_refusal(&refused), "{case}: {refused:?}");
        open.close().await;
        assert_eq!(self.project.rows(), self.rows, "{case}: the rows");
        let mut spool = Tree::new();
        add_entry(&self.data(), &self.data().join("spool"), &mut spool);
        let mut held = self.live.clone();
        held.retain(|name, _| name.starts_with("spool"));
        assert_same_tree(&spool, &held, &format!("{case}: the parked bytes"));
    }
}

/// Only a finish that applied in full is refused this way: any other answer of
/// the submission is returned as it is.
fn is_the_refusal(answer: &Result<FinishOutcome, StoreError>) -> bool {
    matches!(answer, Err(StoreError::InvalidFinish(reason)) if reason == REFUSAL)
}

fn parked_record(lease: &Lease) -> FinishRecordV2 {
    FinishRecordV2 {
        project: caller().project,
        run: RUN.into(),
        task: lease.task.clone(),
        agent: lease.agent.clone(),
        lineage: lease.lineage.clone(),
        epoch: lease.epoch,
        status: RunStatus::Succeeded,
        finished_at: STAMP.into(),
        result: Some(SUMMARY.into()),
        error: None,
        error_kind: None,
        tokens: None,
        usage: FinishUsage::from(RunUsage::default()),
        last_event_number: None,
        event_gaps: Vec::new(),
        policy: FinishPolicy {
            attempt: 1,
            max_attempts: 3,
            task_autonomous: false,
            remote_controlled: false,
            approval_policy: None,
            completion_override: None,
            local_accounting: true,
            runtime_ms: 1,
            remove_workspace: false,
            now_ms: NOW + 1,
            retry: None,
        },
    }
}

impl Open {
    /// The parked finish as its owner submits it: the task and the agent move on
    /// from their stored revisions. With `refuse`, a finish that applied in full
    /// is refused, which rolls the whole unit back.
    async fn submit_parked(
        &self,
        lease: &Lease,
        refuse: bool,
    ) -> Result<FinishOutcome, StoreError> {
        let (lineage, epoch) = (lease.lineage.clone(), lease.epoch);
        self.storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let task = unit.get(EntityKind::Task, TASK)?.expect("the task");
                let agent = unit.get(EntityKind::Agent, AGENT)?.expect("the agent");
                let (Entity::Task(mut next_task), Entity::Agent(mut next_agent)) =
                    (task.entity, agent.entity)
                else {
                    panic!("not a task and an agent");
                };
                next_task.status = TaskStatus::Done;
                next_agent.status = AgentStatus::Idle;
                next_agent.current_task = None;
                let finish = RunFinish {
                    run: RUN.into(),
                    lineage,
                    epoch,
                    outcome: RunOutcome {
                        status: RunStatus::Succeeded,
                        finished_at: STAMP.into(),
                        error: None,
                        error_kind: None,
                        tokens: None,
                    },
                    usage: RunUsage::default(),
                    result: Some(RunResult {
                        summary: SUMMARY.into(),
                    }),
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
                        tasks_completed: 1,
                        ..TotalsDelta::default()
                    },
                    remove_workspace: false,
                };
                let outcome = unit.finish_run(&finish, NOW + 1)?;
                if refuse && matches!(outcome, FinishOutcome::Finished(_)) {
                    return Err(StoreError::InvalidFinish(REFUSAL.into()));
                }
                Ok(outcome)
            })
            .await
    }

    /// Whether both ways to claim the task answer that it is held. Neither
    /// answer writes.
    async fn claim_gates_closed(&self) -> bool {
        self.storage
            .transaction(caller(), Lane::Claims, |unit| {
                let new = NewLease {
                    task: TASK.into(),
                    agent: AGENT.into(),
                    run: SECOND_RUN.into(),
                };
                let claim = unit.claim_lease(&new, NOW)?;
                let allocate = unit.allocate_claimed_run(run(SECOND_RUN, TASK, AGENT), NOW)?;
                Ok(matches!(claim, ClaimOutcome::Held(_))
                    && matches!(allocate, ClaimedRunOutcome::Held(_)))
            })
            .await
            .expect("both claim gates answer")
    }
}

/// The control for every refusal below: the same submission, not refused,
/// finishes the run and changes the rows that the cases compare.
#[tokio::test]
async fn the_parked_finish_changes_the_rows_when_it_is_not_refused() {
    let parked = Parked::new().await;
    let open = parked.project.open();
    let finished = open.submit_parked(&parked.lease, false).await;
    open.close().await;
    assert!(
        matches!(finished, Ok(FinishOutcome::Finished(_))),
        "{finished:?}"
    );
    assert_ne!(parked.project.rows(), parked.rows);
}

/// TV-1 with a parked refused finish: each refusal before staging leaves the
/// live members byte for byte, and no scratch. The two exit 2 cases are a
/// workspace named as the task is except in case (R117) and a backup that
/// differs from its manifest.
#[tokio::test]
async fn a_restore_refused_before_staging_keeps_the_parked_finish_and_its_fence() {
    for (case, exit_code, reason) in [
        ("workspace alias", 2, "workspace_alias"),
        ("declined", 1, "the restore was not confirmed"),
        ("unread answer", 1, "broken pipe"),
        ("damaged backup", 2, "orch.db differs from the manifest"),
    ] {
        let parked = Parked::new().await;
        let mut backup = parked.backup.clone();
        if case == "workspace alias" {
            let workspaces = parked.project.base.join("project/.orchestry/workspaces");
            fs::create_dir_all(workspaces.join(TASK.to_ascii_uppercase()))
                .expect("the aliased workspace");
        }
        if case == "damaged backup" {
            backup = copy_backup(&backup, &parked.project.base.join("damaged"));
            let file = backup.join("orch.db");
            let mut bytes = fs::read(&file).expect("the backup's database");
            *bytes.last_mut().expect("a byte") ^= 1;
            fs::write(&file, bytes).expect("the damaged database");
        }

        let mut listed = Vec::new();
        let outcome = parked
            .project
            .restore_showing(&backup, false, &mut |preview| match preview {
                RestorePreview::HeldFinishes(HeldFinishes::Listed { finishes, .. }) => {
                    listed.extend(finishes.iter().map(|finish| finish.run.clone()));
                    Ok(true)
                }
                RestorePreview::Question if case == "unread answer" => {
                    Err(io::ErrorKind::BrokenPipe.into())
                }
                RestorePreview::Question => Ok(case != "declined"),
                _ => Ok(true),
            })
            .await;

        assert_eq!(outcome.exit_code, exit_code, "{case}: {}", outcome.detail);
        assert!(
            outcome.detail.contains(reason),
            "{case}: {}",
            outcome.detail
        );
        // The alias and the damage are refused before the held finishes show.
        if case == "declined" || case == "unread answer" {
            assert_eq!(listed, [RUN], "{case}: the held finishes");
        }
        assert!(!marker_stands(&parked.data()), "{case}: a marker stands");
        assert_same_tree(&members_below(&parked.data()), &parked.live, case);
        assert_eq!(scratch(&parked.data()), Vec::<String>::new(), "{case}");
        parked.assert_fenced_after_restart(case).await;
    }
}

/// Runs one confirmed restore that may write no file past a small size, so the
/// copy of the database into staging fails part way.
#[tokio::test]
#[ignore = "the child of a_restore_stopped_while_staging_keeps_the_parked_finish_and_its_fence"]
async fn restore_under_a_file_size_limit() {
    let base = PathBuf::from(std::env::var_os(CUT_BASE).expect("the parent names the project"));
    let backup = PathBuf::from(std::env::var_os(CUT_BACKUP).expect("the parent names the backup"));
    let place = OfflinePlace {
        project: base.join("project"),
        data_home: base.join("home"),
        data_dir: Some(base.join("data")),
        tmp_dir: base.join("tmp"),
        socket: None,
    };
    let request = RestoreRequest::Restore {
        backup,
        yes: true,
        stop_runs: false,
        assume_stopped: Vec::new(),
    };
    let outcome = restore_offline(place, request, &mut |_| Ok(true)).await;
    assert_eq!(outcome.exit_code, 1, "{}", outcome.detail);
    assert!(
        outcome.detail.contains("File too large"),
        "{}",
        outcome.detail
    );
}

/// TV-2's failed copy, in a child that ignores the signal of the file size
/// limit and so gets the write's error.
fn fail_the_copy(parked: &Parked) {
    let status = Command::new("sh")
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env(CUT_BASE, &parked.project.base)
        .env(CUT_BACKUP, &parked.backup)
        .arg("-c")
        .arg("trap '' XFSZ; ulimit -f 64; exec \"$@\"")
        .arg("limited-restore")
        .arg(std::env::current_exe().expect("the test's own executable"))
        .args(["--exact", "restore_under_a_file_size_limit", "--ignored"])
        .status()
        .expect("the limited restore");
    assert!(status.success(), "the limited restore: {status}");
}

/// A staging that fails after its copy: the backup holds a trigger that refuses
/// the end of its lease, which the live database no longer has.
async fn backup_that_fails_to_stamp(parked: &Parked) -> PathBuf {
    let execute = |sql: &str| {
        let data = DataDir::acquire(&parked.data(), &holder()).expect("the data directory");
        open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("a connection")
            .execute_batch(sql)
            .expect("the trigger");
    };
    execute(
        "CREATE TRIGGER synthetic_stop BEFORE DELETE ON leases
         BEGIN SELECT RAISE(ABORT, 'synthetic staging stop'); END;",
    );
    let open = parked.project.open();
    let backup = parked.project.backup(&open).await;
    open.close().await;
    execute("DROP TRIGGER synthetic_stop;");
    backup
}

/// A stop between staging and the marker's rename. The public entry has no
/// callback there, so the names that R138 gives are laid out by hand.
fn lay_out_unpublished_marker(data: &Path, marker: &[u8]) {
    let random = "0123456789abcdef0123456789abcdef";
    let staging = data.join(format!("restore-staging-{random}"));
    private_dir(&staging);
    fs::write(staging.join("orch.db"), "invented staged bytes").expect("a staged file");
    let temporary = data.join(format!("restore-in-progress.tmp-{random}"));
    fs::write(&temporary, marker).expect("a temporary marker");
    set_mode(&temporary, 0o600);
    private_dir(&data.join("backups/pre-restore-20260101T000000.000000000Z"));
}

/// Leaves the scratch of one cut and returns how many entries that is.
async fn stop_while_staging(parked: &mut Parked, cut: &str) -> usize {
    match cut {
        "a failed copy" => {
            fail_the_copy(parked);
            let staged = scratch(&parked.data());
            let partial = fs::metadata(parked.data().join(&staged[0]).join("orch.db"))
                .expect("the partly copied database")
                .len();
            let whole = fs::metadata(parked.backup.join("orch.db"))
                .expect("the backup's database")
                .len();
            assert!(partial < whole, "{partial} of {whole} bytes");
            1
        }
        "a failed stamp" => {
            let backup = backup_that_fails_to_stamp(parked).await;
            // Making that backup opened the live database.
            parked.live = members_below(&parked.data());
            let (outcome, questions) = parked.project.restore(&backup, true).await;
            assert_eq!(questions, 1, "{}", outcome.detail);
            assert_eq!(outcome.exit_code, 1, "{}", outcome.detail);
            assert!(
                outcome.detail.contains("synthetic staging stop"),
                "{}",
                outcome.detail
            );
            1
        }
        "an empty temporary marker" => {
            lay_out_unpublished_marker(&parked.data(), b"");
            3
        }
        _ => {
            lay_out_unpublished_marker(&parked.data(), b"{\"format\":1,");
            3
        }
    }
}

const STAGING_CUTS: [&str; 4] = [
    "a failed copy",
    "a failed stamp",
    "an empty temporary marker",
    "a half-written temporary marker",
];

/// TV-2 with a parked refused finish: after each stop before the marker the
/// live members are byte for byte, the scratch stands and the fence holds.
#[tokio::test]
async fn a_restore_stopped_while_staging_keeps_the_parked_finish_and_its_fence() {
    for cut in STAGING_CUTS {
        let mut parked = Parked::new().await;
        let left = stop_while_staging(&mut parked, cut).await;
        assert_eq!(scratch(&parked.data()).len(), left, "{cut}");
        assert!(!marker_stands(&parked.data()), "{cut}: a marker stands");
        assert_same_tree(&members_below(&parked.data()), &parked.live, cut);
        parked.assert_fenced_after_restart(cut).await;
    }
}

/// R138: the next restore removes the scratch of a stopped staging. Of what is
/// compared here it removes only that: the live members that it then replaces
/// are byte for byte in the directory for the replaced state, and every backup
/// stays as it was. Other entries of the data directory are not compared.
#[tokio::test]
async fn the_next_restore_removes_only_the_scratch_of_a_stopped_staging() {
    for cut in STAGING_CUTS {
        let mut parked = Parked::new().await;
        stop_while_staging(&mut parked, cut).await;
        let backups = parked.data().join("backups");
        let left = scratch(&parked.data());
        let kept: BTreeSet<_> = names(&backups)
            .into_iter()
            .filter(|name| !left.contains(&format!("backups/{name}")))
            .collect();
        let kept_bytes = |names: &BTreeSet<String>| {
            let mut tree = Tree::new();
            for name in names {
                add_entry(&backups, &backups.join(name), &mut tree);
            }
            tree
        };
        let before = kept_bytes(&kept);
        let live = members_below(&parked.data());

        let outcome = parked.project.restored(&parked.backup).await;

        let replaced = outcome.pre_restore.expect("the replaced state");
        assert_eq!(scratch(&parked.data()), Vec::<String>::new(), "{cut}");
        assert_same_tree(&members_below(&backups.join(&replaced)), &live, cut);
        assert_same_tree(&kept_bytes(&kept), &before, cut);
        let mut expected = kept;
        expected.insert(replaced);
        assert_eq!(names(&backups), expected, "{cut}");
    }
}

/// Each stop of the abandoned restore: the member that cannot be renamed, the
/// members that R138's order has then moved aside, and those still live. The
/// fixture closes its database cleanly and no restore has written to it, so the
/// optional `orch.db-wal`, `orch.db-shm` and `generation` are in neither list.
const ABANDON_CUTS: [(&str, &[&str], &[&str]); 3] = [
    ("blobs", &["orch.db"], &["blobs", "repos", "spool"]),
    ("repos", &["orch.db", "blobs"], &["repos", "spool"]),
    ("spool", &["orch.db", "blobs", "repos"], &["spool"]),
];

/// TV-5: a directory member without its owner's write bit cannot be renamed to
/// another parent, so the swap stops there with its marker standing. Abandoning
/// it puts the exact earlier state and fence back.
#[tokio::test]
async fn an_abandoned_restore_puts_back_the_parked_finish_and_its_fence() {
    for (member, aside, waiting) in ABANDON_CUTS {
        let parked = Parked::new().await;
        let directory = parked.data().join(member);
        let backups = names(&parked.data().join("backups"));
        let at_rest: Vec<_> = MEMBERS
            .into_iter()
            .filter(|name| parked.live.contains_key(Path::new(name)))
            .collect();
        assert_eq!(
            at_rest,
            [aside, waiting].concat(),
            "{member}: the members at rest"
        );

        set_mode(&directory, 0o500);
        let (stopped, _) = parked.project.restore(&parked.backup, true).await;
        set_mode(&directory, 0o700);

        assert_eq!(stopped.exit_code, 1, "{member}: {}", stopped.detail);
        assert!(
            stopped.detail.contains("an unfinished restore stands"),
            "{member}: {}",
            stopped.detail
        );
        assert!(
            marker_stands(&parked.data()),
            "{member}: no marker stands: {}",
            stopped.detail
        );
        let made: Vec<_> = names(&parked.data().join("backups"))
            .difference(&backups)
            .cloned()
            .collect();
        assert_eq!(made.len(), 1, "{member}: the replaced state: {made:?}");
        assert_same_tree(
            &members_below(&parked.data().join("backups").join(&made[0])),
            &only(&parked.live, aside),
            &format!("{member}: moved aside"),
        );
        assert_same_tree(
            &members_below(&parked.data()),
            &only(&parked.live, waiting),
            &format!("{member}: still live"),
        );

        let place = OfflinePlace {
            project: parked.project.base.join("project"),
            data_home: parked.project.base.join("home"),
            data_dir: Some(parked.data()),
            tmp_dir: parked.project.base.join("tmp"),
            socket: None,
        };
        let abandoned = restore_offline(place, RestoreRequest::Abandon, &mut |_| Ok(false)).await;

        assert_eq!(abandoned.exit_code, 0, "{member}: {}", abandoned.detail);
        assert_eq!(abandoned.detail, "the unfinished restore is undone");
        assert_same_tree(&members_below(&parked.data()), &parked.live, member);
        assert_eq!(scratch(&parked.data()), Vec::<String>::new(), "{member}");
        assert_eq!(names(&parked.data().join("backups")), backups, "{member}");
        assert!(!marker_stands(&parked.data()), "{member}: a marker stands");
        parked.assert_fenced_after_restart(member).await;
    }
}
