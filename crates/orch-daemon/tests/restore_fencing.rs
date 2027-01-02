//! A restore gives no pair of restore lineage and epoch back (R77, R132), over the
//! public `restore_offline` entry. Neither a clock set back nor a database made
//! in an empty directory depends on time for its pair (R77), over storage with a
//! simulated clock. Both use an invented project in a temporary directory. No
//! daemon runs and nothing is dispatched. Linux, as the listener observation is.
#![cfg(target_os = "linux")]

use orch_core::clock::{Clock, iso_from_epoch_ms};
use orch_core::process::HeldProcessManager;
use orch_core::store::leases::{ClaimOutcome, ClaimedRunOutcome, Lease, NewLease};
use orch_core::store::retries::Retry;
use orch_core::store::{Caller, Entity, EntityKind, Lane, Principal, StorageExt, StoreError};
use orch_daemon::{OfflinePlace, RestoreOutcome, RestorePreview, RestoreRequest, restore_offline};
use orch_domain::Run;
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
        let place = OfflinePlace {
            project: self.base.join("project"),
            data_home: self.base.join("home"),
            data_dir: Some(self.data()),
            tmp_dir: self.base.join("tmp"),
            socket: None,
        };
        let request = RestoreRequest::Restore {
            backup: backup.to_owned(),
            yes: false,
            stop_runs,
            assume_stopped: assume_stopped.iter().map(|run| (*run).to_owned()).collect(),
        };
        let mut questions = 0;
        let outcome = restore_offline(place, request, &mut |preview| {
            if matches!(preview, RestorePreview::Question) {
                questions += 1;
            }
            Ok(answer)
        })
        .await;
        (outcome, questions)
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
    }
    open.close().await;
    assert_eq!(project.rows(), before, "a refusal changes no row");

    let open = project.open();
    let renewed = open
        .renew(&current.lineage, current.epoch)
        .await
        .expect("the current holder still renews");
    open.close().await;
    assert_eq!(renewed.epoch, current.epoch);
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
