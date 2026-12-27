//! R121: the importer records the 1.0 state files, the read of a current-schema database
//! returns that record, `changed_legacy_files` compares it, and the joined build given the
//! daemon's `legacy_change::check` refuses a start over a changed file before it recovers
//! anything.
//!
//! The starts below that are given the check first hold a claimed run with no process. A
//! start that reaches recovery settles it, so a refused start has something it must not
//! do. The one build given no check shows that such a start begins a restart session over a
//! changed project.
//!
//! Every test makes its own invented project in a temporary directory. None dispatches
//! work or signals a process.
#![cfg(target_os = "linux")]

use orch_core::clock::iso_from_epoch_ms;
use orch_core::error::Error;
use orch_core::store::leases::restart::{PeerReservation, ReservationOutcome};
use orch_core::store::leases::{ClaimOutcome, NewLease};
use orch_core::store::{
    Caller, Entity, EntityKind, Lane, Principal, Revision, Storage, StorageExt, StoreError,
};
use orch_daemon::{ImportRequest, import_offline, legacy_change};
use orch_domain::{Agent, AgentStatus, Run, RunStatus, Task, TaskStatus};
use orch_engine::container::{EngineSeams, NativeRuntime, NativeShutdown};
use orch_infra::data_dir::confined::ConfinedError;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::import::completion::{ImportComplete, LEGACY_PATHS, LegacyFile};
use orch_infra::import::preflight::{LegacyChangeError, changed_legacy_files};
use orch_infra::process::EnvSnapshot;
use orch_infra::sqlite::{
    ConnectionHandle, ConnectionRole, SqliteStorage, StorageOptions, Synchronous, open_connection,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::mpsc;
use std::time::Duration;

const BOUND: Duration = Duration::from_secs(60);
const TIME: &str = "2025-01-01T00:00:00.000Z";
/// What recovery records on a run that no process holds.
const RECOVERED: &str = "supervised process ended; finish requires recovery";

/// The tables that show a restart session, a recovery or work given out, and the two that
/// hold the import's record.
const TABLES: [(&str, &str); 14] = [
    ("agents", "SELECT * FROM agents"),
    ("daemon_config", "SELECT * FROM daemon_config"),
    ("import_manifest", "SELECT * FROM import_manifest"),
    ("intents", "SELECT * FROM intents"),
    ("leases", "SELECT * FROM leases"),
    ("peer_reservations", "SELECT * FROM peer_reservations"),
    ("restart_bindings", "SELECT * FROM restart_bindings"),
    ("restart_head", "SELECT * FROM restart_head"),
    ("restart_sessions", "SELECT * FROM restart_sessions"),
    ("retry_queue", "SELECT * FROM retry_queue"),
    ("runs", "SELECT * FROM runs"),
    ("task_details", "SELECT * FROM task_details"),
    ("task_epochs", "SELECT * FROM task_epochs"),
    ("tasks", "SELECT * FROM tasks"),
];

/// Which half of the import record a test damages.
#[derive(Debug, Clone, Copy)]
enum Damage {
    FileTimes,
    CompletionMarker,
}

type Record = Option<(ImportComplete, Vec<LegacyFile>)>;
type Rows = BTreeMap<&'static str, Vec<String>>;
type AllRows = BTreeMap<String, Vec<String>>;
type Files = BTreeMap<PathBuf, (u32, u64, (i64, i64), (i64, i64), Vec<u8>)>;

/// What may happen to the recorded files without refusing a start.
#[derive(Debug, Clone, Copy)]
enum Harmless {
    Nothing,
    SameBytes,
    Removed,
}

/// The rows that [`Project::leave_a_dead_run`] writes, as they are stored now.
struct Held {
    task: Task,
    agent: Agent,
    run: Run,
    revisions: [Revision; 3],
    leases: usize,
}

/// Each row of `query` with every column, in a stable order.
fn query_rows(conn: &ConnectionHandle<'_>, query: &str) -> Vec<String> {
    let mut statement = conn.prepare(query).unwrap();
    let mut found = statement.query([]).unwrap();
    let mut rows = Vec::new();
    while let Some(row) = found.next().unwrap() {
        let columns: Vec<String> = (0..row.as_ref().column_count())
            .map(|column| format!("{:?}", row.get_ref(column).unwrap()))
            .collect();
        rows.push(columns.join("|"));
    }
    rows.sort();
    rows
}

/// Every row of every table of the database in `data`.
fn rows_of(data: &DataDir) -> AllRows {
    let conn = open_connection(data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
    let mut statement = conn
        .prepare("SELECT name FROM sqlite_schema WHERE type='table'")
        .unwrap();
    let mut found = statement.query([]).unwrap();
    let mut rows = AllRows::new();
    while let Some(row) = found.next().unwrap() {
        let table: String = row.get(0).unwrap();
        let all = query_rows(&conn, &format!("SELECT * FROM \"{table}\""));
        rows.insert(table, all);
    }
    rows
}

/// The whole refusal that the daemon's check gives for `why`.
fn refusal_of(why: &str) -> String {
    format!(
        "{why}. The start stopped before recovery. Opening the database may already have \
         migrated it; a migration keeps a copy from before it and saves dispatch off."
    )
}

/// The refusal that names `paths` as changed since the import of `at`.
fn changed_refusal(at: &str, paths: &[&str]) -> String {
    let changed: Vec<String> = paths
        .iter()
        .map(|path| format!(".orchestry/{path}"))
        .collect();
    refusal_of(&format!(
        "the 1.0 state changed after the import of {at}, so the two histories may have parted. \
         Changed: {}",
        changed.join(", ")
    ))
}

/// The refusal for a file that cannot be compared with the import of `at`.
fn uncompared(at: &str, why: &str) -> String {
    refusal_of(&format!(
        "cannot compare the 1.0 state with the import of {at}: {why}"
    ))
}

fn holder() -> Holder {
    Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: TIME.into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    }
}

fn owner(project: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "daemon".into(),
        },
    }
}

fn task(id: &str, status: &str) -> Value {
    json!({
        "id": id, "title": "Invented task", "description": "synthetic",
        "status": status, "priority": 2, "labels": [], "depends_on": [],
        "attempts": 0, "max_attempts": 3, "created_at": TIME, "updated_at": TIME
    })
}

fn agent(id: &str) -> Value {
    json!({
        "id": id, "name": id, "adapter": "shell", "status": "idle",
        "config": {"approval_policy": "manual"},
        "stats": {"tasks_completed": 0, "tasks_failed": 0, "total_runs": 0,
                  "total_runtime_ms": 0}
    })
}

struct Project {
    root: tempfile::TempDir,
    source: PathBuf,
    destination: PathBuf,
}

impl Project {
    /// An invented 1.0 project that holds all six files an import records.
    fn new() -> Self {
        let root = tempfile::Builder::new()
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap();
        fs::create_dir(root.path().join("tmp")).unwrap();
        let project = Self {
            source: root.path().join("source"),
            destination: root.path().join("destination"),
            root,
        };
        let task = task("tsk_legacy", "todo");
        let agent = agent("agt_legacy");
        project.put("tasks/tsk_legacy.yml", &task);
        project.put("tasks/_index.json", &json!([task]));
        project.put("agents/agt_legacy.yml", &agent);
        project.put("agents/_index.json", &json!([agent]));
        for store in ["context", "goals", "messages"] {
            project.put(&format!("{store}/_index.json"), &json!([]));
        }
        project.put("state.json", &json!({"version": 1, "running": {}}));
        project
    }

    async fn imported() -> Self {
        let project = Self::new();
        let outcome = import_offline(
            ImportRequest {
                source: project.source.clone(),
                data_home: project.root.path().join("data-home"),
                data_dir: Some(project.destination.clone()),
                tmp_dir: project.root.path().join("tmp"),
                socket: None,
                dry_run: false,
                resume: false,
                confirm_preapproval: false,
                assume_stopped: Vec::new(),
                memory_limit: None,
            },
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        assert_eq!(
            outcome.exit_code, 0,
            "{}: {}",
            outcome.detail, outcome.report_json
        );
        assert!(!outcome.unfinished);
        project
    }

    fn file(&self, path: &str) -> PathBuf {
        self.source.join(".orchestry").join(path)
    }

    fn put(&self, path: &str, value: &Value) {
        let path = self.file(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, value.to_string()).unwrap();
    }

    /// One more byte that leaves a JSON file readable.
    fn append_newline(&self, path: &str) {
        let mut bytes = fs::read(self.file(path)).unwrap();
        bytes.push(b'\n');
        fs::write(self.file(path), bytes).unwrap();
    }

    fn pointer(&self) -> String {
        fs::read_to_string(self.source.join(".orch-project"))
            .unwrap()
            .trim()
            .to_owned()
    }

    fn lock(&self) -> DataDir {
        DataDir::acquire(&self.destination, &holder()).expect("the data directory is free")
    }

    fn open(&self) -> SqliteStorage {
        SqliteStorage::open(Arc::new(self.lock()), StorageOptions::default()).unwrap()
    }

    /// The import record as a start check would read it: from storage opened at the current
    /// schema, and closed again before anything else.
    async fn read_record(&self, caller: Caller) -> Result<Record, StoreError> {
        let storage = self.open();
        let records = storage.database_records(caller).await;
        storage.close().await.unwrap();
        records.map(|records| records.import)
    }

    async fn record(&self) -> (ImportComplete, Vec<LegacyFile>) {
        self.read_record(owner(&self.pointer()))
            .await
            .unwrap()
            .expect("a recorded import")
    }

    fn changed(&self, recorded: &[LegacyFile]) -> Vec<&'static str> {
        changed_legacy_files(&self.source, recorded).unwrap()
    }

    fn rows(&self) -> Rows {
        let data = self.lock();
        let conn = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        TABLES
            .into_iter()
            .map(|(table, query)| (table, query_rows(&conn, query)))
            .collect()
    }

    fn all_rows(&self) -> AllRows {
        rows_of(&self.lock())
    }

    fn caller(&self) -> Caller {
        owner(&self.pointer())
    }

    /// Writes past storage, as no product path does.
    fn damage(&self, damage: Damage) {
        let data = self.lock();
        let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        let written = match damage {
            Damage::FileTimes => conn.execute_batch(
                "UPDATE import_manifest SET imported_at=imported_at+1 \
                 WHERE entity='legacy_file_v1'",
            ),
            Damage::CompletionMarker => conn.execute_batch(
                "DELETE FROM daemon_config \
                 WHERE key GLOB 'import-complete:v1:*'",
            ),
        };
        written.unwrap();
    }

    /// Mode, length, both change times and content of everything under `.orchestry/`.
    fn legacy_files(&self) -> Files {
        let mut seen = Files::new();
        let mut pending = vec![self.source.join(".orchestry")];
        while let Some(path) = pending.pop() {
            let meta = fs::symlink_metadata(&path).unwrap();
            let content = if meta.is_dir() {
                pending.extend(fs::read_dir(&path).unwrap().map(|e| e.unwrap().path()));
                Vec::new()
            } else {
                match fs::read(&path) {
                    // One test makes a file unreadable; its mode and times still count.
                    Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {
                        Vec::new()
                    }
                    read => read.unwrap(),
                }
            };
            seen.insert(
                path,
                (
                    meta.mode(),
                    meta.len(),
                    (meta.mtime(), meta.mtime_nsec()),
                    (meta.ctime(), meta.ctime_nsec()),
                    content,
                ),
            );
        }
        seen
    }

    /// Writes through storage the rows that a restart and a claim write, to show that
    /// equal [`Self::rows`] could have differed. Intents are read the same way and are not
    /// written here.
    async fn write_claimed_work(&self) {
        let storage = self.open();
        storage
            .transaction(owner(&self.pointer()), Lane::Entities, |unit| {
                let session = unit.begin_restart_session()?;
                let held = task("tsk_held", "in_progress");
                let held: Task = serde_json::from_value(held).unwrap();
                let other = agent("agt_other");
                let other: Agent = serde_json::from_value(other).unwrap();
                let run = json!({
                    "id": "run_held", "task_id": "tsk_held", "agent_id": "agt_held@peer",
                    "attempt": 1, "status": "running", "started_at": TIME,
                    "workspace_path": "remote:peer", "prompt": "synthetic"
                });
                let run: Run = serde_json::from_value(run).unwrap();
                let request = NewLease {
                    task: held.id.clone(),
                    agent: run.agent_id.clone(),
                    run: run.id.clone(),
                };
                unit.create(Entity::Task(Box::new(held)))?;
                unit.create(Entity::Agent(Box::new(other)))?;
                unit.create(Entity::Run(Box::new(run)))?;
                let ClaimOutcome::Granted(lease) = unit.claim_lease(&request, 0)? else {
                    panic!("the claim was refused");
                };
                let reservation = PeerReservation {
                    lease,
                    session: session.sequence,
                    controller_id: "controller".into(),
                    alias: "peer".into(),
                    execution_key: "run_held".into(),
                };
                assert_eq!(
                    unit.reserve_peer(&session, &reservation)?,
                    ReservationOutcome::Created
                );
                Ok(())
            })
            .await
            .unwrap();
        storage.close().await.unwrap();
    }

    /// What a build is given besides the project, the directory and the caller.
    fn inputs(&self) -> (PathBuf, EnvSnapshot, EngineSeams) {
        let root = self.root.path();
        let image = root.join("unused-held-image");
        fs::write(&image, b"#!/bin/sh\nexit 127\n").unwrap();
        fs::set_permissions(&image, fs::Permissions::from_mode(0o700)).unwrap();
        let environment = EnvSnapshot {
            base: vec![
                ("HOME".into(), root.as_os_str().into()),
                ("PATH".into(), root.as_os_str().into()),
            ],
            forced: vec![],
        };
        let seams = EngineSeams {
            global_config_path: Some(root.join("global.yml")),
            claude_prompt_directory: Some(root.join("claude-prompts")),
            ..EngineSeams::default()
        };
        (image, environment, seams)
    }

    /// The joined runtime given no start check.
    async fn build(&self) -> NativeRuntime {
        let (image, environment, seams) = self.inputs();
        NativeRuntime::build(
            self.source.clone(),
            Arc::new(self.lock()),
            self.caller(),
            image,
            environment,
            seams,
        )
        .await
        .unwrap()
    }

    /// The joined runtime given the daemon's R121 check, and what that check was lent:
    /// `None` is a check that was never asked.
    async fn start(
        &self,
        data: Arc<DataDir>,
        caller: Caller,
    ) -> (Result<NativeRuntime, Error>, Option<Record>) {
        let (image, environment, seams) = self.inputs();
        let root = self.source.clone();
        let (lend, lent) = mpsc::channel();
        let started = NativeRuntime::build_checked(
            self.source.clone(),
            data,
            caller,
            image,
            environment,
            seams,
            move |imported| {
                lend.send(imported.clone()).unwrap();
                legacy_change::check(root, imported)
            },
        )
        .await;
        (started, lent.try_recv().ok())
    }

    /// Writes what a daemon that died would leave: a claimed task, its busy agent and a
    /// running run with no recorded process. A start that reaches recovery settles them.
    async fn leave_a_dead_run(&self, caller: Caller) {
        let storage = self.open();
        storage
            .transaction(caller, Lane::Entities, |unit| {
                let mut claimed = task("tsk_held", "in_progress");
                claimed["assignee"] = json!("agt_held");
                claimed["workspace_mode"] = json!("shared");
                let mut busy = agent("agt_held");
                busy["status"] = json!("running");
                busy["current_task"] = json!("tsk_held");
                let run = json!({
                    "id": "run_held", "task_id": "tsk_held", "agent_id": "agt_held",
                    "attempt": 1, "status": "running", "started_at": TIME,
                    "workspace_path": "synthetic", "prompt": "synthetic"
                });
                let claimed: Task = serde_json::from_value(claimed).unwrap();
                let busy: Agent = serde_json::from_value(busy).unwrap();
                let run: Run = serde_json::from_value(run).unwrap();
                let request = NewLease {
                    task: claimed.id.clone(),
                    agent: busy.id.clone(),
                    run: run.id.clone(),
                };
                unit.create(Entity::Task(Box::new(claimed)))?;
                unit.create(Entity::Agent(Box::new(busy)))?;
                unit.create(Entity::Run(Box::new(run)))?;
                let claim = unit.claim_lease(&request, 0)?;
                assert!(matches!(claim, ClaimOutcome::Granted(_)));
                Ok(())
            })
            .await
            .unwrap();
        storage.close().await.unwrap();
    }

    async fn held(&self, caller: Caller) -> Held {
        let storage = self.open();
        let view = storage.read(caller).await.unwrap();
        let task = view.get(EntityKind::Task, "tsk_held").await.unwrap();
        let agent = view.get(EntityKind::Agent, "agt_held").await.unwrap();
        let run = view.get(EntityKind::Run, "run_held").await.unwrap();
        let leases = view.read_leases().await.unwrap().len();
        drop(view);
        storage.close().await.unwrap();
        let (task, agent, run) = (task.unwrap(), agent.unwrap(), run.unwrap());
        let revisions = [task.revision, agent.revision, run.revision];
        let (Entity::Task(task), Entity::Agent(agent), Entity::Run(run)) =
            (task.entity, agent.entity, run.entity)
        else {
            panic!("a seeded row changed its kind");
        };
        Held {
            task: *task,
            agent: *agent,
            run: *run,
            revisions,
            leases,
        }
    }

    /// One start that has to be refused. It changes nothing under `.orchestry/` and no row
    /// of any table, it closes its storage, and the directory can be locked again once the
    /// caller lets go of it. Gives the refusal and what the check was lent.
    async fn refused(&self) -> (String, Option<Record>) {
        let files = self.legacy_files();
        let rows = self.all_rows();
        let data = Arc::new(self.lock());
        let (started, lent) = self.start(data.clone(), self.caller()).await;
        let refusal = started.err().expect("the start was refused");
        assert_eq!(
            Arc::strong_count(&data),
            1,
            "storage still holds the folder"
        );
        drop(data);
        assert_eq!(self.legacy_files(), files, "{refusal}");
        assert!(!self.file("workspaces").exists(), "a workspace folder");
        // Reading the rows takes the lock, so this also acquires the directory again.
        assert_eq!(self.all_rows(), rows, "{refusal}");
        assert_eq!(refusal.exit_code(), 1);
        (refusal.to_string(), lent)
    }

    /// One start whose check passes, over [`Self::leave_a_dead_run`]. It recovers that run,
    /// gives nothing out, stops clean and leaves every file under `.orchestry/` as it was.
    /// Gives what the check was lent.
    async fn starts_and_recovers(&self, caller: Caller) -> Option<Record> {
        let files = self.legacy_files();
        let rows = self.all_rows();
        let before = self.held(caller.clone()).await;
        assert_eq!((before.run.status, before.leases), (RunStatus::Running, 1));

        // A clean report proves that the directory was let go, so no clone is kept here.
        let data = Arc::new(self.lock());
        let (started, lent) = self.start(data, caller.clone()).await;
        let mut stop = started.expect("the start passed").stop();
        let report = stop
            .wait()
            .await
            .as_ref()
            .expect("storage closed and the directory free");
        assert_eq!(
            report,
            &NativeShutdown {
                completed: 0,
                failed: 0,
                restart_remaining: 0,
                workspace_outstanding: Vec::new(),
            }
        );

        let after = self.held(caller).await;
        assert_eq!(after.run.status, RunStatus::Cancelled);
        assert_eq!(after.run.error.as_deref(), Some(RECOVERED));
        assert!(after.run.finished_at.is_some(), "no finish time");
        assert_eq!(after.task.status, TaskStatus::Cancelled);
        assert_eq!(after.agent.status, AgentStatus::Idle);
        assert_eq!(after.agent.current_task, None);
        assert_eq!(after.leases, 0);
        for (now, then) in after.revisions.iter().zip(&before.revisions) {
            assert_ne!(now, then);
        }
        let now = self.all_rows();
        assert_ne!(now["restart_sessions"], rows["restart_sessions"]);
        for table in ["intents", "peer_reservations", "retry_queue", "task_epochs"] {
            assert_eq!(now[table], rows[table], "{table}");
        }
        assert_eq!(now["runs"].len(), rows["runs"].len(), "a new run");
        assert_eq!(self.legacy_files(), files);
        assert!(!self.file("workspaces").exists(), "a workspace folder");
        lent
    }

    async fn save_dispatch_on(&self) {
        let storage = self.open();
        let dispatch = storage.saved_dispatch(self.caller()).unwrap();
        dispatch.save(true).await.unwrap();
        storage.close().await.unwrap();
    }

    async fn saved_dispatch(&self) -> Option<bool> {
        let storage = self.open();
        let dispatch = storage.saved_dispatch(self.caller()).unwrap();
        let saved = dispatch.load().await.unwrap();
        storage.close().await.unwrap();
        saved
    }

    fn settings_but_dispatch(&self) -> Vec<String> {
        let data = self.lock();
        let conn = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        query_rows(&conn, "SELECT * FROM daemon_config WHERE key<>'dispatch'")
    }

    /// Back to the schema before migration 013, which only adds `maintenance_jobs`.
    fn rewind_one_migration(&self) {
        assert_eq!(
            orch_infra::sqlite::migrations::SCHEMA_VERSION,
            13,
            "this rewinds migration 013 alone"
        );
        let data = self.lock();
        let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        conn.execute_batch(
            "DROP TABLE maintenance_jobs; \
             DELETE FROM schema_migrations WHERE version=13; \
             PRAGMA user_version=12;",
        )
        .unwrap();
    }

    /// Every row of the one copy that a migration from schema 12 made.
    fn pre_migration_copy(&self) -> AllRows {
        let mut copies = fs::read_dir(self.destination.join("backups")).unwrap();
        let copy = copies.next().expect("a pre-migration copy").unwrap();
        assert!(copies.next().is_none(), "more than one copy");
        let name = copy.file_name().into_string().unwrap();
        assert!(name.starts_with("pre-migration-v12-"), "{name}");
        let manifest = fs::read(copy.path().join("manifest.json")).unwrap();
        let manifest: Value = serde_json::from_slice(&manifest).unwrap();
        assert_eq!(manifest["schema_version"], 12);
        // A reader opens a data directory, so the copy is read from one of its own.
        let data = DataDir::acquire(&self.root.path().join("read-copy"), &holder()).unwrap();
        fs::copy(copy.path().join("orch.db"), data.database_path()).unwrap();
        rows_of(&data)
    }
}

/// Replaces `path` with a link to a copy that holds the recorded bytes, so that following
/// it would answer "unchanged".
fn link_to_copy(path: &Path, copy: &Path) {
    fs::rename(path, copy).unwrap();
    symlink(copy, path).unwrap();
}

#[tokio::test]
async fn an_import_records_the_six_files_and_the_unchanged_state_has_no_difference() {
    let project = Project::imported().await;
    let (complete, recorded) = project.record().await;

    assert_eq!(complete.project_id, project.pointer());
    assert!(complete.completed_at > 0);
    let mut paths: Vec<_> = recorded.iter().map(|file| file.path.as_str()).collect();
    paths.sort();
    assert_eq!(paths, LEGACY_PATHS);
    for file in &recorded {
        let bytes = fs::read(project.file(&file.path)).unwrap();
        assert_eq!(file.size, bytes.len() as u64, "{}", file.path);
        assert_eq!(
            file.sha256,
            format!("{:x}", Sha256::digest(bytes)),
            "{}",
            file.path
        );
    }
    assert!(project.changed(&recorded).is_empty());

    // The same bytes written again move the times and are no difference.
    for path in LEGACY_PATHS {
        fs::write(project.file(path), fs::read(project.file(path)).unwrap()).unwrap();
    }
    assert!(project.changed(&recorded).is_empty());
}

#[tokio::test]
async fn each_changed_state_or_index_file_is_named_and_the_import_time_is_kept() {
    let project = Project::imported().await;
    let before = project.record().await;
    let recorded = &before.1;

    for path in LEGACY_PATHS {
        let original = fs::read(project.file(path)).unwrap();
        let mut bytes = original.clone();
        bytes[0] ^= 1;
        fs::write(project.file(path), bytes).unwrap();
        assert_eq!(project.changed(recorded), [path]);
        fs::write(project.file(path), original).unwrap();
        assert!(project.changed(recorded).is_empty(), "{path}");
    }

    for path in LEGACY_PATHS {
        project.append_newline(path);
    }
    assert_eq!(project.changed(recorded), LEGACY_PATHS);
    // A start that names the import's time reads the same time after the change.
    assert_eq!(project.record().await, before);
}

#[tokio::test]
async fn a_removed_state_is_no_difference_and_what_remains_is_still_compared() {
    let project = Project::imported().await;
    let (_, recorded) = project.record().await;

    fs::remove_file(project.file("state.json")).unwrap();
    assert!(project.changed(&recorded).is_empty());
    fs::remove_dir_all(project.file("tasks")).unwrap();
    assert!(project.changed(&recorded).is_empty());
    project.append_newline("goals/_index.json");
    assert_eq!(project.changed(&recorded), ["goals/_index.json"]);
    fs::remove_dir_all(project.source.join(".orchestry")).unwrap();
    assert!(project.changed(&recorded).is_empty());
}

#[tokio::test]
async fn a_recorded_file_that_cannot_be_read_gives_no_answer() {
    let project = Project::imported().await;
    let (_, recorded) = project.record().await;
    let answer = || changed_legacy_files(&project.source, &recorded);

    let index = project.file("tasks/_index.json");
    let original = fs::read(&index).unwrap();
    fs::remove_file(&index).unwrap();
    fs::create_dir(&index).unwrap();
    assert!(matches!(
        answer(),
        Err(LegacyChangeError::Refused {
            path: "tasks/_index.json",
            why: "a directory where a file is expected",
        })
    ));
    fs::remove_dir(&index).unwrap();
    fs::write(index, original).unwrap();
    assert!(answer().unwrap().is_empty());

    let state = project.file("state.json");
    let copy = project.root.path().join("state-copy.json");
    link_to_copy(&state, &copy);
    assert!(matches!(
        answer(),
        Err(LegacyChangeError::Refused {
            path: "state.json",
            why: "a symbolic link",
        })
    ));
    fs::remove_file(&state).unwrap();
    fs::rename(copy, &state).unwrap();
    assert!(answer().unwrap().is_empty());

    fs::set_permissions(state, fs::Permissions::from_mode(0o000)).unwrap();
    match answer() {
        Err(LegacyChangeError::Source {
            path: "state.json",
            source: ConfinedError::Io(error),
        }) => assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied),
        other => panic!("unexpected: {other:?}"),
    }
}

#[tokio::test]
async fn a_database_with_no_import_has_no_record_to_compare() {
    let project = Project::new();
    let record = project.read_record(owner("none")).await.unwrap();
    assert!(record.is_none(), "{record:?}");
}

#[tokio::test]
async fn a_damaged_import_record_is_an_error_and_never_no_import() {
    for damage in [Damage::FileTimes, Damage::CompletionMarker] {
        let project = Project::imported().await;
        let caller = owner(&project.pointer());
        let sound = project.read_record(caller.clone()).await.unwrap();
        assert!(sound.is_some());
        project.damage(damage);
        let read = project.read_record(caller).await;
        assert!(read.is_err(), "{damage:?}: {read:?}");
    }
}

#[tokio::test]
async fn reading_the_record_and_comparing_change_no_1_0_file_and_no_row() {
    let project = Project::imported().await;
    project.append_newline("state.json");
    project.append_newline("tasks/_index.json");
    let files = project.legacy_files();
    let rows = project.rows();

    let (_, recorded) = project.record().await;
    assert_eq!(
        project.changed(&recorded),
        ["state.json", "tasks/_index.json"]
    );
    assert_eq!(project.legacy_files(), files);
    // Reading the rows takes the lock, so this also shows that the directory is free.
    assert_eq!(project.rows(), rows);

    // Both comparisons can fail.
    project.append_newline("state.json");
    assert_ne!(project.legacy_files(), files);
    project.write_claimed_work().await;
    let written = project.rows();
    for table in [
        "agents",
        "leases",
        "peer_reservations",
        "restart_head",
        "restart_sessions",
        "runs",
        "task_epochs",
        "tasks",
    ] {
        assert_ne!(written[table], rows[table], "{table}");
    }
}

#[tokio::test]
async fn a_build_given_no_check_begins_a_restart_session_over_a_changed_state() {
    tokio::time::timeout(BOUND, async {
        let project = Project::imported().await;
        let (_, recorded) = project.record().await;
        project.append_newline("state.json");
        assert_eq!(project.changed(&recorded), ["state.json"]);
        let before = project.rows();

        let mut stop = project.build().await.stop();
        let report = stop
            .wait()
            .await
            .as_ref()
            .expect("storage closed and the directory free");
        assert_eq!((report.failed, report.restart_remaining), (0, 0));

        let after = project.rows();
        for table in ["restart_head", "restart_sessions"] {
            assert_ne!(after[table], before[table], "{table}");
        }
        // Nothing was given out.
        for table in [
            "agents",
            "intents",
            "leases",
            "retry_queue",
            "runs",
            "task_details",
            "task_epochs",
            "tasks",
        ] {
            assert_eq!(after[table], before[table], "{table}");
        }
        assert!(!project.file("workspaces").exists(), "a workspace folder");
        assert_eq!(project.changed(&recorded), ["state.json"]);
    })
    .await
    .expect("the joined build and stop end");
}

#[tokio::test]
async fn start_is_refused_after_the_1_0_state_changed() {
    tokio::time::timeout(BOUND, async {
        let project = Project::imported().await;
        let record = project.record().await;
        let at = iso_from_epoch_ms(record.0.completed_at);
        project.leave_a_dead_run(project.caller()).await;
        let originals = LEGACY_PATHS.map(|path| fs::read(project.file(path)).unwrap());

        for (path, original) in LEGACY_PATHS.into_iter().zip(&originals) {
            project.append_newline(path);
            let (refusal, lent) = project.refused().await;
            assert_eq!(refusal, changed_refusal(&at, &[path]));
            assert_eq!(lent, Some(Some(record.clone())), "{path}");
            fs::write(project.file(path), original).unwrap();
        }

        for path in LEGACY_PATHS {
            project.append_newline(path);
        }
        let (refusal, lent) = project.refused().await;
        assert_eq!(refusal, changed_refusal(&at, &LEGACY_PATHS));
        assert_eq!(lent, Some(Some(record.clone())));

        // With the files as recorded, the same rows are recovered: each refusal left work
        // that a start could have done.
        for (path, original) in LEGACY_PATHS.into_iter().zip(originals) {
            fs::write(project.file(path), original).unwrap();
        }
        assert_eq!(
            project.starts_and_recovers(project.caller()).await,
            Some(Some(record))
        );
    })
    .await
    .expect("the joined starts end");
}

#[tokio::test]
async fn an_unchanged_or_removed_1_0_state_starts() {
    tokio::time::timeout(BOUND, async {
        for case in [Harmless::Nothing, Harmless::SameBytes, Harmless::Removed] {
            let project = Project::imported().await;
            let record = project.record().await;
            project.leave_a_dead_run(project.caller()).await;
            match case {
                Harmless::Nothing => {}
                Harmless::SameBytes => {
                    for path in LEGACY_PATHS {
                        let path = project.file(path);
                        fs::write(&path, fs::read(&path).unwrap()).unwrap();
                    }
                }
                Harmless::Removed => {
                    fs::remove_file(project.file("state.json")).unwrap();
                    fs::remove_dir_all(project.file("tasks")).unwrap();
                }
            }

            let lent = project.starts_and_recovers(project.caller()).await;

            assert_eq!(lent, Some(Some(record)), "{case:?}");
        }
    })
    .await
    .expect("the joined starts end");
}

#[tokio::test]
async fn a_database_with_no_import_starts_whatever_its_1_0_files_hold() {
    tokio::time::timeout(BOUND, async {
        let project = Project::new();
        project.leave_a_dead_run(owner("synthetic")).await;
        project.append_newline("state.json");

        let lent = project.starts_and_recovers(owner("synthetic")).await;

        assert_eq!(lent, Some(None));
    })
    .await
    .expect("the joined start ends");
}

#[tokio::test]
async fn a_file_that_cannot_be_compared_refuses_a_start_and_says_why() {
    tokio::time::timeout(BOUND, async {
        let project = Project::imported().await;
        let record = project.record().await;
        let at = iso_from_epoch_ms(record.0.completed_at);
        project.leave_a_dead_run(project.caller()).await;

        let index = project.file("tasks/_index.json");
        let original = fs::read(&index).unwrap();
        fs::remove_file(&index).unwrap();
        fs::create_dir(&index).unwrap();
        let (refusal, _) = project.refused().await;
        let why = "tasks/_index.json: a directory where a file is expected";
        assert_eq!(refusal, uncompared(&at, why));
        fs::remove_dir(&index).unwrap();
        fs::write(&index, original).unwrap();

        let state = project.file("state.json");
        let copy = project.root.path().join("state-copy.json");
        link_to_copy(&state, &copy);
        let (refusal, _) = project.refused().await;
        assert_eq!(refusal, uncompared(&at, "state.json: a symbolic link"));
        fs::remove_file(&state).unwrap();
        fs::rename(&copy, &state).unwrap();

        fs::set_permissions(&state, fs::Permissions::from_mode(0o000)).unwrap();
        // Root reads any mode, so this needs an unprivileged runner and says so.
        let unreadable = fs::read(&state).expect_err("an unprivileged runner");
        assert_eq!(unreadable.kind(), std::io::ErrorKind::PermissionDenied);
        let (refusal, _) = project.refused().await;
        let why = "state.json: Permission denied (os error 13)";
        assert_eq!(refusal, uncompared(&at, why));
    })
    .await
    .expect("the joined starts end");
}

#[tokio::test]
async fn a_damaged_import_record_refuses_a_start_before_the_check_is_asked() {
    tokio::time::timeout(BOUND, async {
        for damage in [Damage::FileTimes, Damage::CompletionMarker] {
            let project = Project::imported().await;
            project.leave_a_dead_run(project.caller()).await;
            // A check that was asked would refuse for this file instead.
            project.append_newline("state.json");
            project.damage(damage);

            let (refusal, lent) = project.refused().await;

            assert_eq!(refusal, "damaged import record", "{damage:?}");
            assert_eq!(lent, None, "{damage:?}");
        }
    })
    .await
    .expect("the joined starts end");
}

#[tokio::test]
async fn the_check_writes_nothing_under_orchestry() {
    tokio::time::timeout(BOUND, async {
        let project = Project::imported().await;
        let at = iso_from_epoch_ms(project.record().await.0.completed_at);
        project.leave_a_dead_run(project.caller()).await;
        project.append_newline("state.json");
        // No recorded file can be opened for writing.
        for path in LEGACY_PATHS {
            fs::set_permissions(project.file(path), fs::Permissions::from_mode(0o400)).unwrap();
        }

        // `refused` compares the content, mode and times of every entry.
        let (refusal, _) = project.refused().await;

        assert_eq!(refusal, changed_refusal(&at, &["state.json"]));
    })
    .await
    .expect("the joined start ends");
}

#[tokio::test]
async fn a_start_refused_after_a_migration_keeps_a_copy_and_saves_dispatch_off() {
    tokio::time::timeout(BOUND, async {
        let project = Project::imported().await;
        let record = project.record().await;
        let at = iso_from_epoch_ms(record.0.completed_at);
        project.leave_a_dead_run(project.caller()).await;
        project.save_dispatch_on().await;
        project.rewind_one_migration();
        project.append_newline("state.json");
        let files = project.legacy_files();
        let rows = project.all_rows();
        let other_settings = project.settings_but_dispatch();

        let data = Arc::new(project.lock());
        let (started, lent) = project.start(data.clone(), project.caller()).await;
        let refusal = started.err().expect("the start was refused");
        assert_eq!(
            Arc::strong_count(&data),
            1,
            "storage still holds the folder"
        );
        drop(data);

        assert_eq!(refusal.to_string(), changed_refusal(&at, &["state.json"]));
        assert_eq!(lent, Some(Some(record)));
        assert_eq!(project.legacy_files(), files);
        // The migration is all that was written: no session and nothing recovered.
        let now = project.all_rows();
        let migrated = ["daemon_config", "maintenance_jobs", "schema_migrations"];
        for (table, stored) in &rows {
            if !migrated.contains(&table.as_str()) {
                assert_eq!(&now[table], stored, "{table}");
            }
        }
        assert!(now["maintenance_jobs"].is_empty());
        assert_eq!(now["schema_migrations"].len(), 13);
        assert_eq!(project.settings_but_dispatch(), other_settings);
        assert_eq!(project.saved_dispatch().await, Some(false));
        // The copy holds the database as it was, with dispatch still on.
        assert_eq!(project.pre_migration_copy(), rows);
    })
    .await
    .expect("the joined start ends");
}
