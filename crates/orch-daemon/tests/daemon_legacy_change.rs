//! R121 through the APIs that exist: the importer records the 1.0 state files, the read of
//! a current-schema database returns that record, and `changed_legacy_files` compares it.
//!
//! No start refuses anything yet. The joined build has no check point between opening
//! storage and beginning the restart authority, and the daemon has no check to give it, so
//! nothing here shows a refused start. The last test records that: a build over a changed
//! project still begins a restart session.
//!
//! Every test makes its own invented project in a temporary directory. None dispatches
//! work or signals a process.
#![cfg(target_os = "linux")]

use orch_core::store::leases::restart::{PeerReservation, ReservationOutcome};
use orch_core::store::leases::{ClaimOutcome, NewLease};
use orch_core::store::{Caller, Entity, Lane, Principal, StorageExt, StoreError};
use orch_daemon::{ImportRequest, import_offline};
use orch_domain::{Agent, Run, Task};
use orch_engine::container::{EngineSeams, NativeRuntime};
use orch_infra::data_dir::confined::ConfinedError;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::import::completion::{ImportComplete, LEGACY_PATHS, LegacyFile};
use orch_infra::import::preflight::{LegacyChangeError, changed_legacy_files};
use orch_infra::process::EnvSnapshot;
use orch_infra::sqlite::{
    ConnectionRole, SqliteStorage, StorageOptions, Synchronous, open_connection,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

const BOUND: Duration = Duration::from_secs(60);
const TIME: &str = "2025-01-01T00:00:00.000Z";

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
type Files = BTreeMap<PathBuf, (u32, u64, (i64, i64), (i64, i64), Vec<u8>)>;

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
        let mut tables = Rows::new();
        for (table, query) in TABLES {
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
            tables.insert(table, rows);
        }
        tables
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
                fs::read(&path).unwrap()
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

    /// The joined runtime as it is today: it takes no start check.
    async fn build(&self) -> NativeRuntime {
        let root = self.root.path();
        let image = root.join("unused-held-image");
        fs::write(&image, b"#!/bin/sh\nexit 127\n").unwrap();
        fs::set_permissions(&image, fs::Permissions::from_mode(0o700)).unwrap();
        NativeRuntime::build(
            self.source.clone(),
            Arc::new(self.lock()),
            owner(&self.pointer()),
            image,
            EnvSnapshot {
                base: vec![
                    ("HOME".into(), root.as_os_str().into()),
                    ("PATH".into(), root.as_os_str().into()),
                ],
                forced: vec![],
            },
            EngineSeams {
                global_config_path: Some(root.join("global.yml")),
                claude_prompt_directory: Some(root.join("claude-prompts")),
                ..EngineSeams::default()
            },
        )
        .await
        .unwrap()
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
    paths.sort_unstable();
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
