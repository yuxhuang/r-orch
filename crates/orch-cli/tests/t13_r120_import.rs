//! The offline import's durable closure of 1.0 peer runs with no Agent document,
//! and of the runs the owner named with `--assume-stopped` (R119), with what the
//! inactive native peer discovery reads back afterwards (R120).
#[cfg(target_os = "linux")]
#[path = "../../orch-engine/tests/common/held_image.rs"]
mod held_image;

use orch_core::store::{Caller, EntityKind, Lane, Principal, StorageExt};
use orch_daemon::{ImportOutcome, ImportRequest, import_offline};
use orch_infra::data_dir::{DataDir, Holder, LockKind, paths::default_name};
use orch_infra::sqlite::{
    ConnectionRole, SqliteStorage, StorageOptions, Synchronous, open_connection,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, atomic::AtomicBool};

const TIME: &str = "2025-01-01T00:00:00.000Z";
const RUN: &str = "run_remote";
const TASK: &str = "tsk_remote";
const AGENT: &str = "agt_remote@peer";

struct Fixture {
    root: tempfile::TempDir,
    source: PathBuf,
    legacy: PathBuf,
    data_home: PathBuf,
    destination: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source");
        let legacy = source.join(".orchestry");
        fs::create_dir_all(&legacy).unwrap();
        let data_home = root.path().join("data");
        let destination = data_home.join(default_name(&source).unwrap());
        let fixture = Self {
            root,
            source,
            legacy,
            data_home,
            destination,
        };
        fixture.put("tasks/tsk_remote.yml", &task(TASK));
        // At dispatch, v1.0.0 stores a preparing Run and a dispatched RemoteRunRef.
        fixture.put(
            "runs/run_remote.json",
            &json!({
                "id": RUN, "task_id": TASK, "agent_id": AGENT, "attempt": 1,
                "status": "preparing", "started_at": TIME, "workspace_path": "remote:peer",
                "prompt": "synthetic"
            }),
        );
        fixture.state(json!({(TASK): entry()}));
        fixture
    }

    fn put(&self, path: &str, value: &Value) {
        let path = self.legacy.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, value.to_string()).unwrap();
    }

    fn state(&self, running: Value) {
        self.put("state.json", &json!({"version": 1, "running": running}));
    }

    /// A named local run, the named peer run and an unnamed local run, recovered in
    /// that order. A pid of 0 names nothing and is passed to no system call (R119).
    fn mixed() -> Self {
        let fixture = Self::new();
        fixture.put(
            "agents/agt_local.yml",
            &json!({
                "id": "agt_local", "name": "synthetic", "adapter": "shell",
                "status": "idle", "config": {"approval_policy": "manual"},
                "stats": {"tasks_completed": 0, "tasks_failed": 0, "total_runs": 0,
                          "total_runtime_ms": 0}
            }),
        );
        let mut running = serde_json::Map::new();
        for name in ["named", "remote", "plain"] {
            let (task_id, run_id) = (format!("tsk_{name}"), format!("run_{name}"));
            if name == "remote" {
                running.insert(task_id, entry());
                continue;
            }
            let mut document = task(&task_id);
            document["assignee"] = json!("agt_local");
            fixture.put(&format!("tasks/{task_id}.yml"), &document);
            fixture.put(
                &format!("runs/{run_id}.json"),
                &json!({
                    "id": run_id, "task_id": task_id, "agent_id": "agt_local", "attempt": 1,
                    "status": "running", "started_at": TIME, "workspace_path": "/never/open",
                    "prompt": "synthetic"
                }),
            );
            running.insert(
                task_id.clone(),
                json!({
                    "task_id": task_id, "run_id": run_id, "agent_id": "agt_local", "pid": 0,
                    "started_at": TIME, "last_event_at": TIME
                }),
            );
        }
        fixture.state(Value::Object(running));
        fixture
    }

    /// `mixed`, with the recorded pid of `run_named` that of this test process: a
    /// local run that may still be at work (R119). The import asks only whether it
    /// exists, so nothing is started and nothing happens to the process.
    fn live_local() -> Self {
        let fixture = Self::mixed();
        let path = fixture.legacy.join("state.json");
        let mut state: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        state["running"]["tsk_named"]["pid"] = json!(std::process::id());
        fixture.put("state.json", &state);
        fixture
    }

    fn state_hash(&self) -> String {
        format!(
            "{:x}",
            Sha256::digest(fs::read(self.legacy.join("state.json")).unwrap())
        )
    }

    /// An empty destination of this build, so a test can arm a fault before the
    /// first import writes.
    async fn prepare_destination(&self) {
        use std::os::unix::fs::PermissionsExt;
        fs::create_dir(&self.data_home).unwrap();
        fs::set_permissions(&self.data_home, fs::Permissions::from_mode(0o700)).unwrap();
        SqliteStorage::open(Arc::new(self.lock()), StorageOptions::default())
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    fn sql(&self, statement: &str) {
        let data = self.lock();
        open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .unwrap()
            .execute_batch(statement)
            .unwrap();
    }

    /// The keys a fault trigger added to `daemon_config`, read cold.
    fn amplified_keys(&self) -> i64 {
        let data = self.lock();
        let conn = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        conn.query_row(
            "SELECT count(*) FROM daemon_config WHERE key LIKE 'statement-amplify:%'",
            [],
            |row| row.get(0),
        )
        .unwrap()
    }

    /// Delete imported Runs the way the daemon does, through the store port.
    async fn delete_runs(&self, runs: &'static [&'static str]) {
        let project = fs::read_to_string(self.source.join(".orch-project")).unwrap();
        let caller = Caller {
            project: project.trim().to_owned(),
            principal: Principal::Owner {
                identity: "daemon".into(),
            },
        };
        let storage =
            SqliteStorage::open(Arc::new(self.lock()), StorageOptions::default()).unwrap();
        storage
            .transaction(caller, Lane::Entities, move |unit| {
                for run in runs {
                    let record = unit.get(EntityKind::Run, run)?.unwrap();
                    unit.delete(EntityKind::Run, run, record.revision)?;
                }
                Ok(())
            })
            .await
            .unwrap();
        storage.close().await.unwrap();
    }

    /// The owner's statements as a cold reader finds them: run id, the hash of the
    /// `state.json` each was made about, and the time of its first recording.
    fn statements(&self) -> Vec<(String, String, i64)> {
        let data = self.lock();
        let conn = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        conn.prepare(
            "SELECT entity_id,source_sha256,imported_at FROM import_manifest
             WHERE entity='assume_stopped' ORDER BY entity_id",
        )
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
    }

    /// Every manifest row and every recovered Task and Run, read cold.
    fn rows(&self) -> Vec<String> {
        let data = self.lock();
        let conn = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        conn.prepare(
            "SELECT json_array('manifest',entity,entity_id,source_sha256,imported_at)
               FROM import_manifest
             UNION ALL SELECT json_array('task',id,status,revision) FROM tasks
             UNION ALL SELECT json_array('run',id,task_id,agent_id,status,revision) FROM runs
             ORDER BY 1",
        )
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
    }

    /// The `(entity, entity_id)` of the recovery proofs and the statements.
    fn recorded(&self, entity: &str) -> Vec<String> {
        self.rows()
            .iter()
            .map(|row| serde_json::from_str::<Vec<Value>>(row).unwrap())
            .filter(|row| row[0] == "manifest" && row[1] == entity)
            .map(|row| row[2].as_str().unwrap().to_owned())
            .collect()
    }

    async fn import(&self, names: &[&str], dry_run: bool, resume: bool) -> ImportOutcome {
        self.run(names, dry_run, resume, false).await
    }

    /// The same import with `--yes`.
    async fn import_confirmed(&self, names: &[&str], dry_run: bool, resume: bool) -> ImportOutcome {
        self.run(names, dry_run, resume, true).await
    }

    async fn run(&self, names: &[&str], dry_run: bool, resume: bool, yes: bool) -> ImportOutcome {
        import_offline(
            ImportRequest {
                source: self.source.clone(),
                data_home: self.data_home.clone(),
                data_dir: None,
                tmp_dir: self.root.path().to_owned(),
                socket: Some(self.root.path().join("socket")),
                dry_run,
                resume,
                confirm_preapproval: yes,
                assume_stopped: names.iter().map(|name| (*name).to_owned()).collect(),
                memory_limit: None,
            },
            Arc::new(AtomicBool::new(false)),
        )
        .await
    }

    fn lock(&self) -> DataDir {
        DataDir::acquire(
            &self.destination,
            &Holder {
                kind: LockKind::Import,
                pid: std::process::id(),
                started_at: TIME.into(),
                binary_version: "test".into(),
                executable: "synthetic import fixture".into(),
            },
        )
        .unwrap()
    }

    fn snapshot(&self) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
        fn read(root: &Path, path: &Path, result: &mut BTreeMap<PathBuf, Option<Vec<u8>>>) {
            for entry in fs::read_dir(path).unwrap() {
                let entry = entry.unwrap();
                let path = entry.path();
                let key = path.strip_prefix(root).unwrap().to_owned();
                let kind = entry.file_type().unwrap();
                if kind.is_dir() {
                    result.insert(key, None);
                    read(root, &path, result);
                } else {
                    assert!(kind.is_file(), "{key:?}");
                    result.insert(key, Some(fs::read(path).unwrap()));
                }
            }
        }
        let mut result = BTreeMap::new();
        read(&self.legacy, &self.legacy, &mut result);
        result
    }

    fn observe(&self) -> Persisted {
        // Open after the import returned and released every SQLite handle.
        let data = self.lock();
        let conn = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        let task = conn
            .query_row("SELECT id,status,revision FROM tasks", [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .unwrap();
        let run = conn
            .query_row(
                "SELECT id,task_id,agent_id,status,revision FROM runs",
                [],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
            .unwrap();
        let counts = conn
            .query_row(
                "SELECT (SELECT count(*) FROM tasks), (SELECT count(*) FROM runs),
                    (SELECT count(*) FROM agents), (SELECT count(*) FROM leases),
                    (SELECT count(*) FROM intents)",
                [],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(counts, (1i64, 1i64, 0i64, 0i64, 0i64));
        let state_manifest = conn
            .prepare(
                "SELECT entity,entity_id,source_sha256,imported_at FROM import_manifest
             WHERE entity LIKE 'state%' ORDER BY entity,entity_id",
            )
            .unwrap()
            .query_map([], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let groups = conn
            .query_row(
                "SELECT coalesce(max(json_extract(value,'$.groups')), 0)
             FROM daemon_config WHERE key LIKE 'import-state:%'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        drop(conn);
        drop(data);
        Persisted {
            task,
            run,
            state_manifest,
            groups,
            statements: self.statements(),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Persisted {
    task: (String, String, i64),
    run: (String, String, String, String, i64),
    state_manifest: Vec<(String, String, String, i64)>,
    groups: i64,
    statements: Vec<(String, String, i64)>,
}

fn task(id: &str) -> Value {
    json!({
        "id": id, "title": "Remote task", "description": "synthetic",
        "status": "in_progress", "priority": 2, "labels": [], "depends_on": [],
        "attempts": 1, "max_attempts": 3, "assignee": AGENT,
        "created_at": TIME, "updated_at": TIME
    })
}

fn entry() -> Value {
    json!({
        "task_id": TASK, "run_id": RUN, "agent_id": AGENT, "pid": 0,
        "started_at": TIME, "last_event_at": TIME,
        "remote": {"alias": "peer", "exec_key": RUN, "phase": "dispatched"}
    })
}

fn report(result: &ImportOutcome, code: u8) -> Value {
    assert_eq!(
        result.exit_code, code,
        "{}: {}",
        result.detail, result.report_json
    );
    serde_json::from_str(&result.report_json).unwrap()
}

fn assert_closed(rows: &Persisted) {
    assert_eq!(rows.task, (TASK.into(), "cancelled".into(), 2));
    assert_eq!(
        rows.run,
        (RUN.into(), TASK.into(), AGENT.into(), "cancelled".into(), 2)
    );
    let keys: Vec<_> = rows
        .state_manifest
        .iter()
        .map(|(kind, id, _, _)| (kind.as_str(), id.as_str()))
        .collect();
    assert_eq!(
        keys,
        [
            ("state", "state.json"),
            ("state_run", RUN),
            ("state_task", TASK)
        ]
    );
}

#[tokio::test]
async fn named_peer_run_is_durably_closed_without_an_agent_document() {
    let fixture = Fixture::new();
    let source = fixture.snapshot();
    let dry_run = report(&fixture.import(&[RUN], true, false).await, 0);
    assert_eq!(dry_run["assumed_stopped"], json!([RUN]));
    assert_eq!(dry_run["counts"]["in_flight_to_close"], 1);
    assert!(!fixture.destination.exists());
    assert_eq!(fixture.snapshot(), source);

    let result = fixture.import(&[RUN], false, false).await;
    assert_eq!(report(&result, 0)["assumed_stopped"], json!([RUN]));
    assert!(!result.unfinished);
    let committed = fixture.observe();
    assert_closed(&committed);
    assert_eq!(named(&fixture, &committed.statements), [RUN]);
    assert_eq!(fixture.snapshot(), source);

    let replay = fixture.import(&[RUN], false, true).await;
    report(&replay, 0);
    assert!(!replay.unfinished);
    assert_eq!(fixture.observe(), committed);
    assert_eq!(fixture.snapshot(), source);
}

#[tokio::test]
async fn late_state_group_refusal_rolls_back_both_rows_before_resume() {
    let fixture = Fixture::new();
    let source = fixture.snapshot();
    fs::create_dir(&fixture.data_home).unwrap();
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(&fixture.data_home, fs::Permissions::from_mode(0o700)).unwrap();
    {
        let data = Arc::new(fixture.lock());
        SqliteStorage::open(data.clone(), StorageOptions::default())
            .unwrap()
            .close()
            .await
            .unwrap();
        let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        // Abort after both closure writes and the Task manifest insert, while
        // writing the Run manifest in the same state-group transaction.
        conn.execute_batch(
            "CREATE TRIGGER fail_peer_closure BEFORE INSERT ON import_manifest
             WHEN NEW.entity='state_run' AND NEW.entity_id='run_remote'
               AND EXISTS(SELECT 1 FROM runs WHERE id='run_remote' AND status='cancelled')
               AND EXISTS(SELECT 1 FROM tasks WHERE id='tsk_remote' AND status='cancelled')
               AND EXISTS(SELECT 1 FROM import_manifest WHERE entity='state_task' AND entity_id='tsk_remote')
             BEGIN SELECT RAISE(ABORT,'synthetic state group failure'); END;",
        ).unwrap();
    }
    let refused = fixture.import(&[RUN], false, true).await;
    report(&refused, 1);
    assert!(refused.unfinished);
    assert!(
        refused
            .detail
            .contains("native state batch did not confirm success"),
        "{}",
        refused.detail
    );
    let rolled_back = fixture.observe();
    assert_eq!(rolled_back.task, (TASK.into(), "in_progress".into(), 1));
    assert_eq!(
        rolled_back.run,
        (RUN.into(), TASK.into(), AGENT.into(), "preparing".into(), 1)
    );
    assert!(rolled_back.state_manifest.is_empty());
    assert!(rolled_back.statements.is_empty());
    assert_eq!(rolled_back.groups, 0);
    assert!(!fixture.source.join(".orch-project").exists());
    assert_eq!(fixture.snapshot(), source);

    {
        let data = fixture.lock();
        let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        conn.execute_batch("DROP TRIGGER fail_peer_closure")
            .unwrap();
    }
    let resumed = fixture.import(&[RUN], false, true).await;
    report(&resumed, 0);
    assert!(!resumed.unfinished);
    let committed = fixture.observe();
    assert_closed(&committed);
    assert_eq!(named(&fixture, &committed.statements), [RUN]);
    assert_eq!(fixture.snapshot(), source);
}

/// The run ids of `statements`, each bound to the source it was made about.
fn named<'a>(fixture: &Fixture, statements: &'a [(String, String, i64)]) -> Vec<&'a str> {
    let hash = fixture.state_hash();
    statements
        .iter()
        .map(|(run, source, imported_at)| {
            assert_eq!(source, &hash, "{run}");
            assert!(*imported_at > 0, "{run}");
            run.as_str()
        })
        .collect()
}

#[tokio::test]
async fn each_named_run_is_recorded_and_ordinary_recovery_is_not() {
    let fixture = Fixture::mixed();
    let source = fixture.snapshot();
    let names = ["run_named", RUN];
    let dry_run = report(&fixture.import(&names, true, false).await, 0);
    assert_eq!(dry_run["assumed_stopped"], json!(names));
    assert!(!fixture.data_home.exists());
    assert_eq!(fixture.snapshot(), source);

    let result = fixture.import(&names, false, false).await;
    assert_eq!(report(&result, 0)["assumed_stopped"], json!(names));
    let statements = fixture.statements();
    assert_eq!(named(&fixture, &statements), ["run_named", RUN]);
    // All three were recovered; only the statement tells the named local run from
    // the unnamed one.
    assert_eq!(
        fixture.recorded("state_run"),
        ["run_named", "run_plain", RUN]
    );
    let committed = fixture.rows();
    for run in ["run_named", "run_plain"] {
        let task = run.replace("run_", "tsk_");
        let row = json!(["run", run, task, "agt_local", "cancelled", 2]).to_string();
        assert!(committed.contains(&row), "{committed:?}");
    }

    // A completed replay writes nothing, whatever it names.
    for names in [&names[..], &[], &["run_plain"]] {
        report(&fixture.import(names, false, true).await, 0);
        assert_eq!(fixture.rows(), committed);
    }
    assert_eq!(fixture.snapshot(), source);
}

#[tokio::test]
async fn a_statement_commits_and_rolls_back_with_its_closure() {
    let fixture = Fixture::mixed();
    let source = fixture.snapshot();
    fixture.prepare_destination().await;
    // Fire only once the peer run's statement is written, so the rollback below
    // discards a statement and not merely an unwritten one.
    fixture.sql(
        "CREATE TRIGGER fail_peer_closure BEFORE INSERT ON import_manifest
         WHEN NEW.entity='state_run' AND NEW.entity_id='run_remote'
           AND EXISTS(SELECT 1 FROM import_manifest
                      WHERE entity='assume_stopped' AND entity_id='run_remote')
         BEGIN SELECT RAISE(ABORT,'synthetic state group failure'); END;",
    );
    let refused = fixture.import(&["run_named", RUN], false, true).await;
    report(&refused, 1);
    assert!(refused.unfinished);
    let first = fixture.statements();
    assert_eq!(named(&fixture, &first), ["run_named"]);
    assert_eq!(fixture.recorded("state_run"), ["run_named"]);

    // Neither a dry run nor a refusal touches the unfinished prefix.
    let prefix = fixture.rows();
    report(&fixture.import(&["run_named", RUN], true, true).await, 0);
    assert_eq!(fixture.rows(), prefix);
    report(&fixture.import(&["run_named"], false, true).await, 2);
    assert_eq!(fixture.rows(), prefix);

    fixture.sql("DROP TRIGGER fail_peer_closure");
    // The dead local run needs no name again; its earlier statement stays as it was.
    report(&fixture.import(&[RUN], false, true).await, 0);
    let resumed = fixture.statements();
    assert_eq!(named(&fixture, &resumed), ["run_named", RUN]);
    assert_eq!(resumed[0], first[0]);
    assert_eq!(fixture.snapshot(), source);
}

/// Leave an import with every state group committed and completion refused.
async fn unfinished_after_recovery(names: &[&str]) -> Fixture {
    let fixture = Fixture::mixed();
    fixture.prepare_destination().await;
    fixture.sql(
        "CREATE TRIGGER fail_completion BEFORE INSERT ON import_manifest
         WHEN NEW.entity='legacy_file_v1'
         BEGIN SELECT RAISE(ABORT,'synthetic completion failure'); END;",
    );
    let refused = fixture.import(names, false, true).await;
    report(&refused, 1);
    assert!(refused.unfinished);
    assert_eq!(fixture.recorded("state"), ["state.json"]);
    fixture.sql("DROP TRIGGER fail_completion");
    fixture
}

#[tokio::test]
async fn a_statement_first_given_on_resume_is_recorded_once() {
    let fixture = unfinished_after_recovery(&[RUN]).await;
    let source = fixture.snapshot();
    let first = fixture.statements();
    assert_eq!(named(&fixture, &first), [RUN]);

    let result = fixture.import(&["run_named", RUN], false, true).await;
    assert_eq!(
        report(&result, 0)["assumed_stopped"],
        json!(["run_named", RUN])
    );
    let resumed = fixture.statements();
    assert_eq!(named(&fixture, &resumed), ["run_named", RUN]);
    assert_eq!(resumed[1], first[0]);
    assert_eq!(fixture.snapshot(), source);
}

#[tokio::test]
async fn resume_refuses_a_statement_that_no_recovery_explains() {
    for (run, source_sha256, imported_at) in [
        ("run_absent", None, 1),
        ("run_named", Some("0".repeat(64)), 1),
        ("run_named", None, 0),
    ] {
        let fixture = unfinished_after_recovery(&[RUN]).await;
        let hash = source_sha256.unwrap_or_else(|| fixture.state_hash());
        fixture.sql(&format!(
            "INSERT INTO import_manifest(project_id,entity,entity_id,source_sha256,imported_at)
             SELECT project_id,'assume_stopped','{run}','{hash}',{imported_at}
               FROM import_manifest WHERE entity='state'"
        ));
        let planted = fixture.rows();
        let refused = fixture.import(&[RUN], false, true).await;
        assert!(refused.unfinished);
        assert!(
            refused.detail.contains("native state prefix check refused"),
            "{run}: {}",
            refused.detail
        );
        assert_eq!(fixture.rows(), planted);
    }
}

/// A write that reports success and stores nothing.
const SUPPRESS_STATEMENT: &str =
    "CREATE TRIGGER suppress_statement BEFORE INSERT ON import_manifest
     WHEN NEW.entity='assume_stopped'
     BEGIN SELECT RAISE(IGNORE); END;";

#[tokio::test]
async fn a_suppressed_statement_is_refused_and_its_transaction_rolls_back() {
    // With its closure, on the first write of an import.
    let fixture = Fixture::mixed();
    fixture.prepare_destination().await;
    fixture.sql(SUPPRESS_STATEMENT);
    let names = ["run_named", RUN];
    let refused = fixture.import(&names, false, true).await;
    report(&refused, 1);
    assert!(
        refused
            .detail
            .contains("native state batch did not confirm success"),
        "{}",
        refused.detail
    );
    assert!(fixture.statements().is_empty());
    assert!(fixture.recorded("state_run").is_empty());
    fixture.sql("DROP TRIGGER suppress_statement");
    report(&fixture.import(&names, false, true).await, 0);
    assert_eq!(named(&fixture, &fixture.statements()), names);

    // Alone, in the catch-up of a resume.
    let fixture = unfinished_after_recovery(&[RUN]).await;
    let first = fixture.statements();
    fixture.sql(SUPPRESS_STATEMENT);
    let refused = fixture.import(&names, false, true).await;
    report(&refused, 1);
    assert!(
        refused
            .detail
            .contains("native state batch did not confirm success"),
        "{}",
        refused.detail
    );
    assert_eq!(fixture.statements(), first);
    fixture.sql("DROP TRIGGER suppress_statement");
    report(&fixture.import(&names, false, true).await, 0);
    let resumed = fixture.statements();
    assert_eq!(named(&fixture, &resumed), names);
    assert_eq!(resumed[1], first[0]);
}

#[tokio::test]
async fn a_statement_damaged_before_completion_refuses_completion() {
    for damage in [
        "DELETE FROM import_manifest WHERE entity='assume_stopped' AND entity_id='run_named'",
        "UPDATE import_manifest SET imported_at=0 WHERE entity='assume_stopped'",
        "UPDATE import_manifest SET source_sha256=printf('%064d',0) WHERE entity='assume_stopped'",
    ] {
        let fixture = Fixture::mixed();
        fixture.prepare_destination().await;
        fixture.sql(&format!(
            "CREATE TRIGGER damage_statement AFTER INSERT ON import_manifest
             WHEN NEW.entity='legacy_file_v1' BEGIN {damage}; END;"
        ));
        let names = ["run_named", RUN];
        let refused = fixture.import(&names, false, true).await;
        report(&refused, 1);
        assert!(refused.unfinished, "{damage}");
        assert!(
            refused
                .detail
                .contains("completion transaction did not confirm success"),
            "{damage}: {}",
            refused.detail
        );
        // The completion rolled back, and its damage with it.
        assert_eq!(named(&fixture, &fixture.statements()), names, "{damage}");
        assert!(fixture.recorded("legacy_file_v1").is_empty(), "{damage}");
        fixture.sql("DROP TRIGGER damage_statement");
        report(&fixture.import(&names, false, true).await, 0);
    }
}

#[tokio::test]
async fn a_statement_write_over_the_transaction_bound_rolls_back() {
    let fixture = unfinished_after_recovery(&[RUN]).await;
    let first = fixture.statements();
    fixture.sql(
        "CREATE TRIGGER amplify_statement AFTER INSERT ON import_manifest
         WHEN NEW.entity='assume_stopped'
         BEGIN INSERT INTO daemon_config(key,value,revision)
           WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1001)
           SELECT 'statement-amplify:'||i,'0',1 FROM n; END;",
    );
    let names = ["run_named", RUN];
    let before = fixture.rows();
    let refused = fixture.import(&names, false, true).await;
    report(&refused, 1);
    assert!(
        refused
            .detail
            .contains("native state batch did not confirm success"),
        "{}",
        refused.detail
    );
    assert_eq!(fixture.statements(), first);
    assert_eq!(fixture.rows(), before);
    // The trigger's own writes went with the transaction.
    assert_eq!(fixture.amplified_keys(), 0);
    fixture.sql("DROP TRIGGER amplify_statement");
    report(&fixture.import(&names, false, true).await, 0);
    assert_eq!(named(&fixture, &fixture.statements()), names);
}

/// A completed import is judged by what the import itself left in the manifest.
#[tokio::test]
async fn completed_verification_checks_statements_against_import_provenance() {
    let names = ["run_named", RUN];
    // The check rests on what the import retained, so deleting the named Runs
    // afterwards neither fails a sound import nor excuses a damaged one.
    for deleted in [false, true] {
        for damage in [
            None,
            Some("UPDATE import_manifest SET imported_at=0 WHERE entity='assume_stopped'"),
            Some(
                "UPDATE import_manifest SET source_sha256=printf('%064d',0)
                 WHERE entity='assume_stopped'",
            ),
            Some(
                "UPDATE import_manifest SET entity_id='run_absent'
                 WHERE entity='assume_stopped' AND entity_id='run_named'",
            ),
        ] {
            let fixture = Fixture::mixed();
            report(&fixture.import(&names, false, false).await, 0);
            if deleted {
                fixture.delete_runs(&["run_named", RUN]).await;
                let rows = fixture.rows();
                assert!(
                    !rows
                        .iter()
                        .any(|row| row.starts_with(r#"["run","run_named""#)
                            || row.starts_with(r#"["run","run_remote""#)),
                    "{rows:?}"
                );
            }
            if let Some(damage) = damage {
                fixture.sql(damage);
            }
            let before = fixture.rows();
            let replay = fixture.import(&[], false, true).await;
            report(&replay, if damage.is_some() { 2 } else { 0 });
            assert_eq!(
                replay.detail.contains("completed import refused"),
                damage.is_some(),
                "{deleted} {damage:?}: {}",
                replay.detail
            );
            assert_eq!(fixture.rows(), before, "{deleted} {damage:?}");
        }
    }
    // The limit of that check: nothing else says the owner ever named a run, so a
    // statement that is gone altogether cannot be missed.
    let fixture = Fixture::mixed();
    report(&fixture.import(&names, false, false).await, 0);
    fixture.sql("DELETE FROM import_manifest WHERE entity='assume_stopped'");
    report(&fixture.import(&names, false, true).await, 0);
    assert!(fixture.statements().is_empty());
}

#[tokio::test]
async fn naming_a_run_does_not_excuse_other_identity_failures() {
    for (agent, alias) in [
        ("agt_remote", "peer"),
        ("agt_remote@other", "peer"),
        ("agt_remote@peer-other", "peer"),
        ("agt_remote@PEER", "PEER"),
        ("agt_remote@", ""),
        ("agt_remote@-peer", "-peer"),
        ("@peer", "peer"),
        ("agt_remote@nested@peer", "peer"),
        ("agt/remote@peer", "peer"),
    ] {
        let fixture = Fixture::new();
        let path = "runs/run_remote.json";
        let mut run: Value =
            serde_json::from_slice(&fs::read(fixture.legacy.join(path)).unwrap()).unwrap();
        run["agent_id"] = json!(agent);
        fixture.put(path, &run);
        let mut running = entry();
        running["agent_id"] = json!(agent);
        running["remote"]["alias"] = json!(alias);
        fixture.state(json!({(TASK): running}));
        assert_refused(&fixture, &[RUN], "state_running_identity", "missing Agent").await;
    }

    for (field, value, detail) in [
        (
            "agent_id",
            json!("agt_other@peer"),
            "does not name running Agent",
        ),
        ("task_id", json!("tsk_other"), "does not name running Task"),
        ("remote", Value::Null, "missing Agent"),
        ("run_id", json!("run_other"), "names missing Run"),
    ] {
        let fixture = Fixture::new();
        let mut running = entry();
        running[field] = value;
        let key = running["task_id"].as_str().unwrap();
        if key != TASK {
            fixture.put("tasks/tsk_other.yml", &task(key));
        }
        let named = running["run_id"].as_str().unwrap().to_owned();
        fixture.state(json!({(key): running}));
        assert_refused(&fixture, &[&named], "state_running_identity", detail).await;
    }
    let fixture = Fixture::new();
    fixture.state(json!({"tsk_other": entry()}));
    assert_refused(
        &fixture,
        &[RUN],
        "state_running_identity",
        "differs from embedded task",
    )
    .await;

    // Sharing a named run ID must not authorize a second task.
    let fixture = Fixture::new();
    fixture.put("tasks/tsk_other.yml", &task("tsk_other"));
    let mut duplicate = entry();
    duplicate["task_id"] = json!("tsk_other");
    fixture.state(json!({(TASK): entry(), "tsk_other": duplicate}));
    assert_refused(
        &fixture,
        &[RUN],
        "state_running_identity",
        "does not name running Task",
    )
    .await;
}

#[tokio::test]
async fn remote_run_requires_its_own_explicit_acknowledgement() {
    let fixture = Fixture::new();
    assert_refused(&fixture, &[], "in_flight_remote", RUN).await;
    assert_refused(&fixture, &["run_other"], "in_flight_remote", RUN).await;
}

#[tokio::test]
async fn a_live_local_run_is_refused_without_its_own_statement_and_confirmation() {
    let fixture = Fixture::live_local();
    // Another run's statement does not stand in for its own.
    assert_refused(&fixture, &[RUN], "in_flight_live", "run run_named").await;

    // Its statement alone, without `--yes`, writes nothing either.
    let source = fixture.snapshot();
    let unconfirmed = fixture.import(&["run_named", RUN], false, false).await;
    let confirmations = &report(&unconfirmed, 2)["confirmations"];
    assert_eq!(confirmations[0]["run_id"], "run_named");
    assert_eq!(confirmations[0]["pid"], std::process::id());
    // The dry run says that this import would refuse.
    report(&fixture.import(&["run_named", RUN], true, false).await, 2);
    // `--yes` names no run and clears no other refusal.
    for (names, rule) in [
        (&[RUN][..], "in_flight_live"),
        (&["run_named"][..], "in_flight_remote"),
    ] {
        let refused = fixture.import_confirmed(names, false, false).await;
        assert_eq!(report(&refused, 2)["refusals"]["listed"][0]["rule"], rule);
    }
    assert!(!fixture.data_home.exists());
    assert!(!fixture.source.join(".orch-project").exists());
    assert_eq!(fixture.snapshot(), source);
}

#[tokio::test]
async fn yes_confirms_a_named_live_local_run_and_records_its_statement() {
    let fixture = Fixture::live_local();
    let source = fixture.snapshot();
    let names = ["run_named", RUN];
    let dry_run = report(&fixture.import_confirmed(&names, true, false).await, 0);
    assert_eq!(dry_run["assumed_stopped"], json!(names));
    assert!(!fixture.data_home.exists());
    assert_eq!(fixture.snapshot(), source);

    let result = fixture.import_confirmed(&names, false, false).await;
    let accepted = report(&result, 0);
    assert!(!result.unfinished);
    assert_eq!(accepted["assumed_stopped"], json!(names));
    // What was found is still shown, for the named live run alone. Whether its group
    // was found too depends on whether the test process leads one.
    let confirmations = accepted["confirmations"].as_array().unwrap();
    assert_eq!(confirmations.len(), 1);
    assert_eq!(confirmations[0]["run_id"], "run_named");
    assert_eq!(confirmations[0]["pid"], std::process::id());
    let found = confirmations[0]["found"].as_str().unwrap();
    assert!(found.starts_with("the process "), "{found}");

    // Read cold: all three were recovered, and only the named two carry a statement.
    assert_eq!(named(&fixture, &fixture.statements()), names);
    assert_eq!(
        fixture.recorded("state_run"),
        ["run_named", "run_plain", RUN]
    );
    let committed = fixture.rows();
    for run in ["run_named", "run_plain"] {
        let task = run.replace("run_", "tsk_");
        let row = json!(["run", run, task, "agt_local", "cancelled", 2]).to_string();
        assert!(committed.contains(&row), "{committed:?}");
    }

    // A completed replay needs neither the names nor `--yes`. It may sync the pointer;
    // the destination rows and the source bytes stay unchanged.
    report(&fixture.import(&[], false, true).await, 0);
    assert_eq!(fixture.rows(), committed);
    assert_eq!(fixture.snapshot(), source);
}

#[tokio::test]
async fn resume_of_a_live_local_run_needs_its_name_and_yes_again() {
    // Stopped after the first state group, and after every state group.
    for (trigger, recorded) in [
        (
            "CREATE TRIGGER stop_import BEFORE INSERT ON import_manifest
             WHEN NEW.entity='state_run' AND NEW.entity_id='run_remote'
             BEGIN SELECT RAISE(ABORT,'synthetic state group failure'); END;",
            &["run_named"][..],
        ),
        (
            "CREATE TRIGGER stop_import BEFORE INSERT ON import_manifest
             WHEN NEW.entity='legacy_file_v1'
             BEGIN SELECT RAISE(ABORT,'synthetic completion failure'); END;",
            &["run_named", RUN][..],
        ),
    ] {
        let fixture = Fixture::live_local();
        let source = fixture.snapshot();
        let names = ["run_named", RUN];
        fixture.prepare_destination().await;
        fixture.sql(trigger);
        let stopped = fixture.import_confirmed(&names, false, true).await;
        report(&stopped, 1);
        assert!(stopped.unfinished);
        let first = fixture.statements();
        assert_eq!(named(&fixture, &first), recorded);
        fixture.sql("DROP TRIGGER stop_import");

        // A retained statement does not stand in for the name or for `--yes`.
        let prefix = fixture.rows();
        report(&fixture.import_confirmed(&[RUN], false, true).await, 2);
        report(&fixture.import(&names, false, true).await, 2);
        assert_eq!(fixture.rows(), prefix);

        report(&fixture.import_confirmed(&names, false, true).await, 0);
        let resumed = fixture.statements();
        assert_eq!(named(&fixture, &resumed), names);
        assert_eq!(resumed[0], first[0]);
        assert_eq!(fixture.snapshot(), source);
    }
}

async fn assert_refused(fixture: &Fixture, names: &[&str], rule: &str, message: &str) {
    let source = fixture.snapshot();
    let result = fixture.import(names, false, false).await;
    let report = report(&result, 2);
    assert!(
        report["refusals"]["listed"]
            .as_array()
            .unwrap()
            .iter()
            .any(|finding| {
                finding["rule"] == rule
                    && finding["detail"]
                        .as_str()
                        .is_some_and(|s| s.contains(message))
            }),
        "{report}",
    );
    assert_eq!(result.imported, 0);
    assert!(!fixture.data_home.exists());
    assert!(!fixture.source.join(".orch-project").exists());
    assert_eq!(fixture.snapshot(), source);
}

/// The same import, read back by the admitted native owner after a cold reopen.
#[cfg(target_os = "linux")]
mod import {
    use super::*;
    use orch_core::remote::RemoteRecovery;
    use orch_core::store::{
        Caller, Entity, Lane, Principal, StorageExt,
        leases::{
            ClaimOutcome, NewLease,
            restart::{PeerReservation, ReservationOutcome},
        },
    };
    use orch_core::test_support::{make_run, make_task};
    use orch_domain::{RunStatus, TaskStatus};
    use orch_engine::container::{EngineSeams, NativeRuntime};
    use orch_engine::peer_facade::PeerFacade;
    use orch_infra::process::EnvSnapshot;

    const BRANCH: &str = "orch/tsk_remote";

    /// Every column of the imported Task, its detail and Run, of the manifest
    /// that holds their recovery evidence, and of any intent that names them, a
    /// branch delete included.
    fn imported_rows(data: &DataDir) -> Vec<String> {
        let conn = open_connection(data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        let mut rows = Vec::new();
        for query in [
            "SELECT * FROM tasks WHERE id='tsk_remote'",
            "SELECT * FROM task_details WHERE task_id='tsk_remote'",
            "SELECT * FROM runs WHERE id='run_remote'",
            "SELECT * FROM import_manifest ORDER BY entity,entity_id",
            "SELECT * FROM intents WHERE run_id='run_remote'
               OR instr(payload,'run_remote') OR instr(payload,'tsk_remote')",
        ] {
            let mut statement = conn.prepare(query).unwrap();
            let mut found = statement.query([]).unwrap();
            while let Some(row) = found.next().unwrap() {
                let columns: Vec<String> = (0..row.as_ref().column_count())
                    .map(|column| {
                        let name = row.as_ref().column_name(column).unwrap();
                        let value = row.get_ref(column).unwrap();
                        match value.as_str() {
                            Ok(text) => format!("{name}={text:?}"),
                            Err(_) => format!("{name}={value:?}"),
                        }
                    })
                    .collect();
                rows.push(columns.join(" "));
            }
        }
        rows
    }

    /// One execution this database does hold, under the closed run's own alias,
    /// made by the store's claim and reservation. Without it an empty discovery
    /// would pass for the exclusion.
    async fn hold_execution(storage: &SqliteStorage, caller: &Caller) {
        storage
            .transaction(caller.clone(), Lane::Entities, |unit| {
                let session = unit.begin_restart_session()?;
                let mut task = make_task();
                task.id = "tsk_held".into();
                task.status = TaskStatus::InProgress;
                let mut run = make_run();
                run.id = "run_held".into();
                run.task_id = task.id.clone();
                run.agent_id = "agt_held@peer".into();
                run.status = RunStatus::Running;
                let request = NewLease {
                    task: task.id.clone(),
                    agent: run.agent_id.clone(),
                    run: run.id.clone(),
                };
                unit.create(Entity::Task(Box::new(task)))?;
                unit.create(Entity::Run(Box::new(run)))?;
                let ClaimOutcome::Granted(lease) = unit.claim_lease(&request, 0)? else {
                    panic!("claim of the held execution was refused");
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
    }

    #[tokio::test]
    async fn a_closed_remote_run_is_not_reattached() {
        let fixture = Fixture::new();
        let mut document = task(TASK);
        document["proof"] = json!({"branch": BRANCH, "files_changed": []});
        fixture.put("tasks/tsk_remote.yml", &document);
        report(&fixture.import(&[RUN], false, false).await, 0);
        // The import has returned and released its lock. `observe` also holds
        // that it stored no Agent, lease or intent.
        assert_closed(&fixture.observe());
        let imported = {
            let data = fixture.lock();
            let conn = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
            let branch: Option<String> = conn
                .query_row("SELECT branch FROM runs WHERE id = ?1", [RUN], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!(branch.as_deref(), Some(BRANCH), "imported Run {RUN} branch");
            imported_rows(&data)
        };

        let project = fs::read_to_string(fixture.source.join(".orch-project")).unwrap();
        let caller = Caller {
            project: project.trim().to_owned(),
            principal: Principal::Owner {
                identity: "daemon".into(),
            },
        };
        let data = Arc::new(fixture.lock());
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        hold_execution(&storage, &caller).await;
        storage.close().await.unwrap();
        drop((storage, data));

        let root = fixture.root.path();
        let image = root.join("held-image");
        super::held_image::place(&image);
        let data = Arc::new(fixture.lock());
        let runtime = NativeRuntime::build(
            fixture.source.clone(),
            data.clone(),
            caller,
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
                ..EngineSeams::default()
            },
        )
        .await
        .unwrap();
        let owner = runtime.owner();
        let startup = PeerFacade::prepare(owner.as_ref()).await.unwrap();
        assert!(
            owner
                .lookup_reservation(&startup.instance_id, "peer", RUN)
                .await
                .expect("late imported outcome has usable absence evidence")
                .is_none()
        );
        let shutdown = runtime.shutdown().await;
        drop((owner, runtime));

        let offered: Vec<String> = startup
            .recovered
            .iter()
            .map(|row| match row {
                RemoteRecovery::Uncertain { alias, exec_key } => format!("{alias} {exec_key}"),
                RemoteRecovery::Bound(..) => "bound".into(),
            })
            .collect();
        assert_eq!(offered, ["peer run_held"]);
        assert_eq!(
            shutdown.restart_remaining, 1,
            "the held execution stays held"
        );
        assert_eq!(imported_rows(&data), imported);
    }
}
