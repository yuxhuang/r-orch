//! The offline import's durable closure of 1.0 peer runs with no Agent document.
use orch_daemon::{ImportOutcome, ImportRequest, import_offline};
use orch_infra::data_dir::{DataDir, Holder, LockKind, paths::default_name};
use orch_infra::sqlite::{
    ConnectionRole, SqliteStorage, StorageOptions, Synchronous, open_connection,
};
use serde_json::{Value, json};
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

    async fn import(&self, names: &[&str], dry_run: bool, resume: bool) -> ImportOutcome {
        import_offline(
            ImportRequest {
                source: self.source.clone(),
                data_home: self.data_home.clone(),
                data_dir: None,
                tmp_dir: self.root.path().to_owned(),
                socket: Some(self.root.path().join("socket")),
                dry_run,
                resume,
                confirm_preapproval: false,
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
        Persisted {
            task,
            run,
            state_manifest,
            groups,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Persisted {
    task: (String, String, i64),
    run: (String, String, String, String, i64),
    state_manifest: Vec<(String, String, String, i64)>,
    groups: i64,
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
    assert_closed(&fixture.observe());
    assert_eq!(fixture.snapshot(), source);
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
