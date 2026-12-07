//! Interrupted real commands must retain whole groups and one final state point.
use super::task_staging::command;
use serde_json::{Value, json};
use std::{
    fs,
    path::Path,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

const RECOVERY_GROUPS: usize = 24;

struct ImportChild(Child);
impl Drop for ImportChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn query(root: &Path, destination: &str, script: &str) -> Value {
    let output = Command::new("/usr/bin/python3")
        .env_clear()
        .env("HOME", root.join("home"))
        .env("TMPDIR", root)
        .args(["-I", "-c", script])
        .arg(root.join(destination).join("orch.db"))
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}
fn mutation(root: &Path, statement: &str) {
    let output=Command::new("/usr/bin/python3").env_clear().env("HOME",root.join("home")).env("TMPDIR",root)
        .args(["-I","-c","import sqlite3,sys;c=sqlite3.connect(sys.argv[1]);c.executescript(sys.argv[2]);c.commit()"])
        .arg(root.join("resumed/orch.db")).arg(statement).output().unwrap();
    assert!(output.status.success(), "{output:?}");
}
fn snapshot(root: &Path, destination: &str) -> Value {
    query(
        root,
        destination,
        r#"import sqlite3,sys,json
c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True);c.row_factory=sqlite3.Row
s={t:[dict(r) for r in c.execute('SELECT * FROM '+t)] for t in ['tasks','task_details','task_labels','task_blob_refs','agents','runs','entity_details','entity_blob_refs','retry_queue','retry_blob_refs','counters','task_epochs','project_config','blobs','import_manifest','daemon_config','leases','intents']}
for table,rows in s.items():
 for row in rows:
  if table=='import_manifest': row.pop('imported_at',None)
  if table=='blobs': row.pop('created_at',None);row.pop('unreferenced_since',None)
 rows.sort(key=lambda r:json.dumps(r,sort_keys=True))
print(json.dumps(s))"#,
    )
}
fn run(root: &Path, destination: &str, resume: bool, expected_detail: &str) -> Value {
    let output = command(root, destination, resume).output().unwrap();
    assert_eq!(
        output.status.code(),
        Some(if expected_detail.is_empty() { 0 } else { 1 }),
        "{output:?}"
    );
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(
        value["detail"]
            .as_str()
            .unwrap()
            .starts_with(expected_detail),
        "{value}"
    );
    value
}
fn source(root: &Path, groups: usize) {
    let orch = root.join("source/.orchestry");
    for directory in ["tasks", "agents", "runs"] {
        fs::create_dir_all(orch.join(directory)).unwrap();
    }
    let mut running = serde_json::Map::new();
    for i in 0..groups {
        let mut task = orch_core::test_support::make_task();
        task.id = format!("task{i:03}");
        task.status = orch_domain::TaskStatus::InProgress;
        if i == 0 {
            task.labels = (0..1001).map(|n| format!("label{n}")).collect();
        }
        let mut agent = orch_core::test_support::make_agent();
        agent.id = format!("agent{i:03}");
        agent.config.approval_policy = Some(orch_domain::ApprovalPolicy::Manual);
        agent.status = orch_domain::AgentStatus::Running;
        agent.current_task = Some(task.id.clone());
        let mut run = orch_core::test_support::make_run();
        run.id = format!("run_{i:03}");
        run.task_id = task.id.clone();
        run.agent_id = agent.id.clone();
        run.status = orch_domain::RunStatus::Running;
        running.insert(task.id.clone(),json!({"task_id":task.id,"run_id":run.id,"agent_id":agent.id,"pid":2147483647u32,"started_at":"opaque","last_event_at":"opaque"}));
        fs::write(
            orch.join("tasks").join(format!("{}.yml", task.id)),
            serde_yaml_ng::to_string(&task).unwrap(),
        )
        .unwrap();
        fs::write(
            orch.join("agents").join(format!("{}.yml", agent.id)),
            serde_yaml_ng::to_string(&agent).unwrap(),
        )
        .unwrap();
        fs::write(
            orch.join("runs").join(format!("{}.json", run.id)),
            serde_json::to_vec(&run).unwrap(),
        )
        .unwrap();
    }
    let retries: Vec<_> = (0..1000)
        .map(|i| json!({"task_id":format!("retry{i:04}"),"attempt":1,"due_at":"bad","error":""}))
        .collect();
    fs::write(orch.join("state.json"),serde_json::to_vec(&json!({"version":8,"running":running,"claimed":["stale"],"retry_queue":retries,"onboardingCompleted":true,"stats":{"total_runs":99}})).unwrap()).unwrap();
}
fn progress(root: &Path) -> Option<Value> {
    let path = root.join("resumed/orch.db");
    if !path.is_file() {
        return None;
    }
    let output=Command::new("/usr/bin/python3").env_clear().env("HOME",root.join("home")).env("TMPDIR",root)
        .args(["-I","-c",r#"import sqlite3,sys,json
c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True,timeout=.05)
try:r=c.execute("SELECT value FROM daemon_config WHERE key LIKE 'import-state:%'").fetchone();print(r[0] if r else 'null')
except sqlite3.OperationalError:print('null')"#]).arg(path).output().unwrap();
    if !output.status.success() {
        return None;
    }
    serde_json::from_slice::<Option<Value>>(&output.stdout).unwrap()
}
fn source_bytes(root: &Path) -> Vec<(String, Vec<u8>)> {
    fn walk(root: &Path, path: &Path, out: &mut Vec<(String, Vec<u8>)>) {
        for entry in fs::read_dir(path).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(root, &path, out);
            } else {
                out.push((
                    path.strip_prefix(root)
                        .unwrap()
                        .to_string_lossy()
                        .into_owned(),
                    fs::read(&path).unwrap(),
                ));
            }
        }
    }
    let mut out = Vec::new();
    walk(root, &root.join("source/.orchestry"), &mut out);
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}
#[test]
fn real_cli_killed_recovery_group_and_final_fault_resume_equal_clean_import() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    source(path, RECOVERY_GROUPS);
    let original = source_bytes(path);
    let child = command(path, "resumed", false)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut child = ImportChild(child);
    let deadline = Instant::now() + Duration::from_secs(45);
    loop {
        assert!(
            Instant::now() < deadline,
            "no intermediate state checkpoint observed"
        );
        assert!(
            child.0.try_wait().unwrap().is_none(),
            "import completed before interruption witness"
        );
        if let Some(progress) = progress(path) {
            let groups = progress["groups"].as_u64().unwrap();
            if groups > 0 && groups < RECOVERY_GROUPS as u64 {
                child.0.kill().unwrap();
                child.0.wait().unwrap();
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let retained = snapshot(path, "resumed");
    assert!(
        retained["counters"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| !r["name"].as_str().unwrap().starts_with("total:"))
    );
    assert!(
        retained["import_manifest"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["entity"] != "state")
    );
    mutation(
        path,
        "CREATE TRIGGER fail_state_group BEFORE INSERT ON import_manifest WHEN NEW.entity='state_task' BEGIN SELECT RAISE(ABORT,'synthetic group fault'); END;",
    );
    run(
        path,
        "resumed",
        true,
        "native state batch did not confirm success",
    );
    assert_eq!(
        snapshot(path, "resumed"),
        retained,
        "failed next group rolls back entirely"
    );
    mutation(
        path,
        "DROP TRIGGER fail_state_group; CREATE TRIGGER fail_state_final BEFORE UPDATE ON daemon_config WHEN NEW.key LIKE 'import-state:%' AND json_extract(NEW.value,'$.complete')=1 BEGIN SELECT RAISE(ABORT,'synthetic final fault'); END;",
    );
    run(
        path,
        "resumed",
        true,
        "native state batch did not confirm success",
    );
    let final_prefix = snapshot(path, "resumed");
    assert!(
        final_prefix["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["status"] == "cancelled")
    );
    assert_eq!(final_prefix["retry_queue"].as_array().unwrap().len(), 1000);
    assert!(
        final_prefix["counters"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| !r["name"].as_str().unwrap().starts_with("total:"))
    );
    assert!(
        final_prefix["project_config"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["key"] != "onboarding_completed")
    );
    assert!(!progress(path).unwrap()["complete"].as_bool().unwrap());
    run(
        path,
        "resumed",
        true,
        "native state batch did not confirm success",
    );
    assert_eq!(snapshot(path, "resumed"), final_prefix);
    mutation(path, "DROP TRIGGER fail_state_final");
    run(path, "resumed", true, "");
    let resumed = snapshot(path, "resumed");
    run(path, "resumed", true, "");
    assert_eq!(snapshot(path, "resumed"), resumed);
    fs::remove_file(path.join("source/.orch-project")).unwrap();
    run(path, "clean", false, "");
    let clean = snapshot(path, "clean");
    for (table, expected) in resumed.as_object().unwrap() {
        let mut actual = clean[table].as_array().unwrap().clone();
        let mut expected = expected.as_array().unwrap().clone();
        // Each independently initialized database has its own random lineage.
        // Compare every importer-owned checkpoint; preserve the original
        // lineage across all interrupted/resumed runs of the same destination.
        if table == "daemon_config" {
            actual.retain(|row| row["key"] != "lineage");
            expected.retain(|row| row["key"] != "lineage");
            for row in actual.iter_mut().chain(expected.iter_mut()) {
                if row["key"].as_str().unwrap().starts_with("import-complete:") {
                    let mut marker: Value =
                        serde_json::from_str(row["value"].as_str().unwrap()).unwrap();
                    marker.as_object_mut().unwrap().remove("completed_at");
                    row["value"] = json!(serde_json::to_string(&marker).unwrap());
                }
            }
            let original_lineage = retained[table]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["key"] == "lineage")
                .unwrap();
            assert!(
                resumed[table]
                    .as_array()
                    .unwrap()
                    .contains(original_lineage)
            );
        }
        assert_eq!(actual.len(), expected.len(), "{table} row count");
        for (actual, expected) in actual.iter().zip(expected) {
            assert_eq!(actual, &expected, "{table} logical row");
        }
    }
    assert_eq!(source_bytes(path), original);
    assert!(path.join("source/.orch-project").exists());
    assert_eq!(resumed["leases"], json!([]));
    assert_eq!(resumed["intents"], json!([]));
}

#[test]
fn real_cli_state_transactions_include_exact_thousand_and_aggregate_over_thousand() {
    for count in [999, 1000, 1998] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        fs::create_dir_all(path.join("source/.orchestry")).unwrap();
        let retries: Vec<_> = (0..count)
            .map(|i| json!({"task_id":format!("retry{i}"),"attempt":1,"due_at":"bad","error":""}))
            .collect();
        fs::write(
            path.join("source/.orchestry/state.json"),
            serde_json::to_vec(&json!({"retry_queue":retries})).unwrap(),
        )
        .unwrap();
        let output = command(path, "resumed", false).output().unwrap();
        assert_eq!(output.status.code(), Some(0), "{output:?}");
        let log = String::from_utf8(output.stderr).unwrap();
        let budgets: Vec<u64> = log
            .lines()
            .filter(|line| line.contains("bounded state import step"))
            .map(|line| {
                line.split("physical_mutations=")
                    .nth(1)
                    .unwrap()
                    .split_whitespace()
                    .next()
                    .unwrap()
                    .parse()
                    .unwrap()
            })
            .collect();
        assert_eq!(budgets[0], 1000);
        assert!(budgets.iter().all(|v| *v <= 1000));
        assert!(budgets.iter().sum::<u64>() > 1000);
        let before = snapshot(path, "resumed");
        run(path, "resumed", true, "");
        assert_eq!(snapshot(path, "resumed"), before);
        eprintln!("real CLI state retries={count} physical commits={budgets:?}");
    }
}

#[test]
fn completed_state_allows_an_unrelated_appended_task_stage_to_resume_after_process_death() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    source(path, 1);
    super::legacy_runs::unfinished_at(path, &path.join("resumed"), || {
        let output = command(path, "resumed", true).output().unwrap();
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        serde_json::from_slice(&output.stdout).unwrap()
    });
    let mut task = orch_core::test_support::make_task();
    task.id = "zzz_new".into();
    task.labels = (0..20000).map(|n| format!("label{n:05}")).collect();
    fs::write(
        path.join("source/.orchestry/tasks/zzz_new.yml"),
        serde_yaml_ng::to_string(&task).unwrap(),
    )
    .unwrap();
    let child = command(path, "resumed", true)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut child = ImportChild(child);
    let deadline = Instant::now() + Duration::from_secs(45);
    loop {
        assert!(
            Instant::now() < deadline,
            "no appended Task cursor observed"
        );
        assert!(
            child.0.try_wait().unwrap().is_none(),
            "appended Task sealed before interruption witness"
        );
        let marker = query(
            path,
            "resumed",
            r#"import sqlite3,sys,json
c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True)
r=c.execute("SELECT value FROM daemon_config WHERE key LIKE 'import:%'").fetchone();print(r[0])"#,
        );
        if marker
            .get("task")
            .is_some_and(|task| task["id"] == "zzz_new")
        {
            child.0.kill().unwrap();
            child.0.wait().unwrap();
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(progress(path).unwrap()["complete"].as_bool().unwrap());
    run(path, "resumed", true, "");
    let resumed = snapshot(path, "resumed");
    assert_eq!(
        resumed["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == "zzz_new")
            .unwrap()["revision"],
        1
    );
    run(path, "resumed", true, "");
    assert_eq!(snapshot(path, "resumed"), resumed);
    fs::remove_file(path.join("source/.orch-project")).unwrap();
    run(path, "clean", false, "");
    let clean = snapshot(path, "clean");
    for (table, expected) in resumed.as_object().unwrap() {
        let mut actual = clean[table].as_array().unwrap().clone();
        let mut expected = expected.as_array().unwrap().clone();
        if table == "daemon_config" {
            actual.retain(|row| row["key"] != "lineage");
            expected.retain(|row| row["key"] != "lineage");
            for row in actual.iter_mut().chain(expected.iter_mut()) {
                if row["key"].as_str().unwrap().starts_with("import-complete:") {
                    let mut marker: Value =
                        serde_json::from_str(row["value"].as_str().unwrap()).unwrap();
                    marker.as_object_mut().unwrap().remove("completed_at");
                    row["value"] = json!(serde_json::to_string(&marker).unwrap());
                }
            }
        }
        assert_eq!(actual.len(), expected.len(), "{table}");
        for (actual, expected) in actual.iter().zip(expected) {
            assert_eq!(actual, &expected, "{table}");
        }
    }
}
