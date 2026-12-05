//! Real offline command, independent SQLite observations and process death.
use serde_json::Value;
use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{Duration, Instant},
};

pub(super) fn command(root: &Path, destination: &str, resume: bool) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_orch"));
    command
        .env_clear()
        .env("HOME", root.join("home"))
        .env("TMPDIR", root)
        .env("XDG_CONFIG_HOME", root.join("xdg"))
        .env("XDG_CACHE_HOME", root.join("cache"))
        .env("XDG_RUNTIME_DIR", root.join("runtime"))
        .env("ORCHESTRY_GLOBAL_CONFIG_PATH", root.join("global.yml"))
        .env("ORCH_DATA_DIR", root.join(destination))
        .env("ORCH_DATA_HOME", root.join(format!("{destination}-home")))
        .env("ORCH_SOCKET", root.join("socket"))
        .env("NO_COLOR", "1")
        .env(
            "RUST_LOG",
            "orch_infra::sqlite::storage::import_batch=debug",
        )
        .current_dir(root)
        .args(["--json", "import", "--from"])
        .arg(root.join("source"));
    if resume {
        command.arg("--resume");
    }
    command
}
fn source(root: &Path, labels: usize, external: bool) {
    let tasks = root.join("source/.orchestry/tasks");
    fs::create_dir_all(&tasks).unwrap();
    let mut task = orch_core::test_support::make_task();
    task.id = "staged".into();
    task.created_at = "2025-01-01T00:00:00.000Z".into();
    task.updated_at = task.created_at.clone();
    task.labels = (0..labels).map(|i| format!("label{i:05}")).collect();
    if external {
        task.description = "external UTF8 é".repeat(8000);
        task.labels.push("x".repeat(70_000));
    }
    fs::write(
        tasks.join("staged.yml"),
        serde_yaml_ng::to_string(&task).unwrap(),
    )
    .unwrap();
}
fn database(root: &Path, destination: &str) -> PathBuf {
    root.join(destination).join("orch.db")
}
fn sql(root: &Path, destination: &str, script: &str) -> Value {
    let result = Command::new("python3")
        .env_clear()
        .env("HOME", root.join("home"))
        .env("TMPDIR", root)
        .args(["-I", "-c", script])
        .arg(database(root, destination))
        .output()
        .unwrap();
    assert!(result.status.success(), "{result:?}");
    serde_json::from_slice(&result.stdout).unwrap()
}
fn snapshot(root: &Path, destination: &str) -> Value {
    sql(
        root,
        destination,
        r#"import sqlite3,sys,json
c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True)
c.row_factory=sqlite3.Row
out={t:[dict(r) for r in c.execute('SELECT * FROM '+t+' ORDER BY 1,2,3')] for t in ['tasks','task_details','task_blob_refs','task_dependencies','task_labels','task_scopes','blobs','counters','task_attachments']}
out['manifest']=[list(r) for r in c.execute('SELECT project_id,entity,entity_id,source_sha256 FROM import_manifest ORDER BY 1,2,3')]
out['progress']=[list(r) for r in c.execute("SELECT key,value,revision FROM daemon_config WHERE key LIKE 'import:%' ORDER BY key")]
print(json.dumps(out))"#,
    )
}
fn run(root: &Path, destination: &str, resume: bool) -> Vec<u64> {
    let output = command(root, destination, resume).output().unwrap();
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["unfinished"], false);
    if !resume {
        assert_eq!(value["preflight"]["counts"]["tasks"], 1);
    } else {
        assert!(value["preflight"].is_null() || value["preflight"]["counts"]["tasks"] == 1);
    }
    let log = String::from_utf8(output.stderr).unwrap();
    log.lines()
        .filter(|line| line.contains("bounded Task import step"))
        .map(|line| {
            let value = line
                .split("physical_mutations=")
                .nth(1)
                .unwrap_or_else(|| panic!("missing count in {line:?}"))
                .split_whitespace()
                .next()
                .unwrap()
                .parse::<u64>()
                .unwrap();
            assert!(value <= 1000, "{line}");
            value
        })
        .collect()
}
#[test]
fn real_cli_stages_exact_thousand_and_aggregate_over_thousand_with_zero_write_replay() {
    for (labels, external) in [
        (995, false),
        (996, false),
        (997, false),
        (1001, false),
        (1994, false),
        (1995, false),
        (1996, false),
        (1001, true),
    ] {
        let root = tempfile::tempdir().unwrap();
        source(root.path(), labels, external);
        let transactions = run(root.path(), "data", false);
        if labels == 995 {
            assert_eq!(transactions, vec![1000]);
        }
        if labels >= 996 {
            assert!(transactions.iter().sum::<u64>() > 1000);
        }
        let before = snapshot(root.path(), "data");
        assert_eq!(before["task_labels"].as_array().unwrap().len(), labels);
        assert_eq!(before["tasks"][0]["revision"], 1);
        assert_eq!(before["tasks"][0]["position"], 1);
        assert_eq!(before["tasks"][0]["created_by_kind"], "owner");
        assert_eq!(
            before["manifest"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|row| row[1] == "task")
                .count(),
            1
        );
        assert!(before["task_attachments"].as_array().unwrap().is_empty());
        assert_eq!(run(root.path(), "data", true), Vec::<u64>::new());
        assert_eq!(snapshot(root.path(), "data"), before);
        eprintln!(
            "real CLI labels={labels} external={external}: committed physical transaction counts={transactions:?}"
        );
    }
}
#[test]
fn real_cli_killed_staging_resumes_to_clean_native_rows() {
    let root = tempfile::tempdir().unwrap();
    source(root.path(), 10_000, true);
    let mut child = command(root.path(), "interrupted", false)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let began = Instant::now();
    let mut pinned = false;
    while began.elapsed() < Duration::from_secs(15) {
        if child.try_wait().unwrap().is_some() {
            break;
        }
        let path = database(root.path(), "interrupted");
        if path.is_file() {
            // A separate read-only Python process sees a committed cursor; no
            // mutation or SQL fixture trigger is added to the importing process.
            let observation = Command::new("python3")
                .env_clear()
                .args([
                    "-I",
                    "-c",
                    r#"import sqlite3,sys,json
try:
 c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True,timeout=.05)
 rows=c.execute("SELECT value FROM daemon_config WHERE key LIKE 'import:%'").fetchall()
 print(json.dumps(any(json.loads(r[0]).get('task') is not None for r in rows)))
except sqlite3.Error: print('false')"#,
                ])
                .arg(path)
                .output()
                .unwrap();
            if observation.status.success() && observation.stdout == b"true\n" {
                pinned = true;
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    // Always reap the child before an assertion can unwind this fixture.
    let killed = child.kill();
    let output = child.wait_with_output().unwrap();
    assert!(
        pinned,
        "no committed staged prefix observed; {output:?}; kill={killed:?}"
    );
    assert!(killed.is_ok(), "{killed:?}");
    assert!(!output.status.success());
    let partial = snapshot(root.path(), "interrupted");
    assert!(partial["manifest"].as_array().unwrap().is_empty());
    assert_eq!(partial["tasks"].as_array().unwrap().len(), 1);
    assert!(!partial["task_labels"].as_array().unwrap().is_empty());
    run(root.path(), "interrupted", true);
    fs::remove_file(root.path().join("source/.orch-project")).unwrap();
    run(root.path(), "clean", false);
    let interrupted = snapshot(root.path(), "interrupted");
    let clean = snapshot(root.path(), "clean");
    for (table, expected) in clean.as_object().unwrap() {
        let actual = &interrupted[table];
        assert!(
            actual == expected,
            "native table {table} differs: first actual={:?}; first expected={:?}",
            (
                actual.as_array().unwrap().len(),
                actual.as_array().unwrap().first()
            ),
            (
                expected.as_array().unwrap().len(),
                expected.as_array().unwrap().first()
            )
        );
    }
    assert!(run(root.path(), "interrupted", true).is_empty());
}
