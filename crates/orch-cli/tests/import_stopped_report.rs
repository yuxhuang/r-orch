//! R119: accepted local run assumptions are a complete list, not a report preview.
#![cfg(target_os = "linux")]

use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::process::Command;

const RUNS: usize = 1001;

fn fixture() -> (tempfile::TempDir, Vec<String>) {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source/.orchestry");
    fs::create_dir_all(&source).unwrap();
    let ids: Vec<_> = (0..RUNS).map(|i| format!("local_{i:04}")).collect();
    let running: serde_json::Map<_, _> = ids
        .iter()
        .map(|id| {
            (
                id.clone(),
                json!({
                    "run_id": id,
                    "task_id": format!("task_{id}"),
                    "agent_id": "synthetic_agent",
                    // Linux limits process ids to at most 2^22. Both the
                    // process and group probes must therefore report ESRCH.
                    "pid": i32::MAX,
                    "started_at": "2025-01-01T00:00:00.000Z",
                    "last_event_at": "2025-01-01T00:00:00.000Z"
                }),
            )
        })
        .collect();
    fs::write(
        source.join("state.json"),
        serde_json::to_vec(&json!({"version": 1, "running": running})).unwrap(),
    )
    .unwrap();
    (root, ids)
}

fn run(root: &Path, ids: &[String], args: &[&str], exit: i32) -> Value {
    let mut command = Command::new(env!("CARGO_BIN_EXE_orch"));
    command
        .env_clear()
        .env("HOME", root.join("home"))
        .env("TMPDIR", root)
        .env("XDG_CONFIG_HOME", root.join("xdg"))
        .env("XDG_CACHE_HOME", root.join("xdg"))
        .env("XDG_RUNTIME_DIR", root.join("run"))
        .env("ORCHESTRY_GLOBAL_CONFIG_PATH", root.join("global.yml"))
        .env("ORCH_DATA_HOME", root.join("data"))
        .env("ORCH_SOCKET", root.join("socket"))
        .current_dir(root)
        .args(["--json", "import", "--from"])
        .arg(root.join("source"))
        .args(args);
    for id in ids {
        command.args(["--assume-stopped", id]);
    }
    let output = command.output().unwrap();
    assert_eq!(output.status.code(), Some(exit), "{args:?}: {output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["exit_code"], exit);
    value
}

fn assert_complete_report(value: &Value, ids: &[String]) {
    let report = &value["preflight"];
    assert_eq!(report["counts"]["running"], RUNS);
    assert_eq!(report["counts"]["in_flight_to_close"], RUNS);
    assert_eq!(report["refusals"]["listed"], json!([]));
    assert_eq!(report["refusals"]["more"], 0);
    assert_eq!(report["confirmations"], json!([]));
    let reported = report["assumed_stopped"].as_array().unwrap();
    assert_eq!(reported.len(), RUNS);
    let reported: BTreeSet<_> = reported.iter().map(|id| id.as_str().unwrap()).collect();
    let expected: BTreeSet<_> = ids.iter().map(String::as_str).collect();
    assert_eq!(reported, expected);
}

#[test]
fn every_assumed_stopped_local_run_is_reported_above_the_preview_limit() {
    let (root, ids) = fixture();
    let state = root.path().join("source/.orchestry/state.json");
    let before = fs::read(&state).unwrap();
    let dry = run(root.path(), &ids, &["--dry-run"], 0);
    assert_complete_report(&dry, &ids);
    assert_eq!(dry["imported"], 0);
    assert_eq!(dry["unfinished"], false);
    assert!(!root.path().join("data").exists());

    // This command still retains only the supported native families. Its
    // unfinished result does not claim durable closure of these state entries.
    let write = run(root.path(), &ids, &[], 1);
    assert_complete_report(&write, &ids);
    assert_eq!(write["unfinished"], true);
    assert_eq!(write["preflight"], dry["preflight"]);
    let resumed_dry = run(root.path(), &ids, &["--resume", "--dry-run"], 0);
    assert_complete_report(&resumed_dry, &ids);
    assert_eq!(resumed_dry["imported"], 0);
    let resumed = run(root.path(), &ids, &["--resume"], 1);
    assert_complete_report(&resumed, &ids);
    assert_eq!(resumed["unfinished"], true);
    assert_eq!(resumed["preflight"], dry["preflight"]);
    assert_eq!(fs::read(state).unwrap(), before);
    assert!(!root.path().join("source/.orch-project").exists());
}

#[test]
fn an_unknown_assumption_beyond_the_preview_limit_refuses_without_writes() {
    let (root, mut ids) = fixture();
    ids.push("unknown_local_run".into());
    for args in [&["--dry-run"][..], &[][..]] {
        let value = run(root.path(), &ids, args, 2);
        let report = &value["preflight"];
        assert_eq!(report["assumed_stopped"].as_array().unwrap().len(), RUNS);
        assert_eq!(report["refusals"]["listed"].as_array().unwrap().len(), 1);
        assert_eq!(report["refusals"]["more"], 0);
        assert_eq!(
            report["refusals"]["listed"][0]["rule"],
            "assume_stopped_unknown"
        );
        assert_eq!(
            report["refusals"]["listed"][0]["observed"],
            "unknown_local_run"
        );
        assert_eq!(value["imported"], 0);
        assert_eq!(value["unfinished"], false);
        assert!(!root.path().join("data").exists());
        assert!(!root.path().join("source/.orch-project").exists());
    }
}
