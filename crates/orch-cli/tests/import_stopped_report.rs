//! R119: accepted local run assumptions are a complete list, not a report preview.
#![cfg(target_os = "linux")]

use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const RUNS: usize = 1001;

/// E55: no single import invocation may exceed this. A regression to growing
/// work then fails with a message instead of leaving the job hanging.
const RUN_CAP: Duration = Duration::from_secs(300);
/// E55: the whole scenario's median of three runs must stay within twice main's
/// 1.117 s median (2 * 1.1169694879790768 s). Wall time is machine dependent, so
/// it is checked by the ignored test below on the machine being qualified. The
/// ordinary tests only enforce `RUN_CAP`; work growth is `t21_scaling`'s job.
const E55_MEDIAN_BOUND: Duration = Duration::from_micros(2_233_938);

fn fixture() -> (tempfile::TempDir, Vec<String>) {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source/.orchestry");
    for directory in ["tasks", "runs", "agents"] {
        fs::create_dir_all(source.join(directory)).unwrap();
    }
    // A shared idle agent has no conflicting current task. Every state entry
    // still refers to a distinct, real Task and Run with matching identities.
    fs::write(
        source.join("agents/synthetic_agent.yml"),
        json!({
            "id":"synthetic_agent", "name":"synthetic", "adapter":"shell",
            "status":"idle", "config":{"approval_policy":"manual"},
            "stats":{"tasks_completed":0,"tasks_failed":0,"total_runs":0,"total_runtime_ms":0}
        })
        .to_string(),
    )
    .unwrap();
    let ids: Vec<_> = (0..RUNS).map(|i| format!("run_local_{i:04}")).collect();
    let running: serde_json::Map<_, _> =
        ids.iter()
            .map(|id| {
                let task = format!("task_{id}");
                fs::write(source.join(format!("tasks/{task}.yml")), json!({
                "id":task,"title":task,"description":"synthetic R119 fixture",
                "status":"in_progress","priority":2,"attempts":1,"max_attempts":3,
                "created_at":"2025-01-01T00:00:00.000Z","updated_at":"2025-01-01T00:00:00.000Z"
            }).to_string()).unwrap();
                fs::write(
                    source.join(format!("runs/{id}.json")),
                    json!({
                        "id":id,"task_id":task,"agent_id":"synthetic_agent","attempt":1,
                        "status":"running","started_at":"2025-01-01T00:00:00.000Z",
                    "workspace_path":"/never/open", "prompt":"synthetic",
                        "pid":i32::MAX
                    })
                    .to_string(),
                )
                .unwrap();
                (
                    task.clone(),
                    json!({
                        "run_id": id,
                        "task_id": task,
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

fn source_bytes(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn walk(base: &Path, path: &Path, rows: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in fs::read_dir(path).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(base, &path, rows);
            } else {
                rows.insert(
                    path.strip_prefix(base).unwrap().to_owned(),
                    fs::read(path).unwrap(),
                );
            }
        }
    }
    let base = root.join("source");
    let mut rows = BTreeMap::new();
    walk(&base, &base, &mut rows);
    rows
}

fn destination_rows(root: &Path) -> Value {
    let database = fs::read_dir(root.join("data"))
        .unwrap()
        .map(|entry| entry.unwrap().path().join("orch.db"))
        .find(|path| path.is_file())
        .unwrap();
    let output = Command::new("/usr/bin/python3")
        .env_clear()
        .env("HOME", root.join("home"))
        .env("TMPDIR", root)
        .args([
            "-I",
            "-c",
            r#"import sqlite3,sys,json
c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True)
tables=[r[0] for r in c.execute("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")]
s={t:sorted(c.execute('SELECT * FROM "'+t+'"').fetchall(),key=repr) for t in tables}
print(json.dumps(s,default=lambda v: {'bytes':v.hex()}))"#,
        ])
        .arg(database)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}

fn drain(mut pipe: impl std::io::Read + Send + 'static) -> std::thread::JoinHandle<Vec<u8>> {
    std::thread::spawn(move || {
        let mut bytes = Vec::new();
        pipe.read_to_end(&mut bytes).unwrap();
        bytes
    })
}

/// `Command::output` with a deadline: kill and fail rather than wait forever.
fn output_within(mut command: Command, cap: Duration, args: &[&str]) -> std::process::Output {
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = drain(child.stdout.take().unwrap());
    let stderr = drain(child.stderr.take().unwrap());
    let started = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if started.elapsed() > cap {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("{args:?}: import exceeded the {cap:?} cap and was killed");
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    std::process::Output {
        status,
        stdout: stdout.join().unwrap(),
        stderr: stderr.join().unwrap(),
    }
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
    let output = output_within(command, RUN_CAP, args);
    assert_eq!(output.status.code(), Some(exit), "{args:?}: {output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["exit_code"], exit);
    value
}

fn assert_complete_report(value: &Value, ids: &[String]) {
    let report = &value["preflight"];
    assert_eq!(report["counts"]["tasks"], RUNS);
    assert_eq!(report["counts"]["runs"], RUNS);
    assert_eq!(report["counts"]["agents"], 1);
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
    stopped_report_scenario();
}

/// The unchanged body of the ordinary E55 test: dry run, write, dry resume and
/// resume of 1,001 stopped pairs, with source and destination left exact.
fn stopped_report_scenario() {
    let (root, ids) = fixture();
    let state = root.path().join("source/.orchestry/state.json");
    let before = fs::read(&state).unwrap();
    let source_before = source_bytes(root.path());
    let dry = run(root.path(), &ids, &["--dry-run"], 0);
    assert_complete_report(&dry, &ids);
    assert_eq!(dry["imported"], 0);
    assert_eq!(dry["unfinished"], false);
    assert!(!root.path().join("data").exists());

    let write = run(root.path(), &ids, &[], 0);
    assert_complete_report(&write, &ids);
    assert_eq!(write["unfinished"], false);
    assert_eq!(write["preflight"], dry["preflight"]);
    let destination_before = destination_rows(root.path());
    let resumed_dry = run(root.path(), &ids, &["--resume", "--dry-run"], 0);
    assert!(resumed_dry["preflight"].is_null());
    assert_eq!(resumed_dry["imported"], 0);
    let resumed = run(root.path(), &ids, &["--resume"], 0);
    assert!(resumed["preflight"].is_null());
    assert_eq!(resumed["unfinished"], false);
    assert_eq!(resumed["imported"], 0);
    assert_eq!(fs::read(state).unwrap(), before);
    let mut source_after = source_bytes(root.path());
    assert!(source_after.remove(Path::new(".orch-project")).is_some());
    assert_eq!(source_after, source_before);
    assert_eq!(
        destination_rows(root.path()),
        destination_before,
        "unchanged replay must preserve all native rows"
    );
    assert!(root.path().join("source/.orch-project").exists());
}

#[test]
fn an_unknown_assumption_beyond_the_preview_limit_refuses_without_writes() {
    let (root, mut ids) = fixture();
    ids.push("unknown_local_run".into());
    let source_before = source_bytes(root.path());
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
        assert_eq!(source_bytes(root.path()), source_before);
        assert!(!root.path().join("source/.orch-project").exists());
    }
}

fn median(mut samples: Vec<Duration>) -> Duration {
    samples.sort();
    samples[samples.len() / 2]
}

#[test]
#[ignore = "E55 wall-time bound is machine relative; run explicitly on the machine being qualified"]
fn the_median_of_three_scenario_runs_is_within_twice_mains_median() {
    // Elapsed evidence only: each run's wall time, printed one per line for the
    // receipt. Work evidence (row visits, cold transitions) is `t21_scaling`'s.
    let samples: Vec<Duration> = (1..=3)
        .map(|run| {
            let started = Instant::now();
            stopped_report_scenario();
            let elapsed = started.elapsed();
            eprintln!("E55-EVIDENCE run={run} elapsed_ms={}", elapsed.as_millis());
            elapsed
        })
        .collect();
    assert!(
        samples.iter().all(|sample| *sample <= RUN_CAP),
        "a run exceeded the {RUN_CAP:?} cap: {samples:?}"
    );
    let median = median(samples.clone());
    assert!(
        median <= E55_MEDIAN_BOUND,
        "median {median:?} of {samples:?} exceeds {E55_MEDIAN_BOUND:?}"
    );
}

#[test]
fn median_of_three_picks_the_middle_sample_not_the_mean_or_the_minimum() {
    let ms = Duration::from_millis;
    assert_eq!(median(vec![ms(900), ms(10_000), ms(1_000)]), ms(1_000));
    assert_eq!(median(vec![ms(1), ms(1), ms(9_999)]), ms(1));
}
