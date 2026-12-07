//! Synthetic 1.0 projects of `pairs` Task/Run pairs, and an in-process importer.
use orch_infra::import::work::{self, Counter};
use serde_json::{Value, json};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// Pairs at 1x. The 2x and 4x sizes are exact multiples of it.
pub const BASE_PAIRS: usize = 64;
/// Hard cap on one in-process import, so a regression to quadratic work fails
/// with a message instead of hanging the job (E55: no run may exceed 300 s).
pub const IMPORT_CAP: Duration = Duration::from_secs(300);

/// Counters are process-global; one measured import at a time in this binary.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());
pub fn exclusive() -> MutexGuard<'static, ()> {
    // The importer refuses to run as an agent. A test cannot clear these safely
    // (`set_var` is unsafe and process-global), so say what is wrong instead.
    assert!(
        std::env::var_os("ORCH_TASK_ID").is_none() && std::env::var_os("ORCH_AGENT_ID").is_none(),
        "run with ORCH_TASK_ID and ORCH_AGENT_ID unset: import is an owner-only operation"
    );
    ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner())
}

/// What a project's pairs look like at the moment of import.
#[derive(Clone, Copy, Debug)]
pub enum Shape {
    /// Every pair has a Run still recorded as running with a dead process: the
    /// importer must recover each one (state recovery groups, E55's fixture).
    StoppedRuns,
    /// Every pair is finished: Task `done`, Run `succeeded`, nothing running.
    Completed,
    /// Alternate pairs: stopped then completed.
    Mixed,
}

pub struct Project {
    pub root: tempfile::TempDir,
    pub pairs: usize,
    pub stopped: Vec<String>,
}

impl Project {
    pub fn source(&self) -> PathBuf {
        self.root.path().join("source")
    }
    pub fn pointer(&self) -> PathBuf {
        self.source().join(".orch-project")
    }
    pub fn data(&self) -> PathBuf {
        self.root.path().join("data")
    }
}

pub fn project(shape: Shape, pairs: usize) -> Project {
    let root = tempfile::tempdir().unwrap();
    let base = root.path().join("source/.orchestry");
    for directory in ["tasks", "runs", "agents"] {
        fs::create_dir_all(base.join(directory)).unwrap();
    }
    fs::write(
        base.join("agents/synthetic_agent.yml"),
        json!({
            "id":"synthetic_agent","name":"synthetic","adapter":"shell",
            "status":"idle","config":{"approval_policy":"manual"},
            "stats":{"tasks_completed":0,"tasks_failed":0,"total_runs":0,"total_runtime_ms":0}
        })
        .to_string(),
    )
    .unwrap();
    let mut running = serde_json::Map::new();
    let mut stopped = Vec::new();
    for i in 0..pairs {
        let id = format!("run_t21_{i:05}");
        let task = format!("task_{id}");
        let stop = match shape {
            Shape::StoppedRuns => true,
            Shape::Completed => false,
            Shape::Mixed => i % 2 == 0,
        };
        let (task_status, run_status) = if stop {
            ("in_progress", "running")
        } else {
            ("done", "succeeded")
        };
        fs::write(
            base.join(format!("tasks/{task}.yml")),
            json!({
                "id":task,"title":task,"description":"synthetic T21 scaling fixture",
                "status":task_status,"priority":2,"attempts":1,"max_attempts":3,
                "created_at":"2025-01-01T00:00:00.000Z","updated_at":"2025-01-01T00:00:00.000Z"
            })
            .to_string(),
        )
        .unwrap();
        let mut run = json!({
            "id":id,"task_id":task,"agent_id":"synthetic_agent","attempt":1,
            "status":run_status,"started_at":"2025-01-01T00:00:00.000Z",
            "workspace_path":"/never/open","prompt":"synthetic"
        });
        if stop {
            run["pid"] = json!(i32::MAX);
            running.insert(
                task.clone(),
                json!({
                    "run_id":id,"task_id":task,"agent_id":"synthetic_agent",
                    // Linux pids stay below 2^22: both liveness probes report ESRCH.
                    "pid":i32::MAX,
                    "started_at":"2025-01-01T00:00:00.000Z",
                    "last_event_at":"2025-01-01T00:00:00.000Z"
                }),
            );
            stopped.push(id.clone());
        } else {
            run["finished_at"] = json!("2025-01-01T00:00:01.000Z");
        }
        fs::write(
            base.join(format!("runs/{id}.json")),
            serde_json::to_vec(&run).unwrap(),
        )
        .unwrap();
    }
    fs::write(
        base.join("state.json"),
        serde_json::to_vec(&json!({"version":1,"running":running})).unwrap(),
    )
    .unwrap();
    Project {
        root,
        pairs,
        stopped,
    }
}

/// The result of one in-process import plus both kinds of evidence.
pub struct Measured {
    pub exit: u8,
    pub unfinished: bool,
    pub detail: String,
    /// Work evidence: deterministic counters, nothing else.
    pub work: Work,
    /// Elapsed evidence: informational only, never compared by the scaling tests.
    pub elapsed: Duration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Work {
    pub prefix_rows: u64,
    pub stage_rows: u64,
    pub sql_statements: u64,
    pub plan_rows: u64,
    pub cold: u64,
}

impl Work {
    /// Growing orch-code work, counted in row visits.
    pub fn growing(&self) -> u64 {
        self.prefix_rows + self.stage_rows + self.plan_rows
    }
}

/// Run `orch import` (the typed offline operation) in this process and read the
/// counters it produced. The guard proves the caller holds the process lock.
pub fn import(project: &Project, _guard: &MutexGuard<'static, ()>, args: &[&str]) -> Measured {
    let root = project.root.path();
    for directory in ["home", "xdg", "run"] {
        fs::create_dir_all(root.join(directory)).unwrap();
    }
    let request = orch_daemon::ImportRequest {
        source: project.source(),
        data_home: project.data(),
        data_dir: None,
        tmp_dir: root.to_owned(),
        socket: Some(root.join("socket")),
        dry_run: args.contains(&"--dry-run"),
        resume: args.contains(&"--resume"),
        confirm_preapproval: false,
        assume_stopped: project.stopped.clone(),
        memory_limit: None,
    };
    work::reset();
    let started = Instant::now();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let outcome = runtime.block_on(async {
        tokio::time::timeout(
            IMPORT_CAP,
            orch_daemon::import_offline(request, cancel.clone()),
        )
        .await
    });
    let elapsed = started.elapsed();
    let outcome = outcome.unwrap_or_else(|_| {
        cancel.store(true, std::sync::atomic::Ordering::Relaxed);
        panic!(
            "import exceeded the {IMPORT_CAP:?} cap at {} pairs; work so far: {:?}",
            project.pairs,
            snapshot()
        )
    });
    runtime.shutdown_timeout(Duration::from_secs(30));
    Measured {
        exit: outcome.exit_code,
        unfinished: outcome.unfinished,
        detail: outcome.detail,
        work: snapshot(),
        elapsed,
    }
}

pub fn snapshot() -> Work {
    Work {
        prefix_rows: work::get(Counter::StatePrefixRowsRevisited),
        stage_rows: work::get(Counter::StageRowsRevisited),
        sql_statements: work::get(Counter::SqlStatements),
        plan_rows: work::get(Counter::PlanRowsEncoded) + work::get(Counter::StatePlanRowsEncoded),
        cold: work::get(Counter::ColdTransitions)
            + work::get(Counter::StateColdTransitions)
            + work::get(Counter::CompletionChecks),
    }
}

/// Read-only SQL against the project's destination database.
pub fn sql(project: &Project, statement: &str) -> Value {
    let database = fs::read_dir(project.data())
        .unwrap()
        .map(|e| e.unwrap().path().join("orch.db"))
        .find(|p| p.is_file())
        .expect("destination database");
    let output = std::process::Command::new("/usr/bin/python3")
        .env_clear()
        .args([
            "-I",
            "-c",
            r#"import sqlite3,sys,json
c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True)
print(json.dumps(c.execute(sys.argv[2]).fetchall()))"#,
        ])
        .arg(database)
        .arg(statement)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}

/// Run a script against the destination database with write access.
pub fn sql_write(project: &Project, script: &str) {
    let database = fs::read_dir(project.data())
        .unwrap()
        .map(|e| e.unwrap().path().join("orch.db"))
        .find(|p| p.is_file())
        .expect("destination database");
    let output = std::process::Command::new("/usr/bin/python3")
        .env_clear()
        .args(["-I", "-c", "import sqlite3,sys;c=sqlite3.connect(sys.argv[1]);c.executescript(sys.argv[2]);c.commit()"])
        .arg(database)
        .arg(script)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
}
