//! R105 / R119: a 1.0 directory import takes no authority over anything it read.
//! It writes no lease and no intent, changes nothing in the project directory but
//! `.orch-project`, and a recorded pid or workspace path is never acted on.
use super::legacy_runs::run;
use orch_core::store::{Caller, Principal};
use orch_core::test_support::{make_agent, make_task};
use orch_domain::{AgentStatus, ApprovalPolicy, TaskStatus};
use orch_engine::container::{CancelTask, EngineSeams, NativeRuntime, TaskCancelled};
use orch_infra::data_dir::{DataDir, Holder, LockKind, paths};
use orch_infra::process::EnvSnapshot;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    io::{BufRead, BufReader, Write},
    os::unix::{
        fs::{MetadataExt, PermissionsExt},
        process::CommandExt,
    },
    path::{Path, PathBuf},
    process::{Child, ChildStdin, Command, Stdio},
    sync::{Arc, mpsc},
    thread,
    time::Duration,
};

const STAMP: &str = "2025-01-01T00:00:00.000Z";
const DEADLINE: Duration = Duration::from_secs(30);
/// Above the Linux pid space, so it names no process and no process group.
const GONE_PID: u32 = 2_147_483_647;

fn write(path: &Path, bytes: impl AsRef<[u8]>) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, bytes).unwrap();
}

/// JSON documents are valid inputs to the 1.0 YAML readers too.
fn put(root: &Path, path: &str, value: &Value) {
    write(
        &root.join("source/.orchestry").join(path),
        serde_json::to_vec(value).unwrap(),
    );
}

fn put_task(root: &Path, id: &str, status: TaskStatus, workspace: Option<&Path>) {
    let task = orch_domain::Task {
        id: id.into(),
        status,
        attempts: 1,
        created_at: STAMP.into(),
        updated_at: STAMP.into(),
        workspace: workspace.map(|path| path.to_str().unwrap().into()),
        ..make_task()
    };
    put(
        root,
        &format!("tasks/{id}.yml"),
        &serde_json::to_value(task).unwrap(),
    );
}

fn put_agent(root: &Path, id: &str, current: Option<&str>) {
    let mut agent = make_agent();
    agent.id = id.into();
    agent.name = id.into();
    agent.config.approval_policy = Some(ApprovalPolicy::Manual);
    agent.status = if current.is_some() {
        AgentStatus::Running
    } else {
        AgentStatus::Idle
    };
    agent.current_task = current.map(str::to_owned);
    put(
        root,
        &format!("agents/{id}.yml"),
        &serde_json::to_value(agent).unwrap(),
    );
}

fn put_run(
    root: &Path,
    id: &str,
    task: &str,
    agent: &str,
    status: &str,
    pid: u32,
    workspace: &str,
) {
    let mut record = json!({
        "id": id, "task_id": task, "agent_id": agent, "attempt": 1, "status": status,
        "started_at": STAMP, "workspace_path": workspace, "prompt": "invented", "pid": pid
    });
    if status != "running" {
        record["finished_at"] = json!(STAMP);
    }
    put(root, &format!("runs/{id}.json"), &record);
}

fn running(task: &str, run_id: &str, agent: &str, pid: u32) -> Value {
    json!({
        "task_id": task, "run_id": run_id, "agent_id": agent, "pid": pid,
        "started_at": STAMP, "last_event_at": STAMP
    })
}

/// Every entry below a directory, the directory itself under the empty path.
/// Access times are left out: reading a source is allowed.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Entry {
    mode: u32,
    ino: u64,
    nlink: u64,
    len: u64,
    modified: (i64, i64),
    changed: (i64, i64),
    content: Vec<u8>,
}

fn inventory(base: &Path) -> BTreeMap<PathBuf, Entry> {
    fn walk(base: &Path, path: &Path, out: &mut BTreeMap<PathBuf, Entry>) {
        let meta = fs::symlink_metadata(path).unwrap();
        let content = if meta.is_dir() {
            for entry in fs::read_dir(path).unwrap() {
                walk(base, &entry.unwrap().path(), out);
            }
            Vec::new()
        } else if meta.is_symlink() {
            fs::read_link(path)
                .unwrap()
                .into_os_string()
                .into_encoded_bytes()
        } else {
            fs::read(path).unwrap()
        };
        out.insert(
            path.strip_prefix(base).unwrap().into(),
            Entry {
                mode: meta.mode(),
                ino: meta.ino(),
                nlink: meta.nlink(),
                len: meta.len(),
                modified: (meta.mtime(), meta.mtime_nsec()),
                changed: (meta.ctime(), meta.ctime_nsec()),
                content,
            },
        );
    }
    let mut out = BTreeMap::new();
    walk(base, base, &mut out);
    out
}

/// The project after an import is the project before it plus `.orch-project`.
/// Publishing the pointer changes the project directory's own times and size,
/// so of that one entry only the identity and mode are compared.
fn assert_only_the_pointer_was_added(before: &BTreeMap<PathBuf, Entry>, source: &Path) {
    let mut after = inventory(source);
    let pointer = after
        .remove(Path::new(".orch-project"))
        .expect("the import published .orch-project");
    let project = paths::default_name(source).unwrap();
    assert_eq!(pointer.content, format!("{project}\n").into_bytes());
    let mut before = before.clone();
    let old = before.remove(Path::new("")).unwrap();
    let new = after.remove(Path::new("")).unwrap();
    assert_eq!((new.mode, new.ino), (old.mode, old.ino));
    assert_eq!(
        after.keys().collect::<Vec<_>>(),
        before.keys().collect::<Vec<_>>(),
        "no project entry may be added or removed"
    );
    for (path, entry) in &before {
        assert_eq!(&after[path], entry, "{}", path.display());
    }
}

fn database(root: &Path) -> PathBuf {
    fs::read_dir(root.join("data"))
        .unwrap()
        .map(|entry| entry.unwrap().path().join("orch.db"))
        .find(|path| path.is_file())
        .unwrap()
}

fn python(root: &Path, script: &str) -> Value {
    let output = Command::new("/usr/bin/python3")
        .env_clear()
        .env("HOME", root.join("home"))
        .env("TMPDIR", root)
        .args(["-I", "-c", script])
        .arg(database(root))
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}

/// Lease and intent rows, with the imported task and run rows that show this is
/// the database the import wrote.
fn authority_rows(root: &Path) -> Value {
    python(
        root,
        r#"import sqlite3,sys,json
c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True)
tasks,runs,leases,intents=c.execute('SELECT (SELECT count(*) FROM tasks),(SELECT count(*) FROM runs),(SELECT count(*) FROM leases),(SELECT count(*) FROM intents)').fetchone()
print(json.dumps({'tasks':tasks,'runs':runs,'leases':leases,'intents':intents}))"#,
    )
}

#[test]
fn import_writes_no_lease_and_no_intent() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let source = root.join("source");
    let legacy = source.join(".orchestry");

    // One of each 1.0 family, with work in flight and a retry waiting: the
    // states a live daemon would hold a lease or a pending stop for.
    super::attachments::source(root);
    put_task(root, "busy", TaskStatus::InProgress, None);
    put_task(root, "later", TaskStatus::Retrying, None);
    put_agent(root, "a", None);
    put_agent(root, "b", Some("busy"));
    put_run(
        root,
        "run_full",
        "attached",
        "a",
        "succeeded",
        GONE_PID,
        "/not/opened",
    );
    put_run(
        root,
        "run_busy",
        "busy",
        "b",
        "running",
        GONE_PID,
        "/not/opened",
    );
    write(
        &legacy.join("runs/run_full.jsonl"),
        "{\"timestamp\":\"opaque\",\"type\":\"done\",\"data\":null}\n",
    );
    put(
        root,
        "goals/g.yml",
        &json!({"id":"g","title":"g","description":"goal","status":"active",
            "created_at":STAMP,"updated_at":STAMP}),
    );
    put(
        root,
        "teams/team.yml",
        &json!({"id":"team","name":"team","status":"active","members":[],"task_pool":[],
            "lead_agent_id":"a","created_at":STAMP,"updated_at":STAMP,
            "config":{"auto_claim":false}}),
    );
    put(
        root,
        "messages/m.json",
        &json!({"id":"m","channel":"broadcast","from_agent_id":"a","subject":"s","body":"m",
            "status":"pending","created_at":STAMP}),
    );
    put(
        root,
        "context/c.json",
        &json!({"key":"c","value":"context","created_at":STAMP,"updated_at":STAMP}),
    );
    put(
        root,
        "state.json",
        &json!({
            "onboardingCompleted": true,
            "claimed": ["busy"],
            "running": {"busy": running("busy", "run_busy", "b", GONE_PID)},
            "retry_queue": [{"task_id":"later","attempt":1,
                "due_at":"2100-01-01T00:00:00.000Z","error":"invented"}]
        }),
    );
    put(root, "config.yml", &json!({"project":{"name":"synthetic"}}));
    write(&legacy.join("templates/a.md"), "invented template");
    write(&legacy.join(".daemon-owner.lock"), "");
    write(
        &legacy.join("workspaces/busy/notes.txt"),
        "uncommitted work",
    );
    write(&source.join("README.md"), "invented project");
    write(&source.join("src/lib.rs"), "// invented\n");
    fs::create_dir(source.join("empty")).unwrap();

    let before = inventory(&source);
    let report = run(root, &[], 0);
    assert_eq!(report["unfinished"], false, "{report}");
    assert_only_the_pointer_was_added(&before, &source);

    let imported = json!({"tasks":3,"runs":2,"leases":0,"intents":0});
    assert_eq!(authority_rows(root), imported);
    run(root, &["--resume"], 0);
    assert_eq!(authority_rows(root), imported);
    assert_only_the_pointer_was_added(&before, &source);

    // The zero counts above can fail: the same observer sees a stored row.
    python(
        root,
        r#"import sqlite3,sys,json
c=sqlite3.connect(sys.argv[1])
c.execute("INSERT INTO leases(project_id,task_id,run_id,agent_id,worker_id,epoch,lineage,state,granted_at,renewed_at,expires_at) SELECT project_id,'busy','run_busy','b','planted',1,'planted','active',0,0,0 FROM tasks WHERE id='busy'")
c.execute("INSERT INTO intents(project_id,id,kind,payload,created_at) SELECT project_id,1,'planted','{}',0 FROM tasks WHERE id='busy'")
c.commit()
print(json.dumps(True))"#,
    );
    assert_eq!(
        authority_rows(root),
        json!({"tasks":3,"runs":2,"leases":1,"intents":1})
    );
}

/// A live process standing in for a recorded 1.0 agent. Like one, it leads its
/// own process group, so a signal to the recorded pid or to its group ends it.
struct Canary {
    child: Child,
    input: ChildStdin,
    echoes: mpsc::Receiver<String>,
}

impl Canary {
    fn start() -> Self {
        let mut child = Command::new("/bin/cat")
            .env_clear()
            .process_group(0)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let input = child.stdin.take().unwrap();
        let output = BufReader::new(child.stdout.take().unwrap());
        let (sender, echoes) = mpsc::channel();
        thread::spawn(move || {
            for line in output.lines().map_while(Result::ok) {
                if sender.send(line).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            input,
            echoes,
        }
    }

    /// A round trip through the process: a signal sent before this call is
    /// delivered before it can answer, so no wait for a late death is needed.
    fn assert_alive(&mut self, after: &str) {
        writeln!(self.input, "{after}")
            .unwrap_or_else(|error| panic!("canary gone after {after}: {error}"));
        let echo = self
            .echoes
            .recv_timeout(DEADLINE)
            .unwrap_or_else(|error| panic!("canary silent after {after}: {error}"));
        assert_eq!(echo, after);
        assert_eq!(self.child.try_wait().unwrap(), None, "after {after}");
    }
}

impl Drop for Canary {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

async fn cancel(runtime: &NativeRuntime, caller: &Caller, task: &str) -> TaskCancelled {
    tokio::time::timeout(
        DEADLINE,
        runtime.cancel_task(
            caller.clone(),
            CancelTask {
                task: task.into(),
                expected: None,
                key: None,
                hash: String::new(),
                encode: Box::new(|_, _| Ok("cancelled".into())),
                watch: Box::new(|work| work),
            },
        ),
    )
    .await
    .expect("cancel deadline")
    .expect("the owner admits cancellation")
}

// Hosted only: it ends with the first start of the joined owner on the imported
// project and a cancellation there.
#[tokio::test]
async fn source_pids_and_workspace_paths_are_never_acted_on() {
    let temp = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let private = temp.path().canonicalize().unwrap();
    let root = private.as_path();
    let source = root.join("source");
    fs::create_dir(root.join("home")).unwrap();
    // Outside the project directory.
    let outside = root.join("canary");
    write(&outside.join("keep.txt"), "not the project's");
    write(&outside.join("nested/keep.txt"), "not the project's either");
    let outside_path = outside.to_str().unwrap();
    let mut canary = Canary::start();
    let pid = canary.child.id();

    put_task(root, "matched", TaskStatus::InProgress, Some(&outside));
    // Still open after the import, with an old run that names the canary too.
    put_task(root, "queued", TaskStatus::Todo, Some(&outside));
    put_agent(root, "agent", Some("matched"));
    put_run(
        root,
        "run_matched",
        "matched",
        "agent",
        "running",
        pid,
        outside_path,
    );
    put_run(
        root,
        "run_queued",
        "queued",
        "agent",
        "failed",
        pid,
        outside_path,
    );
    put(
        root,
        "state.json",
        &json!({"running": {"matched": running("matched", "run_matched", "agent", pid)}}),
    );
    put(root, "config.yml", &json!({"project":{"name":"synthetic"}}));

    let untouched = inventory(&outside);
    let project_before = inventory(&source);

    // The recorded pid is found alive: without the owner's statement, no import.
    let refused = run(root, &[], 2);
    assert!(
        refused["preflight"]["refusals"]["listed"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["rule"] == "in_flight_live"),
        "{refused}"
    );
    assert_eq!(inventory(&source), project_before);
    canary.assert_alive("refused-import");

    let report = run(root, &["--assume-stopped", "run_matched", "--yes"], 0);
    assert_eq!(report["unfinished"], false, "{report}");
    canary.assert_alive("import");
    assert_eq!(inventory(&outside), untouched, "after the import");
    assert_only_the_pointer_was_added(&project_before, &source);

    // First start of the joined owner on the imported database, then cancel.
    let project = paths::default_name(&source).unwrap();
    let lock = DataDir::acquire_existing(
        &root.join("data").join(&project),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "import authority test".into(),
        },
    )
    .unwrap();
    let caller = Caller {
        project,
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    let image = root.join("held-image");
    fs::copy(env!("CARGO_BIN_EXE_orch"), &image).unwrap();
    fs::set_permissions(&image, fs::Permissions::from_mode(0o500)).unwrap();
    let runtime = tokio::time::timeout(
        DEADLINE,
        NativeRuntime::build(
            source,
            Arc::new(lock),
            caller.clone(),
            image,
            EnvSnapshot {
                base: vec![
                    ("HOME".into(), root.join("home").into_os_string()),
                    ("TMPDIR".into(), root.as_os_str().into()),
                    ("PATH".into(), root.as_os_str().into()),
                ],
                forced: vec![],
            },
            EngineSeams {
                global_config_path: Some(root.join("global.yml")),
                ..EngineSeams::default()
            },
        ),
    )
    .await
    .expect("native startup deadline")
    .expect("native startup accepts the imported project");
    canary.assert_alive("first-start");

    // The import closed the in-flight task; the open one takes the real cancel.
    let closed = cancel(&runtime, &caller, "matched").await;
    let open = cancel(&runtime, &caller, "queued").await;
    let mut stop = runtime.stop();
    tokio::time::timeout(DEADLINE, stop.wait())
        .await
        .expect("native stop deadline")
        .as_ref()
        .expect("stop the native owner");

    assert!(
        matches!(closed, TaskCancelled::NotCancellable(TaskStatus::Cancelled)),
        "{closed:?}"
    );
    assert!(
        matches!(&open, TaskCancelled::Applied(reply) if reply == "cancelled"),
        "{open:?}"
    );
    // Neither start nor cancel made the recorded pid something to stop.
    assert_eq!(
        authority_rows(root),
        json!({"tasks":2,"runs":2,"leases":0,"intents":0})
    );
    canary.assert_alive("cancel-and-stop");
    assert_eq!(inventory(&outside), untouched, "after start and cancel");
}
