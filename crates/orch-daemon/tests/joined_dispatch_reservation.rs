//! Support for the future hosted #157 joined test. This file only seeds and
//! observes the stores. The two tests exercise the fixture and its oracle.
#![cfg(target_os = "linux")]

use std::fs;
use std::io::ErrorKind;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Arc;

use orch_core::store::intents::{Intent, IntentPayload};
use orch_core::store::leases::Lease;
use orch_core::store::request_keys::{KeyCheck, RequestScope};
use orch_core::store::retries::Retry;
use orch_core::store::{
    Caller, Entity, Filter, Lane, PageRequest, Principal, Record, Storage, StorageExt,
};
use orch_domain::{AgentStatus, RunStatus, TaskStatus};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_infra::storage::v2::FileStorage;
use serde_json::json;

pub const TASK: &str = "tsk_retryprobe";
pub const AGENT: &str = "agt_retryprobe";
pub const DUE: i64 = 1_767_225_600_010;
const PRIOR_RUN: &str = "run_prior";
const CANARY: &str = "tsk_retrycanary";
const STARTED: &[u8] = b"started\n";
const STAMP: &str = "2026-01-01T00:00:00.000Z";

pub fn caller() -> Caller {
    Caller {
        project: "reservation-fixture".into(),
        principal: Principal::Owner {
            identity: "fixture-owner".into(),
        },
    }
}

/// Owns a fresh project and data root. Drop runtime and store handles first.
pub struct Project {
    pub project_root: PathBuf,
    pub data_root: PathBuf,
    pub home: PathBuf,
    pub agent_program: PathBuf,
    marker: PathBuf,
    _root: tempfile::TempDir,
}

impl Project {
    pub fn fresh() -> Self {
        Self::with_agent(b"#!/bin/sh\nset -eu\nprintf 'started\\n' >> \"$0.starts\"\n")
    }

    /// For the backoff scenario only. The next release in this project succeeds.
    pub fn fresh_failing_once() -> Self {
        Self::with_agent(
            br#"#!/bin/sh
set -eu
if [ ! -e "$0.starts" ]; then
    printf 'started\n' >> "$0.starts"
    printf 'invented agent failure\n' >&2
    exit 42
fi
printf 'started\n' >> "$0.starts"
"#,
        )
    }

    fn with_agent(program: &[u8]) -> Self {
        let root = tempfile::tempdir().expect("create a private #157 root");
        let project_root = root.path().join("project");
        let data_root = root.path().join("data");
        let home = root.path().join("home");
        fs::create_dir_all(project_root.join(".orchestry"))
            .expect("create invented project marker");
        fs::create_dir(&home).expect("create fixture home");
        let agent_program = project_root.join("fake-agent");
        let marker = project_root.join("fake-agent.starts");

        // Only shell builtins, even with an empty PATH. One appended line
        // witnesses each release into the agent. Never start from this fixture.
        fs::write(&agent_program, program).expect("write synthetic agent program");
        fs::set_permissions(&agent_program, fs::Permissions::from_mode(0o700))
            .expect("make the synthetic program executable");

        Self {
            project_root,
            data_root,
            home,
            agent_program,
            marker,
            _root: root,
        }
    }

    pub fn lock_data(&self) -> Arc<DataDir> {
        Arc::new(
            DataDir::acquire(
                &self.data_root,
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: STAMP.into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            )
            .expect("lock the fresh fixture data directory"),
        )
    }

    fn command(&self) -> String {
        let path = self
            .agent_program
            .to_str()
            .expect("UTF-8 fixture program path");
        format!("exec '{}'", path.replace('\'', "'\\''"))
    }

    pub fn starts(&self) -> usize {
        match fs::read(&self.marker) {
            Ok(bytes) => {
                let (lines, remainder) = bytes.as_chunks::<{ STARTED.len() }>();
                assert!(
                    lines.iter().all(|line| line.as_slice() == STARTED),
                    "invalid agent witness"
                );
                assert!(remainder.is_empty(), "partial agent witness");
                lines.len()
            }
            Err(err) if err.kind() == ErrorKind::NotFound => 0,
            Err(err) => panic!("read fake-agent witness: {err}"),
        }
    }
}

pub struct Seed {
    pub status: TaskStatus,
    pub attempts: u32,
    pub deadline: Option<i64>,
    pub awaiting_approval: bool,
}

impl Seed {
    pub const RETRYING: Self = Self {
        status: TaskStatus::Retrying,
        attempts: 2,
        deadline: Some(DUE),
        awaiting_approval: false,
    };
}

pub async fn seed(store: &dyn Storage, project: &Project, input: Seed) {
    let command = project.command();
    store
        .transaction(caller(), Lane::Entities, move |unit| {
            let labels = if input.awaiting_approval {
                vec!["awaiting-approval"]
            } else {
                vec![]
            };
            let task = serde_json::from_value(json!({
                "id": TASK, "title": "Invented retry task", "description": "",
                "status": input.status, "priority": 2, "labels": labels,
                "attempts": input.attempts, "max_attempts": 3, "workspace_mode": "shared",
                "created_at": STAMP, "updated_at": STAMP
            }))
            .expect("valid retry task");
            let canary = serde_json::from_value(json!({
                "id": CANARY, "title": "Invented unselectable canary", "description": "",
                "status": "retrying", "priority": 2, "labels": ["awaiting-approval"],
                "attempts": 1, "max_attempts": 3, "workspace_mode": "shared",
                "created_at": STAMP, "updated_at": STAMP
            }))
            .expect("valid canary task");
            let agent = serde_json::from_value(json!({
                "id": AGENT, "name": "Fixture agent", "adapter": "shell", "status": "idle",
                "autonomous": true, "config": {"command": command},
                "stats": {"tasks_completed": 0, "tasks_failed": 0, "total_runs": 0,
                          "total_runtime_ms": 0}
            }))
            .expect("valid fake agent row");
            unit.create(Entity::Task(Box::new(task)))?;
            unit.create(Entity::Task(Box::new(canary)))?;
            unit.create(Entity::Agent(Box::new(agent)))?;

            let old = serde_json::from_value(json!({
                "id": PRIOR_RUN, "task_id": TASK, "agent_id": AGENT,
                "attempt": input.attempts, "status": "failed", "started_at": STAMP,
                "finished_at": STAMP, "workspace_path": "", "prompt": "",
                "error": "invented prior failure"
            }))
            .expect("valid historical run");
            unit.create(Entity::Run(Box::new(old)))?;
            if let Some(due_at) = input.deadline {
                unit.put_retry(&Retry {
                    task: TASK.into(),
                    attempt: 17,
                    due_at,
                    error: "invented prior failure".into(),
                })?;
            }
            unit.put_retry(&Retry {
                task: CANARY.into(),
                attempt: 2,
                due_at: DUE + 1000,
                error: "invented unrelated failure".into(),
            })?;
            Ok(())
        })
        .await
        .expect("commit invented reservation rows");
}

#[derive(Debug, PartialEq, Eq)]
pub struct Rows {
    pub tasks: Vec<Record>,
    pub agents: Vec<Record>,
    pub runs: Vec<Record>,
    pub retries: Vec<Retry>,
    pub leases: Vec<Lease>,
    // The project begins empty, so the first issued intent is 1. Read the
    // durable row by id too, since pending-only reads lose it after completion.
    pub first_intent: Option<Intent>,
    pub next_intent: Option<Intent>,
    pub pending_intents: Vec<Intent>,
}

pub async fn snapshot(store: &dyn Storage) -> Rows {
    let view = store
        .read(caller())
        .await
        .expect("read committed fixture snapshot");
    let mut pages = Vec::new();
    for filter in [
        Filter::Tasks {
            status: None,
            goal: None,
        },
        Filter::Agents,
        Filter::Runs {
            task: None,
            agent: None,
            finished_since: None,
        },
    ] {
        let page = view
            .list(&filter, &PageRequest::default())
            .await
            .expect("read fixture rows");
        assert!(
            page.next_cursor.is_none(),
            "fixture exceeded one entity page"
        );
        pages.push(page.items);
    }
    let [tasks, agents, runs] = pages.try_into().expect("three entity pages");
    let retry_page = view
        .read_retries(None, 100)
        .await
        .expect("read fixture retries");
    assert!(retry_page.next.is_none(), "fixture exceeded one retry page");
    let pending_intents = view
        .read_pending_intents(0, 100)
        .await
        .expect("read pending intents");
    assert!(
        pending_intents.len() < 100,
        "fixture reached the pending intent bound"
    );
    Rows {
        tasks,
        agents,
        runs,
        retries: retry_page.rows,
        leases: view.read_leases().await.expect("read fixture leases"),
        first_intent: view.read_intent(1).await.expect("read first intent"),
        next_intent: view.read_intent(2).await.expect("read next intent"),
        pending_intents,
    }
}

/// Observe a receipt after the joined harness has parked mutating work. Pass
/// the actual handler's caller and request hash. This transaction adds no row.
pub async fn receipt(
    store: &dyn Storage,
    request_caller: Caller,
    key: &str,
    hash: String,
    at: i64,
) -> KeyCheck {
    let scope = RequestScope::of(&request_caller, key).expect("valid fixture request scope");
    store
        .transaction(request_caller, Lane::Entities, move |unit| {
            unit.check_request_key(&scope, "run.start", &hash, at)
        })
        .await
        .expect("read the committed fixture receipt")
}

impl Rows {
    fn task(&self) -> &orch_domain::Task {
        self.tasks
            .iter()
            .find_map(|row| match &row.entity {
                Entity::Task(task) if task.id == TASK => Some(task.as_ref()),
                _ => None,
            })
            .expect("selected task is present")
    }

    pub fn assert_refused(&self, before: &Self, project: &Project) {
        assert_eq!(self, before, "refusal changed reservation state");
        assert_eq!(project.starts(), 0, "refusal released an agent");
    }

    pub fn assert_prepared(&self, before: &Self, project: &Project, at: i64) -> String {
        let task = self.task();
        assert_eq!(task.status, TaskStatus::InProgress);
        assert_eq!(task.assignee.as_deref(), Some(AGENT));
        assert_eq!(task.attempts, before.task().attempts + 1);
        assert_eq!(task.max_attempts, before.task().max_attempts);
        let [agent] = self.agents.as_slice() else {
            panic!("expected one agent row")
        };
        let Entity::Agent(agent) = &agent.entity else {
            panic!("expected agent entity")
        };
        assert_eq!(agent.status, AgentStatus::Running);
        assert_eq!(agent.current_task.as_deref(), Some(TASK));
        assert_eq!(self.runs.len(), before.runs.len() + 1);
        assert!(before.runs.iter().all(|row| self.runs.contains(row)));
        let row = self
            .runs
            .iter()
            .find(|row| row.entity.id() != PRIOR_RUN)
            .expect("new run row");
        let Entity::Run(run) = &row.entity else {
            panic!("expected run entity")
        };
        assert_eq!(run.status, RunStatus::Preparing);
        assert_eq!(run.attempt, task.attempts);
        assert_eq!(run.task_id, TASK);
        assert_eq!(run.agent_id, AGENT);
        assert_eq!((run.pid, run.process_start.as_ref()), (None, None));
        let [lease] = self.leases.as_slice() else {
            panic!("expected one active lease")
        };
        assert_eq!(lease.task, TASK);
        assert_eq!(lease.agent, AGENT);
        assert_eq!(lease.run, run.id);
        assert!(!lease.lineage.is_empty());
        assert_eq!(lease.epoch, 1);
        assert_eq!(lease.expires_at, at + orch_core::store::leases::LEASE_MS);
        let intent = self
            .first_intent
            .as_ref()
            .expect("stored process-start intent");
        assert_eq!(
            intent.payload,
            IntentPayload::ProcessStart {
                run: run.id.clone()
            }
        );
        assert_eq!(intent.created_at, at);
        assert_eq!(intent.done_at, None);
        assert_eq!(
            self.pending_intents.as_slice(),
            std::slice::from_ref(intent)
        );
        assert!(self.next_intent.is_none(), "issued another intent");
        self.assert_canary_only(before);
        assert_eq!(project.starts(), 0, "agent ran during the preparing cut");
        run.id.clone()
    }

    pub fn assert_exhausted(&self, before: &Self, project: &Project) {
        assert_eq!(self.task().status, TaskStatus::Failed);
        assert_eq!(self.task().attempts, before.task().attempts);
        assert_eq!(self.agents, before.agents);
        assert_eq!(self.runs, before.runs);
        assert_eq!(self.leases, before.leases);
        assert_eq!(self.first_intent, before.first_intent);
        assert_eq!(self.next_intent, before.next_intent);
        assert_eq!(self.pending_intents, before.pending_intents);
        self.assert_canary_only(before);
        assert_eq!(project.starts(), 0, "exhaustion released an agent");
    }

    pub fn assert_replay(&self, settled: &Self, project: &Project, first: &str, replay: &str) {
        assert_eq!(
            replay, first,
            "replay did not return the first run identity"
        );
        assert_eq!(self, settled, "replay changed committed reservation state");
        assert_eq!(
            project.starts(),
            1,
            "replay did not preserve one agent release"
        );
    }

    fn assert_canary_only(&self, before: &Self) {
        let canary = before
            .retries
            .iter()
            .find(|row| row.task == CANARY)
            .expect("seeded unrelated retry");
        assert_eq!(self.retries.as_slice(), std::slice::from_ref(canary));
        let canary_task = before
            .tasks
            .iter()
            .find(|row| row.entity.id() == CANARY)
            .expect("seeded unrelated task");
        assert!(
            self.tasks.contains(canary_task),
            "changed the unrelated task"
        );
    }
}

async fn refusal_oracle_detects_retry_deletion(store: &dyn Storage, fixture: &Project) {
    seed(store, fixture, Seed::RETRYING).await;
    let before = snapshot(store).await;
    assert_eq!(before.task().attempts, 2);
    assert_eq!(before.retries.len(), 2);
    assert_eq!(before.retries[0].attempt, 17);
    assert_eq!(before.retries[0].due_at, DUE);
    assert_eq!(before.runs.len(), 1);
    assert!(before.leases.is_empty());
    assert!(before.first_intent.is_none());
    assert!(before.next_intent.is_none());
    assert!(before.pending_intents.is_empty());
    snapshot(store).await.assert_refused(&before, fixture);

    // Deliberate unwanted storage change. Same comparator as assert_refused.
    assert!(
        store
            .transaction(caller(), Lane::Entities, |unit| unit.delete_retry(TASK))
            .await
            .expect("commit the storage-only negative control")
    );
    let after = snapshot(store).await;
    assert_ne!(after, before, "refusal oracle missed a consumed retry");
    after.assert_canary_only(&before);
    assert_eq!(fixture.starts(), 0, "storage control released an agent");
}

#[tokio::test]
async fn fixture_refusal_oracle_detects_deleted_retry_on_file() {
    let fixture = Project::fresh();
    let data = fixture.lock_data();
    let store = FileStorage::native(&data).expect("open native file reference");
    refusal_oracle_detects_retry_deletion(&store, &fixture).await;
}

#[tokio::test]
async fn fixture_refusal_oracle_detects_deleted_retry_on_sqlite() {
    let fixture = Project::fresh();
    let store = SqliteStorage::open(fixture.lock_data(), StorageOptions::default())
        .expect("open SQLite fixture");
    refusal_oracle_detects_retry_deletion(&store, &fixture).await;
    store.close().await.expect("close fixture SQLite writer");
}
