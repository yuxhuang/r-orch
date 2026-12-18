//! Shared by the inactive protocol-3 tests (plan T17): the port's file reference storage
//! over a temporary directory, principals, a storage that counts how often it is touched,
//! frames, and local copies of the core entity factories (the daemon's tests take no
//! `orch-core/test-support` dependency).
#![allow(dead_code, reason = "each test binary uses some of these")]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use orch_core::store::{
    Caller, CommitEvidence, Entity, EntityKind, Lane, Principal, ReadSnapshot,
    Result as StoreResult, Storage, StorageExt, WriteWork,
};
use orch_domain::{
    Agent, AgentConfig, AgentStats, AgentStatus, ApprovalPolicy, Run, RunStatus, Task, TaskStatus,
};
use orch_infra::storage::v2::FileStorage;
use orch_proto::error::ErrorBody;
use orch_proto::v3::request::RequestFrame3;

pub const KEY: &str = "0123456789abcdefABCDEF_-";
pub const OTHER_KEY: &str = "ZZZZ-other-key-0123456789";
pub const T0: i64 = 1_800_000_000_000;

pub fn owner(identity: &str, project: &str) -> Caller {
    Caller {
        principal: Principal::Owner {
            identity: identity.into(),
        },
        project: project.into(),
    }
}

pub fn task_principal(identity: &str, project: &str, run: &str, epoch: u64) -> Caller {
    Caller {
        principal: Principal::Task {
            identity: identity.into(),
            task: "tsk_1".into(),
            run: run.into(),
            lineage: "lin".into(),
            epoch,
        },
        project: project.into(),
    }
}

pub fn frame(req: &str) -> RequestFrame3 {
    RequestFrame3::parse(&format!(r#"{{"id":7,"req":{req}}}"#)).expect("a valid frame")
}

pub fn keyed(key: &str, req: &str) -> RequestFrame3 {
    RequestFrame3::parse(&format!(r#"{{"id":7,"key":"{key}","req":{req}}}"#))
        .expect("a valid frame")
}

pub fn assign(id: &str, agent: &str) -> String {
    format!(r#"{{"op":"task.assign","args":{{"id":"{id}","agent_id":"{agent}"}}}}"#)
}

/// The timestamp the core factories hard-code.
const FACTORY_TIMESTAMP: &str = "2025-01-01T00:00:00.000Z";

/// Field for field the same value as `orch_core::test_support::make_task`.
pub fn make_task() -> Task {
    Task {
        id: "tsk_test1".into(),
        title: "Test task".into(),
        description: "desc".into(),
        status: TaskStatus::Todo,
        priority: 3,
        assignee: None,
        labels: Vec::new(),
        depends_on: Vec::new(),
        created_at: FACTORY_TIMESTAMP.into(),
        updated_at: FACTORY_TIMESTAMP.into(),
        attempts: 0,
        max_attempts: 3,
        workspace_mode: None,
        workspace: None,
        proof: None,
        review_criteria: None,
        review_results: None,
        scope: None,
        feedback: None,
        goal_id: None,
        attachments: None,
    }
}

/// Field for field the same value as `orch_core::test_support::make_agent`.
pub fn make_agent() -> Agent {
    Agent {
        id: "agt_test1".into(),
        name: "TestAgent".into(),
        adapter: "shell".into(),
        role: None,
        config: AgentConfig {
            command: None,
            model: None,
            effort: None,
            approval_policy: Some(ApprovalPolicy::Auto),
            max_turns: Some(50),
            timeout_ms: Some(3_600_000),
            stall_timeout_ms: Some(300_000),
            env: None,
            system_prompt: None,
            workspace_mode: None,
            skills: None,
            prompt_mode: None,
            role_summary: None,
        },
        status: AgentStatus::Idle,
        current_task: None,
        autonomous: None,
        stats: AgentStats {
            tasks_completed: 0,
            tasks_failed: 0,
            total_runs: 0,
            total_runtime_ms: 0,
            tokens_used: None,
        },
        last_error: None,
        capabilities: Vec::new(),
        remote: None,
    }
}

/// Field for field the same value as `orch_core::test_support::make_run`.
pub fn make_run() -> Run {
    Run {
        id: "run_test1".into(),
        task_id: "tsk_test1".into(),
        agent_id: "agt_test1".into(),
        attempt: 1,
        status: RunStatus::Preparing,
        started_at: FACTORY_TIMESTAMP.into(),
        finished_at: None,
        workspace_path: "/tmp/ws".into(),
        prompt: "do stuff".into(),
        pid: None,
        process_start: None,
        error: None,
        error_kind: None,
        tokens: None,
    }
}

pub fn task(id: &str) -> Task {
    Task {
        id: id.into(),
        ..make_task()
    }
}

pub async fn create_task(storage: &(impl Storage + ?Sized), caller: &Caller, id: &str) {
    let entity = Entity::Task(Box::new(task(id)));
    storage
        .transaction(caller.clone(), Lane::Entities, move |unit| {
            unit.create(entity).map(|_| ())
        })
        .await
        .expect("create");
}

pub async fn task_ids(storage: &(impl Storage + ?Sized), caller: &Caller) -> Vec<String> {
    let snapshot = storage.read(caller.clone()).await.expect("read");
    let page = snapshot
        .list(
            &orch_core::store::Filter::Tasks {
                status: None,
                goal: None,
            },
            &orch_core::store::PageRequest {
                limit: 1000,
                sort: orch_core::store::Sort::Id,
                ..Default::default()
            },
        )
        .await
        .expect("list");
    page.items
        .iter()
        .map(|r| r.entity.id().to_owned())
        .collect()
}

pub async fn revision_of(
    storage: &(impl Storage + ?Sized),
    caller: &Caller,
    id: &str,
) -> Option<u64> {
    let snapshot = storage.read(caller.clone()).await.expect("read");
    snapshot
        .get(EntityKind::Task, id)
        .await
        .expect("get")
        .map(|r| r.revision.get())
}

pub fn allow(_: &Caller) -> Result<(), ErrorBody> {
    Ok(())
}

/// A storage that says how often it was entered. The file reference keeps its state in a
/// temporary directory that lives as long as the storage.
pub struct Counting {
    pub inner: FileStorage,
    _root: tempfile::TempDir,
    pub reads: AtomicUsize,
    pub writes: AtomicUsize,
}

impl Counting {
    pub fn new() -> Arc<Self> {
        let root = tempfile::tempdir().expect("a temporary directory");
        Arc::new(Self {
            inner: FileStorage::new(root.path()),
            _root: root,
            reads: AtomicUsize::new(0),
            writes: AtomicUsize::new(0),
        })
    }

    pub fn touches(&self) -> usize {
        self.reads.load(Ordering::SeqCst) + self.writes.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Storage for Counting {
    async fn read(&self, caller: Caller) -> StoreResult<Box<dyn ReadSnapshot>> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.inner.read(caller).await
    }
    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> StoreResult<()> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        self.inner.write(caller, lane, work).await
    }
    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> StoreResult<()> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}
