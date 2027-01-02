//! Task creation, decisions, retry, deletion and cancellation through the joined
//! owner, against invented SQLite rows. Nothing here gives out work, starts a
//! process or signals one.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use orch_core::ids::IdGenerator;
use orch_core::store::leases::{ClaimOutcome, Lease, NewLease};
use orch_core::store::request_keys::{KeyCheck, RequestScope};
use orch_core::store::retries::Retry;
use orch_core::store::{
    self, Caller, Entity, EntityKind, Filter, Lane, PageRequest, Principal, Storage, StorageExt,
    StoreError, UnitOfWork, WriteWork,
};
use orch_domain::{Agent, RemoteConfig, RemoteStatus, Task, TaskStatus};
use orch_engine::NativeReadError;
use orch_engine::container::NativeRuntime;
use orch_engine::disk_floor::FilesystemSpace;
use orch_infra::data_dir::DataDir;
use orch_infra::ids::NanoIdGenerator;
use orch_infra::sqlite::test_support::{self, CommitFault};
use orch_infra::sqlite::{
    ConnectionRole, SqliteStorage, StorageOptions, Synchronous, WriteAttempt, open_connection,
};
use orch_infra::storage::{Paths, remote::FileRemoteStore};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::ops::Request;
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::revision::Versioned;
use serde_json::{Value, json};

use super::super::{ServedProject, holder, start, stop_and_reopen, within};
use super::goal::unexpected_writer;
use super::{NOW, OTHER, open_storage, owner};
use crate::ops::OpContext;
use crate::ops::authorization::joined_changes::AdmittedChange;
use crate::ops::authorization::session::{Authenticated, Served};
use crate::ops::authorization::tests::{session, worker};
use crate::ops::protocol3::{Executed, execute_change, request_hash};
use crate::ops::task_changes::{EditError, LocalTaskChange, LocalTaskCreate};

const SEEDED: &str = "2025-12-01T00:00:00.000Z";
/// Above the largest process id Linux hands out, so it can name no process.
const NO_PROCESS: u32 = 4_194_305;
const ROOMY: FilesystemSpace = FilesystemSpace {
    available_bytes: 1 << 40,
    total_bytes: 1 << 40,
};
const FULL: FilesystemSpace = FilesystemSpace {
    available_bytes: 0,
    total_bytes: 1 << 40,
};

fn request(op: &str, key: &str, args: Value) -> RequestFrame3 {
    // A key holds no dot, and operation names do.
    let key = format!("joined-task-fixture-{key}").replace('.', "-");
    RequestFrame3::parse(
        &json!({"id": 7, "key": key, "req": {
            "op": op, "args": args
        }})
        .to_string(),
    )
    .expect("the task request decodes")
}

fn unkeyed(op: &str, args: Value) -> RequestFrame3 {
    RequestFrame3::parse(&json!({"id": 7, "req": {"op": op, "args": args}}).to_string())
        .expect("the task request decodes")
}

/// A stored task, with `extra` laid over the plain fields.
fn task_entity(id: &str, status: &str, extra: Value) -> Entity {
    let mut row = json!({
        "id": id, "title": "Seeded task", "description": "", "status": status, "priority": 2,
        "labels": [], "created_at": SEEDED, "updated_at": SEEDED, "attempts": 0,
        "max_attempts": 3
    });
    if let Value::Object(extra) = extra {
        for (key, value) in extra {
            row[key.as_str()] = value;
        }
    }
    Entity::Task(Box::new(
        serde_json::from_value(row).expect("the synthetic task is valid"),
    ))
}

pub(super) fn task_row(id: &str, status: &str) -> Entity {
    task_entity(id, status, json!({}))
}

pub(super) fn agent_row(id: &str, current_task: Option<&str>) -> Entity {
    let mut row = json!({
        "id": id, "name": format!("name of {id}"), "status": "idle", "adapter": "shell",
        "config": {},
        "stats": {"tasks_completed": 0, "tasks_failed": 0, "total_runs": 0, "total_runtime_ms": 0}
    });
    if let Some(task) = current_task {
        row["status"] = json!("running");
        row["current_task"] = json!(task);
    }
    Entity::Agent(Box::new(
        serde_json::from_value(row).expect("the synthetic agent is valid"),
    ))
}

pub(super) fn run_row(id: &str, task: &str, agent: &str, status: &str, pid: Option<u32>) -> Entity {
    let mut row = json!({
        "id": id, "task_id": task, "agent_id": agent, "attempt": 1, "status": status,
        "started_at": SEEDED, "workspace_path": "invented-workspace", "prompt": "Invented prompt"
    });
    if let Some(pid) = pid {
        row["pid"] = json!(pid);
    }
    Entity::Run(Box::new(
        serde_json::from_value(row).expect("the synthetic run is valid"),
    ))
}

fn config_row(key: &str, value: &str) -> Entity {
    Entity::Config(orch_core::store::ConfigEntry {
        key: key.into(),
        value: value.into(),
    })
}

pub(super) fn claim(
    unit: &mut dyn UnitOfWork,
    task: &str,
    agent: &str,
    run: &str,
    at: i64,
) -> store::Result<Lease> {
    let new = NewLease {
        task: task.into(),
        agent: agent.into(),
        run: run.into(),
    };
    let ClaimOutcome::Granted(lease) = unit.claim_lease(&new, at)? else {
        panic!("an invented run did not receive a lease");
    };
    Ok(lease)
}

fn decoded(result: &str) -> Versioned<Task> {
    serde_json::from_str(result).expect("the outcome is a versioned task")
}

fn refused<T: std::fmt::Debug>(reply: Result<T, ErrorBody>, code: ErrorCode) -> ErrorBody {
    let error = reply.expect_err("the change must be refused");
    assert_eq!(error.code, code, "{error:?}");
    assert_eq!(error.execution, Execution::NotExecuted, "{error:?}");
    error
}

/// The same invented storage failure, each time it is asked for.
fn backend() -> StoreError {
    StoreError::Backend(orch_core::Error::other("synthetic storage failure"))
}

fn count(data: &Path, sql: &str, project: &str) -> i64 {
    let directory = DataDir::acquire(data, &holder()).expect("the stopped fixture is free");
    let connection = open_connection(&directory, ConnectionRole::Reader, Synchronous::Normal)
        .expect("the fixture database opens for counting");
    connection
        .query_row(sql, [project], |row| row.get(0))
        .expect("the rows are counted")
}

/// Every run, lease and intent row of `project`, finished ones included.
fn assert_work(data: &Path, project: &str, runs: i64, leases: i64, intents: i64) {
    for (table, sql, expected) in [
        (
            "runs",
            "SELECT COUNT(*) FROM runs WHERE project_id=?1",
            runs,
        ),
        (
            "leases",
            "SELECT COUNT(*) FROM leases WHERE project_id=?1",
            leases,
        ),
        (
            "intents",
            "SELECT COUNT(*) FROM intents WHERE project_id=?1",
            intents,
        ),
    ] {
        assert_eq!(count(data, sql, project), expected, "{table}");
    }
}

/// Ids handed out in the order written down.
struct Scripted(Mutex<VecDeque<String>>);

impl Scripted {
    fn new<'a>(ids: impl IntoIterator<Item = &'a str>) -> Arc<Self> {
        Arc::new(Self(Mutex::new(
            ids.into_iter().map(str::to_owned).collect(),
        )))
    }

    fn left(&self) -> usize {
        self.0.lock().expect("the scripted ids").len()
    }
}

impl IdGenerator for Scripted {
    fn generate(&self, prefix: &str) -> String {
        assert_eq!(prefix, "tsk");
        self.0
            .lock()
            .expect("the scripted ids")
            .pop_front()
            .expect("an id was scripted")
    }
}

struct Fixture {
    root: tempfile::TempDir,
    data: PathBuf,
    served: ServedProject,
    runtime: NativeRuntime,
    connection: OpContext,
    authenticated: Authenticated,
}

impl Fixture {
    async fn new(rows: Vec<Entity>) -> Self {
        let root = tempfile::tempdir().expect("an invented project");
        std::fs::create_dir(root.path().join(".orchestry")).expect("create the project marker");
        let served = ServedProject::from_root(root.path());
        let data = root.path().join("data");

        let storage = open_storage(&data);
        storage
            .transaction(owner(OTHER), Lane::Entities, |unit| {
                unit.create(task_row("tsk_shared", "todo"))?;
                Ok(())
            })
            .await
            .expect("seed the other project");
        storage
            .transaction(owner(&served.key), Lane::Entities, move |unit| {
                for row in rows {
                    unit.create(row)?;
                }
                Ok(())
            })
            .await
            .expect("seed the served project");
        storage.close().await.expect("close the seeding storage");
        drop(storage);
        let runtime = Box::pin(start(root.path(), &data, &served)).await;
        let connection = session(CallerKind::Cli, SessionMode::Normal);
        let authenticated = Authenticated {
            session_id: connection.session_id,
            caller: owner(&served.key),
            lease: None,
        };
        Self {
            root,
            data,
            served,
            runtime,
            connection,
            authenticated,
        }
    }

    fn admit(&self, request: &RequestFrame3) -> AdmittedChange {
        let facts = Served {
            project: &self.served.key,
            lease: None,
            now_ms: NOW,
        };
        AdmittedChange::admit(&facts, &self.connection, Some(&self.authenticated), request)
            .expect("the owner is admitted")
    }

    /// Admission of a task caller bound to `bound`, while the server holds
    /// `current` for it.
    fn admit_task(
        &self,
        request: &RequestFrame3,
        bound: &Lease,
        current: &Lease,
    ) -> Result<AdmittedChange, ErrorBody> {
        let facts = Served {
            project: &self.served.key,
            lease: Some(current),
            now_ms: NOW,
        };
        let authenticated = Authenticated {
            session_id: self.connection.session_id,
            caller: Caller {
                project: self.served.key.clone(),
                principal: Principal::Task {
                    identity: "task".into(),
                    task: bound.task.clone(),
                    run: bound.run.clone(),
                    lineage: bound.lineage.clone(),
                    epoch: bound.epoch,
                },
            },
            lease: Some(bound.clone()),
        };
        AdmittedChange::admit(&facts, &self.connection, Some(&authenticated), request)
    }

    async fn create(
        &self,
        admitted: AdmittedChange,
        ids: Arc<dyn IdGenerator>,
        space: FilesystemSpace,
    ) -> Result<Option<Executed>, ErrorBody> {
        Box::pin(admitted.run_local_task_create(
            ids,
            async move |_| Ok(space),
            |caller, work| self.runtime.write(caller, work),
        ))
        .await
    }

    async fn run(&self, request: &RequestFrame3) -> Result<Option<Executed>, ErrorBody> {
        match request.req.name() {
            "task.create" => {
                self.create(self.admit(request), Arc::new(NanoIdGenerator::new()), ROOMY)
                    .await
            }
            "task.cancel" => {
                Box::pin(
                    self.admit(request)
                        .run_task_cancel(|caller, cancel| self.runtime.cancel_task(caller, cancel)),
                )
                .await
            }
            _ => {
                Box::pin(
                    self.admit(request)
                        .run_local_task_edit(|caller, work| self.runtime.write(caller, work)),
                )
                .await
            }
        }
    }

    async fn applied(&self, request: &RequestFrame3) -> String {
        let outcome = self.run(request).await.expect("the task change settles");
        let Some(Executed::Applied(result)) = outcome else {
            panic!("the task change must apply: {outcome:?}");
        };
        result
    }

    async fn assert_replay(&self, request: &RequestFrame3, result: &str) {
        assert_eq!(
            self.run(request).await.expect("the same key replays"),
            Some(Executed::Replayed(Some(result.to_owned())))
        );
    }

    async fn write<F>(&self, work: F)
    where
        F: FnOnce(&mut dyn UnitOfWork) -> store::Result<()> + Send + 'static,
    {
        self.runtime
            .write(owner(&self.served.key), Box::new(work))
            .await
            .expect("the seeding write is admitted")
            .result
            .expect("the seeding write commits");
    }

    /// A running task, its agent, its run and its lease, written after the
    /// owner started so that no recovery holds them.
    async fn run_task(
        &self,
        task: &'static str,
        agent: &'static str,
        run: &'static str,
        status: &'static str,
        pid: Option<u32>,
    ) -> Lease {
        let (sent, lease) = std::sync::mpsc::channel();
        self.write(move |unit| {
            unit.create(task_row(task, "in_progress"))?;
            unit.create(agent_row(agent, Some(task)))?;
            unit.create(run_row(run, task, agent, status, pid))?;
            sent.send(claim(unit, task, agent, run, NOW)?)
                .expect("the test awaits the lease");
            Ok(())
        })
        .await;
        lease.try_recv().expect("the lease was granted")
    }

    async fn stored(&self, kind: EntityKind, id: &str) -> Option<(Entity, u64)> {
        let id = id.to_owned();
        self.runtime
            .read(owner(&self.served.key), move |snapshot| {
                Box::pin(async move {
                    snapshot
                        .get(kind, &id)
                        .await
                        .expect("the row is readable")
                        .map(|row| (row.entity, row.revision.get()))
                })
            })
            .await
            .expect("the joined read settles")
    }

    async fn task(&self, id: &str) -> Option<(Task, u64)> {
        self.stored(EntityKind::Task, id)
            .await
            .map(|(entity, revision)| {
                let Entity::Task(task) = entity else {
                    panic!("the row is a task");
                };
                (*task, revision)
            })
    }

    async fn task_count(&self) -> usize {
        self.runtime
            .read(owner(&self.served.key), |snapshot| {
                Box::pin(async move {
                    snapshot
                        .list(
                            &Filter::Tasks {
                                status: None,
                                goal: None,
                            },
                            &PageRequest::default(),
                        )
                        .await
                        .expect("the tasks are readable")
                        .items
                        .len()
                })
            })
            .await
            .expect("the joined read settles")
    }

    /// Stop, reopen and check that the other project is as it was seeded.
    async fn finish(self) -> (tempfile::TempDir, PathBuf, String) {
        Box::pin(stop_and_reopen(self.runtime, &self.data)).await;
        let storage = open_storage(&self.data);
        let view = storage
            .read(owner(OTHER))
            .await
            .expect("open the other project");
        let row = view
            .get(EntityKind::Task, "tsk_shared")
            .await
            .expect("read the other project")
            .expect("the other project's row exists");
        assert_eq!(row.revision.get(), 1);
        assert_eq!(row.entity, task_row("tsk_shared", "todo"));
        drop(view);
        storage.close().await.expect("close the reopened fixture");
        drop(storage);
        assert_work(&self.data, OTHER, 0, 0, 0);
        (self.root, self.data, self.served.key)
    }
}

async fn exercise_creation() {
    let fixture = Fixture::new(vec![
        config_row("defaults.task.priority", "3"),
        config_row("defaults.task.max_attempts", "7"),
        agent_row("agt_lead", None),
        task_row("tsk_first", "todo"),
    ])
    .await;
    // The file configuration disagrees with the stored settings.
    let decoy = Paths::new(fixture.root.path()).config_path();
    let decoy_bytes = "defaults:\n  task:\n    priority: 4\n    max_attempts: 9\n";
    std::fs::write(&decoy, decoy_bytes).expect("write the decoy configuration");

    let create = |key: &str, args| request("task.create", key, args);
    let first = create("create", json!({"title": "  Ship it "}));
    let before = fixture.task_count().await;
    let ids = || -> Arc<dyn IdGenerator> { Arc::new(NanoIdGenerator::new()) };
    let full = refused(
        fixture.create(fixture.admit(&first), ids(), FULL).await,
        ErrorCode::QuotaExceeded,
    );
    assert_eq!(full.message.as_str(), "free disk space is below the floor");
    assert_eq!(fixture.task_count().await, before);

    let result = fixture.applied(&first).await;
    let made = decoded(&result);
    assert_eq!(made.revision.get(), 1);
    assert!(made.entity.id.starts_with("tsk_"));
    assert_eq!(made.entity.title, "Ship it");
    assert_eq!(made.entity.description, "");
    assert_eq!(made.entity.status, TaskStatus::Todo);
    assert_eq!(made.entity.priority, 3);
    assert_eq!(made.entity.max_attempts, 7);
    assert_eq!(made.entity.attempts, 0);
    assert_eq!(made.entity.assignee, None);
    assert_eq!(
        fixture.task(&made.entity.id).await,
        Some((made.entity.clone(), 1))
    );
    fixture.assert_replay(&first, &result).await;
    // A stored key is answered even under the floor.
    assert_eq!(
        fixture
            .create(fixture.admit(&first), ids(), FULL)
            .await
            .expect("a replay"),
        Some(Executed::Replayed(Some(result.clone())))
    );
    refused(
        fixture
            .run(&create("create", json!({"title": "Another"})))
            .await,
        ErrorCode::Conflict,
    );

    for (key, args, message) in [
        ("blank", json!({"title": " \t"}), "Task title is required"),
        (
            "low",
            json!({"title": "t", "priority": 0}),
            "Priority must be an integer between 1 and 4",
        ),
        (
            "high",
            json!({"title": "t", "priority": 5}),
            "Priority must be an integer between 1 and 4",
        ),
        (
            "depends",
            json!({"title": "t", "depends_on": ["tsk_gone", "tsk_first", "tsk_lost"]}),
            "Unknown depends_on task ID(s): tsk_gone, tsk_lost",
        ),
    ] {
        let error = refused(
            fixture.run(&create(key, args)).await,
            ErrorCode::InvalidArguments,
        );
        assert_eq!(error.message.as_str(), message, "{key}");
    }
    let unknown = refused(
        fixture
            .run(&create("who", json!({"title": "t", "assignee": "nobody"})))
            .await,
        ErrorCode::InvalidArguments,
    );
    assert!(unknown.message.as_str().starts_with("Unknown agent: "));
    assert_eq!(fixture.task_count().await, before + 1);

    // A refusal stored no key. The assignee may be a name; an unknown goal is
    // accepted, as in 1.0.
    let full_args = json!({
        "title": "Full", "description": " body ", "priority": 1, "assignee": "name of agt_lead",
        "labels": ["one", "two"], "depends_on": ["tsk_first"], "max_attempts": 2,
        "scope": ["src/**"], "goal_id": "goal_unknown", "review_criteria": ["lint"]
    });
    let full = decoded(&fixture.applied(&create("blank", full_args)).await).entity;
    assert_eq!(full.description, "body");
    assert_eq!(full.priority, 1);
    assert_eq!(full.max_attempts, 2);
    assert_eq!(full.assignee.as_deref(), Some("agt_lead"));
    assert_eq!(full.labels, ["one", "two"]);
    assert_eq!(full.depends_on, ["tsk_first"]);
    assert_eq!(full.scope, Some(vec!["src/**".to_owned()]));
    assert_eq!(full.goal_id.as_deref(), Some("goal_unknown"));
    assert_eq!(full.created_at, full.updated_at);

    for (key, args) in [
        (
            "attached",
            json!({"title": "t", "attachments": [{"utf8": "/synthetic/file"}]}),
        ),
        ("peer", json!({"title": "t", "assignee": "builder@offline"})),
        ("exec", json!({"title": "t", "labels": ["exec:key"]})),
        ("mirror", json!({"title": "t", "labels": ["remote-ctl:x"]})),
    ] {
        assert_eq!(
            Box::pin(fixture.admit(&create(key, args)).run_local_task_create(
                ids(),
                async |_| panic!("a held request is not measured"),
                unexpected_writer,
            ))
            .await
            .expect("the private cut declines the request"),
            None,
            "{key}"
        );
    }
    let facts = Served {
        project: &fixture.served.key,
        lease: None,
        now_ms: NOW,
    };
    let as_worker = Authenticated {
        session_id: fixture.connection.session_id,
        caller: Caller {
            project: fixture.served.key.clone(),
            ..worker()
        },
        lease: None,
    };
    refused(
        AdmittedChange::admit(&facts, &fixture.connection, Some(&as_worker), &first).map(|_| ()),
        ErrorCode::NotPermitted,
    );
    assert_eq!(fixture.task_count().await, before + 2);
    assert_eq!(
        std::fs::read_to_string(&decoy).expect("read the decoy"),
        decoy_bytes
    );

    let (_root, data, project) = fixture.finish().await;
    assert_work(&data, &project, 0, 0, 0);
    assert_eq!(
        count(
            &data,
            "SELECT COUNT(*) FROM tasks WHERE project_id=?1 AND title='Ship it' \
             AND created_by_kind='owner' AND created_by_run_id IS NULL",
            &project,
        ),
        1
    );
}

#[test]
fn joined_task_creation_reads_stored_settings_and_is_keyed_and_measured() {
    within(exercise_creation);
}

async fn exercise_id_collisions() {
    let fixture = Fixture::new(vec![task_row("tsk_taken01", "todo")]).await;
    let first = request("task.create", "collide", json!({"title": "Crowded"}));
    let before = fixture.task_count().await;

    // Nine draws, every one taken, one of them only by case.
    let crowded =
        Scripted::new(std::iter::repeat_n("tsk_taken01", 8).chain(["tsk_TAKEN01", "tsk_unused1"]));
    refused(
        fixture
            .create(fixture.admit(&first), crowded.clone(), ROOMY)
            .await,
        ErrorCode::Conflict,
    );
    assert_eq!(crowded.left(), 1);
    assert_eq!(fixture.task_count().await, before);

    // The ninth draw is free, and the refused attempt stored no key.
    let lucky =
        Scripted::new(std::iter::repeat_n("tsk_taken01", 7).chain(["tsk_TAKEN01", "tsk_free001"]));
    let outcome = fixture
        .create(fixture.admit(&first), lucky.clone(), ROOMY)
        .await
        .expect("the ninth id is free");
    let Some(Executed::Applied(result)) = outcome else {
        panic!("the creation must apply: {outcome:?}");
    };
    assert_eq!(decoded(&result).entity.id, "tsk_free001");
    assert_eq!(lucky.left(), 0);
    assert_eq!(fixture.task_count().await, before + 1);

    fixture
        .write(|unit| {
            unit.create(config_row("defaults.task.priority", "not a number"))?;
            Ok(())
        })
        .await;
    let invalid = refused(
        fixture
            .run(&request("task.create", "setting", json!({"title": "t"})))
            .await,
        ErrorCode::General,
    );
    assert_eq!(
        invalid.message.as_str(),
        "the stored setting defaults.task.priority is not valid"
    );
    assert_eq!(fixture.task_count().await, before + 1);

    let (_root, data, project) = fixture.finish().await;
    assert_work(&data, &project, 0, 0, 0);
}

#[test]
fn joined_task_creation_draws_another_id_up_to_eight_times() {
    within(exercise_id_collisions);
}

async fn exercise_task_caller() {
    let fixture = Fixture::new(vec![]).await;
    let lease = fixture
        .run_task("tsk_lead", "agt_lead", "run_lead", "preparing", None)
        .await;
    let ids = || -> Arc<dyn IdGenerator> { Arc::new(NanoIdGenerator::new()) };
    let create = |key: &str| request("task.create", key, json!({"title": "From a run"}));

    let first = create("task-caller");
    let admitted = fixture
        .admit_task(&first, &lease, &lease)
        .expect("a current task caller may create");
    let outcome = fixture
        .create(admitted, ids(), ROOMY)
        .await
        .expect("the creation settles");
    let Some(Executed::Applied(result)) = outcome else {
        panic!("the creation must apply: {outcome:?}");
    };
    let made = decoded(&result).entity;

    // The decisions, deletion and cancellation are the owner's alone, refused
    // before any key lookup.
    for op in [
        "task.approve",
        "task.review_complete",
        "task.reject",
        "task.retry",
        "task.delete",
        "task.cancel",
    ] {
        let request = request(op, "task-refused", json!({"id": "tsk_lead"}));
        refused(
            fixture.admit_task(&request, &lease, &lease).map(|_| ()),
            ErrorCode::NotPermitted,
        );
    }

    // A session bound to an earlier epoch is refused at admission.
    let mut earlier = lease.clone();
    earlier.epoch += 1;
    refused(
        fixture
            .admit_task(&create("earlier"), &earlier, &lease)
            .map(|_| ()),
        ErrorCode::NotPermitted,
    );
    // A lease that ended after admission is refused by the unit.
    let stale = create("released");
    let admitted = fixture
        .admit_task(&stale, &lease, &lease)
        .expect("the server has not yet seen the release");
    let ended = lease.clone();
    fixture
        .write(move |unit| {
            unit.release_lease(&ended.task, &ended.lineage, ended.epoch)?;
            Ok(())
        })
        .await;
    let before = fixture.task_count().await;
    refused(
        fixture.create(admitted, ids(), ROOMY).await,
        ErrorCode::Conflict,
    );
    assert_eq!(fixture.task_count().await, before);

    let (_root, data, project) = fixture.finish().await;
    assert_work(&data, &project, 1, 0, 0);
    assert_eq!(
        count(
            &data,
            "SELECT COUNT(*) FROM tasks WHERE project_id=?1 AND created_by_kind='agent' \
             AND created_by_run_id='run_lead'",
            &project,
        ),
        1,
        "{}",
        made.id
    );
}

#[test]
fn joined_task_creation_by_a_run_is_attributed_and_fenced_by_its_lease() {
    within(exercise_task_caller);
}

async fn exercise_decisions() {
    let fixture = Fixture::new(vec![
        task_entity(
            "tsk_held",
            "todo",
            json!({"labels": ["first", "awaiting-approval", "last"]}),
        ),
        task_entity(
            "tsk_held_two",
            "todo",
            json!({"labels": ["awaiting-approval"]}),
        ),
        task_row("tsk_done", "done"),
        task_row("tsk_failed", "failed"),
        task_row("tsk_approve", "review"),
        task_row("tsk_complete", "review"),
        task_entity(
            "tsk_reject",
            "review",
            json!({"attempts": 2, "feedback": "older"}),
        ),
        task_entity(
            "tsk_reject_bare",
            "review",
            json!({"attempts": 2, "feedback": "older"}),
        ),
        task_entity(
            "tsk_retry",
            "cancelled",
            json!({"attempts": 3, "feedback": "kept"}),
        ),
    ])
    .await;
    let on = |op: &str, key: &str, id: &str| request(op, key, json!({"id": id}));

    // A held todo is released; its status and other labels stay.
    let release = on("task.approve", "release", "tsk_held");
    let result = fixture.applied(&release).await;
    let released = decoded(&result);
    assert_eq!(released.revision.get(), 2);
    assert_eq!(released.entity.status, TaskStatus::Todo);
    assert_eq!(released.entity.labels, ["first", "last"]);
    assert_ne!(released.entity.updated_at, SEEDED);
    fixture.assert_replay(&release, &result).await;
    refused(
        fixture
            .run(&on("task.approve", "release", "tsk_held_two"))
            .await,
        ErrorCode::Conflict,
    );

    // Anything else follows the transition table.
    for (op, key, id, from, to) in [
        ("task.approve", "plain", "tsk_held", "todo", "done"),
        ("task.approve", "done", "tsk_done", "done", "done"),
        ("task.approve", "failed", "tsk_failed", "failed", "done"),
        (
            "task.review_complete",
            "held",
            "tsk_held_two",
            "todo",
            "done",
        ),
        ("task.reject", "todo", "tsk_held", "todo", "todo"),
        ("task.retry", "todo", "tsk_held", "todo", "todo"),
        ("task.retry", "done", "tsk_done", "done", "todo"),
    ] {
        let error = refused(fixture.run(&on(op, key, id)).await, ErrorCode::Conflict);
        assert_eq!(
            error.message.as_str(),
            format!("Invalid transition for {id}: {from} → {to}"),
            "{op} {key}"
        );
    }

    for (op, id) in [
        ("task.approve", "tsk_approve"),
        ("task.review_complete", "tsk_complete"),
    ] {
        let done = decoded(&fixture.applied(&on(op, &format!("finish-{op}"), id)).await);
        assert_eq!(done.entity.status, TaskStatus::Done, "{op}");
        refused(
            fixture.run(&on("task.retry", op, id)).await,
            ErrorCode::Conflict,
        );
    }

    let rejected = fixture
        .applied(&request(
            "task.reject",
            "feedback",
            json!({"id": "tsk_reject", "feedback": "again", "expected_revision": 1}),
        ))
        .await;
    let rejected = decoded(&rejected);
    assert_eq!(rejected.revision.get(), 2);
    assert_eq!(rejected.entity.status, TaskStatus::Todo);
    assert_eq!(rejected.entity.attempts, 0);
    assert_eq!(rejected.entity.feedback.as_deref(), Some("again"));
    let bare = decoded(
        &fixture
            .applied(&on("task.reject", "bare", "tsk_reject_bare"))
            .await,
    );
    assert_eq!(bare.entity.feedback, None);
    assert_eq!(bare.entity.attempts, 0);

    refused(
        fixture
            .run(&request(
                "task.retry",
                "stale",
                json!({"id": "tsk_retry", "expected_revision": 2}),
            ))
            .await,
        ErrorCode::StaleRevision,
    );
    let retried = decoded(
        &fixture
            .applied(&on("task.retry", "cancelled", "tsk_retry"))
            .await,
    );
    assert_eq!(retried.entity.status, TaskStatus::Todo);
    assert_eq!(retried.entity.attempts, 0);
    assert_eq!(retried.entity.feedback.as_deref(), Some("kept"));
    let retried = decoded(
        &fixture
            .applied(&on("task.retry", "from-failed", "tsk_failed"))
            .await,
    );
    assert_eq!(retried.entity.status, TaskStatus::Todo);

    let absent = refused(
        fixture
            .run(&on("task.approve", "absent", "tsk_absent"))
            .await,
        ErrorCode::NotFound,
    );
    assert_eq!(absent.message.as_str(), "Task not found: tsk_absent");

    let (_root, data, project) = fixture.finish().await;
    assert_work(&data, &project, 0, 0, 0);
    assert_eq!(
        count(
            &data,
            "SELECT COUNT(*) FROM tasks WHERE project_id=?1 AND status='done' \
             AND id IN ('tsk_approve','tsk_complete') AND landing_state='skipped'",
            &project,
        ),
        2
    );
}

#[test]
fn joined_task_decisions_follow_the_stored_status() {
    within(exercise_decisions);
}

async fn exercise_deletion() {
    let fixture = Fixture::new(vec![
        task_row("tsk_retrying", "retrying"),
        task_row("tsk_running", "in_progress"),
    ])
    .await;
    fixture
        .write(|unit| {
            unit.put_retry(&Retry {
                task: "tsk_retrying".into(),
                attempt: 2,
                due_at: 0,
                error: "synthetic retry".into(),
            })?;
            // A finished run of the task that will be deleted.
            unit.create(agent_row("agt_past", None))?;
            unit.create(run_row(
                "run_past",
                "tsk_retrying",
                "agt_past",
                "cancelled",
                None,
            ))?;
            Ok(())
        })
        .await;

    let running = refused(
        fixture
            .run(&request(
                "task.delete",
                "running",
                json!({"id": "tsk_running"}),
            ))
            .await,
        ErrorCode::InvalidArguments,
    );
    assert_eq!(
        running.message.as_str(),
        "Cannot delete a running task. Cancel it first."
    );
    let delete = request("task.delete", "gone", json!({"id": "tsk_retrying"}));
    assert_eq!(fixture.applied(&delete).await, "null");
    assert_eq!(fixture.task("tsk_retrying").await, None);
    fixture.assert_replay(&delete, "null").await;
    refused(
        fixture
            .run(&request(
                "task.delete",
                "again",
                json!({"id": "tsk_retrying"}),
            ))
            .await,
        ErrorCode::NotFound,
    );
    assert!(fixture.stored(EntityKind::Run, "run_past").await.is_some());

    let (_root, data, project) = fixture.finish().await;
    assert_work(&data, &project, 1, 0, 0);
    assert_eq!(
        count(
            &data,
            "SELECT COUNT(*) FROM retry_queue WHERE project_id=?1",
            &project,
        ),
        0
    );
}

#[test]
fn joined_task_deletion_removes_the_task_and_its_retry_and_keeps_run_history() {
    within(exercise_deletion);
}

async fn exercise_leased_tasks() {
    let fixture = Fixture::new(vec![]).await;
    // Seeded by status; a lease, live or expired, refuses each of them.
    let cases = [
        ("task.approve", "tsk_a", "agt_a", "run_a", "review", NOW),
        (
            "task.review_complete",
            "tsk_b",
            "agt_b",
            "run_b",
            "review",
            1,
        ),
        ("task.reject", "tsk_c", "agt_c", "run_c", "review", NOW),
        ("task.retry", "tsk_d", "agt_d", "run_d", "failed", 1),
        ("task.delete", "tsk_e", "agt_e", "run_e", "todo", 1),
    ];
    fixture
        .write(move |unit| {
            for (_, task, agent, run, status, at) in cases {
                unit.create(task_row(task, status))?;
                unit.create(agent_row(agent, None))?;
                claim(unit, task, agent, run, at)?;
            }
            Ok(())
        })
        .await;
    for (op, task, ..) in cases {
        let request = request(op, "leased", json!({"id": task}));
        let (code, message) = if op == "task.delete" {
            (
                ErrorCode::InvalidArguments,
                "Cannot delete a running task. Cancel it first.",
            )
        } else {
            (ErrorCode::Conflict, "stop or cancel it first")
        };
        let error = refused(fixture.run(&request).await, code);
        assert_eq!(error.message.as_str(), message, "{op}");
        assert_eq!(fixture.task(task).await.map(|row| row.1), Some(1), "{op}");
    }
    let (_root, data, project) = fixture.finish().await;
    assert_work(&data, &project, 0, 5, 0);
}

#[test]
fn joined_task_decisions_and_deletion_refuse_a_leased_task() {
    within(exercise_leased_tasks);
}

async fn exercise_unleased_cancel() {
    let fixture = Fixture::new(vec![
        task_row("tsk_shared", "todo"),
        task_row("tsk_retrying", "retrying"),
        task_row("tsk_review", "review"),
        task_row("tsk_plain", "todo"),
        task_row("tsk_done", "done"),
    ])
    .await;
    fixture
        .write(|unit| {
            unit.put_retry(&Retry {
                task: "tsk_retrying".into(),
                attempt: 2,
                due_at: 0,
                error: "synthetic retry".into(),
            })
        })
        .await;
    let cancel = |key: &str, id: &str| request("task.cancel", key, json!({"id": id}));

    let first = cancel("todo", "tsk_shared");
    let result = fixture.applied(&first).await;
    let cancelled = decoded(&result);
    assert_eq!(cancelled.revision.get(), 2);
    assert_eq!(cancelled.entity.status, TaskStatus::Cancelled);
    assert_eq!(
        fixture.task("tsk_shared").await,
        Some((cancelled.entity, 2))
    );
    fixture.assert_replay(&first, &result).await;
    refused(
        fixture.run(&cancel("todo", "tsk_plain")).await,
        ErrorCode::Conflict,
    );
    fixture.applied(&cancel("retrying", "tsk_retrying")).await;
    fixture.applied(&cancel("review", "tsk_review")).await;

    refused(
        fixture
            .run(&request(
                "task.cancel",
                "stale",
                json!({"id": "tsk_plain", "expected_revision": 9}),
            ))
            .await,
        ErrorCode::StaleRevision,
    );
    // Without a key nothing is stored, so a repeat meets the terminal status.
    let plain = unkeyed("task.cancel", json!({"id": "tsk_plain"}));
    fixture.applied(&plain).await;
    refused(fixture.run(&plain).await, ErrorCode::Conflict);

    let done = refused(
        fixture.run(&cancel("done", "tsk_done")).await,
        ErrorCode::Conflict,
    );
    assert_eq!(
        done.message.as_str(),
        "Invalid transition for tsk_done: done → cancelled"
    );
    let absent = refused(
        fixture.run(&cancel("absent", "tsk_absent")).await,
        ErrorCode::NotFound,
    );
    assert_eq!(absent.message.as_str(), "Task not found: tsk_absent");

    let (_root, data, project) = fixture.finish().await;
    assert_work(&data, &project, 0, 0, 0);
    assert_eq!(
        count(
            &data,
            "SELECT COUNT(*) FROM retry_queue WHERE project_id=?1",
            &project,
        ),
        0
    );
}

#[test]
fn joined_task_cancel_ends_an_unleased_task_once() {
    within(exercise_unleased_cancel);
}

async fn exercise_leased_cancel() {
    let fixture = Fixture::new(vec![task_row("tsk_lost", "in_progress")]).await;
    fixture
        .run_task("tsk_prep", "agt_prep", "run_prep", "preparing", None)
        .await;
    fixture
        .run_task(
            "tsk_live",
            "agt_live",
            "run_live",
            "running",
            Some(NO_PROCESS),
        )
        .await;
    fixture
        .run_task("tsk_blind", "agt_blind", "run_blind", "running", None)
        .await;
    let cancel = |key: &str, id: &str| request("task.cancel", key, json!({"id": id}));

    let live = cancel("live", "tsk_live");
    let mut first = String::new();
    for (key, task, agent, run) in [
        ("prep", "tsk_prep", "agt_prep", "run_prep"),
        ("live", "tsk_live", "agt_live", "run_live"),
    ] {
        let result = fixture.applied(&cancel(key, task)).await;
        assert_eq!(decoded(&result).entity.status, TaskStatus::Cancelled);
        let Some((Entity::Run(run), _)) = fixture.stored(EntityKind::Run, run).await else {
            panic!("the run is stored");
        };
        assert_eq!(run.status, orch_domain::RunStatus::Cancelled);
        assert!(run.finished_at.is_some());
        let Some((Entity::Agent(agent), _)) = fixture.stored(EntityKind::Agent, agent).await else {
            panic!("the agent is stored");
        };
        assert_eq!(agent.status, orch_domain::AgentStatus::Idle);
        assert_eq!(agent.current_task, None);
        if key == "live" {
            first = result;
        }
    }
    fixture.assert_replay(&live, &first).await;

    // Rows that disagree with custody are left for their owner.
    for (key, task) in [("lost", "tsk_lost"), ("blind", "tsk_blind")] {
        let held = refused(fixture.run(&cancel(key, task)).await, ErrorCode::Conflict);
        assert_eq!(held.message.as_str(), "a run or recovery holds this task");
        assert_eq!(
            fixture.task(task).await.map(|row| row.0.status),
            Some(TaskStatus::InProgress)
        );
    }

    let (_root, data, project) = fixture.finish().await;
    // One stop, for the one run that recorded a process; one lease is left.
    assert_work(&data, &project, 3, 1, 1);
}

#[test]
fn joined_task_cancel_ends_a_leased_run_and_stores_one_stop() {
    within(exercise_leased_cancel);
}

#[test]
fn joined_task_cancel_reports_a_committed_cancel_with_unconfirmed_exit() {
    within(|| async {
        let fixture = Fixture::new(vec![task_row("tsk_cancel", "todo")]).await;
        let request = request(
            "task.cancel",
            "unconfirmed-stop",
            json!({"id": "tsk_cancel"}),
        );
        let error = fixture
            .admit(&request)
            .run_task_cancel(|_, _| async { Ok(orch_engine::TaskCancelled::StopUnconfirmed) })
            .await
            .expect_err("unconfirmed exit must give an error");
        assert_eq!(error.code, ErrorCode::General);
        assert_eq!(error.execution, Execution::Completed);
        assert_eq!(
            error.message.as_str(),
            "Cancellation is recorded, but the worker's exit is still unconfirmed"
        );
        fixture.finish().await;
    });
}

/// Every operation with a request that would otherwise apply.
fn each_operation(key: &str) -> [RequestFrame3; 7] {
    let on = |op: &str, id: &str| request(op, &format!("{key}-{op}"), json!({"id": id}));
    [
        request(
            "task.create",
            &format!("{key}-task.create"),
            json!({"title": "Parity"}),
        ),
        on("task.approve", "tsk_held"),
        on("task.review_complete", "tsk_complete"),
        on("task.reject", "tsk_reject"),
        on("task.retry", "tsk_failed"),
        on("task.delete", "tsk_delete"),
        on("task.cancel", "tsk_cancel"),
    ]
}

fn parity_rows() -> Vec<Entity> {
    vec![
        task_entity("tsk_held", "todo", json!({"labels": ["awaiting-approval"]})),
        task_row("tsk_complete", "review"),
        task_row("tsk_reject", "review"),
        task_row("tsk_failed", "failed"),
        task_row("tsk_delete", "todo"),
        task_row("tsk_cancel", "todo"),
    ]
}

impl Fixture {
    /// Run `request` with its unit failing after the handler ran, so that it
    /// rolls back.
    async fn rolled_back(&self, request: &RequestFrame3) -> Result<Option<Executed>, ErrorBody> {
        let failing = |work: WriteWork| -> WriteWork {
            Box::new(move |unit: &mut dyn UnitOfWork| {
                work(unit)?;
                Err(backend())
            })
        };
        match request.req.name() {
            "task.create" => {
                Box::pin(self.admit(request).run_local_task_create(
                    Arc::new(NanoIdGenerator::new()),
                    async |_| Ok(ROOMY),
                    |caller, work| self.runtime.write(caller, failing(work)),
                ))
                .await
            }
            "task.cancel" => {
                Box::pin(self.admit(request).run_task_cancel(|caller, mut cancel| {
                    let watch = cancel.watch;
                    cancel.watch = Box::new(move |work| watch(failing(work)));
                    self.runtime.cancel_task(caller, cancel)
                }))
                .await
            }
            _ => {
                Box::pin(
                    self.admit(request).run_local_task_edit(|caller, work| {
                        self.runtime.write(caller, failing(work))
                    }),
                )
                .await
            }
        }
    }

    /// Run `request` to its commit and then lose the writer's receipt.
    async fn unreceipted(&self, request: &RequestFrame3) -> Result<Option<Executed>, ErrorBody> {
        let lost = |caller: Caller, work: WriteWork| async move {
            self.runtime
                .write(caller, work)
                .await
                .expect("the unit is admitted")
                .result
                .expect("the unit commits");
            Err::<WriteAttempt, _>(NativeReadError::Store(backend()))
        };
        match request.req.name() {
            "task.create" => {
                Box::pin(self.admit(request).run_local_task_create(
                    Arc::new(NanoIdGenerator::new()),
                    async |_| Ok(ROOMY),
                    lost,
                ))
                .await
            }
            _ => Box::pin(self.admit(request).run_local_task_edit(lost)).await,
        }
    }
}

async fn exercise_parity() {
    let fixture = Fixture::new(parity_rows()).await;
    let beside = tempfile::tempdir().expect("an invented standalone store");
    let storage = open_storage(&beside.path().join("data"));
    let project = "synthetic-standalone";
    storage
        .transaction(owner(project), Lane::Entities, |unit| {
            for row in parity_rows() {
                unit.create(row)?;
            }
            Ok(())
        })
        .await
        .expect("seed the standalone store");

    // A storage failure with a proven rollback.
    for request in each_operation("rolled-back") {
        let standalone = execute_change(
            &storage,
            owner(project),
            |_| Ok(()),
            &request,
            NOW,
            |_| Err(backend()),
        )
        .await
        .expect_err("the standalone change fails");
        assert_eq!(standalone.execution, Execution::NotExecuted);
        let joined = fixture
            .rolled_back(&request)
            .await
            .expect_err("the joined change fails");
        assert_eq!(joined, standalone, "{}", request.req.name());
    }

    // A stale revision, which each path words from the same port error.
    let [_, rest @ ..] = each_operation("stale");
    for valid in rest {
        let op = valid.req.name();
        let encoded = serde_json::to_value(&valid.req).expect("the request encodes");
        let id = encoded["args"]["id"]
            .as_str()
            .expect("a task id")
            .to_owned();
        let stale = request(
            op,
            &format!("stale-nine-{op}"),
            json!({"id": id, "expected_revision": 9}),
        );
        let standalone = execute_change(
            &storage,
            owner(project),
            |_| Ok(()),
            &stale,
            NOW,
            move |unit| {
                let row = unit.get(EntityKind::Task, &id)?.expect("a seeded task");
                let expected = serde_json::from_value(json!(9)).expect("a revision");
                unit.update(row.entity, expected)?;
                Ok("unused".into())
            },
        )
        .await
        .expect_err("the standalone change is stale");
        let joined = fixture
            .run(&stale)
            .await
            .expect_err("the joined change is stale");
        assert_eq!(joined, standalone, "{op}");
    }

    storage.close().await.expect("close the standalone store");
    let (_root, data, project) = fixture.finish().await;
    assert_work(&data, &project, 0, 0, 0);
}

#[test]
fn joined_task_operations_answer_a_storage_failure_as_the_standalone_path_does() {
    within(exercise_parity);
}

/// A handler's answer, as the standalone executor takes it.
fn handled(result: Result<String, EditError>) -> store::Result<String> {
    match result {
        Ok(result) => Ok(result),
        Err(EditError::Store(error)) => Err(error),
        Err(EditError::Refused(_)) => Err(StoreError::Unrepresentable),
    }
}

type Handler = Box<dyn FnOnce(&mut dyn UnitOfWork) -> store::Result<String> + Send>;

/// `request` through the standalone writer, with the handler the joined route
/// runs. The engine's R37 assembly test compares the cancellation entry points.
async fn standalone_change(
    storage: &SqliteStorage,
    project: &str,
    request: &RequestFrame3,
) -> Result<Executed, ErrorBody> {
    let change: Handler = match &request.req {
        Request::TaskCreate(_) => {
            let create = LocalTaskCreate::prepare(&request.req, false).expect("a local creation");
            Box::new(move |unit: &mut dyn UnitOfWork| {
                handled(create.apply(unit, &NanoIdGenerator::new()))
            })
        }
        _ => {
            let edit = LocalTaskChange::prepare(&request.req)
                .await
                .expect("a local edit");
            let expected = request.expected_revision;
            Box::new(move |unit: &mut dyn UnitOfWork| handled(edit.apply(unit, expected)))
        }
    };
    execute_change(storage, owner(project), |_| Ok(()), request, NOW, change).await
}

async fn standalone_task(storage: &SqliteStorage, project: &str, id: &str) -> Option<(Task, u64)> {
    let view = storage
        .read(owner(project))
        .await
        .expect("open the standalone view");
    view.get(EntityKind::Task, id)
        .await
        .expect("the standalone row is readable")
        .map(|row| {
            let Entity::Task(task) = row.entity else {
                panic!("the row is a task");
            };
            (*task, row.revision.get())
        })
}

/// A stored task without what two stores cannot share.
fn effect((mut task, revision): (Task, u64)) -> (Task, u64) {
    task.id.clear();
    task.created_at.clear();
    task.updated_at.clear();
    (task, revision)
}

fn replayed(outcome: Executed) -> String {
    let Executed::Replayed(Some(stored)) = outcome else {
        panic!("the same key must replay its reply: {outcome:?}");
    };
    stored
}

/// Each path commits for real and then loses the answer to that commit, on a
/// store of its own. The standalone error is the one its writer gives.
async fn exercise_lost_receipts() {
    let fixture = Fixture::new(parity_rows()).await;
    let beside = tempfile::tempdir().expect("an invented standalone store");
    let data = beside.path().join("data");
    let directory = DataDir::acquire(&data, &holder()).expect("the standalone directory is free");
    let (storage, control) = test_support::open(Arc::new(directory), StorageOptions::default())
        .expect("the standalone database opens");
    let project = "synthetic-standalone";
    storage
        .transaction(owner(project), Lane::Entities, |unit| {
            for row in parity_rows() {
                unit.create(row)?;
            }
            Ok(())
        })
        .await
        .expect("seed the standalone store");

    for request in each_operation("lost")
        .into_iter()
        .filter(|request| !matches!(request.req, Request::TaskCancel(_)))
    {
        let op = request.req.name();
        control
            .arm(CommitFault::CommittedUnknown)
            .expect("no fault is pending");
        let standalone = Box::pin(standalone_change(&storage, project, &request))
            .await
            .expect_err("the standalone writer loses its receipt");
        let joined = Box::pin(fixture.unreceipted(&request))
            .await
            .expect_err("the joined owner loses its receipt");
        assert_eq!(joined, standalone, "{op}");
        assert_eq!(joined.execution, Execution::Unknown, "{op}");

        // The same key finds the committed change on both paths.
        let alone = replayed(
            Box::pin(standalone_change(&storage, project, &request))
                .await
                .expect("the standalone retry settles"),
        );
        let ours = replayed(
            Box::pin(fixture.run(&request))
                .await
                .expect("the joined retry settles")
                .expect("the request is inside the cut"),
        );
        if op == "task.delete" {
            assert_eq!((alone.as_str(), ours.as_str()), ("null", "null"));
            assert_eq!(standalone_task(&storage, project, "tsk_delete").await, None);
            assert_eq!(fixture.task("tsk_delete").await, None);
            continue;
        }
        let (alone, ours) = (decoded(&alone), decoded(&ours));
        let kept_alone = standalone_task(&storage, project, &alone.entity.id)
            .await
            .expect("the standalone change is durable");
        let kept_ours = fixture
            .task(&ours.entity.id)
            .await
            .expect("the joined change is durable");
        // The retry wrote nothing: the row is still the one the key answers.
        assert_eq!(kept_alone, (alone.entity, alone.revision.get()), "{op}");
        assert_eq!(kept_ours, (ours.entity, ours.revision.get()), "{op}");
        assert_eq!(effect(kept_ours), effect(kept_alone), "{op}");
    }

    // One creation and one deletion, each applied once. `start` seeds one task
    // of its own beside the served rows.
    let listed = storage
        .read(owner(project))
        .await
        .expect("open the standalone view")
        .list(
            &Filter::Tasks {
                status: None,
                goal: None,
            },
            &PageRequest::default(),
        )
        .await
        .expect("the standalone tasks are readable")
        .items
        .len();
    assert_eq!((fixture.task_count().await, listed), (7, 6));

    storage.close().await.expect("close the standalone store");
    drop(storage);
    assert_work(&data, project, 0, 0, 0);
    let (_root, data, project) = fixture.finish().await;
    assert_work(&data, &project, 0, 0, 0);
}

#[test]
fn joined_task_operations_report_a_lost_receipt_as_the_standalone_writer_does() {
    within(exercise_lost_receipts);
}

/// The release runs in a task of its own. Losing that task while the writer
/// holds its unit leaves the commit open, so the reply must not deny it.
async fn exercise_lost_release_task() {
    let fixture = Fixture::new(vec![task_row("tsk_cancel", "todo")]).await;
    let change = request("task.cancel", "lost-join", json!({"id": "tsk_cancel"}));
    // A second runtime carries what the caller spawns, so that ending it
    // cancels the release task while this one still polls the caller.
    let carrier = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("a carrier runtime builds");
    let spawns_on = carrier.handle().clone();
    let (entered, entry) = tokio::sync::oneshot::channel();
    let (release, held) = std::sync::mpsc::channel();
    let mut pending = Box::pin(
        fixture
            .admit(&change)
            .run_task_cancel(|caller, mut cancel| {
                let watch = cancel.watch;
                cancel.watch = Box::new(move |work| {
                    watch(Box::new(move |unit: &mut dyn UnitOfWork| {
                        entered.send(()).expect("the test awaits writer entry");
                        held.recv_timeout(Duration::from_secs(3))
                            .expect("the test releases the writer");
                        work(unit)
                    }))
                });
                fixture.runtime.cancel_task(caller, cancel)
            }),
    );
    let early = tokio::select! {
        result = std::future::poll_fn(|context| {
            let _carried = spawns_on.enter();
            pending.as_mut().poll(context)
        }) => Some(result),
        _ = entry => None,
    };
    // Never dropped in place: that would block inside this runtime.
    carrier.shutdown_background();
    assert!(early.is_none(), "cancel answered before release: {early:?}");

    let error = pending
        .await
        .expect_err("the release task is gone with its runtime");
    assert_eq!(error.execution, Execution::Unknown, "{error:?}");
    release
        .send(())
        .expect("the writer still holds its callback");

    // The unit committed after all, and the same key answers from it.
    let stored = replayed(
        Box::pin(fixture.run(&change))
            .await
            .expect("the retry settles")
            .expect("the request is inside the cut"),
    );
    assert_eq!(decoded(&stored).entity.status, TaskStatus::Cancelled);
    assert_eq!(
        fixture.task("tsk_cancel").await,
        Some((decoded(&stored).entity, 2))
    );
    let (_root, data, project) = fixture.finish().await;
    assert_work(&data, &project, 0, 0, 0);
}

#[test]
fn joined_cancel_that_loses_its_release_task_reports_unknown() {
    within(exercise_lost_release_task);
}

async fn exercise_refused_owners() {
    let fixture = Fixture::new(parity_rows()).await;
    for request in each_operation("foreign") {
        let reply =
            match request.req.name() {
                "task.create" => {
                    Box::pin(fixture.admit(&request).run_local_task_create(
                        Arc::new(NanoIdGenerator::new()),
                        async |_| Ok(ROOMY),
                        |_, work| fixture.runtime.write(owner(OTHER), work),
                    ))
                    .await
                }
                "task.cancel" => {
                    Box::pin(fixture.admit(&request).run_task_cancel(|_, cancel| {
                        fixture.runtime.cancel_task(owner(OTHER), cancel)
                    }))
                    .await
                }
                _ => {
                    Box::pin(
                        fixture.admit(&request).run_local_task_edit(|_, work| {
                            fixture.runtime.write(owner(OTHER), work)
                        }),
                    )
                    .await
                }
            };
        refused(reply, ErrorCode::NotPermitted);
    }
    assert!(
        fixture
            .runtime
            .shutdown()
            .await
            .workspace_outstanding
            .is_empty()
    );
    for request in each_operation("sealed") {
        refused(fixture.run(&request).await, ErrorCode::ShuttingDown);
    }
    let (_root, data, project) = fixture.finish().await;
    assert_work(&data, &project, 0, 0, 0);
    assert_eq!(
        count(
            &data,
            "SELECT COUNT(*) FROM tasks WHERE project_id=?1 AND revision<>1",
            &project,
        ),
        0
    );
}

#[test]
fn joined_task_operations_refuse_a_foreign_owner_and_a_stopping_runtime() {
    within(exercise_refused_owners);
}

async fn exercise_dropped_cancel() {
    let fixture = Fixture::new(vec![task_row("tsk_cancel", "todo")]).await;
    let change = request("task.cancel", "lost-reply", json!({"id": "tsk_cancel"}));
    let (entered, entry) = tokio::sync::oneshot::channel();
    let (release, held) = std::sync::mpsc::channel();
    {
        let mut pending = Box::pin(
            fixture
                .admit(&change)
                .run_task_cancel(|caller, mut cancel| {
                    let watch = cancel.watch;
                    cancel.watch = Box::new(move |work| {
                        watch(Box::new(move |unit: &mut dyn UnitOfWork| {
                            entered.send(()).expect("the test awaits writer entry");
                            held.recv_timeout(Duration::from_secs(3))
                                .expect("the test releases the writer");
                            work(unit)
                        }))
                    });
                    fixture.runtime.cancel_task(caller, cancel)
                }),
        );
        tokio::select! {
            result = &mut pending => panic!("cancel answered before release: {result:?}"),
            entry = entry => entry.expect("the writer reached the admitted callback"),
        }
    }
    let Fixture {
        root: _root,
        data,
        served,
        runtime,
        ..
    } = fixture;
    let mut stop = runtime.stop();
    assert!(
        DataDir::acquire(&data, &holder()).is_err(),
        "the writer is still held"
    );
    release
        .send(())
        .expect("the admitted writer still holds its callback");
    let outcome = stop
        .wait()
        .await
        .as_ref()
        .expect("the joined stop succeeds");
    assert!(outcome.workspace_outstanding.is_empty());

    let storage = open_storage(&data);
    let caller = owner(&served.key);
    let key = change.key.as_ref().expect("the fixture has a key");
    let scope = RequestScope::of(&caller, key.as_str()).expect("the fixture key has a scope");
    let hash = request_hash(&change).expect("the fixture request hashes");
    let stored = storage
        .transaction(caller, Lane::Entities, move |unit| {
            unit.check_request_key(&scope, "task.cancel", &hash, NOW)
        })
        .await
        .expect("the reopened key is readable");
    let KeyCheck::Replay(payload) = stored else {
        panic!("the lost reply's key was not committed");
    };
    assert_eq!(decoded(&payload).entity.status, TaskStatus::Cancelled);
    assert_eq!(decoded(&payload).revision.get(), 2);
    storage.close().await.expect("the reopened fixture closes");
    drop(storage);
    assert_work(&data, &served.key, 0, 0, 0);
}

#[test]
fn stopping_drains_an_admitted_joined_cancel_after_its_reply_is_dropped() {
    within(exercise_dropped_cancel);
}

async fn stage_call(
    fixture: &Fixture,
    staging: &crate::ops::authorization::joined_changes::staging::StagingChanges,
    request: Request,
) -> crate::ops::authorization::joined_changes::staging::StagingReply {
    let facts = Served {
        project: &fixture.served.key,
        lease: None,
        now_ms: NOW,
    };
    staging
        .apply(
            &facts,
            &fixture.connection,
            Some(&fixture.authenticated),
            &request,
            async |_| Ok(ROOMY),
            |caller| fixture.runtime.open_staging(caller),
        )
        .await
        .expect("the synthetic staged operation succeeds")
}

async fn fixture_transfer(
    fixture: &Fixture,
    staging: &crate::ops::authorization::joined_changes::staging::StagingChanges,
    purpose: &str,
    bytes: &[u8],
) -> orch_proto::ops::args::TransferToken {
    use crate::ops::authorization::joined_changes::staging::StagingReply;
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use sha2::{Digest, Sha256};

    let stage = unkeyed(
        "transfer.begin",
        json!({
            "purpose": purpose, "total_bytes": bytes.len(),
        }),
    );
    let StagingReply::Transfer(transfer) = stage_call(fixture, staging, stage.req).await else {
        panic!("begin replies with a transfer token");
    };
    stage_call(
        fixture,
        staging,
        unkeyed(
            "transfer.chunk",
            json!({
                "token": transfer.token, "n": 0, "data_base64": STANDARD.encode(bytes),
            }),
        )
        .req,
    )
    .await;
    stage_call(
        fixture,
        staging,
        unkeyed(
            "transfer.finish",
            json!({
                "token": transfer.token, "sha256": format!("{:x}", Sha256::digest(bytes)),
            }),
        )
        .req,
    )
    .await;
    transfer.token
}

async fn stage_fixture_image(
    fixture: &Fixture,
    staging: &crate::ops::authorization::joined_changes::staging::StagingChanges,
    bytes: &[u8],
) -> orch_proto::path::WirePath {
    use crate::ops::authorization::joined_changes::staging::StagingReply;
    let token = fixture_transfer(fixture, staging, "clipboard_image", bytes).await;
    let StagingReply::Image(image) = stage_call(
        fixture,
        staging,
        unkeyed(
            "attachment.stage_image",
            json!({
                "input_transfer": token, "format": "png",
            }),
        )
        .req,
    )
    .await
    else {
        panic!("image promotion returns its ticket");
    };
    image.path
}

/// The opener handed to a request whose sources are all tickets.
async fn no_ordinary_source(
    _: Caller,
    _: Vec<(String, PathBuf)>,
    _: Arc<std::sync::atomic::AtomicBool>,
) -> Result<Result<orch_infra::sqlite::PublishedAttachments, ErrorBody>, NativeReadError> {
    unreachable!("a ticket request opens no ordinary source")
}

#[test]
fn attached_task_replays_after_ticket_retirement_and_rechecks_concurrent_changes() {
    within(exercise_attached_task_replay);
}

async fn exercise_attached_task_replay() {
    use crate::ops::authorization::joined_changes::staging::StagingChanges;
    use orch_infra::sqlite::AttachmentRead;

    let fixture = Box::pin(Fixture::new(vec![task_row("tsk_shared", "todo")])).await;
    let staging = Arc::new(StagingChanges::default());
    let scratch = fixture
        .runtime
        .open_staging(&fixture.authenticated.caller)
        .expect("the owner's scratch handle");
    let image = b"\x89PNG\r\n\x1a\ninvented-family-15";
    let path = stage_fixture_image(&fixture, &staging, image).await;
    let run = async |request: &RequestFrame3| {
        Box::pin(fixture.admit(request).run_attached_task(
            &staging,
            &scratch,
            Scripted::new(["tsk_attached"]),
            async |_| Ok(ROOMY),
            |caller, names, work| fixture.runtime.check_attachment_names(caller, names, work),
            |caller, images| fixture.runtime.publish_attachments(caller, images),
            no_ordinary_source,
            |caller, images, work, custody| {
                fixture
                    .runtime
                    .write_attached(caller, images, work, custody)
            },
        ))
        .await
    };
    let create = request(
        "task.create",
        "attached-create",
        json!({
            "title": "Invented attached task", "attachments": [path],
        }),
    );
    let Some(Executed::Applied(result)) = run(&create).await.expect("attached create settles")
    else {
        panic!("attached create must apply");
    };
    let task = decoded(&result).entity;
    let names = task.attachments.expect("created task names one attachment");
    assert_eq!(names.len(), 1);
    assert!(!path.as_path().exists(), "proven commit retires its ticket");
    assert_eq!(
        run(&create).await.expect("retired ticket can be replayed"),
        Some(Executed::Replayed(Some(result)))
    );
    let mismatch = request(
        "task.create",
        "attached-create",
        json!({
            "title": "Different request", "attachments": [path],
        }),
    );
    assert_eq!(
        run(&mismatch)
            .await
            .expect_err("original key wins over the missing ticket")
            .code,
        ErrorCode::Conflict
    );

    let path = stage_fixture_image(&fixture, &staging, image).await;
    let update = RequestFrame3::parse(&json!({
        "id": 7, "key": "joined-attachment-raced-revision",
        "req": {"op": "task.update_fields", "args": {"id": "tsk_shared", "expected_revision": 1, "attachments": [path]}},
    }).to_string()).expect("wire-path update request");
    let stale = Box::pin(fixture.admit(&update).run_attached_task(
        &staging,
        &scratch,
        Scripted::new([]),
        async |_| Ok(ROOMY),
        |caller, names, work| fixture.runtime.check_attachment_names(caller, names, work),
        |caller, images| async {
            let published = fixture.runtime.publish_attachments(caller, images).await?;
            fixture
                .write(|unit| {
                    let row = unit
                        .get(EntityKind::Task, "tsk_shared")?
                        .expect("seeded task exists");
                    unit.update(row.entity, row.revision)?;
                    Ok(())
                })
                .await;
            Ok(published)
        },
        no_ordinary_source,
        |caller, images, work, custody| {
            fixture
                .runtime
                .write_attached(caller, images, work, custody)
        },
    ))
    .await
    .expect_err("the transactional revision recheck refuses a race");
    assert_eq!(stale.code, ErrorCode::StaleRevision);
    assert_eq!(stale.execution, Execution::NotExecuted);
    assert!(path.as_path().exists(), "noncommit keeps scratch");

    let update = request(
        "task.update_fields",
        "attached-update",
        json!({
            "id": "tsk_shared", "attachments": [path],
        }),
    );
    let scope = RequestScope::of(
        &fixture.authenticated.caller,
        "joined-task-fixture-attached-update",
    )
    .expect("same owner scope");
    let hash = request_hash(&update).expect("same body hash");
    let replay = Box::pin(fixture.admit(&update).run_attached_task(
        &staging,
        &scratch,
        Scripted::new([]),
        async |_| Ok(ROOMY),
        |caller, names, work| fixture.runtime.check_attachment_names(caller, names, work),
        |caller, images| async {
            let published = fixture.runtime.publish_attachments(caller, images).await?;
            fixture
                .write(move |unit| {
                    unit.store_request_key(&scope, "task.update_fields", &hash, "null", NOW)?;
                    Ok(())
                })
                .await;
            Ok(published)
        },
        no_ordinary_source,
        |caller, images, work, custody| {
            fixture
                .runtime
                .write_attached(caller, images, work, custody)
        },
    ))
    .await
    .expect("first result wins a concurrent key race");
    assert_eq!(replay, Some(Executed::Replayed(Some("null".into()))));
    assert!(
        fixture
            .task("tsk_shared")
            .await
            .expect("seed task")
            .0
            .attachments
            .is_none()
    );
    let update = request(
        "task.update_fields",
        "attached-update-fresh",
        json!({
            "id": "tsk_shared", "attachments": [path],
        }),
    );
    assert!(matches!(
        run(&update).await.expect("fresh update commits"),
        Some(Executed::Applied(_))
    ));
    assert!(!path.as_path().exists(), "proven update retires its ticket");
    let added = fixture
        .task("tsk_shared")
        .await
        .expect("updated task")
        .0
        .attachments
        .expect("update records its name");
    drop(scratch);
    let (_root, data, project) = Box::pin(fixture.finish()).await;
    assert_work(&data, &project, 0, 0, 0);
    assert_work(&data, OTHER, 0, 0, 0);
    assert_eq!(
        count(
            &data,
            "SELECT COUNT(*) FROM blobs WHERE project_id=?1",
            &project
        ),
        1
    );
    let storage = open_storage(&data);
    for (id, name) in [("tsk_attached", &names[0]), ("tsk_shared", &added[0])] {
        assert_eq!(
            storage
                .read_attachment(owner(&project), id, name)
                .await
                .expect("read after reopen")
                .0,
            AttachmentRead::Found(image.to_vec())
        );
    }
    storage
        .close()
        .await
        .expect("close reopened attachment reader");
}

#[cfg(target_os = "linux")]
fn wire(path: PathBuf) -> orch_proto::path::WirePath {
    orch_proto::path::WirePath::new(path).expect("an invented path")
}

/// One ordinary-source change over the real runtime, as the served route makes it.
#[cfg(target_os = "linux")]
async fn attach_ordinary(
    fixture: &Fixture,
    request: &RequestFrame3,
    ids: Arc<dyn IdGenerator>,
) -> Result<Option<Executed>, ErrorBody> {
    use crate::ops::authorization::joined_changes::{publish_paths, staging::StagingChanges};

    let staging = Arc::new(StagingChanges::default());
    let scratch = fixture
        .runtime
        .open_staging(&fixture.authenticated.caller)
        .expect("the owner's scratch handle");
    let protected = scratch.clone();
    Box::pin(fixture.admit(request).run_attached_task(
        &staging,
        &scratch,
        ids,
        async |_| Ok(ROOMY),
        |caller, names, work| fixture.runtime.check_attachment_names(caller, names, work),
        |caller, images| fixture.runtime.publish_attachments(caller, images),
        |caller, sources, cancelled| {
            fixture
                .runtime
                .publish_sources(caller, move |storage, caller, exclusion| {
                    publish_paths(storage, caller, exclusion, &cancelled, &protected, sources)
                })
        },
        |caller, files, work, custody| fixture.runtime.write_attached(caller, files, work, custody),
    ))
    .await
}

#[cfg(target_os = "linux")]
#[test]
fn an_ordinary_source_attaches_and_replays_after_restart_without_its_source() {
    within(exercise_ordinary_source_restart);
}

#[cfg(target_os = "linux")]
async fn exercise_ordinary_source_restart() {
    let fixture = Box::pin(Fixture::new(Vec::new())).await;
    let sources = tempfile::tempdir().expect("an invented source folder");
    let source = sources.path().join("invented.txt");
    std::fs::write(&source, b"invented bytes").expect("write the invented source");
    let create = request(
        "task.create",
        "ordinary-create",
        json!({"title": "Invented attached task", "attachments": [wire(source.clone())]}),
    );
    let Some(Executed::Applied(result)) =
        attach_ordinary(&fixture, &create, Scripted::new(["tsk_ordinary"]))
            .await
            .expect("attached create settles")
    else {
        panic!("attached create must apply");
    };
    std::fs::remove_file(&source).expect("remove the invented source");

    let Fixture {
        root,
        data,
        served,
        runtime,
        connection,
        authenticated,
    } = fixture;
    stop_and_reopen(runtime, &data).await;
    let served = served.reopening(authenticated.caller.clone());
    let runtime = Box::pin(start(root.path(), &data, &served)).await;
    let fixture = Fixture {
        root,
        data,
        served,
        runtime,
        connection,
        authenticated,
    };
    assert_eq!(
        attach_ordinary(&fixture, &create, Scripted::new([]))
            .await
            .expect("the key answers before any source is read"),
        Some(Executed::Replayed(Some(result)))
    );
    let (_root, data, project) = Box::pin(fixture.finish()).await;
    let storage = open_storage(&data);
    let (attachment, _) = storage
        .read_attachment(owner(&project), "tsk_ordinary", "invented.txt")
        .await
        .expect("read after reopen");
    assert_eq!(
        attachment,
        orch_infra::sqlite::AttachmentRead::Found(b"invented bytes".to_vec())
    );
    storage.close().await.expect("close the attachment reader");
}

#[cfg(target_os = "linux")]
#[test]
fn a_source_inside_the_data_directory_is_refused_by_any_spelling() {
    within(exercise_protected_sources);
}

#[cfg(target_os = "linux")]
async fn exercise_protected_sources() {
    let fixture = Box::pin(Fixture::new(Vec::new())).await;
    let protected = fixture.data.join("invented-private");
    std::fs::write(&protected, b"invented secret").expect("write inside the data directory");
    let sources = tempfile::tempdir().expect("an invented source folder");
    let linked = sources.path().join("linked");
    std::os::unix::fs::symlink(&fixture.data, &linked).expect("link the data directory");

    for (key, source) in [
        ("protected-direct", protected),
        ("protected-linked", linked.join("invented-private")),
    ] {
        let create = request(
            "task.create",
            key,
            json!({"title": "Invented refused task", "attachments": [wire(source)]}),
        );
        let error = attach_ordinary(&fixture, &create, Scripted::new(["tsk_refused"]))
            .await
            .expect_err("a protected source is not opened");
        assert_eq!(error.execution, Execution::NotExecuted, "{key}");
        assert!(
            error
                .message
                .starts_with("Cannot prove attachment source identity"),
            "{key}: {error:?}"
        );
    }
    let (_root, data, project) = Box::pin(fixture.finish()).await;
    assert_eq!(
        count(
            &data,
            "SELECT COUNT(*) FROM blobs WHERE project_id=?1",
            &project
        ),
        0
    );
}

#[test]
fn a_lost_handler_leaves_the_owning_job_to_settle_the_ticket() {
    within(exercise_lost_handler_settlement);
}

async fn exercise_lost_handler_settlement() {
    use crate::ops::authorization::joined_changes::staging::StagingChanges;

    let fixture = Box::pin(Fixture::new(vec![task_row("tsk_shared", "todo")])).await;
    let staging = Arc::new(StagingChanges::default());
    let scratch = fixture
        .runtime
        .open_staging(&fixture.authenticated.caller)
        .expect("the owner's scratch handle");
    let image = b"\x89PNG\r\n\x1a\ninvented-lost-handler";

    // A known commit retires the ticket; a known rollback returns it.
    for (key, commits) in [("lost-rollback", false), ("lost-commit", true)] {
        let path = stage_fixture_image(&fixture, &staging, image).await;
        let before = fixture.task("tsk_shared").await.expect("seeded task");
        let mut args = json!({"id": "tsk_shared", "attachments": [path]});
        if !commits {
            args["expected_revision"] = json!(before.1);
        }
        let update = request("task.update_fields", key, args);
        assert_eq!(
            update.expected_revision.map(|revision| revision.get()),
            (!commits).then_some(before.1)
        );
        let (entered, entry) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        let (finished, outcome) = tokio::sync::oneshot::channel();
        let fixture_ref = &fixture;
        let mut handler = Box::pin(fixture.admit(&update).run_attached_task(
            &staging,
            &scratch,
            Scripted::new([]),
            async |_| Ok(ROOMY),
            |caller, names, work| {
                fixture_ref
                    .runtime
                    .check_attachment_names(caller, names, work)
            },
            |caller, images| async move {
                let published = fixture_ref
                    .runtime
                    .publish_attachments(caller, images)
                    .await?;
                if !commits {
                    fixture_ref
                        .write(|unit| {
                            let row = unit
                                .get(EntityKind::Task, "tsk_shared")?
                                .expect("seeded task exists");
                            unit.update(row.entity, row.revision)?;
                            Ok(())
                        })
                        .await;
                }
                Ok(published)
            },
            no_ordinary_source,
            |caller, images, work, custody| {
                fixture_ref.runtime.write_attached(
                    caller,
                    images,
                    Box::new(move |unit| {
                        entered
                            .send(())
                            .expect("observe the admitted SQLite callback");
                        released
                            .recv_timeout(Duration::from_secs(10))
                            .expect("release the callback after handler drop");
                        let result = work(unit);
                        finished
                            .send(match &result {
                                Ok(_) => "applied",
                                Err(StoreError::StaleRevision {
                                    kind: EntityKind::Task,
                                    id,
                                    expected,
                                    actual: Some(actual),
                                }) if id == "tsk_shared" && actual.get() == expected.get() + 1 => {
                                    "stale"
                                }
                                Err(_) => "unexpected error",
                            })
                            .expect("observe the callback outcome");
                        result
                    }),
                    custody,
                )
            },
        ));
        tokio::select! {
            answer = &mut handler => panic!("handler answered before callback entry: {answer:?}"),
            entry = entry => entry.expect("the admitted SQLite callback entered"),
        }
        assert_eq!(
            staging.probe_ticket(fixture.connection.session_id, path.as_path()),
            Err("staged attachment has an unsettled write".to_owned()),
        );
        drop(handler);
        release
            .send(())
            .expect("release the callback after handler drop");
        assert_eq!(
            outcome.await.expect("the admitted callback completed"),
            if commits { "applied" } else { "stale" },
            "only the rollback callback sees the stale revision",
        );
        loop {
            let held = staging.probe_ticket(fixture.connection.session_id, path.as_path());
            match held {
                Err(message) if message == "staged attachment has an unsettled write" => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Ok(()) => {
                    assert!(!commits, "a committed ticket is retired");
                    break;
                }
                Err(message) => {
                    assert!(commits, "a rolled back ticket is returned: {message}");
                    assert_eq!(message, "staged attachment does not exist in this session");
                    break;
                }
            }
        }
        let after = fixture.task("tsk_shared").await.expect("updated task");
        assert_eq!(after.1, before.1 + 1, "one change to the task: {key}");
        if commits {
            assert_eq!(
                after.0.attachments.as_deref(),
                Some(
                    &[path
                        .as_path()
                        .file_name()
                        .expect("ticket name")
                        .to_string_lossy()
                        .into_owned()][..]
                )
            );
        } else {
            assert_eq!(
                after.0.attachments, before.0.attachments,
                "only the revision bump commits"
            );
        }
    }
    drop(scratch);
    Box::pin(fixture.finish()).await;
}

#[test]
fn transferred_definitions_refuse_keys_before_consuming_the_session_token() {
    within(exercise_transferred_definitions);
}

async fn exercise_transferred_definitions() {
    use crate::ops::authorization::joined_changes::{agent_changes, staging::StagingChanges};

    let Entity::Agent(mut agent) = agent_row("agt_edit", None) else {
        panic!("the fixture creates an agent");
    };
    agent.adapter = "claude".into();
    let fixture = Box::pin(Fixture::new(vec![
        task_row("tsk_shared", "todo"),
        Entity::Agent(agent),
    ]))
    .await;
    let staging = StagingChanges::default();
    let task = fixture_transfer(
        &fixture,
        &staging,
        "document",
        br#"{"title":"From transfer"}"#,
    )
    .await;
    let task_args = json!({
        "id": "tsk_shared", "definition": {
            "kind": "patch", "input": {"format": "json", "input_transfer": task},
        },
    });
    let keyed = request("task.definition.apply", "task-document", task_args.clone());
    let error = Box::pin(
        fixture
            .admit(&keyed)
            .run_task_definition_transfer(&staging, unexpected_writer),
    )
    .await
    .expect_err("a transferred task definition cannot carry a key");
    assert_eq!(error.code, ErrorCode::InvalidArguments);
    let request = unkeyed("task.definition.apply", task_args);
    let result = Box::pin(
        fixture
            .admit(&request)
            .run_task_definition_transfer(&staging, |caller, work| {
                fixture.runtime.write(caller, work)
            }),
    )
    .await
    .expect("key refusal left custody intact");
    assert!(matches!(result, Some(Executed::Applied(_))));
    assert_eq!(
        fixture
            .task("tsk_shared")
            .await
            .expect("task remains")
            .0
            .title,
        "From transfer"
    );

    let agent = fixture_transfer(
        &fixture,
        &staging,
        "document",
        br#"{"name":"Transferred agent"}"#,
    )
    .await;
    let args = json!({
        "id": "agt_edit", "definition": {
            "kind": "patch", "input": {"format": "json", "input_transfer": agent},
        },
    });
    let key = RequestFrame3::parse(
        &json!({"id": 7, "key": "joined-agent-document",
            "req": {"op": "agent.definition.apply", "args": args},
        })
        .to_string(),
    )
    .expect("decode a keyed agent transfer");
    let facts = Served {
        project: &fixture.served.key,
        lease: None,
        now_ms: NOW,
    };
    let error = Box::pin(agent_changes::run_with_staging(
        &facts,
        &fixture.connection,
        Some(&fixture.authenticated),
        &key,
        Some(&staging),
        unexpected_writer,
    ))
    .await
    .expect_err("a transferred agent definition cannot carry a key");
    assert_eq!(error.code, ErrorCode::InvalidArguments);
    let request = unkeyed("agent.definition.apply", args);
    let result = Box::pin(agent_changes::run_with_staging(
        &facts,
        &fixture.connection,
        Some(&fixture.authenticated),
        &request,
        Some(&staging),
        |caller, work| fixture.runtime.write(caller, work),
    ))
    .await
    .expect("key refusal left agent custody intact");
    assert!(matches!(result, Executed::Applied(_)));
    let Some((Entity::Agent(agent), _)) = fixture.stored(EntityKind::Agent, "agt_edit").await
    else {
        panic!("updated agent remains");
    };
    assert_eq!(agent.name, "Transferred agent");
    let (_root, data, project) = Box::pin(fixture.finish()).await;
    assert_work(&data, &project, 0, 0, 0);
    assert_work(&data, OTHER, 0, 0, 0);
}

fn assignment(id: &str, key: &str, assignee: &str) -> RequestFrame3 {
    request("task.assign", key, json!({"id": id, "agent_id": assignee}))
}

fn named_agent(id: &str, name: &str) -> Box<Agent> {
    let Entity::Agent(mut agent) = agent_row(id, None) else {
        panic!("an invented agent");
    };
    agent.name = name.to_owned();
    agent
}

async fn seed_peer(paths: &Paths, alias: &str, agents: &[(&str, &str)], registered: bool) {
    let store = FileRemoteStore::new(paths.clone());
    let addr = "127.0.0.1:7690".to_owned();
    if registered {
        store
            .add(RemoteConfig {
                alias: alias.to_owned(),
                addr: addr.clone(),
                added_at: SEEDED.to_owned(),
            })
            .await
            .expect("register the invented peer");
    }
    store
        .write_status(&RemoteStatus {
            alias: alias.to_owned(),
            addr,
            online: false,
            last_seen: None,
            last_error: None,
            peer_name: None,
            instance_id: None,
            os: None,
            agents: agents
                .iter()
                .map(|(id, name)| *named_agent(id, name))
                .collect(),
            peer_version: None,
            link_state: Default::default(),
            next_retry_at: None,
            attempts: 0,
        })
        .await
        .expect("seed the invented offline snapshot");
}

fn peer_bytes(paths: &Paths) -> Vec<(PathBuf, Vec<u8>)> {
    let mut files = vec![paths.remotes_path()];
    files.extend(
        std::fs::read_dir(paths.remotes_dir())
            .expect("list the invented snapshots")
            .map(|entry| entry.expect("read the snapshot entry").path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "json")),
    );
    files.sort();
    files
        .into_iter()
        .map(|path| {
            let bytes = std::fs::read(&path).expect("read invented peer bytes");
            (path, bytes)
        })
        .collect()
}

async fn assert_offline_assignment_invariants(
    fixture: &Fixture,
    expected_peer_bytes: &[(PathBuf, Vec<u8>)],
    vector: &str,
) {
    let (_, records) = fixture
        .runtime
        .database_records(owner(&fixture.served.key))
        .await
        .expect("read the fixture's committed row counts");
    // The fixture starts with zero rows in each table. The counts include
    // terminal runs and completed intents, even if nothing is pending.
    for table in ["runs", "leases", "intents"] {
        let count = records
            .project_rows
            .iter()
            .find(|(name, _)| *name == table)
            .map(|(_, count)| *count);
        assert_eq!(count, Some(0), "{vector}: {table}");
    }
    assert_eq!(
        peer_bytes(&Paths::new(fixture.root.path())),
        expected_peer_bytes,
        "{vector}: peer registry and snapshots"
    );
}

async fn observe_and_assign(
    fixture: &Fixture,
    request: &RequestFrame3,
) -> Result<Option<Executed>, ErrorBody> {
    let paths = Paths::new(fixture.root.path());
    Box::pin(
        fixture
            .admit(request)
            .run_complete_task_assignment(&paths, |caller, work| {
                fixture.runtime.write(caller, work)
            }),
    )
    .await
}

async fn applied_assignment(
    fixture: &Fixture,
    request: &RequestFrame3,
    id: &str,
    rev: u64,
) -> String {
    let result = observe_and_assign(fixture, request).await;
    let Some(Executed::Applied(reply)) = result.expect("assignment settles") else {
        panic!("the new assignment applies");
    };
    let task = decoded(&reply);
    assert_eq!(task.entity.assignee.as_deref(), Some(id));
    assert_eq!(task.revision.get(), rev);
    assert_eq!(
        fixture.task(&task.entity.id).await,
        Some((task.entity, rev))
    );
    reply
}

async fn exercise_offline_assignment() {
    let fixture = Fixture::new(vec![
        task_row("tsk_peer", "todo"),
        Entity::Agent(named_agent("agt_local_name", "Bob@w1")),
        Entity::Agent(named_agent("agt_local_id", "agt_x@w1")),
    ])
    .await;
    let paths = Paths::new(fixture.root.path());
    seed_peer(
        &paths,
        "w1",
        &[
            ("agt_x", "Bob"),
            ("agt_y", "a@b"),
            ("agt_z", "dupe"),
            ("agt_a", "dupe"),
        ],
        true,
    )
    .await;
    let before = peer_bytes(&paths);

    let assign = |key, input| assignment("tsk_peer", key, input);
    for (index, (vector, input, id)) in [
        ("S3 remote ID collision", "agt_x@w1", "agt_x@w1"),
        ("S2 local name collision", "Bob@w1", "agt_local_name"),
        ("S4 embedded at sign", "a@b@w1", "agt_y@w1"),
        ("S5 duplicate remote names", "dupe@w1", "agt_z@w1"),
    ]
    .into_iter()
    .enumerate()
    {
        let key = format!("peer-resolution-{index}");
        applied_assignment(
            &fixture,
            &assignment("tsk_peer", &key, input),
            id,
            index as u64 + 2,
        )
        .await;
        assert_offline_assignment_invariants(&fixture, &before, vector).await;
    }
    let remote = assign("offline-id", "agt_y@w1");
    let by_name = assign("offline-name", "a@b@w1");
    applied_assignment(&fixture, &remote, "agt_y@w1", 6).await;
    assert_offline_assignment_invariants(&fixture, &before, "S1 offline ID").await;
    let final_reply = applied_assignment(&fixture, &by_name, "agt_y@w1", 7).await;
    assert_offline_assignment_invariants(&fixture, &before, "S1 offline name").await;

    let (_root, data, project) = fixture.finish().await;
    assert_work(&data, &project, 0, 0, 0);
    let storage = open_storage(&data);
    let persisted = standalone_task(&storage, &project, "tsk_peer").await;
    assert_eq!(persisted, Some((decoded(&final_reply).entity, 7)));
    storage.close().await.expect("close the reopened fixture");
}

#[test]
fn joined_offline_assignment_resolves_ids_names_and_collisions() {
    within(exercise_offline_assignment);
}

async fn expect_assignment_detail(
    fixture: &Fixture,
    request: &RequestFrame3,
    code: ErrorCode,
    message: &str,
) {
    let result = observe_and_assign(fixture, request).await;
    let error = refused(result, code);
    assert_eq!(error.message.as_str(), message);
}

async fn exercise_peer_assignment_replay() {
    let fixture = Fixture::new(vec![
        task_row("tsk_peer", "todo"),
        agent_row("agt_local", None),
    ])
    .await;
    let paths = Paths::new(fixture.root.path());
    let assign = |key, input| assignment("tsk_peer", key, input);
    seed_peer(&paths, "w1", &[("agt_x", "Builder")], true).await;
    seed_peer(&paths, "w2", &[("agt_y", "Other")], true).await;

    let first = assign("peer-first", "agt_x@w1");
    let before = peer_bytes(&paths);
    let stored = applied_assignment(&fixture, &first, "agt_x@w1", 2).await;
    assert_offline_assignment_invariants(&fixture, &before, "S6/S7 initial assignment").await;
    let damage = paths.remotes_dir().join("w2.json");
    std::fs::write(&damage, b"{ damaged").expect("damage the other worker snapshot");
    let damaged = peer_bytes(&paths);
    assert_eq!(
        observe_and_assign(&fixture, &first).await,
        Ok(Some(Executed::Replayed(Some(stored.clone()))))
    );
    assert_offline_assignment_invariants(&fixture, &damaged, "S7 replay with damaged status").await;
    let conflict = observe_and_assign(&fixture, &assign("peer-first", "Builder@w1")).await;
    refused(conflict, ErrorCode::Conflict);
    assert_offline_assignment_invariants(&fixture, &damaged, "N5 same key with changed body").await;
    expect_assignment_detail(
        &fixture,
        &assign("damaged", "agt_x@w1"),
        ErrorCode::General,
        "remote agents could not be read",
    )
    .await;
    assert_offline_assignment_invariants(&fixture, &damaged, "N4 other worker status damaged")
        .await;
    assert_eq!(
        fixture.task("tsk_peer").await,
        Some((decoded(&stored).entity, 2))
    );
    applied_assignment(&fixture, &assign("local", "agt_local"), "agt_local", 3).await;
    assert_offline_assignment_invariants(&fixture, &damaged, "S8 local assignment").await;

    // Remove the registrations while retaining the snapshots as decoys.
    std::fs::write(
        paths.remotes_path(),
        b"[]
",
    )
    .expect("clear the invented registry");
    let unregistered = peer_bytes(&paths);
    assert_eq!(
        observe_and_assign(&fixture, &first).await,
        Ok(Some(Executed::Replayed(Some(stored))))
    );
    assert_offline_assignment_invariants(&fixture, &unregistered, "S6 replay after alias removal")
        .await;
    let retry = assign("peer-retry", "agt_x@w1");
    expect_assignment_detail(
        &fixture,
        &retry,
        ErrorCode::InvalidArguments,
        "Unknown remote agent: agt_x@w1",
    )
    .await;
    assert_offline_assignment_invariants(&fixture, &unregistered, "N2/S9 alias removed").await;

    seed_peer(&paths, "w1", &[("agt_x", "Builder")], true).await;
    let registered = peer_bytes(&paths);
    applied_assignment(&fixture, &retry, "agt_x@w1", 4).await;
    assert_offline_assignment_invariants(&fixture, &registered, "S9 retry with restored alias")
        .await;
    let (_root, data, project) = fixture.finish().await;
    assert_work(&data, &project, 0, 0, 0);
    assert_eq!(
        count(
            &data,
            "SELECT COUNT(*) FROM request_keys WHERE project_id=?1",
            &project
        ),
        3
    );
}

#[test]
fn joined_offline_assignment_replays_across_directory_changes() {
    within(exercise_peer_assignment_replay);
}

async fn exercise_offline_assignment_refusals() {
    let fixture = Fixture::new(vec![task_row("tsk_peer", "todo")]).await;
    let paths = Paths::new(fixture.root.path());
    seed_peer(&paths, "w1", &[("agt_x", "Builder")], true).await;
    seed_peer(&paths, "unknown", &[("agt_x", "Builder")], false).await;
    let decoy = paths.agent_path("agt_decoy").expect("an invented path");
    let decoy_agent = named_agent("agt_decoy", "Decoy@w1");
    let decoy_bytes = serde_json::to_vec(&decoy_agent).expect("encode the invented agent");
    std::fs::create_dir_all(decoy.parent().expect("the agent directory"))
        .expect("create the invented file store");
    std::fs::write(&decoy, &decoy_bytes).expect("write the invented decoy");

    let before = peer_bytes(&paths);
    for (key, input) in [
        ("unknown-agent", "Nobody@w1"),
        ("unregistered-peer", "agt_x@unknown"),
        ("legacy-decoy", "Decoy@w1"),
    ] {
        expect_assignment_detail(
            &fixture,
            &assignment("tsk_peer", key, input),
            ErrorCode::InvalidArguments,
            &format!("Unknown remote agent: {input}"),
        )
        .await;
        assert_offline_assignment_invariants(&fixture, &before, key).await;
    }
    assert_eq!(
        std::fs::read(decoy).expect("the decoy remains"),
        decoy_bytes
    );
    expect_assignment_detail(
        &fixture,
        &assignment("tsk_peer", "unknown-local-id", "agt_missing"),
        ErrorCode::InvalidArguments,
        "Unknown agent ID: \"agt_missing\". No agent with this ID exists.",
    )
    .await;
    assert_offline_assignment_invariants(&fixture, &before, "unknown local ID").await;
    expect_assignment_detail(
        &fixture,
        &assignment("tsk_peer", "unknown-local-name", "Nobody"),
        ErrorCode::InvalidArguments,
        "Unknown agent: \"Nobody\". Use an agent ID (agt_xxx) or an exact agent name.",
    )
    .await;
    assert_offline_assignment_invariants(&fixture, &before, "unknown local name").await;

    expect_assignment_detail(
        &fixture,
        &assignment("tsk_missing", "missing-task", "Nobody@w1"),
        ErrorCode::NotFound,
        "Task not found: tsk_missing",
    )
    .await;
    assert_offline_assignment_invariants(&fixture, &before, "N6 missing task and agent").await;

    let stale = request(
        "task.assign",
        "stale-peer",
        json!({"id": "tsk_peer", "agent_id": "agt_x@w1", "expected_revision": 9}),
    );
    let result = observe_and_assign(&fixture, &stale).await;
    refused(result, ErrorCode::StaleRevision);
    assert_offline_assignment_invariants(&fixture, &before, "N7 stale revision").await;
    assert_eq!(fixture.task("tsk_peer").await.expect("seeded task").1, 1);
    let recovered = assignment("tsk_peer", "stale-peer", "agt_x@w1");
    applied_assignment(&fixture, &recovered, "agt_x@w1", 2).await;
    assert_offline_assignment_invariants(&fixture, &before, "N7 retry with valid revision").await;
    let (_root, data, project) = fixture.finish().await;
    assert_work(&data, &project, 0, 0, 0);
    assert_eq!(
        count(
            &data,
            "SELECT COUNT(*) FROM request_keys WHERE project_id=?1",
            &project
        ),
        1
    );
}

#[test]
fn joined_offline_assignment_refuses_without_old_agent_files_or_new_keys() {
    within(exercise_offline_assignment_refusals);
}

async fn exercise_offline_assignment_rollback() {
    let fixture = Fixture::new(vec![task_row("tsk_peer", "todo")]).await;
    let paths = Paths::new(fixture.root.path());
    seed_peer(&paths, "w1", &[("agt_x", "Builder")], true).await;
    let bytes = peer_bytes(&paths);
    let request = assignment("tsk_peer", "fault-after-update", "agt_x@w1");
    let admitted = fixture.admit(&request);
    let result = Box::pin(
        admitted.run_complete_task_assignment(&paths, |caller, work| {
            fixture.runtime.write(
                caller,
                Box::new(move |unit| {
                    work(unit)?;
                    // Fail after both the update and the key were written in the unit.
                    let row = unit
                        .get(EntityKind::Task, "tsk_peer")?
                        .expect("the edited task");
                    assert_eq!(row.revision.get(), 2);
                    Err(backend())
                }),
            )
        }),
    )
    .await;
    refused(result, ErrorCode::General);
    assert_offline_assignment_invariants(&fixture, &bytes, "N8 rolled-back assignment").await;
    let (_root, data, project) = fixture.finish().await;
    assert_work(&data, &project, 0, 0, 0);
    assert_eq!(
        count(
            &data,
            "SELECT COUNT(*) FROM request_keys WHERE project_id=?1",
            &project
        ),
        0
    );
    let storage = open_storage(&data);
    let (task, revision) = standalone_task(&storage, &project, "tsk_peer")
        .await
        .expect("the reopened seeded task");
    assert_eq!(task.assignee, None);
    assert_eq!(revision, 1);
    let prepared = LocalTaskChange::prepare_complete_assignment(&request.req, &paths)
        .await
        .expect("an assignment to retry");
    let result = execute_change(
        &storage,
        owner(&project),
        |_| Ok(()),
        &request,
        NOW,
        move |unit| handled(prepared.apply(unit, None)),
    )
    .await
    .expect("the same key can now apply");
    assert!(matches!(result, Executed::Applied(_)));
    storage.close().await.expect("close the reopened fixture");
    assert_eq!(peer_bytes(&paths), bytes);
    assert_work(&data, &project, 0, 0, 0);
}

#[test]
fn joined_offline_assignment_rolls_back_the_update_and_key_together() {
    within(exercise_offline_assignment_rollback);
}

async fn exercise_peer_assignment_projects() {
    let one = Fixture::new(vec![task_row("tsk_peer", "todo")]).await;
    let two = Fixture::new(vec![task_row("tsk_peer", "todo")]).await;
    for (fixture, id) in [(&one, "agt_x"), (&two, "agt_y")] {
        let paths = Paths::new(fixture.root.path());
        seed_peer(&paths, "w1", &[(id, "Builder")], true).await;
    }
    let request = assignment("tsk_peer", "same-key", "Builder@w1");
    let one_before = peer_bytes(&Paths::new(one.root.path()));
    let two_before = peer_bytes(&Paths::new(two.root.path()));
    for (fixture, id) in [(&one, "agt_x@w1"), (&two, "agt_y@w1")] {
        applied_assignment(fixture, &request, id, 2).await;
        assert_offline_assignment_invariants(&one, &one_before, id).await;
        assert_offline_assignment_invariants(&two, &two_before, id).await;
    }
    for fixture in [one, two] {
        let (_root, data, project) = fixture.finish().await;
        assert_work(&data, &project, 0, 0, 0);
    }
}

#[test]
fn joined_offline_assignment_uses_only_the_served_project_directory() {
    within(exercise_peer_assignment_projects);
}

async fn exercise_stopped_peer_assignment() {
    let fixture = Fixture::new(vec![task_row("tsk_peer", "todo")]).await;
    let paths = Paths::new(fixture.root.path());
    seed_peer(&paths, "w1", &[("agt_x", "Builder")], true).await;
    let before = peer_bytes(&paths);
    let request = assignment("tsk_peer", "stop-after-observation", "agt_x@w1");
    let admitted = fixture.admit(&request);
    let result = Box::pin(admitted.run_prepared_task_assignment(
        async |request| {
            let change = LocalTaskChange::prepare_complete_assignment(request, &paths).await;
            assert!(change.is_some());
            let report = fixture.runtime.shutdown().await;
            assert!(report.workspace_outstanding.is_empty());
            change
        },
        |caller, work| fixture.runtime.write(caller, work),
    ))
    .await;
    refused(result, ErrorCode::ShuttingDown);
    assert_eq!(
        peer_bytes(&paths),
        before,
        "N10: peer registry and snapshots"
    );
    // Shutdown sealed the runtime's read admission. Count all three tables
    // immediately after releasing and reopening the fixture database.
    let (_root, data, project) = fixture.finish().await;
    assert_work(&data, &project, 0, 0, 0);
    assert_eq!(
        count(
            &data,
            "SELECT COUNT(*) FROM request_keys WHERE project_id=?1",
            &project
        ),
        0
    );
    let storage = open_storage(&data);
    let (task, revision) = standalone_task(&storage, &project, "tsk_peer")
        .await
        .expect("the stopped task remains");
    assert_eq!(task.assignee, None);
    assert_eq!(revision, 1);
    storage.close().await.expect("close the reopened fixture");
}

#[test]
fn joined_offline_assignment_refuses_stop_after_observation() {
    within(exercise_stopped_peer_assignment);
}

async fn exercise_assignment_admission() {
    let fixture = Fixture::new(vec![task_row("tsk_peer", "todo")]).await;
    let paths = Paths::new(fixture.root.path());
    seed_peer(&paths, "w1", &[("agt_x", "Builder")], true).await;
    std::fs::write(paths.remotes_dir().join("w1.json"), b"{ damaged")
        .expect("damage the invented snapshot");
    let before = peer_bytes(&paths);
    let request = assignment("tsk_peer", "inadmissible", "agt_x@w1");
    let mut worker = worker();
    worker.project = fixture.served.key.clone();
    let worker = Authenticated {
        session_id: fixture.connection.session_id,
        caller: worker,
        lease: None,
    };
    let served = Served {
        project: &fixture.served.key,
        lease: None,
        now_ms: NOW,
    };
    let lease = Lease {
        task: "tsk_peer".into(),
        agent: "agt_local".into(),
        run: "run_peer_fixture".into(),
        lineage: "peer-fixture-lineage".into(),
        epoch: 1,
        expires_at: NOW + 100,
    };
    for (vector, admission) in [
        (
            "N1 worker",
            AdmittedChange::admit(&served, &fixture.connection, Some(&worker), &request),
        ),
        ("N1 task", fixture.admit_task(&request, &lease, &lease)),
    ] {
        let result = match admission {
            Ok(admitted) => {
                Box::pin(admitted.run_prepared_task_assignment(
                    async |_| panic!("a refused caller must not reach directory observation"),
                    unexpected_writer,
                ))
                .await
            }
            Err(error) => Err(error),
        };
        refused(result, ErrorCode::NotPermitted);
        assert_offline_assignment_invariants(&fixture, &before, vector).await;
    }
    let (task, rev) = fixture
        .task("tsk_peer")
        .await
        .expect("the seeded task remains");
    assert_eq!(task.assignee, None);
    assert_eq!(rev, 1);
    assert_eq!(peer_bytes(&paths), before);
    let (_root, data, project) = fixture.finish().await;
    assert_work(&data, &project, 0, 0, 0);
    assert_eq!(
        count(
            &data,
            "SELECT COUNT(*) FROM request_keys WHERE project_id=?1",
            &project
        ),
        0
    );
}

#[test]
fn joined_offline_assignment_admits_before_observing_the_directory() {
    within(exercise_assignment_admission);
}

async fn exercise_assignment_observation_without_writer() {
    let fixture = Fixture::new(vec![task_row("tsk_peer", "todo")]).await;
    let paths = Paths::new(fixture.root.path());
    seed_peer(&paths, "w1", &[("agt_x", "Builder")], true).await;
    let before = peer_bytes(&paths);
    let request = assignment("tsk_peer", "pending-observation", "agt_x@w1");
    let (observing, observation_started) = tokio::sync::oneshot::channel();
    let (resume, resume_observation) = tokio::sync::oneshot::channel();
    let assignment = fixture.admit(&request).run_prepared_task_assignment(
        async move |request| {
            observing.send(()).expect("the other write is waiting");
            resume_observation.await.expect("the other write committed");
            LocalTaskChange::prepare_complete_assignment(request, &paths).await
        },
        |caller, work| fixture.runtime.write(caller, work),
    );
    let other_write = async {
        observation_started.await.expect("observation started");
        fixture
            .write(|unit| {
                unit.create(task_row("tsk_unrelated", "todo"))?;
                Ok(())
            })
            .await;
        assert!(fixture.task("tsk_unrelated").await.is_some());
        resume.send(()).expect("the observation is still pending");
    };
    let (result, ()) = tokio::join!(Box::pin(assignment), other_write);
    let Some(Executed::Applied(reply)) = result.expect("assignment settles") else {
        panic!("the offline assignment applies after observation");
    };
    assert_eq!(decoded(&reply).entity.assignee.as_deref(), Some("agt_x@w1"));
    assert_offline_assignment_invariants(&fixture, &before, "held observer assignment").await;
    let (_root, data, project) = fixture.finish().await;
    assert_work(&data, &project, 0, 0, 0);
}

#[test]
fn joined_offline_assignment_observes_without_holding_the_writer() {
    within(exercise_assignment_observation_without_writer);
}

#[test]
fn local_reassignment_leaves_the_original_lease_finishable() {
    within(|| reassignment_finishes("agt_replacement", "agt_replacement"));
}

#[test]
fn qualified_reassignment_leaves_the_original_lease_finishable() {
    within(|| reassignment_finishes("worker@invented", "agt_one@invented"));
}

async fn reassignment_finishes(address: &str, expected: &str) {
    use orch_core::store::leases::ClaimedRunOutcome;
    use orch_core::test_support::{make_agent, make_run, make_task};
    use orch_domain::{AgentStatus, RunStatus};
    use orch_infra::data_dir::{
        confined::ConfinedDir,
        spool::{FinishPolicy, FinishRecordV2, FinishSpool, FinishUsage},
    };

    const TASK: &str = "tsk_running";
    const AGENT: &str = "agt_original";
    const RUN: &str = "run_original";
    let root = tempfile::tempdir().expect("a new invented project");
    let path = root.path();
    let paths = Paths::new(path);
    let data_path = path.join("data");
    std::fs::create_dir(paths.root()).expect("initialize the synthetic project");
    let mut served = ServedProject::from_root(path);
    let caller = owner(&served.key);
    seed_peer(&paths, "invented", &[("agt_one", "worker")], true).await;
    let storage = open_storage(&data_path);
    let now = orch_core::clock::Clock::now_ms(&orch_infra::clock::SystemClock);
    let lease = storage
        .transaction(caller.clone(), Lane::Entities, move |unit| {
            let mut task = make_task();
            task.id = TASK.into();
            task.assignee = Some(AGENT.into());
            task.status = TaskStatus::InProgress;
            task.attempts = 1;
            unit.create(Entity::Task(Box::new(task)))?;

            let mut old = make_agent();
            old.id = AGENT.into();
            old.status = AgentStatus::Running;
            old.current_task = Some(TASK.into());
            unit.create(Entity::Agent(Box::new(old)))?;
            let mut replacement = make_agent();
            replacement.id = "agt_replacement".into();
            replacement.name = "replacement".into();
            unit.create(Entity::Agent(Box::new(replacement)))?;

            let mut run = make_run();
            run.id = RUN.into();
            run.task_id = TASK.into();
            run.agent_id = AGENT.into();
            run.status = RunStatus::Running;
            run.attempt = 1;
            run.workspace_path.clear();
            run.prompt.clear();
            // A finish checks both the lease and the run's persisted claim epoch.
            let ClaimedRunOutcome::Granted { lease, .. } = unit.allocate_claimed_run(run, now)?
            else {
                panic!("claim the synthetic execution")
            };
            Ok(lease)
        })
        .await
        .expect("store a synthetic execution without dispatch");

    let request = request(
        "task.assign",
        "leased-assign",
        json!({
            "id": TASK, "agent_id": address, "expected_revision": 1,
        }),
    );
    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let authenticated = Authenticated {
        session_id: connection.session_id,
        caller: caller.clone(),
        lease: None,
    };
    let facts = Served {
        project: &served.key,
        lease: None,
        now_ms: now,
    };
    let admitted = AdmittedChange::admit(&facts, &connection, Some(&authenticated), &request)
        .expect("admit assignment as the owner");
    let write = async |caller, work| {
        Ok(storage
            .retained_write(caller, Lane::Entities, None)
            .attempt(work)
            .await?)
    };
    let reply = if address.contains('@') {
        Box::pin(admitted.run_complete_task_assignment(&paths, write)).await
    } else {
        Box::pin(admitted.run_local_task_edit(write)).await
    };
    let Some(Executed::Applied(reply)) = reply.expect("assignment settles") else {
        panic!("assignment applies before the original run finishes");
    };
    let task = decoded(&reply).entity;
    assert_eq!(task.assignee.as_deref(), Some(expected));
    assert_eq!(task.status, TaskStatus::InProgress);
    let view = storage
        .read(caller.clone())
        .await
        .expect("open the reassigned snapshot");
    assert_eq!(
        view.read_lease(TASK).await.expect("read exact task lease"),
        Some(lease.clone())
    );
    assert_eq!(
        view.read_agent_lease(AGENT)
            .await
            .expect("read exact agent lease"),
        Some(lease.clone())
    );
    drop(view);

    let directory = ConfinedDir::open(&data_path).expect("open synthetic data");
    let spool = FinishSpool::open(&directory).expect("open synthetic finish spool");
    let record = FinishRecordV2 {
        project: served.key.clone(),
        run: RUN.into(),
        task: TASK.into(),
        agent: AGENT.into(),
        lineage: lease.lineage.clone(),
        epoch: lease.epoch,
        status: RunStatus::Succeeded,
        finished_at: orch_core::clock::iso_from_epoch_ms(now),
        result: Some("synthetic success".into()),
        error: None,
        error_kind: None,
        tokens: None,
        usage: FinishUsage::default(),
        last_event_number: None,
        event_gaps: Vec::new(),
        policy: FinishPolicy {
            attempt: 1,
            max_attempts: 3,
            task_autonomous: false,
            remote_controlled: false,
            approval_policy: None,
            completion_override: None,
            local_accounting: false,
            runtime_ms: 0,
            remove_workspace: false,
            now_ms: now,
            retry: None,
        },
    };
    spool
        .write_checked(&record)
        .expect("park the original run's finish");
    storage.close().await.expect("close the seed database");
    drop(storage);

    // The runtime applies the recorded finish without enabling dispatch.
    use std::os::unix::fs::PermissionsExt;
    let image = path.join("unused-held-image");
    std::fs::write(&image, b"synthetic placeholder").expect("create unused bootstrap fixture");
    std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o500))
        .expect("prepare bootstrap fixture mode");
    served.reopen_as = Some(caller.clone());
    let runtime = Box::pin(start(path, &data_path, &served)).await;
    let expected = expected.to_owned();
    runtime
        .read(caller, move |view| {
            Box::pin(async move {
                let task = view
                    .get(EntityKind::Task, TASK)
                    .await
                    .expect("read the task")
                    .expect("task remains");
                let agent = view
                    .get(EntityKind::Agent, AGENT)
                    .await
                    .expect("read the agent")
                    .expect("agent remains");
                let run = view
                    .get(EntityKind::Run, RUN)
                    .await
                    .expect("read the run")
                    .expect("run remains");
                let (Entity::Task(task), Entity::Agent(agent), Entity::Run(run)) =
                    (task.entity, agent.entity, run.entity)
                else {
                    panic!("expected the original task, agent and run");
                };
                assert_eq!(task.assignee.as_deref(), Some(expected.as_str()));
                assert_eq!(task.status, TaskStatus::Review);
                assert_eq!(agent.current_task, None);
                assert_eq!(agent.status, AgentStatus::Idle);
                assert_eq!(run.status, RunStatus::Succeeded);
                assert!(
                    view.read_lease(TASK)
                        .await
                        .expect("read task lease")
                        .is_none()
                );
                assert!(
                    view.read_agent_lease(AGENT)
                        .await
                        .expect("read agent lease")
                        .is_none()
                );
            })
        })
        .await
        .expect("read the settled execution");
    assert!(
        spool
            .select_exact(&record)
            .expect("check the exact finish")
            .is_none()
    );
    Box::pin(stop_and_reopen(runtime, &data_path)).await;
}

async fn exercise_task_created_event_post_commit_invariants() {
    use orch_domain::OrchestratorEvent;
    use orch_engine::container::OperationBoundary;
    use orch_engine::container::commit::{CommitAction, CommitChange, CommitStore, Publication};

    let fixture = Fixture::new(vec![agent_row("agt_owner", None)]).await;
    let boundary = Arc::new(OperationBoundary::new());
    let publications = Arc::new(Mutex::new(Vec::<Publication>::new()));
    let published = Arc::clone(&publications);
    boundary.set_publisher(Some(Arc::new(move |publication| {
        published
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(publication.clone());
    })));

    let take_publications = || {
        std::mem::take(
            &mut *publications
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    };

    // 1. Fresh commit emits Commit (entity-level Created) then Bus(TaskCreated) once.
    let fresh = request(
        "task.create",
        "event-post-commit-fresh",
        json!({"title": "Observed task", "assignee": "agt_owner", "goal_id": "goal_p13"}),
    );
    let ids: Arc<dyn IdGenerator> = Scripted::new(["tsk_p13_one"]);
    let outcome = crate::ops::authorization::joined_router::with_task_created_boundary(
        &boundary,
        fixture.create(fixture.admit(&fresh), Arc::clone(&ids), ROOMY),
    )
    .await;
    let Some(Executed::Applied(reply)) = outcome.value.expect("fresh task.create commits") else {
        panic!("fresh task.create must apply");
    };
    let created = decoded(&reply).entity;
    assert_eq!(created.id, "tsk_p13_one");

    let emitted = take_publications();
    assert_eq!(
        emitted.len(),
        2,
        "commit must publish Commit then Bus(TaskCreated) once: {emitted:?}"
    );
    let Publication::Commit(record) = &emitted[0] else {
        panic!("first publication must be Commit: {:?}", emitted[0]);
    };
    assert_eq!(record.changes.len(), 1, "one entity change: {record:?}");
    assert_eq!(record.changes[0].store, CommitStore::Tasks);
    assert_eq!(record.changes[0].id.as_deref(), Some("tsk_p13_one"));
    assert_eq!(record.changes[0].action, CommitAction::Created);
    assert_eq!(
        record.changes[0]
            .new
            .as_ref()
            .and_then(|m| m.goal_id.as_deref()),
        Some("goal_p13")
    );
    assert_eq!(
        record.changes[0]
            .new
            .as_ref()
            .and_then(|m| m.agent_id.as_deref()),
        Some("agt_owner")
    );
    assert!(
        matches!(
            &emitted[1],
            Publication::Bus(event)
                if matches!(
                    event.as_ref(),
                    OrchestratorEvent::TaskCreated { task }
                        if task.id == "tsk_p13_one" && task.title == "Observed task"
                )
        ),
        "second publication must be Bus(TaskCreated): {:?}",
        emitted[1]
    );

    // 2. Replay of the same request key emits zero TaskCreated events and zero commits.
    let replay_outcome = crate::ops::authorization::joined_router::with_task_created_boundary(
        &boundary,
        fixture.create(
            fixture.admit(&fresh),
            Scripted::new(["tsk_p13_unused"]),
            ROOMY,
        ),
    )
    .await;
    assert_eq!(
        replay_outcome.value.expect("replay succeeds"),
        Some(Executed::Replayed(Some(reply.clone())))
    );
    assert!(
        take_publications().is_empty(),
        "replay must emit no publication"
    );

    // 3. Rollback / refusal: blank title, disk floor shortage, and key mismatch emit zero events.
    let blank = request(
        "task.create",
        "event-rollback-blank",
        json!({"title": "   "}),
    );
    let blank_outcome = crate::ops::authorization::joined_router::with_task_created_boundary(
        &boundary,
        fixture.create(
            fixture.admit(&blank),
            Scripted::new(["tsk_p13_blank"]),
            ROOMY,
        ),
    )
    .await;
    refused(blank_outcome.value, ErrorCode::InvalidArguments);
    assert!(
        take_publications().is_empty(),
        "blank title rollback emits no publication"
    );

    let full = request(
        "task.create",
        "event-rollback-disk",
        json!({"title": "No disk"}),
    );
    let full_outcome = crate::ops::authorization::joined_router::with_task_created_boundary(
        &boundary,
        fixture.create(fixture.admit(&full), Scripted::new(["tsk_p13_full"]), FULL),
    )
    .await;
    refused(full_outcome.value, ErrorCode::QuotaExceeded);
    assert!(
        take_publications().is_empty(),
        "disk shortage rollback emits no publication"
    );

    let mismatch = request(
        "task.create",
        "event-post-commit-fresh",
        json!({"title": "Different body"}),
    );
    let mismatch_outcome = crate::ops::authorization::joined_router::with_task_created_boundary(
        &boundary,
        fixture.create(
            fixture.admit(&mismatch),
            Scripted::new(["tsk_p13_mismatch"]),
            ROOMY,
        ),
    )
    .await;
    refused(mismatch_outcome.value, ErrorCode::Conflict);
    assert!(
        take_publications().is_empty(),
        "key mismatch emits no publication"
    );

    // 4. Writer failures (stopping, backend failure, and unknown/lost receipt) emit zero TaskCreated.
    let stopping_req = request(
        "task.create",
        "event-fail-stopping",
        json!({"title": "Stop"}),
    );
    let stopping_outcome = crate::ops::authorization::joined_router::with_task_created_boundary(
        &boundary,
        fixture.admit(&stopping_req).run_local_task_create(
            Scripted::new(["tsk_p13_stop"]),
            async move |_| Ok(ROOMY),
            |_, _| async { Err(NativeReadError::Stopping) },
        ),
    )
    .await;
    refused(stopping_outcome.value, ErrorCode::ShuttingDown);
    assert!(
        take_publications().is_empty(),
        "stopping failure emits no publication"
    );

    let failed_req = request(
        "task.create",
        "event-fail-storage",
        json!({"title": "Fail"}),
    );
    let failed_outcome = crate::ops::authorization::joined_router::with_task_created_boundary(
        &boundary,
        fixture.admit(&failed_req).run_local_task_create(
            Scripted::new(["tsk_p13_fail"]),
            async move |_| Ok(ROOMY),
            |_, _| async { Err(NativeReadError::Store(backend())) },
        ),
    )
    .await;
    refused(failed_outcome.value, ErrorCode::General);
    assert!(
        take_publications().is_empty(),
        "not-started write failure emits no publication"
    );

    let lost_req = request(
        "task.create",
        "event-fail-unknown",
        json!({"title": "Lost"}),
    );
    let lost_outcome = crate::ops::authorization::joined_router::with_task_created_boundary(
        &boundary,
        fixture.unreceipted(&lost_req),
    )
    .await;
    let lost_err = lost_outcome
        .value
        .expect_err("unknown write must return error");
    assert_eq!(lost_err.execution, Execution::Unknown);
    let lost_publications = take_publications();
    assert!(
        lost_publications
            .iter()
            .all(|p| !matches!(p, Publication::Bus(_))),
        "unknown outcome must never publish a Bus event: {lost_publications:?}"
    );
    assert!(
        lost_publications.iter().any(|p| matches!(
            p,
            Publication::Commit(record) if record.changes == [CommitChange::store_wide(CommitStore::Tasks)]
        )),
        "unknown outcome retains store-wide cache invalidation: {lost_publications:?}"
    );

    let (_root, data, project) = fixture.finish().await;
    assert_work(&data, &project, 0, 0, 0);
}

#[test]
fn joined_task_create_emits_post_commit_once_and_never_on_rollback_failure_or_replay() {
    within(exercise_task_created_event_post_commit_invariants);
}
