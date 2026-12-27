//! Goal changes through the joined writer, against invented SQLite rows.
//! Nothing here gives out work.

use std::path::{Path, PathBuf};
use std::time::Duration;

use orch_core::store::intents::IntentPayload;
use orch_core::store::leases::Lease;
use orch_core::store::request_keys::{KeyCheck, RequestScope};
use orch_core::store::{
    Caller, Entity, EntityKind, Filter, Lane, PageRequest, Storage, StorageExt, StoreError,
    WriteWork,
};
use orch_domain::{Goal, GoalStatus, TaskStatus};
use orch_engine::NativeReadError;
use orch_engine::container::NativeRuntime;
use orch_engine::disk_floor::FilesystemSpace;
use orch_infra::data_dir::DataDir;
use orch_infra::sqlite::{ConnectionRole, Synchronous, WriteAttempt, open_connection};
use orch_infra::storage::Paths;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::revision::Versioned;
use serde_json::{Value, json};

use super::super::{ServedProject, holder, start, stop_and_reopen, within};
use super::{NOW, OTHER, open_storage, owner};
use crate::ops::OpContext;
use crate::ops::authorization::joined_changes::AdmittedChange;
use crate::ops::authorization::session::{Authenticated, Served};
use crate::ops::authorization::tests::{session, task};
use crate::ops::protocol3::{Executed, request_hash};

const NOW_TEXT: &str = "2026-01-01T00:00:00.000Z";
const SEEDED: &str = "2025-12-01T00:00:00.000Z";
const ROOMY: FilesystemSpace = FilesystemSpace {
    available_bytes: 1 << 40,
    total_bytes: 1 << 40,
};
const FULL: FilesystemSpace = FilesystemSpace {
    available_bytes: 0,
    total_bytes: 1 << 40,
};

fn request(op: &str, key: &str, args: Value) -> RequestFrame3 {
    RequestFrame3::parse(
        &json!({"id": 7, "key": format!("joined-goal-fixture-{key}"), "req": {
            "op": op, "args": args
        }})
        .to_string(),
    )
    .expect("the goal request decodes")
}

fn goal_row(id: &str, status: &str, assignee: Option<&str>) -> Entity {
    Entity::Goal(Box::new(
        serde_json::from_value(json!({
            "id": id, "title": "Seeded goal", "description": "seeded", "status": status,
            "assignee": assignee, "created_at": SEEDED, "updated_at": SEEDED
        }))
        .expect("the synthetic goal is valid"),
    ))
}

fn agent_row(id: &str, autonomous: Option<bool>) -> Entity {
    let mut row = json!({
        "id": id, "name": id, "status": "idle", "adapter": "shell", "config": {},
        "stats": {"tasks_completed": 0, "tasks_failed": 0, "total_runs": 0, "total_runtime_ms": 0}
    });
    if let Some(autonomous) = autonomous {
        row["autonomous"] = json!(autonomous);
    }
    Entity::Agent(Box::new(
        serde_json::from_value(row).expect("the synthetic agent is valid"),
    ))
}

fn task_row(id: &str, status: &str, goal: &str, labels: &[&str]) -> Entity {
    Entity::Task(Box::new(
        serde_json::from_value(json!({
            "id": id, "title": "Seeded task", "description": "", "status": status,
            "priority": 2, "labels": labels, "goalId": goal, "created_at": SEEDED,
            "updated_at": SEEDED, "attempts": 0, "max_attempts": 3
        }))
        .expect("the synthetic task is valid"),
    ))
}

/// The other project's rows share their ids with rows the tests change.
fn foreign_rows() -> [Entity; 2] {
    [
        goal_row("goal_shared_id", "active", Some("agt_shared_id")),
        agent_row("agt_shared_id", None),
    ]
}

fn decoded(result: &str) -> Versioned<Goal> {
    serde_json::from_str(result).expect("the outcome is a versioned goal")
}

fn refused<T: std::fmt::Debug>(reply: Result<T, ErrorBody>, code: ErrorCode) -> ErrorBody {
    let error = reply.expect_err("the change must be refused");
    assert_eq!(error.code, code);
    assert_eq!(error.execution, Execution::NotExecuted);
    error
}

pub(super) fn unexpected_writer(
    _: Caller,
    _: WriteWork,
) -> std::future::Ready<Result<WriteAttempt, NativeReadError>> {
    panic!("a refused or held request reached the writer")
}

/// Every intent row of `project`, finished ones included, which the port's
/// pending reader leaves out.
fn all_intents(data: &Path, project: &str) -> i64 {
    let directory = DataDir::acquire(data, &holder()).expect("the stopped fixture is free");
    let connection = open_connection(&directory, ConnectionRole::Reader, Synchronous::Normal)
        .expect("the fixture database opens for counting");
    connection
        .query_row(
            "SELECT COUNT(*) FROM intents WHERE project_id=?1",
            [project],
            |row| row.get(0),
        )
        .expect("the intent rows are counted")
}

/// No run, lease or intent, in the port's view and in the whole table.
async fn assert_no_work(data: &Path, project: &str) {
    let storage = open_storage(data);
    let view = storage
        .read(owner(project))
        .await
        .expect("the project can be reopened");
    assert!(
        view.list(
            &Filter::Runs {
                task: None,
                agent: None,
                finished_since: None,
            },
            &PageRequest::default(),
        )
        .await
        .expect("the stored runs are readable")
        .items
        .is_empty()
    );
    assert!(
        view.read_leases()
            .await
            .expect("the stored leases are readable")
            .is_empty()
    );
    drop(view);
    storage.close().await.expect("the reopened fixture closes");
    drop(storage);
    assert_eq!(all_intents(data, project), 0);
}

struct Fixture {
    root: tempfile::TempDir,
    data: PathBuf,
    served: ServedProject,
    runtime: NativeRuntime,
    connection: OpContext,
    authenticated: Authenticated,
    decoys: Vec<(PathBuf, Vec<u8>)>,
}

impl Fixture {
    async fn new(rows: Vec<Entity>) -> Self {
        let root = tempfile::tempdir().expect("an invented project");
        std::fs::create_dir(root.path().join(".orchestry")).expect("create the project marker");
        let served = ServedProject::from_root(root.path());
        let data = root.path().join("data");

        let paths = Paths::new(root.path());
        let decoys: Vec<(PathBuf, Vec<u8>)> = [
            (
                paths.goal_path("goal_edit"),
                json!({"title": "File decoy"}).to_string(),
            ),
            (
                paths.agent_path("agt_lead"),
                json!({"name": "File decoy"}).to_string(),
            ),
        ]
        .into_iter()
        .map(|(path, text)| (path.expect("a valid decoy ID"), text.into_bytes()))
        .collect();
        for (path, bytes) in &decoys {
            std::fs::create_dir_all(path.parent().expect("the decoy has a parent"))
                .expect("create the decoy directory");
            std::fs::write(path, bytes).expect("write the decoy");
        }

        let storage = open_storage(&data);
        storage
            .transaction(owner(OTHER), Lane::Entities, |unit| {
                for row in foreign_rows() {
                    unit.create(row)?;
                }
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
        let runtime = start(root.path(), &data, &served).await;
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
            decoys,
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

    /// Run with `space` as the measurement. Only creation may ask for one.
    async fn run_on(
        &self,
        request: &RequestFrame3,
        space: Result<FilesystemSpace, ()>,
    ) -> Result<Option<Executed>, ErrorBody> {
        let creates = request.req.name() == "goal.create";
        self.admit(request)
            .run_goal_change(
                async move |_| {
                    assert!(creates, "only creation is measured");
                    space.map_err(|()| StoreError::Unrepresentable)
                },
                |caller, work| self.runtime.write(caller, work),
            )
            .await
    }

    async fn run(&self, request: &RequestFrame3) -> Result<Option<Executed>, ErrorBody> {
        self.run_on(request, Ok(ROOMY)).await
    }

    async fn applied(&self, request: &RequestFrame3) -> String {
        let Some(Executed::Applied(result)) =
            self.run(request).await.expect("the goal change settles")
        else {
            panic!("the goal change must apply");
        };
        result
    }

    async fn assert_replay(&self, request: &RequestFrame3, result: &str) {
        assert_eq!(
            self.run(request).await.expect("the same key replays"),
            Some(Executed::Replayed(Some(result.to_owned())))
        );
    }

    /// Neither refused nor applied: the request is outside this cut.
    async fn assert_held(&self, request: &RequestFrame3) {
        assert_eq!(
            self.admit(request)
                .run_goal_change(
                    async |_| panic!("a held request is not measured"),
                    unexpected_writer
                )
                .await
                .expect("the private cut declines the request"),
            None
        );
    }

    /// A task holding a live lease is refused before the writer, so before any
    /// key lookup.
    async fn assert_task_refused(&self, request: &RequestFrame3) {
        let lease = Lease {
            task: "tsk_1".into(),
            agent: "agt_1".into(),
            run: "run_1".into(),
            lineage: "lineage".into(),
            epoch: 1,
            expires_at: NOW + 100,
        };
        let facts = Served {
            project: &self.served.key,
            lease: Some(&lease),
            now_ms: NOW,
        };
        let authenticated = Authenticated {
            session_id: self.connection.session_id,
            caller: Caller {
                project: self.served.key.clone(),
                ..task()
            },
            lease: Some(lease.clone()),
        };
        let outcome =
            match AdmittedChange::admit(&facts, &self.connection, Some(&authenticated), request) {
                Err(error) => Err(error),
                Ok(admitted) => {
                    admitted
                        .run_goal_change(
                            async |_| panic!("a refused principal is not measured"),
                            unexpected_writer,
                        )
                        .await
                }
            };
        refused(outcome, ErrorCode::NotPermitted);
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

    async fn goal(&self, id: &str) -> Option<(Goal, u64)> {
        self.stored(EntityKind::Goal, id)
            .await
            .map(|(entity, revision)| {
                let Entity::Goal(goal) = entity else {
                    panic!("the row is a goal");
                };
                (*goal, revision)
            })
    }

    async fn autonomous(&self, id: &str) -> Option<bool> {
        let (Entity::Agent(agent), _) = self
            .stored(EntityKind::Agent, id)
            .await
            .expect("the agent is stored")
        else {
            panic!("the row is an agent");
        };
        agent.autonomous
    }

    async fn goal_count(&self) -> usize {
        self.runtime
            .read(owner(&self.served.key), |snapshot| {
                Box::pin(async move {
                    snapshot
                        .list(&Filter::Goals { status: None }, &PageRequest::default())
                        .await
                        .expect("the goals are readable")
                        .items
                        .len()
                })
            })
            .await
            .expect("the joined read settles")
    }

    /// Stop, reopen and check what no goal change may touch.
    async fn finish(self) -> (tempfile::TempDir, PathBuf, String) {
        stop_and_reopen(self.runtime, &self.data).await;
        let storage = open_storage(&self.data);
        let view = storage
            .read(owner(OTHER))
            .await
            .expect("open the other project");
        for expected in foreign_rows() {
            let row = view
                .get(expected.kind(), expected.id())
                .await
                .expect("read the other project")
                .expect("the other project's row exists");
            assert_eq!(row.revision.get(), 1);
            assert_eq!(row.entity, expected);
        }
        drop(view);
        storage.close().await.expect("close the reopened fixture");
        drop(storage);
        assert_no_work(&self.data, &self.served.key).await;
        assert_no_work(&self.data, OTHER).await;
        for (path, bytes) in &self.decoys {
            assert_eq!(&std::fs::read(path).expect("read the file decoy"), bytes);
            let siblings = std::fs::read_dir(path.parent().expect("the decoy has a parent"))
                .expect("list the legacy directory")
                .count();
            assert_eq!(siblings, 1, "no change writes a legacy file");
        }
        (self.root, self.data, self.served.key)
    }
}

async fn exercise_creation() {
    let fixture = Fixture::new(vec![agent_row("agt_lead", None)]).await;
    let create = |key, args| request("goal.create", key, args);
    let first = create(
        "create",
        json!({"title": "  Ship it ", "description": " body ", "assignee": "agt_lead"}),
    );

    // Under the floor, or unmeasured, nothing is stored and the key stays free.
    let full = refused(
        fixture.run_on(&first, Ok(FULL)).await,
        ErrorCode::QuotaExceeded,
    );
    assert_eq!(full.message.as_str(), "free disk space is below the floor");
    refused(fixture.run_on(&first, Err(())).await, ErrorCode::General);
    assert_eq!(fixture.goal_count().await, 0);
    assert_eq!(fixture.autonomous("agt_lead").await, None);

    let result = fixture.applied(&first).await;
    let made = decoded(&result);
    assert_eq!(made.revision.get(), 1);
    assert!(made.entity.id.starts_with("goal_"));
    assert_eq!(made.entity.title, "Ship it");
    assert_eq!(made.entity.description, "body");
    assert_eq!(made.entity.status, GoalStatus::Active);
    assert_eq!(made.entity.assignee.as_deref(), Some("agt_lead"));
    assert_eq!(made.entity.created_at, NOW_TEXT);
    assert_eq!(made.entity.updated_at.as_deref(), Some(NOW_TEXT));
    assert_eq!(
        fixture.goal(&made.entity.id).await,
        Some((made.entity.clone(), 1))
    );
    assert_eq!(fixture.autonomous("agt_lead").await, Some(true));

    fixture.assert_task_refused(&first).await;
    // A stored key is answered even under the floor.
    assert_eq!(
        fixture.run_on(&first, Ok(FULL)).await.expect("a replay"),
        Some(Executed::Replayed(Some(result)))
    );
    refused(
        fixture
            .run(&create("create", json!({"title": "Another"})))
            .await,
        ErrorCode::Conflict,
    );
    let blank = refused(
        fixture
            .run(&create(
                "blank",
                json!({"title": " \t", "assignee": "agt_lead"}),
            ))
            .await,
        ErrorCode::InvalidArguments,
    );
    assert_eq!(blank.message.as_str(), "Goal title is required");
    assert_eq!(fixture.goal_count().await, 1);

    // The refusal stored no key. A missing assignee changes no agent.
    let missing = fixture
        .applied(&create(
            "blank",
            json!({"title": "Unstaffed", "assignee": "agt_missing"}),
        ))
        .await;
    assert_eq!(
        decoded(&missing).entity.assignee.as_deref(),
        Some("agt_missing")
    );
    let alone = fixture
        .applied(&create("alone", json!({"title": "Alone"})))
        .await;
    assert_eq!(decoded(&alone).entity.assignee, None);
    assert_eq!(fixture.goal_count().await, 3);

    let (_root, data, project) = fixture.finish().await;
    // The intent count does see a finished intent, written through storage.
    let storage = open_storage(&data);
    storage
        .transaction(owner(&project), Lane::Entities, |unit| {
            let intent = unit.add_intent(
                &IntentPayload::WorkspaceRemove {
                    task: "tsk_control".into(),
                },
                NOW,
            )?;
            unit.finish_intent(intent.id, NOW)?;
            Ok(())
        })
        .await
        .expect("the control intent commits");
    let view = storage
        .read(owner(&project))
        .await
        .expect("open the control");
    assert!(
        view.read_pending_intents(0, 1)
            .await
            .expect("the pending intents are readable")
            .is_empty()
    );
    drop(view);
    storage.close().await.expect("close the control");
    drop(storage);
    assert_eq!(all_intents(&data, &project), 1);
}

#[test]
fn joined_goal_creation_is_keyed_measured_and_turns_the_assignee_autonomous() {
    within(exercise_creation);
}

async fn exercise_edits() {
    let fixture = Fixture::new(vec![
        agent_row("agt_lead", Some(true)),
        agent_row("agt_next", None),
        agent_row("agt_shared_id", Some(true)),
        goal_row("goal_edit", "active", Some("agt_lead")),
        goal_row("goal_shared_id", "active", Some("agt_shared_id")),
        goal_row("goal_other_work", "active", Some("agt_shared_id")),
    ])
    .await;
    let update = |key, args| request("goal.update", key, args);

    let renamed = update(
        "rename",
        json!({"id": "goal_edit", "title": " Renamed ", "description": " text "}),
    );
    let result = fixture.applied(&renamed).await;
    let goal = decoded(&result);
    assert_eq!(goal.revision.get(), 2);
    assert_eq!(goal.entity.title, "Renamed");
    assert_eq!(goal.entity.description, "text");
    assert_eq!(goal.entity.created_at, SEEDED);
    assert_eq!(goal.entity.updated_at.as_deref(), Some(NOW_TEXT));
    assert_eq!(fixture.autonomous("agt_lead").await, Some(true));
    assert_eq!(fixture.autonomous("agt_next").await, None);
    fixture.assert_task_refused(&renamed).await;
    fixture.assert_replay(&renamed, &result).await;
    refused(
        fixture
            .run(&update("rename", json!({"id": "goal_edit", "title": "x"})))
            .await,
        ErrorCode::Conflict,
    );
    refused(
        fixture
            .run(&update(
                "stale",
                json!({"id": "goal_edit", "assignee": "agt_next", "expected_revision": 1}),
            ))
            .await,
        ErrorCode::StaleRevision,
    );
    let blank = refused(
        fixture
            .run(&update(
                "blank",
                json!({"id": "goal_edit", "title": "  ", "assignee": "agt_next"}),
            ))
            .await,
        ErrorCode::InvalidArguments,
    );
    assert_eq!(blank.message.as_str(), "Goal title cannot be empty");
    let absent = refused(
        fixture
            .run(&update(
                "absent",
                json!({"id": "goal_absent", "title": "x"}),
            ))
            .await,
        ErrorCode::NotFound,
    );
    assert_eq!(absent.message.as_str(), "Goal not found: goal_absent");
    assert_eq!(fixture.goal("goal_edit").await, Some((goal.entity, 2)));
    assert_eq!(fixture.autonomous("agt_next").await, None);

    // The last active goal of an agent leaves it: off. The new one: on.
    let moved = fixture
        .applied(&update(
            "move",
            json!({"id": "goal_edit", "assignee": "agt_next", "expected_revision": 2}),
        ))
        .await;
    assert_eq!(decoded(&moved).revision.get(), 3);
    assert_eq!(fixture.autonomous("agt_lead").await, Some(false));
    assert_eq!(fixture.autonomous("agt_next").await, Some(true));

    // Another active goal keeps the old assignee on.
    fixture
        .applied(&update(
            "share",
            json!({"id": "goal_shared_id", "assignee": "agt_next"}),
        ))
        .await;
    assert_eq!(fixture.autonomous("agt_shared_id").await, Some(true));

    // The empty string clears the assignee. goal_shared_id still holds it on.
    let cleared = fixture
        .applied(&update("clear", json!({"id": "goal_edit", "assignee": ""})))
        .await;
    assert_eq!(decoded(&cleared).entity.assignee, None);
    assert_eq!(fixture.autonomous("agt_next").await, Some(true));

    fixture.finish().await;
}

#[test]
fn joined_goal_edits_move_autonomy_with_the_assignee_in_one_unit() {
    within(exercise_edits);
}

async fn exercise_deletion() {
    let fixture = Fixture::new(vec![
        agent_row("agt_lead", Some(true)),
        goal_row("goal_edit", "active", Some("agt_lead")),
        goal_row("goal_second", "active", Some("agt_lead")),
        task_row("tsk_linked", "todo", "goal_edit", &[]),
    ])
    .await;
    let delete = |key, args| request("goal.delete", key, args);

    refused(
        fixture
            .run(&delete(
                "stale",
                json!({"id": "goal_edit", "expected_revision": 2}),
            ))
            .await,
        ErrorCode::StaleRevision,
    );
    let first = delete("first", json!({"id": "goal_edit", "expected_revision": 1}));
    fixture.assert_task_refused(&first).await;
    assert_eq!(fixture.applied(&first).await, "null");
    assert_eq!(fixture.goal("goal_edit").await, None);
    assert_eq!(fixture.autonomous("agt_lead").await, Some(true));
    // No cascade: the task keeps its goal id, at its old revision.
    let Some((Entity::Task(linked), 1)) = fixture.stored(EntityKind::Task, "tsk_linked").await
    else {
        panic!("the linked task is stored unchanged");
    };
    assert_eq!(linked.goal_id.as_deref(), Some("goal_edit"));
    assert_eq!(linked.status, TaskStatus::Todo);
    fixture.assert_replay(&first, "null").await;
    refused(
        fixture
            .run(&delete("first", json!({"id": "goal_second"})))
            .await,
        ErrorCode::Conflict,
    );
    refused(
        fixture
            .run(&delete("again", json!({"id": "goal_edit"})))
            .await,
        ErrorCode::NotFound,
    );

    assert_eq!(
        fixture
            .applied(&delete("second", json!({"id": "goal_second"})))
            .await,
        "null"
    );
    assert_eq!(fixture.autonomous("agt_lead").await, Some(false));

    fixture.finish().await;
}

#[test]
fn joined_goal_deletion_keeps_linked_tasks_and_ends_autonomy_with_the_last_goal() {
    within(exercise_deletion);
}

async fn exercise_status() {
    let fixture = Fixture::new(vec![
        agent_row("agt_open", Some(true)),
        agent_row("agt_done", Some(true)),
        agent_row("agt_drop", Some(true)),
        agent_row("agt_back", Some(false)),
        goal_row("goal_open", "active", Some("agt_open")),
        goal_row("goal_done", "active", Some("agt_done")),
        goal_row("goal_drop", "active", Some("agt_drop")),
        goal_row("goal_back", "paused", Some("agt_back")),
        task_row("tsk_todo", "todo", "goal_open", &[]),
        task_row("tsk_review", "review", "goal_open", &[]),
        task_row("tsk_self", "todo", "goal_open", &["autonomous"]),
        task_row("tsk_auto", "todo", "goal_done", &["autonomous"]),
        task_row("tsk_closed", "done", "goal_done", &[]),
        task_row("tsk_left", "todo", "goal_drop", &[]),
    ])
    .await;
    // Written after the start, with no run or lease behind it.
    fixture
        .runtime
        .write(
            owner(&fixture.served.key),
            Box::new(|unit| {
                unit.create(task_row("tsk_busy", "in_progress", "goal_open", &[]))?;
                Ok(())
            }),
        )
        .await
        .expect("the running task is admitted")
        .result
        .expect("the running task commits");
    let status = |key, args| request("goal.status", key, args);

    let blocked = refused(
        fixture
            .run(&status(
                "blocked",
                json!({"id": "goal_open", "status": "achieved"}),
            ))
            .await,
        ErrorCode::Conflict,
    );
    for named in [
        "3 task(s) still pending",
        "tsk_todo (todo)",
        "tsk_review (review)",
        "tsk_busy (in_progress)",
    ] {
        assert!(blocked.message.as_str().contains(named), "{named}");
    }
    assert!(!blocked.message.as_str().contains("tsk_self"));
    fixture
        .assert_held(&status(
            "force",
            json!({"id": "goal_open", "status": "achieved", "force": true}),
        ))
        .await;
    fixture
        .assert_held(&status(
            "pause",
            json!({"id": "goal_done", "status": "paused"}),
        ))
        .await;
    assert_eq!(
        fixture
            .goal("goal_open")
            .await
            .map(|(goal, rev)| (goal.status, rev)),
        Some((GoalStatus::Active, 1))
    );
    assert_eq!(fixture.autonomous("agt_open").await, Some(true));

    // Only autonomous and finished tasks are left open.
    let achieve = status("achieve", json!({"id": "goal_done", "status": "achieved"}));
    let result = fixture.applied(&achieve).await;
    assert_eq!(decoded(&result).revision.get(), 2);
    assert_eq!(decoded(&result).entity.status, GoalStatus::Achieved);
    assert_eq!(
        decoded(&result).entity.updated_at.as_deref(),
        Some(NOW_TEXT)
    );
    assert_eq!(fixture.autonomous("agt_done").await, Some(false));
    fixture.assert_task_refused(&achieve).await;
    fixture.assert_replay(&achieve, &result).await;
    refused(
        fixture
            .run(&status(
                "achieve",
                json!({"id": "goal_done", "status": "abandoned"}),
            ))
            .await,
        ErrorCode::Conflict,
    );
    for (key, id, to, message) in [
        (
            "reopen",
            "goal_done",
            "active",
            "Cannot transition goal from 'achieved' to 'active'",
        ),
        (
            "same",
            "goal_open",
            "active",
            "Cannot transition goal from 'active' to 'active'",
        ),
    ] {
        let illegal = refused(
            fixture
                .run(&status(key, json!({"id": id, "status": to})))
                .await,
            ErrorCode::InvalidArguments,
        );
        assert_eq!(illegal.message.as_str(), message);
    }
    refused(
        fixture
            .run(&status(
                "stale",
                json!({"id": "goal_drop", "status": "abandoned", "expected_revision": 2}),
            ))
            .await,
        ErrorCode::StaleRevision,
    );

    // Abandoning runs no guard and leaves the goal's tasks as they are.
    let abandoned = fixture
        .applied(&status(
            "stale",
            json!({"id": "goal_drop", "status": "abandoned", "expected_revision": 1}),
        ))
        .await;
    assert_eq!(decoded(&abandoned).entity.status, GoalStatus::Abandoned);
    assert_eq!(fixture.autonomous("agt_drop").await, Some(false));
    assert!(matches!(
        fixture.stored(EntityKind::Task, "tsk_left").await,
        Some((Entity::Task(left), 1)) if left.status == TaskStatus::Todo
    ));

    let resumed = fixture
        .applied(&status(
            "back",
            json!({"id": "goal_back", "status": "active"}),
        ))
        .await;
    assert_eq!(decoded(&resumed).entity.status, GoalStatus::Active);
    assert_eq!(fixture.autonomous("agt_back").await, Some(true));

    fixture.finish().await;
}

#[test]
fn joined_goal_status_changes_follow_the_state_machine_and_the_achieved_guard() {
    within(exercise_status);
}

async fn exercise_goal_stop() {
    let fixture = Fixture::new(vec![agent_row("agt_lead", None)]).await;
    let change = request(
        "goal.create",
        "lost-reply",
        json!({"title": "Committed after caller loss", "assignee": "agt_lead"}),
    );
    let (entered, entry) = tokio::sync::oneshot::channel();
    let (release, held) = std::sync::mpsc::channel();
    {
        let pending = fixture.admit(&change).run_goal_change(
            async |_| Ok(ROOMY),
            |caller, work: WriteWork| {
                fixture.runtime.write(
                    caller,
                    Box::new(move |unit| {
                        entered.send(()).expect("the test awaits writer entry");
                        held.recv_timeout(Duration::from_secs(3))
                            .expect("the test releases the writer");
                        work(unit)
                    }),
                )
            },
        );
        tokio::pin!(pending);
        tokio::select! {
            result = &mut pending => panic!("write answered before release: {result:?}"),
            entry = entry => entry.expect("the writer reached the admitted callback"),
        }
    }

    let late = request("goal.create", "after-seal", json!({"title": "Late"}));
    {
        let stopping = fixture.runtime.shutdown();
        tokio::pin!(stopping);
        assert!(
            std::future::poll_fn(|cx| {
                std::task::Poll::Ready(stopping.as_mut().poll(cx).is_pending())
            })
            .await
        );
        refused(fixture.run(&late).await, ErrorCode::ShuttingDown);
        release
            .send(())
            .expect("the admitted writer still holds its callback");
        stopping.await;
    }

    let (_root, data, project) = fixture.finish().await;
    let storage = open_storage(&data);
    let view = storage
        .read(owner(&project))
        .await
        .expect("open the served project");
    let goals = view
        .list(&Filter::Goals { status: None }, &PageRequest::default())
        .await
        .expect("the goals are readable")
        .items;
    let [row] = goals.as_slice() else {
        panic!("the admitted creation committed once, and the late one not at all");
    };
    let Entity::Goal(goal) = &row.entity else {
        panic!("the row is a goal");
    };
    assert_eq!(goal.title, "Committed after caller loss");
    let agent = view
        .get(EntityKind::Agent, "agt_lead")
        .await
        .expect("the agent is readable")
        .expect("the agent is stored");
    assert!(matches!(agent.entity, Entity::Agent(agent) if agent.autonomous == Some(true)));
    drop(view);

    let caller = owner(&project);
    let key = change.key.as_ref().expect("the fixture has a key");
    let scope = RequestScope::of(&caller, key.as_str()).expect("the fixture key has a scope");
    let hash = request_hash(&change).expect("the fixture request hashes");
    let stored = storage
        .transaction(caller, Lane::Entities, move |unit| {
            unit.check_request_key(&scope, "goal.create", &hash, NOW)
        })
        .await
        .expect("the reopened key is readable");
    let KeyCheck::Replay(result) = stored else {
        panic!("the lost reply's key was not committed");
    };
    assert_eq!(&decoded(&result).entity, goal.as_ref());
    storage.close().await.expect("the reopened fixture closes");
}

#[test]
fn stopping_drains_an_admitted_goal_change_after_its_reply_is_dropped() {
    within(exercise_goal_stop);
}
