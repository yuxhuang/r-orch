use orch_core::store::{Entity, EntityKind, Lane, Storage, StorageExt, StoreError};
use orch_domain::{DomainError, Goal, GoalStatus, TaskStatus};
use orch_engine::NativeReadError;
use orch_engine::container::commit::{CommitRecord, CommitStore};
use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::response::OkFrame3;
use orch_proto::v3::revision::Versioned;
use serde_json::json;

use super::super::tests::{
    Refusing, change_error, decoded, frame, owner_of, run_frame, run_frame_observed, with_database,
};
use super::super::{ErrorBody, ErrorCode, Execution, Reply};
use super::PauseReply;

const GOAL: &str = "goal_invented";

#[tokio::test]
async fn pause_refusal_comes_from_the_owned_transition() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let request = frame("goal.status", r#"{"id":"goal_invented","status":"paused"}"#);
    let runtime = Refusing::default();
    let reply = Box::pin(run_frame(project, &runtime, request.clone()))
        .await
        .expect("the change envelope");
    assert_eq!(
        change_error(reply),
        ErrorBody::new(
            ErrorCode::ShuttingDown,
            "daemon is stopping",
            Execution::NotExecuted
        )
    );
    assert_eq!(runtime.calls(), ["pause_goal"]);

    let runtime = Refusing::failing(|| {
        orch_engine::NativeReadError::Store(
            orch_core::Error::other("goal pause receipt lost").into(),
        )
    });
    let reply = Box::pin(run_frame(project, &runtime, request))
        .await
        .expect("the change envelope");
    assert_eq!(change_error(reply).execution, Execution::Unknown);
    assert_eq!(runtime.calls(), ["pause_goal"]);
}

/// The versioned goal a pause answers, as text.
const RECEIPT: &str = r#"{"id":"goal_invented","title":"Invented goal","description":"","status":"paused","created_at":"2026-01-01T00:00:00.000Z","updated_at":"2026-01-01T00:00:00.000Z","revision":2}"#;

fn pause() -> RequestFrame3 {
    decoded(
        &json!({
            "id": 1, "key": "invented-pause-key",
            "req": {"op": "goal.status", "args": {"id": GOAL, "status": "paused"}}
        })
        .to_string(),
    )
}

/// Run one keyed pause through the route over a runtime that answers `answer`.
/// The reply's replay flag, or its error, comes back with every publication.
async fn published(answer: PauseReply) -> (Result<bool, ErrorBody>, Vec<CommitRecord>) {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let runtime = Refusing::pausing(answer);
    let (reply, records) = Box::pin(run_frame_observed(project, &runtime, pause())).await;
    assert_eq!(runtime.calls(), ["pause_goal"]);
    let replayed = match reply {
        Ok(Reply::Change(line)) => match serde_json::from_slice::<OkFrame3>(&line) {
            Ok(frame) => {
                assert_eq!(frame.ok.get(), RECEIPT);
                let goal: Versioned<Goal> =
                    serde_json::from_str(frame.ok.get()).expect("a flat versioned goal");
                assert_eq!(goal.entity.id, GOAL);
                assert_eq!(goal.entity.status, GoalStatus::Paused);
                assert_eq!(goal.revision.get(), 2);
                Ok(frame.replayed)
            }
            // A change answers its refusal inside the same envelope.
            Err(_) => Err(
                serde_json::from_slice::<orch_proto::v3::response::ErrFrame3>(&line)
                    .expect("the change refusal decodes")
                    .err,
            ),
        },
        Ok(Reply::Read(_)) => panic!("expected the change reply envelope"),
        Err(error) => Err(error),
    };
    (replayed, records)
}

/// The one publication of a pause that ran or may have run: the goal, its
/// tasks, the ended runs and the assignee, in the order the route notes them.
fn applied_stores(records: &[CommitRecord]) {
    assert_eq!(records.len(), 1, "one publication: {records:?}");
    assert!(!records[0].store_set_uncertain);
    let stores: Vec<_> = records[0]
        .changes
        .iter()
        .map(|change| change.store)
        .collect();
    assert_eq!(
        stores,
        [
            CommitStore::Goals,
            CommitStore::Tasks,
            CommitStore::Runs,
            CommitStore::Agents,
        ]
    );
}

/// A pause that ran, or whose settlement is unknown, ends the run of each
/// leased task it cancelled. The route names Runs in the same publication as
/// the goal and its tasks, so a client watching runs hears of it. A replay
/// reads its receipt and a refusal changes nothing: neither publishes.
#[tokio::test]
async fn pause_publishes_runs_with_its_stores_once_and_a_replay_publishes_nothing() {
    let (replayed, records) = published(Ok(Ok((false, Some(RECEIPT.into()))))).await;
    assert_eq!(replayed, Ok(false));
    applied_stores(&records);

    let (replayed, records) = published(Err(NativeReadError::Store(StoreError::Backend(
        orch_core::Error::other("goal pause receipt lost"),
    ))))
    .await;
    assert_eq!(
        replayed.expect_err("an unknown settlement").execution,
        Execution::Unknown
    );
    applied_stores(&records);

    let (replayed, records) = published(Ok(Ok((true, Some(RECEIPT.into()))))).await;
    assert_eq!(replayed, Ok(true));
    assert!(
        records.is_empty(),
        "a replay publishes nothing: {records:?}"
    );

    let (replayed, records) = published(Ok(Err(DomainError::Other(
        "goal pause is waiting for recovery".into(),
    ))))
    .await;
    assert_eq!(
        replayed.expect_err("a refused pause").execution,
        Execution::NotExecuted
    );
    assert!(
        records.is_empty(),
        "a refusal publishes nothing: {records:?}"
    );
}

struct Fixture {
    root: tempfile::TempDir,
    runtime: Refusing,
}

impl Fixture {
    async fn new(tasks: &[(&str, TaskStatus, &[&str])]) -> Self {
        let root = tempfile::tempdir().expect("a new invented project");
        let runtime = with_database(root.path());
        let fixture = Self { root, runtime };
        let mut rows = vec![Entity::Goal(Box::new(
            serde_json::from_value(json!({
                "id": GOAL, "title": "Invented goal", "description": "",
                "status": "active", "created_at": "2026-01-01T00:00:00.000Z"
            }))
            .expect("a valid goal"),
        ))];
        rows.extend(
            tasks
                .iter()
                .map(|&(id, status, labels)| task(id, status, labels)),
        );
        fixture.insert(rows).await;
        fixture
    }

    fn project(&self) -> &str {
        self.root
            .path()
            .to_str()
            .expect("the fixture path is UTF-8")
    }

    async fn insert(&self, rows: Vec<Entity>) {
        self.runtime
            .storage
            .as_ref()
            .expect("fixture database")
            .transaction(owner_of(self.project()), Lane::Entities, move |unit| {
                for row in rows {
                    unit.create(row)?;
                }
                Ok(())
            })
            .await
            .expect("store the fixture rows");
    }

    async fn row(&self, kind: EntityKind, id: &str) -> Entity {
        self.runtime
            .storage
            .as_ref()
            .expect("fixture database")
            .read(owner_of(self.project()))
            .await
            .expect("read the fixture")
            .get(kind, id)
            .await
            .expect("read the row")
            .expect("fixture row")
            .entity
    }

    async fn task_status(&self, id: &str) -> TaskStatus {
        let Entity::Task(task) = self.row(EntityKind::Task, id).await else {
            panic!("a task row");
        };
        task.status
    }

    async fn goal_status(&self) -> GoalStatus {
        let Entity::Goal(goal) = self.row(EntityKind::Goal, GOAL).await else {
            panic!("a goal row");
        };
        goal.status
    }

    async fn run(&self, request: RequestFrame3) -> Reply {
        Box::pin(run_frame(self.project(), &self.runtime, request))
            .await
            .expect("the change envelope")
    }

    fn fail_second_cancellation(&self) {
        let (_, directory) = self
            .runtime
            .scratch
            .as_ref()
            .expect("fixture data directory");
        let connection = open_connection(directory, ConnectionRole::Writer, Synchronous::Normal)
            .expect("fixture connection");
        connection
            .execute_batch(
                "CREATE TRIGGER fail_second_cancel BEFORE UPDATE OF status ON tasks
             WHEN OLD.id IN ('tsk_first', 'tsk_second') AND OLD.status <> NEW.status
             AND EXISTS (
                 SELECT 1 FROM tasks WHERE project_id = OLD.project_id
                 AND id IN ('tsk_first', 'tsk_second') AND id <> OLD.id AND status = NEW.status
             )
             BEGIN SELECT RAISE(ABORT, 'invented second cancellation failure'); END;",
            )
            .expect("install fixture fault");
    }

    fn clear_fault(&self) {
        let (_, directory) = self
            .runtime
            .scratch
            .as_ref()
            .expect("fixture data directory");
        let connection = open_connection(directory, ConnectionRole::Writer, Synchronous::Normal)
            .expect("fixture connection");
        connection
            .execute_batch("DROP TRIGGER fail_second_cancel")
            .expect("remove fixture fault");
    }
}

fn task(id: &str, status: TaskStatus, labels: &[&str]) -> Entity {
    Entity::Task(Box::new(
        serde_json::from_value(json!({
            "id": id, "title": "Invented task", "description": "", "status": status,
            "priority": 2, "labels": labels, "goalId": GOAL,
            "created_at": "2026-01-01T00:00:00.000Z", "updated_at": "2026-01-01T00:00:00.000Z",
            "attempts": 0, "max_attempts": 3
        }))
        .expect("a valid task"),
    ))
}

fn force(expected: Option<u64>) -> RequestFrame3 {
    let mut args = json!({"id": GOAL, "status": "achieved", "force": true});
    if let Some(expected) = expected {
        args["expected_revision"] = json!(expected);
    }
    decoded(
        &json!({
            "id": 1, "key": "invented-force-key", "req": {"op": "goal.status", "args": args}
        })
        .to_string(),
    )
}

#[tokio::test]
async fn forced_achievement_replays_committed_conflict_without_cancelling_new_work() {
    use TaskStatus::*;
    let fixture = Fixture::new(&[
        ("tsk_first", Todo, &[]),
        ("tsk_second", Retrying, &[]),
        ("tsk_running", InProgress, &[]),
        ("tsk_auto", Todo, &[orch_domain::AUTONOMOUS_LABEL]),
    ])
    .await;

    let error = change_error(fixture.run(force(Some(1))).await);
    assert_eq!(
        error,
        ErrorBody::from_domain(
            &orch_domain::DomainError::GoalHasPendingTasks {
                id: GOAL.into(),
                count: 1,
                summary: "tsk_running (in_progress)".into(),
            },
            Execution::Completed,
        )
    );
    assert_eq!(fixture.goal_status().await, GoalStatus::Active);
    assert_eq!(fixture.task_status("tsk_first").await, Cancelled);
    assert_eq!(fixture.task_status("tsk_second").await, Cancelled);
    assert_eq!(fixture.task_status("tsk_running").await, InProgress);
    assert_eq!(fixture.task_status("tsk_auto").await, Todo);

    fixture.insert(vec![task("tsk_new", Todo, &[])]).await;
    assert_eq!(change_error(fixture.run(force(Some(1))).await), error);
    let changed = change_error(fixture.run(force(Some(2))).await);
    assert_eq!(changed.code, ErrorCode::Conflict);
    assert_eq!(changed.execution, Execution::NotExecuted);
    assert_eq!(
        changed.message.as_str(),
        "this request key was used with a different request"
    );
    assert_eq!(fixture.task_status("tsk_new").await, Todo);
    assert_eq!(fixture.runtime.calls(), ["write", "write", "write"]);
}

#[tokio::test]
async fn forced_achievement_rolls_back_a_middle_storage_failure_and_key() {
    use TaskStatus::*;
    let fixture = Fixture::new(&[("tsk_first", Todo, &[]), ("tsk_second", Review, &[])]).await;
    fixture.fail_second_cancellation();
    let error = change_error(fixture.run(force(None)).await);
    assert_eq!(error.execution, Execution::NotExecuted);
    assert_eq!(fixture.task_status("tsk_first").await, Todo);
    assert_eq!(fixture.task_status("tsk_second").await, Review);
    assert_eq!(fixture.goal_status().await, GoalStatus::Active);

    fixture.clear_fault();
    let Reply::Change(line) = fixture.run(force(None)).await else {
        panic!("expected an applied change");
    };
    let frame: OkFrame3 = serde_json::from_slice(&line).expect("the successful receipt");
    assert!(!frame.replayed, "the rejected unit stored no key");
    let goal: orch_proto::v3::revision::Versioned<orch_domain::Goal> =
        serde_json::from_str(frame.ok.get()).expect("a versioned goal");
    assert_eq!(goal.entity.status, GoalStatus::Achieved);
    assert_eq!(goal.revision.get(), 2);
    assert_eq!(fixture.task_status("tsk_first").await, Cancelled);
    assert_eq!(fixture.task_status("tsk_second").await, Cancelled);
    assert_eq!(fixture.goal_status().await, GoalStatus::Achieved);
}
