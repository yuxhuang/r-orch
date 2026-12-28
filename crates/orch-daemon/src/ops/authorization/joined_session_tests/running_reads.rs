//! Context, task, goal and run reads answered while the joined owner runs.
//!
//! Every row is invented and written through storage before the owner starts.
//! The connection, its record and the served lease are facts the test makes: no
//! socket is served and the served lease is never claimed. Dispatch stays saved
//! off.

mod agents;
mod attachments;
mod attention;
mod bootstrap;
mod controls;
mod database;
mod events;
mod goals;
mod health;
mod import;
mod logs;
mod messages;
mod metrics;
mod registry;
mod runs;
mod settings;
mod status;
mod teams;

use std::cell::Cell;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use orch_core::clock::iso_from_epoch_ms;
use orch_core::storage::ContextEntry;
use orch_core::store::leases::Lease;
use orch_core::store::{
    Caller, Entity, EntityKind, Filter, Lane, PageRequest, Principal, Storage, StorageExt,
};
use orch_domain::Task;
use orch_engine::NativeReadError;
use orch_infra::data_dir::DataDir;
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_infra::storage::Paths;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::MAX_FRAME_BYTES;
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::v3::page::{Cursor, invalid_cursor_error};
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::time;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{ServedProject, holder, start, stop_and_reopen, within};
use crate::ops::OpContext;
use crate::ops::authorization::joined_reads::{AdmittedRead, ReadWork};
use crate::ops::authorization::session::{Authenticated, Served};
use crate::ops::authorization::tests::{session, task, worker};
use crate::ops::read_reply::ReadReply;

/// The served instant of a first page: 2026-01-01T00:00:00.000Z.
const NOW: i64 = 1_767_225_600_000;
const COMMIT: u64 = 41;
/// The task the fixture seed gives the served project.
const SEEDED_TASK: &str = "tsk_session";

fn owner(project: &str) -> Caller {
    Caller {
        principal: Principal::Owner {
            identity: "local_owner".into(),
        },
        project: project.into(),
    }
}

fn entry(key: &str, value: &str, expires_at: Option<i64>) -> Entity {
    Entity::Context(ContextEntry {
        key: key.into(),
        value: value.into(),
        created_at: iso_from_epoch_ms(0),
        updated_at: iso_from_epoch_ms(0),
        ttl_ms: None,
        expires_at: expires_at.map(iso_from_epoch_ms),
    })
}

fn open_storage(data: &Path) -> SqliteStorage {
    SqliteStorage::open(
        Arc::new(DataDir::acquire(data, &holder()).expect("no one else holds the data directory")),
        StorageOptions::default(),
    )
    .expect("the fixture database opens")
}

struct Fixture {
    root: tempfile::TempDir,
    data: PathBuf,
    served: ServedProject,
    decoy: PathBuf,
    decoy_bytes: Vec<u8>,
}

/// A new invented project: context rows in SQLite, the same key under a second
/// project, and a 1.0 context file which no joined read may answer from.
async fn fixture() -> Fixture {
    let root = tempfile::tempdir().expect("a temporary project root");
    std::fs::create_dir(root.path().join(".orchestry"))
        .expect("the project marker directory is created");
    let served = ServedProject::from_root(root.path());
    let data = root.path().join("data");

    let storage = open_storage(&data);
    storage
        .transaction(owner(&served.key), Lane::Entities, |unit| {
            let first = unit.create(entry("k1", "before update", None))?;
            unit.update(entry("k1", "one", None), first.revision)?;
            unit.create(entry("k2", "two", None))?;
            unit.create(entry("k3", "three", Some(NOW)))?;
            unit.create(entry("k4", "four", Some(NOW - 1)))?;
            Ok(())
        })
        .await
        .expect("the served context rows are stored");
    storage
        .transaction(owner("synthetic-other"), Lane::Entities, |unit| {
            unit.create(entry("k1", "other project", None))
        })
        .await
        .expect("the second project's row is stored");
    storage.close().await.expect("the seeding storage closes");

    let decoy = Paths::new(root.path())
        .context_path("k1")
        .expect("the literal key is a valid file name");
    std::fs::create_dir_all(decoy.parent().expect("a context file has a directory"))
        .expect("the 1.0 context directory is created");
    let Entity::Context(file_row) = entry("k1", "decoy", None) else {
        unreachable!("entry builds a context row");
    };
    let decoy_bytes = serde_json::to_vec(&file_row).expect("the decoy row serializes");
    std::fs::write(&decoy, &decoy_bytes).expect("the decoy file is written");

    Fixture {
        root,
        data,
        served,
        decoy,
        decoy_bytes,
    }
}

fn frame(op: &str, args: Value) -> RequestFrame3 {
    RequestFrame3::parse(&json!({"id": 7, "req": {"op": op, "args": args}}).to_string())
        .expect("the invented request decodes")
}

fn get(key: &str) -> RequestFrame3 {
    frame("context.get", json!({"key": key}))
}

fn list(limit: u32, sort: &str, cursor: Option<&Cursor>) -> RequestFrame3 {
    let mut args = json!({"limit": limit, "sort": sort, "with_count": true});
    if let Some(cursor) = cursor {
        args["cursor"] = json!(cursor.as_str());
    }
    frame("context.list", args)
}

fn served_facts<'a>(project: &'a str, lease: Option<&'a Lease>, now_ms: i64) -> Served<'a> {
    Served {
        project,
        lease,
        now_ms,
    }
}

fn record(connection: &OpContext, caller: Caller, lease: Option<Lease>) -> Authenticated {
    Authenticated {
        session_id: connection.session_id,
        caller,
        lease,
    }
}

fn cli() -> OpContext {
    session(CallerKind::Cli, SessionMode::Normal)
}

/// The reply's result, from its one frame.
fn result(reply: Result<ReadReply, ErrorBody>) -> Value {
    let reply = reply.expect("the admitted read is answered");
    let mut lines = reply.lines();
    let line = lines.next().expect("a reply has a frame");
    assert!(
        line.len() <= MAX_FRAME_BYTES + 1,
        "the frame fits including its newline"
    );
    assert!(lines.next().is_none(), "a small reply is one frame");
    let mut frame: Value = serde_json::from_slice(&line).expect("the frame is JSON");
    assert_eq!(frame["commit_seq"], COMMIT);
    frame["ok"].take()
}

/// Admit `request` and answer it, counting each time the owner of the storage is
/// asked for a snapshot.
async fn answer<F>(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    request: &RequestFrame3,
    asked: &Cell<usize>,
    read: impl FnOnce(Caller, ReadWork) -> F,
) -> Result<ReadReply, ErrorBody>
where
    F: Future<Output = Result<Result<ReadReply, ErrorBody>, NativeReadError>>,
{
    AdmittedRead::admit(served, connection, authenticated, request, COMMIT)?
        .run(|caller, work| {
            asked.set(asked.get() + 1);
            read(caller, work)
        })
        .await
}

fn assert_refused(reply: Result<ReadReply, ErrorBody>, code: ErrorCode, what: &str) {
    let error = reply.expect_err(what);
    assert_eq!(error.code, code, "{what}");
    assert_eq!(error.execution, Execution::NotExecuted, "{what}");
}

async fn exercise_served_rows() {
    let fixture = fixture().await;
    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let project = fixture.served.key.as_str();
    let connection = cli();
    let owner_record = record(&connection, owner(project), None);
    // An invented served lease of the task principal the matrix fixtures use.
    let held = Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: NOW + 100,
    };
    let task_caller = Caller {
        project: project.into(),
        ..task()
    };
    let task_record = record(&connection, task_caller, Some(held.clone()));
    let asked = Cell::new(0);

    for (authenticated, lease) in [(&owner_record, None), (&task_record, Some(&held))] {
        let read = async |request: RequestFrame3, now_ms: i64| {
            let served = served_facts(project, lease, now_ms);
            result(
                answer(
                    &served,
                    &connection,
                    Some(authenticated),
                    &request,
                    &asked,
                    |caller, work| runtime.read(caller, work),
                )
                .await,
            )
        };

        let found = read(get("k1"), NOW).await;
        assert_eq!(found["key"], "k1");
        assert_eq!(found["value"], "one", "never the other project or the file");
        assert_eq!(found["revision"], 2);
        assert_eq!(read(get("k4"), NOW).await, Value::Null, "expired");
        assert_eq!(read(get("k9"), NOW).await, Value::Null, "absent");
        // A row is live at its own deadline and not after it.
        assert_eq!(read(get("k3"), NOW).await["value"], "three");
        assert_eq!(read(get("k3"), NOW + 1).await, Value::Null);

        let mut cursor: Option<Cursor> = None;
        let mut walked = Vec::new();
        for page_number in 0..3 {
            // Later pages are served after `k3` expired: the walk keeps the
            // instant of its first page.
            let now_ms = if page_number == 0 { NOW } else { NOW + 1 };
            let page = read(list(1, "id", cursor.as_ref()), now_ms).await;
            assert_eq!(page["total"], 3);
            let items = page["items"].as_array().expect("a page has items");
            assert_eq!(items.len(), 1);
            walked.push((
                items[0]["key"].as_str().expect("a key").to_owned(),
                items[0]["value"].as_str().expect("a value").to_owned(),
                items[0]["revision"].as_u64().expect("a revision"),
            ));
            cursor = page
                .get("next_cursor")
                .and_then(Value::as_str)
                .map(|text| Cursor::new(text).expect("the served cursor is in bounds"));
            if let Some(cursor) = &cursor {
                assert_eq!(time::open(cursor).expect("a timed cursor").0, NOW);
            }
        }
        assert!(cursor.is_none(), "the last page has no cursor");
        assert_eq!(
            walked,
            [
                ("k1".to_owned(), "one".to_owned(), 2),
                ("k2".to_owned(), "two".to_owned(), 1),
                ("k3".to_owned(), "three".to_owned(), 1),
            ]
        );
    }
    // Every read above asked for one snapshot.
    assert_eq!(asked.get(), 2 * (5 + 3));
    assert_eq!(
        std::fs::read(&fixture.decoy).expect("the decoy file is still there"),
        fixture.decoy_bytes
    );
    stop_and_reopen(runtime, &fixture.data).await;
}

#[test]
fn a_running_joined_owner_answers_context_reads_from_its_own_rows() {
    within(exercise_served_rows);
}

async fn exercise_refusals() {
    let fixture = fixture().await;
    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let project = fixture.served.key.as_str();
    let connection = cli();
    let other_connection = cli();
    let held = Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: NOW + 100,
    };
    let newer = Lease {
        epoch: 2,
        ..held.clone()
    };
    let expired = Lease {
        expires_at: NOW - 1,
        ..held.clone()
    };
    let another_run = Lease {
        run: "run_2".into(),
        ..held.clone()
    };
    let in_project = |caller: Caller| Caller {
        project: project.into(),
        ..caller
    };
    let owner_record = record(&connection, owner(project), None);
    let worker_record = record(&connection, in_project(worker()), None);
    let foreign_record = record(&connection, owner("synthetic-other"), None);
    let unbound_task = record(&connection, in_project(task()), None);
    let bound_task = record(&connection, in_project(task()), Some(held.clone()));
    let others_record = record(&other_connection, owner(project), None);
    let asked = Cell::new(0);

    let requests = [
        get("k1"),
        list(1, "id", None),
        frame("task.get", json!({"id": SEEDED_TASK})),
        frame("task.definition.get", json!({"id": SEEDED_TASK})),
        task_list(None),
        frame("goal.list", json!({})),
        frame("goal.get", json!({"id": "goal_reads"})),
        frame("goal.tasks", json!({"id": "goal_reads"})),
        frame("goal.progress", json!({"id": "goal_reads"})),
        frame("agent.list", json!({})),
        frame("agent.get", json!({"id": "agt_a"})),
        frame("agent.definition.get", json!({"id": "agt_a"})),
    ];
    for request in &requests {
        for (what, served_project, lease, authenticated) in [
            ("a worker", project, None, Some(&worker_record)),
            (
                "another project's owner",
                project,
                None,
                Some(&foreign_record),
            ),
            (
                "another served project",
                "synthetic-other",
                None,
                Some(&owner_record),
            ),
            ("a task with no lease", project, None, Some(&unbound_task)),
            ("an older epoch", project, Some(&newer), Some(&bound_task)),
            (
                "an expired lease",
                project,
                Some(&expired),
                Some(&bound_task),
            ),
            (
                "another run's lease",
                project,
                Some(&another_run),
                Some(&bound_task),
            ),
            (
                "another connection's record",
                project,
                None,
                Some(&others_record),
            ),
            ("no record", project, None, None),
        ] {
            let served = served_facts(served_project, lease, NOW);
            let reply = answer(
                &served,
                &connection,
                authenticated,
                request,
                &asked,
                |caller, work| runtime.read(caller, work),
            )
            .await;
            assert_refused(reply, ErrorCode::NotPermitted, what);
        }
    }

    let served = served_facts(project, None, NOW);
    for request in [
        frame("context.set", json!({"key": "k1", "value": "changed"})),
        frame("context.delete", json!({"key": "k1"})),
        frame("task.delete", json!({"id": SEEDED_TASK})),
        frame("goal.delete", json!({"id": "goal_reads"})),
    ] {
        let reply = answer(
            &served,
            &connection,
            Some(&owner_record),
            &request,
            &asked,
            |caller, work| runtime.read(caller, work),
        )
        .await;
        assert_refused(reply, ErrorCode::InvalidArguments, request.req.name());
    }

    let malformed = Cursor::new("not-sealed").expect("the literal cursor is in bounds");
    let reply = answer(
        &served,
        &connection,
        Some(&owner_record),
        &list(1, "id", Some(&malformed)),
        &asked,
        |caller, work| runtime.read(caller, work),
    )
    .await;
    assert_eq!(
        reply.expect_err("a malformed cursor"),
        invalid_cursor_error()
    );
    assert_eq!(asked.get(), 0, "a refused call asks for no snapshot");

    let page = result(
        answer(
            &served,
            &connection,
            Some(&owner_record),
            &list(1, "id", None),
            &asked,
            |caller, work| runtime.read(caller, work),
        )
        .await,
    );
    let cursor = Cursor::new(page["next_cursor"].as_str().expect("more rows remain"))
        .expect("the served cursor is in bounds");
    assert_eq!(asked.get(), 1);
    let reply = answer(
        &served,
        &connection,
        Some(&others_record),
        &list(1, "id", Some(&cursor)),
        &asked,
        |caller, work| runtime.read(caller, work),
    )
    .await;
    assert_refused(reply, ErrorCode::NotPermitted, "a replayed cursor");
    assert_eq!(asked.get(), 1);
    let reply = answer(
        &served,
        &connection,
        Some(&owner_record),
        &list(1, "default", Some(&cursor)),
        &asked,
        |caller, work| runtime.read(caller, work),
    )
    .await;
    assert_eq!(reply.expect_err("a changed sort"), invalid_cursor_error());
    assert_eq!(asked.get(), 2);

    // The supplier opens the snapshot for another caller of the same project.
    let stranger = Caller {
        principal: Principal::Owner {
            identity: "another-owner".into(),
        },
        project: project.into(),
    };
    for request in &requests {
        let reply = answer(
            &served,
            &connection,
            Some(&owner_record),
            request,
            &asked,
            |_, work| runtime.read(stranger.clone(), work),
        )
        .await;
        assert_refused(reply, ErrorCode::NotPermitted, "another caller's snapshot");
    }
    stop_and_reopen(runtime, &fixture.data).await;
}

#[test]
fn a_running_joined_owner_is_not_asked_for_a_refused_read() {
    within(exercise_refusals);
}

fn task_list(cursor: Option<&Cursor>) -> RequestFrame3 {
    let mut args = json!({
        "status": "todo", "goal_id": "goal_reads", "limit": 1, "sort": "id", "with_count": true
    });
    if let Some(cursor) = cursor {
        args["cursor"] = json!(cursor.as_str());
    }
    frame("task.list", args)
}

fn task_row(id: &str, title: &str, status: &str) -> Task {
    serde_json::from_value(json!({
        "id": id, "title": title, "description": "Invented description",
        "status": status, "priority": 2, "goalId": "goal_reads",
        "created_at": iso_from_epoch_ms(NOW), "updated_at": iso_from_epoch_ms(NOW),
        "attempts": 0, "max_attempts": 3
    }))
    .expect("the literal fixture row is a valid task")
}

async fn exercise_task_rows() {
    let fixture = fixture().await;
    let project = fixture.served.key.as_str();
    let caller = owner(project);
    let one = task_row("tsk_a", "First task", "todo");
    let two = task_row("tsk_z", "Second task", "todo");
    let positions = {
        let storage = open_storage(&fixture.data);
        let first = one.clone();
        let second = two.clone();
        let positions = storage
            .transaction(caller.clone(), Lane::Entities, move |unit| {
                // Insert in reverse ID order, with a status mismatch between them.
                let second = unit.create(Entity::Task(Box::new(second)))?;
                unit.create(Entity::Task(Box::new(task_row(
                    "tsk_m",
                    "Finished task",
                    "done",
                ))))?;
                let original = unit.create(Entity::Task(Box::new(task_row(
                    "tsk_a",
                    "Before update",
                    "todo",
                ))))?;
                let first = unit.update(Entity::Task(Box::new(first)), original.revision)?;
                Ok([first.position, second.position])
            })
            .await
            .expect("the served tasks are stored");
        storage
            .transaction(owner("synthetic-other"), Lane::Entities, |unit| {
                unit.create(Entity::Task(Box::new(task_row(
                    "tsk_a",
                    "Another project's task",
                    "todo",
                ))))
            })
            .await
            .expect("the second project's task is stored");
        storage.close().await.expect("the seeding storage closes");
        positions
    };

    let paths = Paths::new(fixture.root.path());
    // JSON is valid YAML. A file-only ID catches fallback on a missing SQLite row.
    let decoy = paths.task_path("tsk_file_only").expect("a valid task path");
    std::fs::create_dir_all(decoy.parent().expect("a task file has a directory"))
        .expect("the task directory is created");
    let decoy_bytes = serde_json::to_vec(&task_row("tsk_file_only", "File-only task", "todo"))
        .expect("the decoy task serializes");
    std::fs::write(&decoy, &decoy_bytes).expect("the decoy task is written");

    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let connection = cli();
    let owner_record = record(&connection, caller.clone(), None);
    let held = Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: NOW + 100,
    };
    let task_record = record(
        &connection,
        Caller {
            project: project.into(),
            ..task()
        },
        Some(held.clone()),
    );
    let asked = Cell::new(0);
    let mut expected_one = serde_json::to_value(one).expect("the first task serializes");
    expected_one["revision"] = json!(2);
    let document =
        r#"{"title":"First task","description":"Invented description","priority":2,"labels":[]}"#;
    let digest = format!("{:x}", Sha256::digest(document.as_bytes()));

    for (authenticated, lease) in [(&owner_record, None), (&task_record, Some(&held))] {
        let read = async |request: RequestFrame3, now_ms: i64| {
            answer(
                &served_facts(project, lease, now_ms),
                &connection,
                Some(authenticated),
                &request,
                &asked,
                |caller, work| runtime.read(caller, work),
            )
            .await
        };

        assert_eq!(
            result(read(frame("task.get", json!({"id": "tsk_a"})), NOW).await),
            expected_one
        );
        assert_eq!(
            result(read(frame("task.definition.get", json!({"id": "tsk_a"})), NOW).await),
            json!({"document": document, "digest": digest})
        );
        for op in ["task.get", "task.definition.get"] {
            let reply = read(frame(op, json!({"id": "tsk_file_only"})), NOW).await;
            assert_refused(reply, ErrorCode::NotFound, "a file-only task");
        }

        let first = result(read(task_list(None), NOW).await);
        let mut first_item = expected_one.clone();
        first_item["position"] = json!(positions[0]);
        assert_eq!(first["items"], json!([first_item]));
        assert_eq!(first["total"], 2);
        let cursor = Cursor::new(first["next_cursor"].as_str().expect("a second row remains"))
            .expect("the served cursor is in bounds");

        if lease.is_some() {
            let before = asked.get();
            let reply = answer(
                &served_facts(project, None, NOW + 1),
                &connection,
                Some(authenticated),
                &task_list(Some(&cursor)),
                &asked,
                |caller, work| runtime.read(caller, work),
            )
            .await;
            assert_refused(
                reply,
                ErrorCode::NotPermitted,
                "the continuation lost its lease",
            );
            assert_eq!(asked.get(), before);
        }

        let last = result(read(task_list(Some(&cursor)), NOW + 1).await);
        let mut last_item = serde_json::to_value(&two).expect("the second task serializes");
        last_item["revision"] = json!(1);
        last_item["position"] = json!(positions[1]);
        assert_eq!(last["items"], json!([last_item]));
        assert_eq!(last["total"], 2);
        assert!(last["next_cursor"].is_null(), "the walk is complete");
    }
    assert_eq!(asked.get(), 12);
    assert_eq!(
        std::fs::read(decoy).expect("the decoy is still there"),
        decoy_bytes
    );
    stop_and_reopen(runtime, &fixture.data).await;

    // A claim would change the seeded revisions or leave run or lease state.
    let mut expected = vec![
        ("tsk_a".to_owned(), 2),
        ("tsk_m".to_owned(), 1),
        ("tsk_z".to_owned(), 1),
        (SEEDED_TASK.to_owned(), 1),
    ];
    let (mut tasks, runs, leases, saved) = work_state(&fixture.data, &caller).await;
    expected.sort();
    tasks.sort();
    assert_eq!((tasks, runs, leases, saved), (expected, 0, 0, Some(false)));
}

#[test]
fn a_running_joined_owner_answers_task_reads_from_its_own_rows() {
    within(exercise_task_rows);
}

/// What a dispatch would have changed: the task revisions, the runs, the leases
/// and the saved dispatch state.
async fn work_state(
    data: &Path,
    caller: &Caller,
) -> (Vec<(String, u64)>, usize, usize, Option<bool>) {
    let storage = open_storage(data);
    let saved = storage
        .saved_dispatch(caller.clone())
        .expect("the fixture database offers saved dispatch state")
        .load()
        .await
        .expect("the saved dispatch state is read");
    let view = storage
        .read(caller.clone())
        .await
        .expect("the released database is read");
    let tasks = view
        .list(
            &Filter::Tasks {
                status: None,
                goal: None,
            },
            &PageRequest::default(),
        )
        .await
        .expect("the tasks are listed")
        .items
        .iter()
        .map(|row| (row.entity.id().to_owned(), row.revision.get()))
        .collect();
    let runs = view
        .list(
            &Filter::Runs {
                task: None,
                agent: None,
                finished_since: None,
            },
            &PageRequest::default(),
        )
        .await
        .expect("the runs are listed")
        .items
        .len();
    let leases = view.read_leases().await.expect("the leases are read").len();
    drop(view);
    storage
        .close()
        .await
        .expect("the inspection storage closes");
    (tasks, runs, leases, saved)
}

async fn exercise_dropped_reply() {
    let fixture = fixture().await;
    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let project = fixture.served.key.as_str();
    let connection = cli();
    let owner_record = record(&connection, owner(project), None);
    let served = served_facts(project, None, NOW);
    let all = list(3, "id", None);
    let asked = Cell::new(0);
    {
        let pending = answer(
            &served,
            &connection,
            Some(&owner_record),
            &all,
            &asked,
            |caller, work| runtime.read(caller, work),
        );
        tokio::pin!(pending);
        // One poll admits the read and starts its job; the reply is then lost.
        tokio::select! {
            biased;
            _ = &mut pending => {}
            () = std::future::ready(()) => {}
        }
    }
    assert_eq!(asked.get(), 1);
    stop_and_reopen(runtime, &fixture.data).await;

    let caller = owner(project);
    let untouched = (vec![(SEEDED_TASK.to_owned(), 1)], 0, 0, Some(false));
    assert_eq!(work_state(&fixture.data, &caller).await, untouched);

    // The same observation sees a row changed through storage.
    let storage = open_storage(&fixture.data);
    let view = storage
        .read(caller.clone())
        .await
        .expect("the released database is read");
    let row = view
        .get(EntityKind::Task, SEEDED_TASK)
        .await
        .expect("the seeded task is read")
        .expect("the seeded task is stored");
    drop(view);
    storage
        .transaction(caller.clone(), Lane::Entities, move |unit| {
            unit.update(row.entity, row.revision)
        })
        .await
        .expect("the control row is rewritten");
    storage.close().await.expect("the control storage closes");
    drop(storage);
    assert_ne!(work_state(&fixture.data, &caller).await, untouched);
}

#[test]
fn a_dropped_context_reply_neither_delays_the_stop_nor_gives_out_work() {
    within(exercise_dropped_reply);
}

async fn exercise_sealed_owner() {
    let fixture = fixture().await;
    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let project = fixture.served.key.as_str();
    let connection = cli();
    let owner_record = record(&connection, owner(project), None);
    let served = served_facts(project, None, NOW);
    let asked = Cell::new(0);

    assert!(runtime.shutdown().await.workspace_outstanding.is_empty());
    let requests = [
        get("k1"),
        frame("goal.list", json!({})),
        frame("goal.get", json!({"id": "goal_reads"})),
        frame("goal.tasks", json!({"id": "goal_reads"})),
        frame("goal.progress", json!({"id": "goal_reads"})),
        frame("agent.list", json!({})),
        frame("agent.get", json!({"id": "agt_a"})),
        frame("agent.definition.get", json!({"id": "agt_a"})),
    ];
    let count = requests.len();
    for request in requests {
        let reply = answer(
            &served,
            &connection,
            Some(&owner_record),
            &request,
            &asked,
            |caller, work| runtime.read(caller, work),
        )
        .await;
        assert_refused(reply, ErrorCode::ShuttingDown, request.req.name());
    }
    assert_eq!(asked.get(), count);
    stop_and_reopen(runtime, &fixture.data).await;
}

#[test]
fn a_sealed_joined_owner_answers_a_context_read_as_shutting_down() {
    within(exercise_sealed_owner);
}
