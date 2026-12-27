//! W0 exercises receipt custody against invented SQLite rows. The change
//! callback is a fixture, with no production operation or transport attached.

use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use orch_core::store::leases::Lease;
use orch_core::store::{
    self, Caller, Entity, EntityKind, Filter, Lane, PageRequest, Principal, Storage, StorageExt,
    UnitOfWork, WriteWork,
};
use orch_engine::NativeReadError;
use orch_infra::data_dir::DataDir;
use orch_infra::sqlite::{SqliteStorage, StorageOptions, WriteAttempt};
use orch_infra::storage::Paths;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::revision::Revision;
use serde_json::{Value, json};

use super::{ServedProject, holder, start, stop_and_reopen, within};
use crate::ops::authorization::joined_changes::AdmittedChange;
use crate::ops::authorization::session::{Authenticated, Served};
use crate::ops::authorization::tests::{session, task};
use crate::ops::protocol3::{Executed, update_entity};

mod context;

const TASK: &str = "tsk_session";
const OTHER: &str = "synthetic-other";
const NOW: i64 = 1_767_225_600_000;

fn owner(project: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "local_owner".into(),
        },
    }
}

fn open_storage(data: &Path) -> SqliteStorage {
    SqliteStorage::open(
        Arc::new(DataDir::acquire(data, &holder()).expect("the fixture directory is free")),
        StorageOptions::default(),
    )
    .expect("the fixture database opens")
}

fn request(key: &str, title: &str, expected: Option<u64>) -> RequestFrame3 {
    let mut args = json!({"id": TASK, "title": title});
    if let Some(expected) = expected {
        args["expected_revision"] = json!(expected);
    }
    RequestFrame3::parse(
        &json!({
            "id": 7, "key": format!("w0-joined-fixture-{key}"), "req": {"op": "task.update_fields", "args": args}
        })
        .to_string(),
    )
    .expect("the fixture request decodes")
}

fn title_change(
    title: &'static str,
    expected: Option<Revision>,
) -> impl FnOnce(&mut dyn UnitOfWork) -> store::Result<String> + Send + 'static {
    move |unit| {
        let row = unit
            .get(EntityKind::Task, TASK)?
            .expect("the fixture task exists");
        let Entity::Task(mut task) = row.entity else {
            unreachable!("the fixture row is a task");
        };
        task.title = title.into();
        let record = update_entity(unit, Entity::Task(task), expected)?;
        Ok(json!({"title": title, "revision": record.revision.get()}).to_string())
    }
}

fn assert_error(reply: Result<Executed, ErrorBody>, code: ErrorCode) {
    let error = reply.expect_err("the change must be refused");
    assert_eq!(error.code, code);
    assert_eq!(error.execution, Execution::NotExecuted);
}

fn seed_task(title: &str) -> Value {
    json!({
        "id": TASK, "title": title, "description": "", "status": "todo", "priority": 2,
        "created_at": "2026-01-01T00:00:00.000Z", "updated_at": "2026-01-01T00:00:00.000Z",
        "attempts": 0, "max_attempts": 3
    })
}

async fn inspect(data: &Path, caller: Caller, title: &str, revision: u64) {
    let storage = open_storage(data);
    let view = storage
        .read(caller)
        .await
        .expect("the project can be reopened");
    let row = view
        .get(EntityKind::Task, TASK)
        .await
        .expect("the task is readable")
        .expect("the fixture task is stored");
    assert_eq!(row.revision.get(), revision);
    let Entity::Task(task) = row.entity else {
        panic!("the fixture row is a task");
    };
    assert_eq!(task.title, title);
    assert_eq!(task.status, orch_domain::TaskStatus::Todo);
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
    assert!(
        view.read_pending_intents(0, 1)
            .await
            .expect("the stored intents are readable")
            .is_empty()
    );
    drop(view);
    storage.close().await.expect("the reopened fixture closes");
}

async fn exercise_keyed_changes() {
    let root = tempfile::tempdir().expect("an invented project");
    std::fs::create_dir(root.path().join(".orchestry")).expect("the project marker is created");
    let served = ServedProject::from_root(root.path());
    let data = root.path().join("data");
    let decoy = Paths::new(root.path())
        .task_path(TASK)
        .expect("the decoy ID is valid");
    let decoy_bytes = seed_task("File decoy").to_string();
    std::fs::create_dir_all(decoy.parent().expect("the decoy has a parent"))
        .expect("the file task folder is created");
    std::fs::write(&decoy, &decoy_bytes).expect("the file decoy is written");

    let storage = open_storage(&data);
    storage
        .transaction(owner(OTHER), Lane::Entities, |unit| {
            let task = serde_json::from_value(seed_task("Other project"))
                .expect("the other project row is valid");
            unit.create(Entity::Task(Box::new(task)))
        })
        .await
        .expect("the other project row commits");
    storage.close().await.expect("the seeding storage closes");
    drop(storage);
    let runtime = start(root.path(), &data, &served).await;

    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let owner_record = Authenticated {
        session_id: connection.session_id,
        caller: owner(&served.key),
        lease: None,
    };
    let facts = Served {
        project: &served.key,
        lease: None,
        now_ms: NOW,
    };
    let admit = |request: &RequestFrame3| {
        AdmittedChange::admit(&facts, &connection, Some(&owner_record), request)
            .expect("the owner is admitted")
    };
    let write = |caller, work| runtime.write(caller, work);

    let change = request("same-key", "SQLite update", None);
    let applied = admit(&change)
        .run(
            write,
            title_change("SQLite update", change.expected_revision),
        )
        .await
        .expect("the first change settles");
    let Executed::Applied(result) = applied else {
        panic!("the first write must commit");
    };
    assert_eq!(
        result,
        json!({"title": "SQLite update", "revision": 2}).to_string()
    );
    assert_eq!(
        admit(&change)
            .run(write, |_| panic!("a replay entered the handler"))
            .await
            .expect("the repeated key replays"),
        Executed::Replayed(Some(result))
    );
    let changed_body = request("same-key", "Different body", None);
    assert_error(
        admit(&changed_body)
            .run(write, |_| panic!("a conflict entered the handler"))
            .await,
        ErrorCode::Conflict,
    );

    let stale = request("stale-key", "Stale edit", Some(1));
    assert_error(
        admit(&stale)
            .run(write, title_change("Stale edit", stale.expected_revision))
            .await,
        ErrorCode::StaleRevision,
    );
    // The same key may be used with a different body because the previous
    // attempt rolled back. A fresh stale result here would instead be conflict.
    let stale = request("stale-key", "Another stale edit", Some(1));
    assert_error(
        admit(&stale)
            .run(
                write,
                title_change("Another stale edit", stale.expected_revision),
            )
            .await,
        ErrorCode::StaleRevision,
    );

    let lease = Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: NOW + 100,
    };
    let task_record = Authenticated {
        session_id: connection.session_id,
        caller: Caller {
            project: served.key.clone(),
            ..task()
        },
        lease: Some(lease.clone()),
    };
    let bound = Served {
        lease: Some(&lease),
        ..facts
    };
    // Offer the already committed key to the task. Admission has to fail
    // before a write factory can see it, regardless of the stored result.
    let refused = match AdmittedChange::admit(&bound, &connection, Some(&task_record), &change) {
        Ok(admitted) => admitted
            .run(
                |_, _: WriteWork| -> std::future::Ready<Result<WriteAttempt, NativeReadError>> {
                    panic!("a refused principal reached the write factory")
                },
                |_| panic!("a refused principal entered the handler"),
            )
            .await,
        Err(error) => Err(error),
    };
    assert_error(refused, ErrorCode::NotPermitted);

    assert_error(
        admit(&change)
            .run(
                |_, work| runtime.write(owner(OTHER), work),
                |_| panic!("a foreign project entered the handler"),
            )
            .await,
        ErrorCode::NotPermitted,
    );
    assert_error(
        admit(&change)
            .run(
                |mut caller: Caller, work| {
                    caller.principal = Principal::Owner {
                        identity: "other-owner".into(),
                    };
                    runtime.write(caller, work)
                },
                |_| panic!("a misbound unit entered the handler"),
            )
            .await,
        ErrorCode::NotPermitted,
    );

    stop_and_reopen(runtime, &data).await;
    inspect(&data, owner(&served.key), "SQLite update", 2).await;
    inspect(&data, owner(OTHER), "Other project", 1).await;
    assert_eq!(
        std::fs::read(&decoy).expect("the file decoy is readable"),
        decoy_bytes.as_bytes()
    );
}

#[test]
fn an_admitted_joined_write_replays_and_refuses_without_crossing_project_boundaries() {
    within(exercise_keyed_changes);
}

async fn exercise_stop() {
    let root = tempfile::tempdir().expect("an invented project");
    std::fs::create_dir(root.path().join(".orchestry")).expect("the project marker is created");
    let served = ServedProject::from_root(root.path());
    let data = root.path().join("data");
    let runtime = start(root.path(), &data, &served).await;

    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let owner_record = Authenticated {
        session_id: connection.session_id,
        caller: owner(&served.key),
        lease: None,
    };
    let facts = Served {
        project: &served.key,
        lease: None,
        now_ms: NOW,
    };
    let admit = |request: &RequestFrame3| {
        AdmittedChange::admit(&facts, &connection, Some(&owner_record), request)
            .expect("the owner is admitted")
    };
    let change = request("lost-reply", "Committed after caller loss", None);
    let (entered, entry) = tokio::sync::oneshot::channel();
    let (release, held) = std::sync::mpsc::channel();
    {
        let pending = admit(&change).run(
            |caller, work| runtime.write(caller, work),
            move |unit| {
                entered.send(()).expect("the test awaits writer entry");
                held.recv_timeout(Duration::from_secs(3))
                    .expect("the test releases the writer");
                title_change("Committed after caller loss", None)(unit)
            },
        );
        tokio::pin!(pending);
        tokio::select! {
            result = &mut pending => panic!("write answered before release: {result:?}"),
            entry = entry => entry.expect("the writer reached the admitted callback"),
        }
    }

    {
        let stopping = runtime.shutdown();
        tokio::pin!(stopping);
        // Shutdown borrows the owner and leaves storage open, so close cannot
        // mask a missing drain. First poll it past the seal.
        assert!(
            std::future::poll_fn(|cx| {
                std::task::Poll::Ready(stopping.as_mut().poll(cx).is_pending())
            })
            .await
        );
        let late = request("after-seal", "Late write", None);
        assert_error(
            admit(&late)
                .run(
                    |caller, work| runtime.write(caller, work),
                    |_| panic!("a sealed runtime entered the handler"),
                )
                .await,
            ErrorCode::ShuttingDown,
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut stopping)
                .await
                .is_err()
        );
    }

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
    inspect(&data, owner(&served.key), "Committed after caller loss", 2).await;
}

#[test]
fn stopping_drains_an_admitted_joined_write_after_its_reply_is_dropped() {
    within(exercise_stop);
}
