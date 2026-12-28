//! W0 exercises receipt custody against invented SQLite rows. The change
//! callback is a fixture, with no production operation or transport attached.

mod agent;
mod agent_lease_changes;
mod attention;
mod release_stack;

use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use orch_core::store::leases::Lease;
use orch_core::store::request_keys::{KeyCheck, RequestScope};
use orch_core::store::{
    self, Caller, Entity, EntityKind, Filter, Lane, PageRequest, Principal, ReadSnapshot, Storage,
    StorageExt, UnitOfWork, WriteWork,
};
use orch_domain::{Task, TaskStatus};
use orch_engine::{NativeReadError, NativeRuntime};
use orch_infra::data_dir::DataDir;
use orch_infra::sqlite::{
    ConnectionRole, SqliteStorage, StorageOptions, Synchronous, WriteAttempt, open_connection,
};
use orch_infra::storage::Paths;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::v3::request::{RequestError, RequestFrame3};
use orch_proto::v3::revision::{Revision, Versioned};
use serde_json::{Value, json};

use super::{ServedProject, holder, start, stop_and_reopen, within};
use crate::ops::OpContext;
use crate::ops::authored::{definition_document, task_authored};
use crate::ops::authorization::joined_changes::AdmittedChange;
use crate::ops::authorization::session::{Authenticated, Served};
use crate::ops::authorization::tests::{session, task};
use crate::ops::protocol3::{Executed, request_hash, update_entity};

mod backup;
mod context;

mod database;

mod goal;

mod maintenance;

mod messages;

pub(super) mod registry;
mod settings;

mod tasks;

mod teams;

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

fn assert_error<T: std::fmt::Debug>(reply: Result<T, ErrorBody>, code: ErrorCode) {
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
    assert_no_work(view.as_ref()).await;
    drop(view);
    storage.close().await.expect("the reopened fixture closes");
}

async fn assert_no_work(view: &dyn ReadSnapshot) {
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
}

async fn assert_no_intents(data: &Path, project: &str) {
    let data = data.to_path_buf();
    let project = project.to_owned();
    tokio::task::spawn_blocking(move || {
        let directory = DataDir::acquire(&data, &holder()).expect("reopen the fixture directory");
        let reader = open_connection(&directory, ConnectionRole::Reader, Synchronous::Normal)
            .expect("open the fixture database read-only");
        for project in [project.as_str(), OTHER] {
            // Completed rows are evidence of work given out too.
            let count: i64 = reader
                .query_row(
                    "SELECT COUNT(*) FROM intents WHERE project_id = ?1",
                    [project],
                    |row| row.get(0),
                )
                .expect("count all stored fixture intents");
            assert_eq!(count, 0, "unexpected stored intents for project {project}");
        }
    })
    .await
    .expect("the reopened intent check succeeds");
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
    assert_no_intents(&data, &served.key).await;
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
        let pending = admit(&change).run_local_task_edit(|caller, work| {
            runtime.write(
                caller,
                Box::new(move |unit| {
                    entered.send(()).expect("the test awaits writer entry");
                    held.recv_timeout(Duration::from_secs(3))
                        .expect("the test releases the writer");
                    work(unit)
                }),
            )
        });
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
                .run_local_task_edit(|caller, _| {
                    runtime.write(
                        caller,
                        Box::new(|_| panic!("a sealed runtime entered the handler")),
                    )
                })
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
    let storage = open_storage(&data);
    let caller = owner(&served.key);
    let key = change.key.as_ref().expect("the fixture has a key");
    let scope = RequestScope::of(&caller, key.as_str()).expect("the fixture key has a scope");
    let hash = request_hash(&change).expect("the fixture request hashes");
    let stored = storage
        .transaction(caller, Lane::Entities, move |unit| {
            unit.check_request_key(&scope, "task.update_fields", &hash, NOW)
        })
        .await
        .expect("the reopened key is readable");
    let KeyCheck::Replay(payload) = stored else {
        panic!("the lost reply's key was not committed");
    };
    assert_eq!(
        decoded(&payload).entity.title,
        "Committed after caller loss"
    );
    assert_eq!(decoded(&payload).revision.get(), 2);
    storage.close().await.expect("the reopened fixture closes");
    drop(storage);
    assert_no_intents(&data, &served.key).await;
}

#[test]
fn stopping_drains_an_admitted_joined_write_after_its_reply_is_dropped() {
    within(exercise_stop);
}

const EDIT_TASK: &str = "tsk_local_edit";
const PEER_ADDRESS: &str = "builder@offline";

fn edit_request(op: &str, key: &str, mut args: Value) -> RequestFrame3 {
    args["id"] = json!(EDIT_TASK);
    RequestFrame3::parse(
        &json!({"id": 7, "key": format!("local-task-edit-fixture-{key}"), "req": {
            "op": op, "args": args
        }})
        .to_string(),
    )
    .expect("the task edit request decodes")
}

fn decoded(result: &str) -> Versioned<Task> {
    serde_json::from_str(result).expect("the outcome is a versioned task")
}

struct LocalFixture {
    root: tempfile::TempDir,
    data: std::path::PathBuf,
    served: ServedProject,
    runtime: NativeRuntime,
    connection: OpContext,
    authenticated: Authenticated,
    original: Task,
    decoy: std::path::PathBuf,
    decoy_bytes: Vec<u8>,
}

impl LocalFixture {
    async fn new(assignee: Option<&str>) -> Self {
        let root = tempfile::tempdir().expect("an invented project");
        std::fs::create_dir(root.path().join(".orchestry")).expect("create the project marker");
        let served = ServedProject::from_root(root.path());
        let data = root.path().join("data");
        let mut row = seed_task("Original task");
        row["id"] = json!(EDIT_TASK);
        row["assignee"] = json!(assignee);
        row["labels"] = json!(if assignee.is_some() {
            vec![]
        } else {
            vec!["awaiting-approval"]
        });
        let original: Task = serde_json::from_value(row.clone()).expect("the task is valid");

        let decoy = Paths::new(root.path())
            .task_path(EDIT_TASK)
            .expect("valid decoy ID");
        std::fs::create_dir_all(decoy.parent().expect("the decoy has a parent"))
            .expect("create the decoy directory");
        row["title"] = json!("File decoy");
        let decoy_bytes = row.to_string().into_bytes();
        std::fs::write(&decoy, &decoy_bytes).expect("write the decoy");
        let storage = open_storage(&data);
        let fixture_task = original.clone();
        storage
            .transaction(owner(OTHER), Lane::Entities, move |unit| {
                unit.create(Entity::Task(Box::new(fixture_task)))?;
                unit.create(fixture_agent("agt_foreign", "Foreign builder", "idle"))?;
                Ok(())
            })
            .await
            .expect("seed the foreign project");
        let fixture_task = original.clone();
        storage
            .transaction(owner(&served.key), Lane::Entities, move |unit| {
                for (id, name, status) in [
                    ("agt_busy", "Busy builder", "running"),
                    ("agt_idle", "Idle builder", "idle"),
                    ("agt_collision", PEER_ADDRESS, "idle"),
                    ("agt_prefix", "agt_unknown", "idle"),
                ] {
                    unit.create(fixture_agent(id, name, status))?;
                }
                unit.create(Entity::Task(Box::new(fixture_task)))?;
                Ok(())
            })
            .await
            .expect("seed local task and agent rows");
        storage.close().await.expect("close seeding storage");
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
            original,
            decoy,
            decoy_bytes,
        }
    }

    fn admit(&self, request: &RequestFrame3) -> AdmittedChange {
        let facts = Served {
            project: &self.served.key,
            lease: None,
            now_ms: NOW,
        };
        AdmittedChange::admit(&facts, &self.connection, Some(&self.authenticated), request)
            .expect("the local owner is admitted")
    }

    async fn run(&self, request: &RequestFrame3) -> Result<Option<Executed>, ErrorBody> {
        self.admit(request)
            .run_local_task_edit(|caller, work| self.runtime.write(caller, work))
            .await
    }

    async fn applied(&self, request: &RequestFrame3, revision: u64) -> String {
        let Some(Executed::Applied(result)) =
            self.run(request).await.expect("the task edit settles")
        else {
            panic!("the task edit must apply");
        };
        assert_eq!(decoded(&result).revision.get(), revision);
        result
    }

    async fn assert_non_owner_refused(&self, request: &RequestFrame3) {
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
                Ok(admitted) => admitted.run_local_task_edit(unexpected_writer).await,
            };
        assert_error(outcome, ErrorCode::NotPermitted);
    }

    async fn assert_outside_cut(&self, request: &RequestFrame3) {
        assert_eq!(
            self.admit(request)
                .run_local_task_edit(unexpected_writer)
                .await
                .expect("the private cut declines the request"),
            None
        );
    }

    async fn finish(self, expected: &str) {
        stop_and_reopen(self.runtime, &self.data).await;
        let storage = open_storage(&self.data);
        let local = decoded(expected);
        for (project, task, revision) in [
            (self.served.key.as_str(), local.entity, local.revision.get()),
            (OTHER, self.original, 1),
        ] {
            let snapshot = storage
                .read(owner(project))
                .await
                .expect("open the fixture project");
            let row = snapshot
                .get(EntityKind::Task, EDIT_TASK)
                .await
                .expect("read the reopened task")
                .expect("the fixture task exists");
            assert_eq!(row.revision.get(), revision);
            assert_eq!(row.entity, Entity::Task(Box::new(task)));
            assert_no_work(snapshot.as_ref()).await;
        }
        storage.close().await.expect("close the reopened fixture");
        drop(storage);
        assert_no_intents(&self.data, &self.served.key).await;
        assert_eq!(
            std::fs::read(self.decoy).expect("read the legacy task decoy"),
            self.decoy_bytes
        );
        drop(self.root);
    }
}

fn unexpected_writer(
    _: Caller,
    _: WriteWork,
) -> std::future::Ready<Result<WriteAttempt, NativeReadError>> {
    panic!("a request outside the local boundary reached the writer")
}

fn fixture_agent(id: &str, name: &str, status: &str) -> Entity {
    Entity::Agent(Box::new(serde_json::from_value(json!({
        "id": id, "name": name, "status": status, "adapter": "shell", "config": {},
        "stats": {"tasks_completed": 0, "tasks_failed": 0, "total_runs": 0, "total_runtime_ms": 0}
    })).expect("the synthetic agent is valid")))
}

#[test]
fn local_assignment_excludes_peer_addresses_before_storage_and_preserves_exact_resolution() {
    within(|| async {
        let fixture = LocalFixture::new(Some("agt_busy")).await;
        let assign = |key, agent_id, expected| {
            edit_request(
                "task.assign",
                key,
                json!({
                    "agent_id": agent_id, "expected_revision": expected
                }),
            )
        };
        let remote = assign("assign", PEER_ADDRESS, 1);
        fixture.assert_outside_cut(&remote).await;
        let local = assign("assign", "Idle builder", 1);
        let result = fixture.applied(&local, 2).await;
        let task = decoded(&result).entity;
        assert_eq!(task.assignee.as_deref(), Some("agt_idle"));
        assert_eq!(task.status, TaskStatus::Todo);
        assert!(!task.awaits_approval());
        fixture.assert_non_owner_refused(&local).await;
        assert_eq!(
            fixture.run(&local).await.expect("same key replays"),
            Some(Executed::Replayed(Some(result)))
        );
        assert_error(
            fixture.run(&assign("assign", "agt_busy", 1)).await,
            ErrorCode::Conflict,
        );
        assert_error(
            fixture.run(&assign("stale", "agt_busy", 1)).await,
            ErrorCode::StaleRevision,
        );
        for unknown in [
            "agt_unknown",
            "idle builder",
            "Foreign builder",
            "agt_foreign",
        ] {
            assert_error(
                fixture.run(&assign("failed", unknown, 2)).await,
                ErrorCode::InvalidArguments,
            );
        }
        let exact_id = fixture.applied(&assign("failed", "agt_idle", 2), 3).await;
        assert_eq!(
            decoded(&exact_id).entity.assignee.as_deref(),
            Some("agt_idle")
        );
        let unassign = fixture.applied(&assign("clear", "", 3), 4).await;
        assert_eq!(decoded(&unassign).entity.assignee, None);
        fixture.finish(&unassign).await;
    });
}

#[test]
fn owner_field_edits_lift_a_hold_and_failed_edits_leave_the_key_available() {
    within(|| async {
        let fixture = LocalFixture::new(None).await;
        let fields = |key, args| edit_request("task.update_fields", key, args);
        assert!(fixture.original.awaits_approval());
        for bad in [
            json!({"title":"  "}),
            json!({"title":"would leak","priority":5}),
        ] {
            assert_error(
                fixture.run(&fields("edit", bad)).await,
                ErrorCode::InvalidArguments,
            );
        }
        // A wire path is a tagged object. A bare string does not decode.
        assert_eq!(
            RequestFrame3::parse(
                &json!({"id": 7, "req": {"op": "task.update_fields", "args": {
                    "id": EDIT_TASK, "attachments": ["/invented/path"]
                }}})
                .to_string()
            ),
            Err(RequestError::Arguments)
        );
        fixture
            .assert_outside_cut(&fields(
                "edit",
                json!({
                    "attachments": [{"utf8": "/invented/path"}], "title": "outside the cut"
                }),
            ))
            .await;
        let edit = fields(
            "edit",
            json!({"title":" Edited ","description":" text ","labels":[]}),
        );
        let result = fixture.applied(&edit, 2).await;
        let task = decoded(&result).entity;
        assert_eq!(task.title, "Edited");
        assert_eq!(task.description, "text");
        assert_eq!(task.status, TaskStatus::Todo);
        assert!(!task.awaits_approval());
        fixture.assert_non_owner_refused(&edit).await;
        assert_eq!(
            fixture.run(&edit).await.expect("same key replays"),
            Some(Executed::Replayed(Some(result.clone())))
        );
        assert_error(
            fixture
                .run(&fields("edit", json!({"title":"different"})))
                .await,
            ErrorCode::Conflict,
        );
        assert_error(
            fixture
                .run(&fields(
                    "stale",
                    json!({"title":"old","expected_revision":1}),
                ))
                .await,
            ErrorCode::StaleRevision,
        );
        fixture.finish(&result).await;
    });
}

#[test]
fn owner_inline_definitions_keep_digest_and_replay_semantics_for_update_and_patch() {
    within(|| async {
        let fixture = LocalFixture::new(None).await;
        let definition = |key, kind, doc: &str, digest: &str, expected| {
            edit_request(
                "task.definition.apply",
                key,
                json!({
                    "expected_revision": expected, "definition": {
                        "kind": kind, "base_digest": digest,
                        "input": {"format":"json","document":doc}
                    }
                }),
            )
        };
        let digest = definition_document(&task_authored(&fixture.original))
            .expect("digest the fixture")
            .digest;
        let digest = digest.as_str();
        assert!(fixture.original.awaits_approval());
        let update_doc = r#"{"title":"Updated","description":"","priority":3,"labels":[],"id":"tsk_local_edit"}"#;
        let update = definition("update", "update", update_doc, digest, 1);
        let bad_digest = definition("update", "update", update_doc, "wrong", 1);
        assert_error(fixture.run(&bad_digest).await, ErrorCode::Conflict);
        let update_result = fixture.applied(&update, 2).await;
        let updated = decoded(&update_result).entity;
        assert_eq!(updated.title, "Updated");
        assert_eq!(updated.priority, 3);
        assert_eq!(updated.status, TaskStatus::Todo);
        assert!(!updated.awaits_approval());
        fixture.assert_non_owner_refused(&update).await;
        assert_eq!(
            fixture.run(&update).await.expect("inline update replays"),
            Some(Executed::Replayed(Some(update_result)))
        );
        assert_error(
            fixture
                .run(&definition("update", "update", "{", digest, 1))
                .await,
            ErrorCode::Conflict,
        );
        let next_digest = definition_document(&task_authored(&updated))
            .expect("digest the updated task")
            .digest;
        let next_digest = next_digest.as_str();
        for bad in [
            r#"{"depends_on":["tsk_absent"]}"#,
            r#"{"labels":["exec:mirror"]}"#,
            r#"{"preapproval":true}"#,
            r#"{"title":"   "}"#,
            r#"{"priority":5}"#,
        ] {
            let request = definition("patch", "patch", bad, next_digest, 2);
            assert_error(fixture.run(&request).await, ErrorCode::InvalidArguments);
        }
        assert_error(
            fixture
                .run(&definition("patch", "patch", "{}", next_digest, 1))
                .await,
            ErrorCode::StaleRevision,
        );
        fixture.assert_outside_cut(&edit_request("task.definition.apply", "patch", json!({
            "definition":{"kind":"patch","input":{"format":"json","input_transfer":"synthetic-transfer"}}
        }))).await;
        let patch = definition(
            "patch",
            "patch",
            r#"{"description":"Patched"}"#,
            next_digest,
            2,
        );
        let patch_result = fixture.applied(&patch, 3).await;
        assert_eq!(decoded(&patch_result).entity.description, "Patched");
        assert_eq!(
            fixture.run(&patch).await.expect("inline patch replays"),
            Some(Executed::Replayed(Some(patch_result.clone())))
        );
        assert_error(
            fixture
                .run(&definition("patch", "patch", "{}", next_digest, 2))
                .await,
            ErrorCode::Conflict,
        );
        let applied_digest = definition_document(&task_authored(&decoded(&patch_result).entity))
            .expect("digest the patched task")
            .digest;
        let noop = definition("noop", "patch", "{}", applied_digest.as_str(), 3);
        assert_eq!(fixture.applied(&noop, 3).await, patch_result);
        fixture.finish(&patch_result).await;
    });
}

mod controls {
    use super::*;
    use orch_core::store::events::EventGap;
    use orch_core::store::leases::{ClaimOutcome, NewLease};
    use orch_domain::{AgentStatus, Run, RunStatus};
    use orch_infra::data_dir::confined::ConfinedDir;
    use orch_infra::data_dir::spool::{FinishPolicy, FinishRecordV2, FinishSpool, FinishUsage};

    const AGENT: &str = "agt_busy";
    const RUN: &str = "run_stop";
    const DEPENDENT: &str = "tsk_dependent";
    const AT: &str = "2026-01-01T00:00:00.000Z";
    /// Output lines that a parked finish knows were never stored.
    const LOST: EventGap = EventGap {
        after_seq: 0,
        dropped: 3,
    };

    struct NoProcesses;

    #[async_trait::async_trait]
    impl orch_core::process::ProcessManager for NoProcesses {
        fn is_alive(&self, _: u32) -> bool {
            panic!("agent.stop must not probe an unverified process");
        }

        fn kill(&self, _: u32, _: orch_core::process::Signal) {
            panic!("agent.stop must not signal an unverified process");
        }

        async fn kill_with_grace(&self, _: u32, _: Duration) {
            panic!("agent.stop must not signal an unverified process");
        }

        fn spawn(
            &self,
            _: &str,
            _: &[String],
            _: orch_core::process::SpawnOptions,
        ) -> orch_core::Result<orch_core::process::SpawnedChild> {
            panic!("agent.stop must not start a process");
        }
    }

    async fn standalone(root: &Path) -> crate::ops::ServiceHandler {
        let paths = Paths::new(root);
        std::fs::create_dir(paths.root()).expect("initialize the standalone fixture");
        std::fs::write(paths.config_path(), "peer:\n  name: synthetic-stop\n")
            .expect("seed the fixture peer name without a hostname probe");
        let engine = Arc::new(
            orch_engine::build_full_with_processes(
                root,
                orch_engine::EngineSeams {
                    global_config_path: Some(root.join("global.yml")),
                    claude_prompt_directory: Some(root.join("claude-prompts")),
                    ..Default::default()
                },
                Default::default(),
                Arc::new(NoProcesses),
            )
            .await
            .expect("build the standalone fixture with a fake process port"),
        );
        engine.orchestrator.enable_daemon_mode();
        let coordinator = Arc::new(crate::coordinator::ProjectCoordinator::new(
            engine.events.operation_boundary(),
        ));
        crate::ops::ServiceHandler::new(engine, coordinator)
    }

    fn frame(agent: &str) -> RequestFrame3 {
        registry::registry_frame("agent.stop", json!({"id": agent}), true)
    }

    fn run(id: &str, status: RunStatus, started_at: &str) -> Run {
        Run {
            id: id.into(),
            task_id: EDIT_TASK.into(),
            agent_id: AGENT.into(),
            status,
            started_at: started_at.into(),
            finished_at: matches!(status, RunStatus::Succeeded).then(|| started_at.to_owned()),
            attempt: 1,
            workspace_path: String::new(),
            prompt: String::new(),
            pid: None,
            process_start: None,
            error: None,
            error_kind: None,
            tokens: None,
        }
    }

    async fn seed_execution(fixture: &LocalFixture, leased: bool, unverified: bool) {
        let caller = owner(&fixture.served.key);
        let result = fixture
            .runtime
            .write(
                caller,
                Box::new(move |unit| {
                    unit.create(Entity::Run(Box::new(run(RUN, RunStatus::Preparing, AT))))?;
                    if !leased {
                        for (id, at) in [
                            ("run_newer1", "2026-01-02T00:00:00.000Z"),
                            ("run_newer2", "2026-01-03T00:00:00.000Z"),
                        ] {
                            unit.create(Entity::Run(Box::new(run(id, RunStatus::Succeeded, at))))?;
                        }
                        return Ok(());
                    }
                    let task = unit
                        .get(EntityKind::Task, EDIT_TASK)?
                        .expect("the fixture task exists");
                    let Entity::Task(mut entity) = task.entity else {
                        panic!("expected a task")
                    };
                    entity.status = TaskStatus::InProgress;
                    // What a claim records, and a replayed finish checks.
                    entity.assignee = Some(AGENT.into());
                    entity.attempts = 1;
                    if unverified {
                        entity.labels.push("remote-ctl:synthetic".into());
                    }
                    unit.update(Entity::Task(entity), task.revision)?;
                    let agent = unit
                        .get(EntityKind::Agent, AGENT)?
                        .expect("the fixture agent exists");
                    let Entity::Agent(mut entity) = agent.entity else {
                        panic!("expected an agent")
                    };
                    entity.current_task = Some(EDIT_TASK.into());
                    unit.update(Entity::Agent(entity), agent.revision)?;
                    assert!(matches!(
                        unit.claim_lease(
                            &NewLease {
                                task: EDIT_TASK.into(),
                                agent: AGENT.into(),
                                run: RUN.into()
                            },
                            NOW
                        )?,
                        ClaimOutcome::Granted(_)
                    ));
                    Ok(())
                }),
            )
            .await
            .expect("the seed write has a receipt");
        result.result.expect("the execution fixture was stored");
    }

    async fn inventory(
        fixture: &LocalFixture,
    ) -> (Vec<store::Record>, Vec<Lease>, Vec<store::intents::Intent>) {
        fixture
            .runtime
            .read(owner(&fixture.served.key), |view| {
                Box::pin(async move {
                    let mut records = Vec::new();
                    for (kind, id) in [
                        (EntityKind::Task, EDIT_TASK),
                        (EntityKind::Agent, AGENT),
                        (EntityKind::Agent, "agt_idle"),
                        (EntityKind::Run, RUN),
                    ] {
                        records.extend(view.get(kind, id).await.expect("read fixture row"));
                    }
                    (
                        records,
                        view.read_leases().await.expect("read fixture leases"),
                        view.read_pending_intents(0, 10)
                            .await
                            .expect("read fixture intents"),
                    )
                })
            })
            .await
            .expect("the fixture snapshot opens")
    }

    async fn stop(fixture: &LocalFixture, agent: &str) -> Result<Executed, ErrorBody> {
        fixture
            .admit(&frame(agent))
            .run_agent_stop(|caller, agent, work| fixture.runtime.stop_agent(caller, agent, work))
            .await
    }

    async fn dependent(fixture: &LocalFixture) -> store::Record {
        fixture
            .runtime
            .read(owner(&fixture.served.key), |view| {
                Box::pin(async move {
                    view.get(EntityKind::Task, DEPENDENT)
                        .await
                        .expect("read the dependent row")
                })
            })
            .await
            .expect("the fixture snapshot opens")
            .expect("the dependent task exists")
    }

    /// A task that waits on the one being stopped.
    async fn seed_dependent(fixture: &LocalFixture) -> store::Record {
        let mut row = seed_task("Dependent task");
        row["id"] = json!(DEPENDENT);
        row["depends_on"] = json!([EDIT_TASK]);
        let task: Task = serde_json::from_value(row).expect("the dependent task is valid");
        fixture
            .runtime
            .write(
                owner(&fixture.served.key),
                Box::new(move |unit| {
                    unit.create(Entity::Task(Box::new(task)))?;
                    Ok(())
                }),
            )
            .await
            .expect("the dependent write has a receipt")
            .result
            .expect("the dependent task was stored");
        dependent(fixture).await
    }

    /// A finish left parked as its owner leaves one: durable under `run`'s
    /// name, with the lines that it could not store recorded as a gap.
    fn park_finish(
        fixture: &LocalFixture,
        lease: &Lease,
        run: &str,
    ) -> (FinishSpool, FinishRecordV2) {
        let directory = ConfinedDir::open(&fixture.data).expect("open the fixture data directory");
        let spool = FinishSpool::open(&directory).expect("open the fixture finish spool");
        let record = FinishRecordV2 {
            project: fixture.served.key.clone(),
            run: run.into(),
            task: lease.task.clone(),
            agent: lease.agent.clone(),
            lineage: lease.lineage.clone(),
            epoch: lease.epoch,
            status: RunStatus::Cancelled,
            finished_at: AT.into(),
            result: None,
            error: None,
            error_kind: None,
            tokens: None,
            usage: FinishUsage::default(),
            last_event_number: Some(LOST.dropped),
            event_gaps: vec![(LOST.after_seq, LOST.dropped)],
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
                now_ms: NOW,
                retry: None,
            },
        };
        spool.write_checked(&record).expect("park the finish");
        (spool, record)
    }

    /// The standalone daemon's one agent.stop refusal, taken from a reservation
    /// that it cannot verify and leaves in place.
    async fn served_refusal(connection: &OpContext, task: &Task) -> ErrorBody {
        let root = tempfile::tempdir().expect("an invented standalone project");
        let legacy = Box::pin(standalone(root.path())).await;
        let mut task = task.clone();
        task.labels.push("remote-ctl:synthetic".into());
        legacy
            .engine
            .tasks
            .save(&task)
            .await
            .expect("seed the legacy task");
        let mut state = orch_domain::OrchestratorState::default();
        state.running.insert(
            EDIT_TASK.into(),
            orch_domain::RunningEntry {
                task_id: EDIT_TASK.into(),
                run_id: RUN.into(),
                agent_id: AGENT.into(),
                pid: 0,
                started_at: AT.into(),
                last_event_at: AT.into(),
                remote: None,
            },
        );
        legacy
            .engine
            .state
            .write(&state)
            .await
            .expect("seed an unverified legacy reservation");
        let orch_proto::ops::Request::AgentStop(args) = frame(AGENT).req else {
            panic!("expected the stop request");
        };
        let refusal = legacy
            .agent_stop(connection, args)
            .await
            .expect_err("legacy refuses ownership");
        assert_eq!(
            legacy
                .engine
                .state
                .read()
                .await
                .expect("read the reservation"),
            state
        );
        refusal
    }

    #[test]
    fn agent_stop_refuses_a_parked_finish_and_keeps_its_lease_and_gap() {
        within(|| async {
            let fixture = Box::pin(LocalFixture::new(None)).await;
            seed_execution(&fixture, true, false).await;
            let waiting = seed_dependent(&fixture).await;
            let before = inventory(&fixture).await;
            let (spool, parked) = park_finish(&fixture, &before.1[0], RUN);
            let Entity::Task(task) = &before.0[0].entity else {
                panic!("expected a task")
            };
            let standalone_answer = Box::pin(served_refusal(&fixture.connection, task)).await;
            let joined = stop(&fixture, AGENT)
                .await
                .expect_err("a parked finish keeps the reservation");
            assert_eq!(joined, standalone_answer);
            assert_eq!(inventory(&fixture).await, before);
            assert_eq!(dependent(&fixture).await, waiting);
            assert!(
                spool
                    .select_exact(&parked)
                    .expect("read the parked finish")
                    .is_some()
            );

            // The next daemon replays the finish under the lease the stop left,
            // and stores the gap only because that lease still stands.
            let LocalFixture {
                root,
                data,
                served,
                runtime,
                ..
            } = fixture;
            stop_and_reopen(runtime, &data).await;
            let later = Box::pin(NativeRuntime::build(
                root.path().to_path_buf(),
                Arc::new(DataDir::acquire(&data, &holder()).expect("the directory is free")),
                owner(&served.key),
                root.path().join("unused-held-image"),
                orch_infra::process::EnvSnapshot {
                    base: vec![("HOME".into(), root.path().as_os_str().into())],
                    forced: vec![],
                },
                orch_engine::EngineSeams {
                    global_config_path: Some(root.path().join("global.yml")),
                    claude_prompt_directory: Some(root.path().join("claude-prompts")),
                    ..Default::default()
                },
            ))
            .await
            .expect("a later owner opens the same fixture");
            let (gaps, leases) = later
                .read(owner(&served.key), |view| {
                    Box::pin(async move {
                        (
                            view.read_event_gaps(RUN).await.expect("read the run gaps"),
                            view.read_leases().await.expect("read fixture leases"),
                        )
                    })
                })
                .await
                .expect("the fixture snapshot opens");
            assert_eq!(gaps, vec![LOST]);
            assert!(leases.is_empty());
            assert!(
                spool
                    .select_exact(&parked)
                    .expect("look for the applied finish")
                    .is_none()
            );
            stop_and_reopen(later, &data).await;
        });
    }

    #[test]
    fn agent_stop_refuses_unreadable_finish_custody() {
        within(|| async {
            let fixture = Box::pin(LocalFixture::new(None)).await;
            seed_execution(&fixture, true, false).await;
            let before = inventory(&fixture).await;
            park_finish(&fixture, &before.1[0], RUN);
            let mut damaged = 0;
            for entry in std::fs::read_dir(fixture.data.join("spool/finish"))
                .expect("list the fixture spool")
            {
                std::fs::write(entry.expect("a spool entry").path(), b"not a finish")
                    .expect("damage the parked finish");
                damaged += 1;
            }
            assert_eq!(damaged, 1);
            let joined = stop(&fixture, AGENT)
                .await
                .expect_err("unreadable custody keeps the reservation");
            assert_eq!(
                joined.message.as_str(),
                orch_engine::NativeReadError::AGENT_STOP_UNVERIFIED
            );
            assert_eq!(inventory(&fixture).await, before);
            stop_and_reopen(fixture.runtime, &fixture.data).await;
        });
    }

    #[test]
    fn agent_stop_matches_served_null_and_preserves_absent_execution() {
        within(|| async {
            let fixture = Box::pin(LocalFixture::new(None)).await;
            let legacy_root = tempfile::tempdir().expect("an invented standalone project");
            let legacy = Box::pin(standalone(legacy_root.path())).await;
            let before = inventory(&fixture).await;
            for (id, status) in [("agt_idle", "idle"), (AGENT, "running")] {
                let Entity::Agent(agent) = fixture_agent(id, id, status) else {
                    panic!("expected an agent fixture");
                };
                legacy
                    .engine
                    .agents
                    .save(&agent)
                    .await
                    .expect("seed the standalone agent");
            }
            for id in ["agt_missing", "agt_idle", AGENT] {
                let request = frame(id);
                let orch_proto::ops::Request::AgentStop(args) = request.req else {
                    panic!("expected the stop request");
                };
                legacy
                    .agent_stop(&fixture.connection, args)
                    .await
                    .expect("served stop returns null");
                assert_eq!(
                    stop(&fixture, id).await.expect("joined stop returns null"),
                    Executed::Applied("null".into())
                );
            }
            for (id, status) in [
                ("agt_idle", AgentStatus::Idle),
                (AGENT, AgentStatus::Running),
            ] {
                let agent = legacy
                    .engine
                    .agents
                    .get(id)
                    .await
                    .expect("read the standalone agent")
                    .expect("the standalone agent survives");
                assert_eq!(agent.status, status);
            }
            assert_eq!(inventory(&fixture).await, before);
            stop_and_reopen(fixture.runtime, &fixture.data).await;
            registry::assert_registry_history(
                &fixture.data,
                [(&fixture.served.key, 0), (OTHER, 0)],
            );
        });
    }

    #[test]
    fn agent_stop_refuses_buried_unleased_execution() {
        within(|| async {
            let fixture = Box::pin(LocalFixture::new(None)).await;
            seed_execution(&fixture, false, false).await;
            let before = inventory(&fixture).await;
            assert!(before.1.is_empty());
            assert!(
                matches!(&before.0[3].entity, Entity::Run(run) if run.status == RunStatus::Preparing)
            );
            assert_error(stop(&fixture, AGENT).await, ErrorCode::Conflict);
            assert_eq!(inventory(&fixture).await, before);
            stop_and_reopen(fixture.runtime, &fixture.data).await;
        });
    }

    #[test]
    fn agent_stop_refuses_unadmitted_callers_and_peer_addresses() {
        within(|| async {
            let fixture = Box::pin(LocalFixture::new(None)).await;
            seed_execution(&fixture, true, false).await;
            let before = inventory(&fixture).await;
            let lease = &before.1[0];
            let served = Served {
                project: &fixture.served.key,
                lease: Some(lease),
                now_ms: NOW,
            };
            let request = frame(AGENT);
            for (kind, mode, caller) in [
                (
                    CallerKind::Mcp,
                    SessionMode::Normal,
                    owner(&fixture.served.key),
                ),
                (
                    CallerKind::Cli,
                    SessionMode::ReadOnly,
                    owner(&fixture.served.key),
                ),
                (
                    CallerKind::Cli,
                    SessionMode::Normal,
                    Caller {
                        project: fixture.served.key.clone(),
                        ..crate::ops::authorization::tests::worker()
                    },
                ),
                (
                    CallerKind::Cli,
                    SessionMode::Normal,
                    Caller {
                        project: fixture.served.key.clone(),
                        ..task()
                    },
                ),
            ] {
                let connection = session(kind, mode);
                let authenticated = Authenticated {
                    session_id: connection.session_id,
                    caller,
                    lease: Some(lease.clone()),
                };
                let error = match AdmittedChange::admit(
                    &served,
                    &connection,
                    Some(&authenticated),
                    &request,
                ) {
                    Err(error) => error,
                    Ok(_) => panic!("a refused caller cannot reach runtime"),
                };
                assert_eq!(error.code, ErrorCode::NotPermitted);
                assert_eq!(error.execution, Execution::NotExecuted);
            }
            assert_error(
                stop(&fixture, "agt_busy@peer").await,
                ErrorCode::InvalidArguments,
            );
            assert_eq!(inventory(&fixture).await, before);
            stop_and_reopen(fixture.runtime, &fixture.data).await;
        });
    }

    #[test]
    fn agent_stop_settles_one_preparing_execution_without_process_intent() {
        within(|| async {
            let fixture = Box::pin(LocalFixture::new(None)).await;
            seed_execution(&fixture, true, false).await;
            let waiting = seed_dependent(&fixture).await;
            let before = inventory(&fixture).await;
            assert_eq!(before.1.len(), 1, "the stop must have a lease to end");
            // Another run's parked finish is not this stop's custody.
            let (spool, unrelated) = park_finish(&fixture, &before.1[0], "run_unrelated");
            assert_eq!(
                stop(&fixture, AGENT)
                    .await
                    .expect("stop the exact execution"),
                Executed::Applied("null".into())
            );
            let (rows, leases, intents) = inventory(&fixture).await;
            assert!(
                matches!(&rows[0].entity, Entity::Task(task) if task.status == TaskStatus::Failed)
            );
            assert!(matches!(&rows[1].entity, Entity::Agent(agent)
                if agent.status == AgentStatus::Idle && agent.current_task.is_none()));
            assert_eq!(rows[2], before.0[2]);
            assert!(
                matches!(&rows[3].entity, Entity::Run(run) if run.status == RunStatus::Cancelled)
            );
            assert!(leases.is_empty());
            assert!(intents.is_empty());
            assert_eq!(dependent(&fixture).await, waiting);
            assert!(
                spool
                    .select_exact(&unrelated)
                    .expect("read the unrelated finish")
                    .is_some()
            );
            assert_eq!(
                stop(&fixture, AGENT)
                    .await
                    .expect("manual repeat finds no execution"),
                Executed::Applied("null".into())
            );
            assert_eq!(inventory(&fixture).await.0, rows);
            stop_and_reopen(fixture.runtime, &fixture.data).await;
            let storage = open_storage(&fixture.data);
            let view = storage
                .read(owner(&fixture.served.key))
                .await
                .expect("open the stopped project");
            let stored = view
                .get(EntityKind::Run, RUN)
                .await
                .expect("read the stopped run");
            assert_eq!(stored.as_ref(), rows.last());
            drop(view);
            storage.close().await.expect("close the reopened fixture");
        });
    }

    #[test]
    fn agent_stop_confirmed_rollback_restores_the_task_and_lease() {
        within(|| async {
            let fixture = Box::pin(LocalFixture::new(None)).await;
            seed_execution(&fixture, true, false).await;
            let before = inventory(&fixture).await;
            let attempt = fixture.runtime.stop_agent(
                owner(&fixture.served.key), AGENT.into(),
                Box::new(|unit| {
                    let row = unit.get(EntityKind::Task, EDIT_TASK)?.expect("the stop task exists");
                    assert!(matches!(row.entity, Entity::Task(task) if task.status == TaskStatus::Failed));
                    Err(store::StoreError::Unrepresentable)
                })
            ).await.expect("the rollback has a receipt");
            assert_eq!(
                attempt.outcome,
                orch_infra::sqlite::WriteOutcome::RolledBack
            );
            assert_error(
                crate::ops::protocol3::settle_change_attempt(attempt),
                ErrorCode::InvalidArguments,
            );
            assert_eq!(inventory(&fixture).await, before);
            stop_and_reopen(fixture.runtime, &fixture.data).await;
        });
    }

    #[test]
    fn agent_stop_receipt_reports_unknown_and_respects_project_scope() {
        within(|| async {
            use orch_infra::sqlite::test_support::{CommitFault, open};

            let root = tempfile::tempdir().expect("an invented receipt fixture");
            let data = root.path().join("data");
            let (storage, fault) = open(
                Arc::new(DataDir::acquire(&data, &holder()).expect("lock the fixture")),
                StorageOptions::default(),
            )
            .expect("open the receipt fixture");
            storage
                .transaction(owner(OTHER), Lane::Entities, |unit| {
                    unit.create(Entity::Run(Box::new(run(RUN, RunStatus::Preparing, AT))))?;
                    Ok(())
                })
                .await
                .expect("seed an unfinished run in the other project");

            let caller = owner("synthetic-stop");
            assert!(
                storage
                    .agent_stop_snapshot(caller.clone(), AGENT.into())
                    .await
                    .expect("read the first project's absence")
                    .is_none()
            );
            fault
                .arm(CommitFault::CommittedUnknown)
                .expect("hide the next commit receipt");
            let attempt = storage
                .retained_write(caller.clone(), Lane::Entities, None)
                .attempt_agent_stop(AGENT.into(), None, |unit, lease, conflict| {
                    assert!(lease.is_none());
                    assert!(!conflict, "the other project's run is outside this stop");
                    let task = serde_json::from_value(seed_task("Synthetic receipt marker"))
                        .expect("a valid fixture task");
                    unit.create(Entity::Task(Box::new(task)))?;
                    Ok(())
                })
                .await
                .expect("the writer returns an attempt");
            assert_eq!(attempt.outcome, orch_infra::sqlite::WriteOutcome::Unknown);
            assert!(!attempt.retryable());
            let reply = crate::ops::protocol3::settle_change_attempt(attempt)
                .expect_err("the hidden commit cannot produce a confirmed null reply");
            assert_eq!(reply.execution, Execution::Unknown);
            storage.close().await.expect("close the receipt fixture");
            drop(storage);
            let storage = open_storage(&data);
            let local = storage
                .read(caller)
                .await
                .expect("reopen the served project");
            assert!(
                local
                    .get(EntityKind::Task, TASK)
                    .await
                    .expect("read the marker")
                    .is_some()
            );
            drop(local);
            let other = storage
                .read(owner(OTHER))
                .await
                .expect("reopen the other project");
            let row = other
                .get(EntityKind::Run, RUN)
                .await
                .expect("read other run")
                .expect("the other run survives");
            assert!(matches!(row.entity, Entity::Run(run) if run.status == RunStatus::Preparing));
            drop(other);
            storage
                .close()
                .await
                .expect("close the reopened receipt fixture");
        });
    }

    #[test]
    fn agent_stop_drains_an_admitted_write_after_the_reply_is_lost() {
        within(|| async {
            let fixture = Box::pin(LocalFixture::new(None)).await;
            seed_execution(&fixture, true, false).await;
            let (entered, writer) = tokio::sync::oneshot::channel();
            let (release, barrier) = std::sync::mpsc::sync_channel(1);
            {
                let stop = fixture.runtime.stop_agent(
                    owner(&fixture.served.key),
                    AGENT.into(),
                    Box::new(move |_| {
                        let _ = entered.send(());
                        barrier
                            .recv_timeout(Duration::from_secs(5))
                            .expect("release the stop writer");
                        Ok(())
                    }),
                );
                tokio::pin!(stop);
                tokio::select! {
                    result = &mut stop => panic!("stop settled before caller loss: {}", result.is_ok()),
                    arrived = writer => arrived.expect("the stop reached its writer"),
                }
            }
            let mut stopping = fixture.runtime.stop();
            release.send(()).expect("release the admitted write");
            stopping
                .wait()
                .await
                .as_ref()
                .expect("Stop drains the admitted write");
            let storage = open_storage(&fixture.data);
            let view = storage
                .read(owner(&fixture.served.key))
                .await
                .expect("open the stopped project");
            for (kind, id) in [(EntityKind::Task, EDIT_TASK), (EntityKind::Run, RUN)] {
                let row = view
                    .get(kind, id)
                    .await
                    .expect("read the settled row")
                    .expect("the row survives");
                assert!(match row.entity {
                    Entity::Task(task) => task.status == TaskStatus::Failed,
                    Entity::Run(run) => run.status == RunStatus::Cancelled,
                    _ => false,
                });
            }
            assert!(
                view.read_leases()
                    .await
                    .expect("read the settled leases")
                    .is_empty()
            );
            drop(view);
            storage.close().await.expect("close the reopened fixture");
        });
    }

    #[test]
    fn agent_stop_matches_served_unverified_ownership_and_retains_reservation() {
        within(|| async {
            let fixture = Box::pin(LocalFixture::new(None)).await;
            seed_execution(&fixture, true, true).await;
            let before = inventory(&fixture).await;
            let Entity::Task(task) = &before.0[0].entity else {
                panic!("expected a task")
            };
            let served = Box::pin(served_refusal(&fixture.connection, task)).await;
            let joined = stop(&fixture, AGENT)
                .await
                .expect_err("joined refuses ownership");
            assert_eq!(served.code, ErrorCode::General);
            assert_eq!(served.execution, Execution::Unknown);
            assert_eq!(
                served.message.as_str(),
                orch_engine::NativeReadError::AGENT_STOP_UNVERIFIED
            );
            assert_eq!(joined, served);
            assert_eq!(inventory(&fixture).await, before);
            stop_and_reopen(fixture.runtime, &fixture.data).await;
        });
    }
}
