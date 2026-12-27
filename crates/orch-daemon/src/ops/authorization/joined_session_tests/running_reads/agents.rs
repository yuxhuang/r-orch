use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;

use orch_core::store::{Caller, ConfigEntry, Principal};
use orch_domain::Agent;
use orch_domain::remote::RemoteRef;
use orch_engine::container::{EngineSeams, NativeRuntime};
use orch_infra::data_dir::DataDir;
use orch_infra::process::EnvSnapshot;
use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
use orch_proto::v3::page::invalid_cursor_error;

use super::super::{holder, seed};
use super::{
    Authenticated, CallerKind, Cell, Cursor, Digest, Entity, ErrorCode, Fixture, Lane, Lease, NOW,
    OpContext, Paths, RequestFrame3, SEEDED_TASK, SessionMode, Sha256, Storage, StorageExt, Value,
    answer, assert_refused, fixture, frame, json, open_storage, owner, record, result,
    served_facts, session, stop_and_reopen, within, work_state,
};

const LOCAL: &str = "agt_a";
const STORED_REMOTE: &str = "agt_z@synthetic-peer";
const DECOY: &str = "agt_decoy";
const RUN: &str = "run_agent_reads";
const EPOCH: u32 = 2;
const EXPIRES: i64 = NOW + orch_core::store::leases::LEASE_MS;

fn agent(id: &str, name: &str) -> Agent {
    serde_json::from_value(json!({
        "id": id,
        "name": name,
        "adapter": "claude",
        "status": "idle",
        "role": "Invented role",
        "config": {
            "system_prompt": "Invented prompt",
            "env": {"SYNTHETIC_NAME": "invented-value"}
        },
        "stats": {
            "tasks_completed": 0, "tasks_failed": 0, "total_runs": 0, "total_runtime_ms": 0,
        },
    }))
    .expect("the invented agent is valid")
}

fn agent_list(sort: &str, cursor: Option<&Cursor>) -> RequestFrame3 {
    let mut args = json!({"limit": 1, "sort": sort, "with_count": true});
    if let Some(cursor) = cursor {
        args["cursor"] = json!(cursor.as_str());
    }
    frame("agent.list", args)
}

fn next_cursor(page: &Value) -> Cursor {
    Cursor::new(page["next_cursor"].as_str().expect("a second agent page"))
        .expect("the cursor is in bounds")
}

// Seed a held fence while the synthetic database is offline. This does not
// claim work, create a run, or admit a process start.
fn seed_lease(data: &Path, project: &str) -> Lease {
    let directory = DataDir::acquire(data, &holder()).expect("the fixture writer is closed");
    let mut writer = open_connection(&directory, ConnectionRole::Writer, Synchronous::Normal)
        .expect("the offline fixture writer opens");
    let tx = writer.transaction().expect("lease seeding begins");
    let lineage: String = tx
        .query_row(
            "SELECT value FROM daemon_config WHERE key = 'lineage'",
            [],
            |row| row.get(0),
        )
        .expect("the database has its current lineage");
    assert_eq!(
        tx.execute(
            "INSERT INTO task_epochs (project_id, task_id, next_epoch) VALUES (?1, ?2, ?3)",
            (project, SEEDED_TASK, EPOCH + 1),
        )
        .expect("the next epoch is seeded"),
        1
    );
    assert_eq!(
        tx.execute(
            "INSERT INTO leases (project_id, task_id, run_id, agent_id, worker_id, epoch,
                                 lineage, state, granted_at, renewed_at, expires_at)
             VALUES (?1, ?2, ?3, ?4, 'local_worker', ?5, ?6, 'active', ?7, ?7, ?8)",
            (
                project,
                SEEDED_TASK,
                RUN,
                LOCAL,
                EPOCH,
                &lineage,
                NOW,
                EXPIRES
            ),
        )
        .expect("the active lease is seeded"),
        1
    );
    tx.commit()
        .expect("the lease and next epoch commit together");
    Lease {
        task: SEEDED_TASK.into(),
        agent: LOCAL.into(),
        run: RUN.into(),
        lineage,
        epoch: u64::from(EPOCH),
        expires_at: EXPIRES,
    }
}

fn task_caller(project: &str, lease: &Lease) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Task {
            identity: "task".into(),
            task: lease.task.clone(),
            run: lease.run.clone(),
            lineage: lease.lineage.clone(),
            epoch: lease.epoch,
        },
    }
}

// The common starter inserts the task itself. For this case the complete
// fixture is already committed so its work state can be recorded before start.
async fn start_seeded(fixture: &Fixture, caller: Caller) -> NativeRuntime {
    let root = fixture.root.path();
    let image = root.join("unused-held-image");
    std::fs::write(&image, b"#!/bin/sh\nexit 127\n").expect("the unused image is written");
    std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700))
        .expect("the unused image is made owner-executable");
    NativeRuntime::build(
        root.to_path_buf(),
        Arc::new(DataDir::acquire(&fixture.data, &holder()).expect("the fixture is offline")),
        caller,
        image,
        EnvSnapshot {
            base: vec![("HOME".into(), root.as_os_str().into())],
            forced: vec![],
        },
        EngineSeams {
            global_config_path: Some(root.join("global.yml")),
            claude_prompt_directory: Some(root.join("claude-prompts")),
            ..Default::default()
        },
    )
    .await
    .expect("the joined owner builds over the seeded fixture")
}

async fn exercise_agent_rows() {
    let fixture = fixture().await;
    let project = &fixture.served.key;
    let caller = owner(project);
    let local = agent(LOCAL, "Stored local agent");
    let mut remote = agent(STORED_REMOTE, "Stored qualified spelling");
    remote.remote = Some(RemoteRef {
        alias: "synthetic-peer".into(),
        online: false,
    });
    let expected = [
        Entity::Agent(Box::new(remote.clone())),
        Entity::Agent(Box::new(local.clone())),
        Entity::Config(ConfigEntry {
            key: "defaults.agent.prompt_mode".into(),
            value: "\"eco\"".into(),
        }),
    ];
    let rows = expected.clone();
    let storage = open_storage(&fixture.data);
    let stored = storage
        .transaction(caller.clone(), Lane::Entities, move |unit| {
            // Store the higher ID first so default order differs from ID order.
            let remote = unit.create(rows[0].clone())?;
            let original = unit.create(Entity::Agent(Box::new(agent(LOCAL, "Before update"))))?;
            let local = unit.update(rows[1].clone(), original.revision)?;
            let mode = unit.create(rows[2].clone())?;
            Ok([remote, local, mode])
        })
        .await
        .expect("the served agents and project prompt mode are stored");
    assert_eq!(stored.each_ref().map(|row| row.revision.get()), [1, 2, 1]);
    storage
        .transaction(owner("synthetic-other"), Lane::Entities, |unit| {
            unit.create(Entity::Agent(Box::new(agent(LOCAL, "Foreign local ID"))))?;
            unit.create(Entity::Agent(Box::new(agent(DECOY, "Foreign only"))))?;
            Ok(())
        })
        .await
        .expect("the foreign rows are stored");
    storage.close().await.expect("the fixture writer closes");

    let path = Paths::new(fixture.root.path())
        .agent_path(DECOY)
        .expect("the invented agent ID makes a file path");
    std::fs::create_dir_all(path.parent().expect("the agent file has a directory"))
        .expect("the fixture agent directory is created");
    let bytes =
        serde_json::to_vec(&agent(DECOY, "File-store only")).expect("the decoy agent serializes");
    std::fs::write(&path, &bytes).expect("the fixture agent file is written");

    seed(&fixture.data, project).await;
    let seeded = seed_lease(&fixture.data, project);
    let seeded_work = work_state(&fixture.data, &caller).await;
    assert_eq!(
        seeded_work,
        (vec![(SEEDED_TASK.into(), 1)], 0, 1, Some(false))
    );
    let storage = open_storage(&fixture.data);
    let snapshot = storage
        .read(caller.clone())
        .await
        .expect("the seeded snapshot opens");
    let held = snapshot
        .read_lease(SEEDED_TASK)
        .await
        .expect("the lease read succeeds")
        .expect("the seeded lease is present");
    assert_eq!(held, seeded);
    assert_eq!(
        snapshot
            .read_intent(1)
            .await
            .expect("the first intent is readable"),
        None
    );
    drop(snapshot);
    storage.close().await.expect("the seed inspection finishes");

    let runtime = start_seeded(&fixture, caller.clone()).await;
    let current_task = task_caller(project, &held);
    let asked = Cell::new(0);
    let full_config = json!(local.config);
    let mut task_config = local.config.clone();
    task_config.env = None;
    let task_config = json!(task_config);
    let read = async |connection: &OpContext, auth: &Authenticated, request: &RequestFrame3| {
        let before = asked.get();
        let reply = answer(
            &served_facts(project, Some(&held), NOW),
            connection,
            Some(auth),
            request,
            &asked,
            |caller, work| runtime.read(caller, work),
        )
        .await;
        assert_eq!(asked.get(), before + 1, "{}", request.req.name());
        reply
    };

    let mut owner_cursor: Option<Cursor> = None;
    for (kind, principal, lease, config) in [
        (CallerKind::Cli, &caller, None, &full_config),
        (CallerKind::Web, &caller, None, &full_config),
        (CallerKind::Agent, &caller, None, &full_config),
        (CallerKind::Cli, &current_task, Some(&held), &task_config),
    ] {
        let connection = session(kind, SessionMode::Normal);
        let auth = record(&connection, principal.clone(), lease.cloned());
        let point = result(
            read(
                &connection,
                &auth,
                &frame("agent.get", json!({"id": LOCAL, "effective": true})),
            )
            .await,
        );
        assert_eq!(point["agent"]["id"], LOCAL);
        assert_eq!(point["agent"]["name"], local.name);
        assert_eq!(point["agent"]["revision"], 2);
        assert!(point["agent"].get("position").is_none());
        assert_eq!(&point["agent"]["config"], config);
        assert_eq!(
            point["effective_config"],
            json!({"prompt_mode": "eco", "prompt_mode_source": "project"})
        );
        let definition = result(
            read(
                &connection,
                &auth,
                &frame("agent.definition.get", json!({"id": LOCAL})),
            )
            .await,
        );
        let document = definition["document"]
            .as_str()
            .expect("the definition has document text");
        assert_eq!(
            definition["digest"],
            format!("{:x}", Sha256::digest(document.as_bytes()))
        );
        assert_eq!(
            serde_json::from_str::<Value>(document).expect("the definition document is JSON"),
            json!({"name": local.name, "adapter": local.adapter, "role": local.role, "config": config})
        );
        let first = result(read(&connection, &auth, &agent_list("default", None)).await);
        assert_eq!(first["total"], 2);
        assert_eq!(
            first["items"]
                .as_array()
                .expect("the first page has an item array")
                .len(),
            1
        );
        assert_eq!(first["items"][0]["id"], STORED_REMOTE);
        assert_eq!(first["items"][0]["position"], stored[0].position);
        assert_eq!(first["items"][0]["revision"], 1);
        assert_eq!(&first["items"][0]["config"], config);
        // Resume the owner's walk with the task record to pin visibility to
        // the reader of the current page.
        let cursor = if lease.is_some() {
            owner_cursor
                .as_ref()
                .expect("an owner page was read")
                .clone()
        } else {
            let cursor = next_cursor(&first);
            owner_cursor = Some(cursor.clone());
            cursor
        };
        let second = result(read(&connection, &auth, &agent_list("default", Some(&cursor))).await);
        assert_eq!(second["total"], 2);
        assert!(second["next_cursor"].is_null());
        let mut listed = point["agent"].clone();
        listed["position"] = json!(stored[1].position);
        assert_eq!(second["items"], json!([listed]));
    }

    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let auth = record(&connection, caller.clone(), None);
    let by_id = result(read(&connection, &auth, &agent_list("id", None)).await);
    assert_eq!(by_id["items"][0]["id"], LOCAL);
    assert_eq!(
        read(&connection, &auth, &agent_list("id", owner_cursor.as_ref()))
            .await
            .expect_err("a cursor cannot change sort order"),
        invalid_cursor_error()
    );
    let qualified = result(
        read(
            &connection,
            &auth,
            &frame("agent.get", json!({"id": STORED_REMOTE})),
        )
        .await,
    );
    assert_eq!(qualified["agent"]["id"], STORED_REMOTE);
    assert_eq!(qualified["agent"]["remote"], json!(remote.remote));
    assert!(qualified.get("effective_config").is_none());
    for operation in ["agent.get", "agent.definition.get"] {
        for id in [DECOY, "agt_a@synthetic-peer"] {
            assert_refused(
                read(&connection, &auth, &frame(operation, json!({"id": id}))).await,
                ErrorCode::NotFound,
                "the exact spelling is absent in the served project",
            );
        }
    }
    let mut previous = held.clone();
    previous.epoch -= 1;
    let stale = record(&connection, task_caller(project, &previous), Some(previous));
    let before = asked.get();
    for request in [
        agent_list("default", owner_cursor.as_ref()),
        frame("agent.get", json!({"id": LOCAL})),
        frame("agent.definition.get", json!({"id": LOCAL})),
    ] {
        assert_refused(
            answer(
                &served_facts(project, Some(&held), NOW),
                &connection,
                Some(&stale),
                &request,
                &asked,
                |caller, work| runtime.read(caller, work),
            )
            .await,
            ErrorCode::NotPermitted,
            "the bound epoch precedes the stored lease",
        );
        assert_eq!(asked.get(), before, "{}", request.req.name());
    }

    stop_and_reopen(runtime, &fixture.data).await;
    assert_eq!(
        std::fs::read(path).expect("the fixture agent file remains"),
        bytes
    );
    assert_eq!(
        std::fs::read(fixture.decoy).expect("the fixture context file remains"),
        fixture.decoy_bytes
    );
    assert_eq!(work_state(&fixture.data, &caller).await, seeded_work);
    let storage = open_storage(&fixture.data);
    let snapshot = storage
        .read(caller)
        .await
        .expect("the reopened database is readable");
    assert_eq!(
        snapshot
            .read_leases()
            .await
            .expect("the reopened leases are readable"),
        vec![held]
    );
    for (row, prior) in expected.into_iter().zip(stored) {
        let read = snapshot
            .get(row.kind(), row.id())
            .await
            .expect("the stored row is readable")
            .expect("the stored row remains");
        assert_eq!(read.entity, row);
        assert_eq!(read.revision, prior.revision);
        assert_eq!(read.position, prior.position);
    }
    assert!(
        snapshot
            .read_intent(1)
            .await
            .expect("the first intent can be looked up")
            .is_none()
    );
    drop(snapshot);
    storage.close().await.expect("inspection finishes");
}

#[test]
fn joined_agent_reads_project_the_current_callers_view_of_stored_rows() {
    within(exercise_agent_rows);
}
