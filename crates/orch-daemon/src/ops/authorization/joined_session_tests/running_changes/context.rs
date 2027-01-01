use orch_core::clock::iso_from_epoch_ms;
use orch_core::storage::ContextEntry;
use orch_core::store::{self as store, Principal, UnitOfWork};
use orch_engine::container::NativeRuntime;
use orch_proto::bounded::MAX_TEXT_BYTES;
use orch_proto::error::Execution;
use orch_proto::v3::revision::Versioned;

use super::tasks::{agent_row, claim, run_row, task_row};
use super::{
    Authenticated, Caller, CallerKind, Entity, EntityKind, ErrorBody, ErrorCode, Executed, Filter,
    Lane, Lease, NOW, OTHER, PageRequest, Paths, RequestFrame3, Served, ServedProject, SessionMode,
    Storage, StorageExt, assert_error, json, open_storage, owner, session, start, stop_and_reopen,
    within,
};
use crate::ops::OpContext;
use crate::ops::authorization::joined_changes::context::change_context;
use crate::ops::authorization::joined_reads::AdmittedRead;
use crate::ops::authorization::tests::worker;

fn wire(op: &str, key: &str, args: serde_json::Value) -> String {
    json!({
        "id": 9, "key": format!("joined-context-{key}"), "req": {"op": op, "args": args}
    })
    .to_string()
}

fn request(op: &str, key: &str, args: serde_json::Value) -> RequestFrame3 {
    RequestFrame3::parse(&wire(op, key, args)).expect("the invented context change decodes")
}

fn applied(result: Result<Executed, ErrorBody>) -> String {
    match result.expect("the admitted change succeeds") {
        Executed::Applied(body) => body,
        Executed::Replayed(_) => panic!("a fresh request should apply"),
    }
}

fn entry(key: &str, value: &str) -> ContextEntry {
    ContextEntry {
        key: key.into(),
        value: value.into(),
        created_at: iso_from_epoch_ms(NOW),
        updated_at: iso_from_epoch_ms(NOW),
        ttl_ms: None,
        expires_at: None,
    }
}

async fn stored_change(
    runtime: &NativeRuntime,
    served: &Served<'_>,
    connection: &OpContext,
    record: &Authenticated,
    request: RequestFrame3,
) -> Result<Executed, ErrorBody> {
    change_context(
        served,
        connection,
        Some(record),
        &request,
        |caller, work| runtime.write(caller, work),
    )
    .await
}

async fn update_lease(
    runtime: &NativeRuntime,
    project: &str,
    update: impl FnOnce(&mut dyn UnitOfWork) -> store::Result<Lease> + Send + 'static,
) -> Lease {
    let (send, receive) = tokio::sync::oneshot::channel();
    runtime
        .write(
            owner(project),
            Box::new(move |unit| {
                let lease = update(unit)?;
                send.send(lease).expect("the test is waiting for the lease");
                Ok(())
            }),
        )
        .await
        .expect("lease fixture write admitted")
        .result
        .expect("lease fixture write committed");
    receive.await.expect("the writer returned the lease")
}

fn release(unit: &mut dyn UnitOfWork, lease: &Lease) -> store::Result<Lease> {
    unit.release_lease(&lease.task, &lease.lineage, lease.epoch)
}

async fn assert_visible(
    runtime: &NativeRuntime,
    connection: &OpContext,
    record: &Authenticated,
    served: &Served<'_>,
    visible: bool,
) {
    let get = request("context.get", "point-read", json!({"key": "shared"}));
    let reply = AdmittedRead::admit(served, connection, Some(record), &get, 0)
        .expect("the owner can read context")
        .run(|caller, work| runtime.read(caller, work))
        .await
        .expect("the joined read returns");
    let line = reply.lines().next().expect("the read has a reply frame");
    let body: serde_json::Value = serde_json::from_slice(&line).expect("the reply is JSON");
    let value = body.get("ok").expect("the point read succeeds");
    if visible {
        assert_eq!(value["value"], "original");
        assert_eq!(value["revision"], 1);
    } else {
        assert!(value.is_null(), "expired context is hidden from reads");
    }
}

async fn exercise() {
    let root = tempfile::tempdir().expect("an invented project");
    std::fs::create_dir(root.path().join(".orchestry")).expect("the project marker is created");
    let served = ServedProject::from_root(root.path());
    let data = root.path().join("data");
    let decoy = Paths::new(root.path())
        .context_path("shared")
        .expect("the decoy key is valid");
    std::fs::create_dir_all(decoy.parent().expect("the decoy has a parent"))
        .expect("the file context directory is created");
    let decoy_bytes = serde_json::to_vec(&entry("shared", "file decoy")).expect("encode the decoy");
    std::fs::write(&decoy, &decoy_bytes).expect("the file decoy is written");
    let storage = open_storage(&data);
    storage
        .transaction(owner(OTHER), Lane::Entities, |unit| {
            unit.create(Entity::Context(entry("shared", "other project")))
        })
        .await
        .expect("the other project has the same key");
    storage
        .close()
        .await
        .expect("fixture seeding releases storage");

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
    let owner_change =
        |request| stored_change(&runtime, &facts, &connection, &owner_record, request);

    let set = request(
        "context.set",
        "first",
        json!({"key": "shared", "value": "original", "ttl_ms": 1}),
    );
    let first = applied(owner_change(set.clone()).await);
    let reply: Versioned<ContextEntry> =
        serde_json::from_str(&first).expect("set returns the stored row");
    assert_eq!(reply.revision.get(), 1);
    assert_eq!(reply.entity.value, "original");
    assert_eq!(reply.entity.created_at, iso_from_epoch_ms(NOW));
    assert_eq!(reply.entity.updated_at, reply.entity.created_at);
    assert_eq!(reply.entity.ttl_ms, Some(1));
    assert_eq!(reply.entity.expires_at, Some(iso_from_epoch_ms(NOW + 1)));
    assert_eq!(
        owner_change(set.clone())
            .await
            .expect("the matching key replays"),
        Executed::Replayed(Some(first))
    );
    assert_error(
        owner_change(request(
            "context.set",
            "first",
            json!({"key": "shared", "value": "different"}),
        ))
        .await,
        ErrorCode::Conflict,
    );

    let later = Served {
        now_ms: NOW + 2,
        ..facts
    };
    assert_visible(
        &runtime,
        &connection,
        &owner_record,
        &Served {
            now_ms: NOW + 1,
            ..facts
        },
        true,
    )
    .await;
    assert_visible(&runtime, &connection, &owner_record, &later, false).await;
    for ttl in [0, 2_592_000_001_u64] {
        assert_error(
            owner_change(request(
                "context.set",
                "bad-ttl",
                json!({"key": "shared", "value": "invalid", "ttl_ms": ttl}),
            ))
            .await,
            ErrorCode::InvalidArguments,
        );
    }
    assert!(
        RequestFrame3::parse(&wire(
            "context.set",
            "too-long",
            json!({"key": "shared", "value": "x".repeat(MAX_TEXT_BYTES + 1)})
        ))
        .is_err()
    );

    let lease = update_lease(&runtime, &served.key, |unit| {
        unit.create(task_row("tsk_1", "in_progress"))?;
        unit.create(agent_row("agt_1", Some("tsk_1")))?;
        unit.create(run_row("run_1", "tsk_1", "agt_1", "running", None))?;
        claim(unit, "tsk_1", "agt_1", "run_1", NOW)
    })
    .await;
    let bound = Served {
        lease: Some(&lease),
        ..later
    };
    let task_record = Authenticated {
        session_id: connection.session_id,
        caller: Caller {
            project: served.key.clone(),
            principal: Principal::Task {
                identity: "task-identity".into(),
                task: lease.task.clone(),
                run: lease.run.clone(),
                lineage: lease.lineage.clone(),
                epoch: lease.epoch,
            },
        },
        lease: Some(lease.clone()),
    };
    let overwrite = request(
        "context.set",
        "overwrite",
        json!({"key": "shared", "value": "updated", "expected_revision": 1}),
    );
    let result =
        applied(stored_change(&runtime, &bound, &connection, &task_record, overwrite).await);
    let reply: Versioned<ContextEntry> =
        serde_json::from_str(&result).expect("overwrite returns the stored row");
    assert_eq!(
        reply.revision.get(),
        2,
        "expiry did not erase the stored revision"
    );
    assert_eq!(reply.entity.created_at, iso_from_epoch_ms(NOW));
    assert_eq!(reply.entity.updated_at, iso_from_epoch_ms(NOW + 2));
    assert_eq!(reply.entity.ttl_ms, None);
    assert_eq!(reply.entity.expires_at, None);
    let temporary = request(
        "context.set",
        "temporary",
        json!({"key": "temporary", "value": "task created", "ttl_ms": 2_592_000_000_u64}),
    );
    let result = applied(
        stored_change(
            &runtime,
            &bound,
            &connection,
            &task_record,
            temporary.clone(),
        )
        .await,
    );
    let reply: Versioned<ContextEntry> =
        serde_json::from_str(&result).expect("task set returns the stored row");
    assert_eq!(reply.revision.get(), 1);
    assert_eq!(
        reply.entity.expires_at,
        Some(iso_from_epoch_ms(NOW + 2 + 2_592_000_000))
    );

    let delete = request(
        "context.delete",
        "delete",
        json!({"key": "temporary", "expected_revision": 1}),
    );
    assert_eq!(applied(owner_change(delete.clone()).await), "null");
    assert_eq!(
        owner_change(delete.clone()).await.expect("delete replays"),
        Executed::Replayed(Some("null".into()))
    );
    for (op, args) in [
        (
            "context.set",
            json!({"key": "absent", "value": "not created", "expected_revision": 1}),
        ),
        (
            "context.set",
            json!({"key": "shared", "value": "stale", "expected_revision": 1}),
        ),
        (
            "context.delete",
            json!({"key": "shared", "expected_revision": 1}),
        ),
        (
            "context.delete",
            json!({"key": "temporary", "expected_revision": 1}),
        ),
    ] {
        assert_error(
            owner_change(request(op, "reuse-after-refusal", args)).await,
            ErrorCode::StaleRevision,
        );
    }
    assert_eq!(
        applied(
            owner_change(request(
                "context.delete",
                "reuse-after-refusal",
                json!({"key": "temporary"})
            ))
            .await
        ),
        "null"
    );

    let foreign = Authenticated {
        caller: owner(OTHER),
        ..owner_record.clone()
    };
    let worker_record = Authenticated {
        caller: Caller {
            project: served.key.clone(),
            ..worker()
        },
        ..owner_record.clone()
    };
    let expired = Served {
        now_ms: lease.expires_at + 1,
        ..bound
    };
    for (served, record, request) in [
        (bound, &task_record, &delete),
        (facts, &worker_record, &set),
        (facts, &foreign, &set),
        (expired, &task_record, &set),
    ] {
        assert_error(
            change_context(&served, &connection, Some(record), request, |_, _| async {
                panic!("refusal must precede write admission and key lookup")
            })
            .await,
            ErrorCode::NotPermitted,
        );
    }

    let different_connection = session(CallerKind::Cli, SessionMode::Normal);
    assert_error(
        change_context(
            &facts,
            &different_connection,
            Some(&owner_record),
            &set,
            |_, _| async { panic!("a record from another connection must not reach the writer") },
        )
        .await,
        ErrorCode::NotPermitted,
    );

    let renewal = lease.clone();
    let renewed = update_lease(&runtime, &served.key, move |unit| {
        unit.renew_lease(&renewal.task, &renewal.lineage, renewal.epoch, NOW + 1)
    })
    .await;
    assert!(renewed.expires_at > lease.expires_at);
    let deadline = Served {
        now_ms: lease.expires_at,
        ..bound
    };
    assert!(matches!(
        stored_change(
            &runtime,
            &deadline,
            &connection,
            &task_record,
            temporary.clone()
        )
        .await,
        Ok(Executed::Replayed(Some(_)))
    ));

    // Bind the call to the old holder, then change the stored holder after
    // admission, immediately before passing its work to the SQLite writer.
    let stale = lease.clone();
    let replacement = std::cell::OnceCell::new();
    let refused = change_context(
        &bound,
        &connection,
        Some(&task_record),
        &temporary,
        |caller, work| async {
            let next = update_lease(&runtime, &served.key, move |unit| {
                release(unit, &stale)?;
                claim(unit, "tsk_1", "agt_1", "run_1", NOW + 1)
            })
            .await;
            replacement.set(next).expect("the writer is invoked once");
            runtime.write(caller, work).await
        },
    )
    .await
    .expect_err("a stored result stays private after replacement");
    assert_eq!(refused.code, ErrorCode::NotPermitted);
    assert_eq!(refused.execution, Execution::NotExecuted);
    let replacement = replacement.into_inner().expect("the holder was replaced");
    assert!(replacement.epoch > lease.epoch);

    let fresh_key = request(
        "context.set",
        "stale-fresh-key",
        json!({"key": "absent", "value": "must not be written"}),
    );
    let refused = stored_change(&runtime, &bound, &connection, &task_record, fresh_key)
        .await
        .expect_err("the old holder cannot apply a fresh key");
    assert_eq!(refused.code, ErrorCode::NotPermitted);
    assert_eq!(refused.execution, Execution::NotExecuted);

    let mismatch = request(
        "task.assign",
        "wrong-action",
        json!({"id": "tsk_1", "agent_id": "agt_1"}),
    );
    assert_error(
        change_context(
            &facts,
            &connection,
            Some(&owner_record),
            &mismatch,
            |_, _| async { panic!("an admitted operation cannot stand in for a context change") },
        )
        .await,
        ErrorCode::InvalidArguments,
    );

    update_lease(&runtime, &served.key, move |unit| {
        let released = release(unit, &replacement)?;
        unit.delete(
            EntityKind::Run,
            "run_1",
            unit.get(EntityKind::Run, "run_1")?
                .expect("the fixture run is stored")
                .revision,
        )?;
        Ok(released)
    })
    .await;

    assert!(runtime.shutdown().await.workspace_outstanding.is_empty());
    assert_error(owner_change(set).await, ErrorCode::ShuttingDown);
    stop_and_reopen(runtime, &data).await;
    assert_eq!(
        std::fs::read(decoy).expect("the file decoy still exists"),
        decoy_bytes
    );

    let storage = open_storage(&data);
    for (caller, value, revision) in [
        (owner(&served.key), "updated", 2),
        (owner(OTHER), "other project", 1),
    ] {
        let view = storage
            .read(caller)
            .await
            .expect("the reopened project is readable");
        let row = view
            .get(EntityKind::Context, "shared")
            .await
            .expect("read context")
            .expect("the context row exists");
        assert_eq!(row.revision.get(), revision);
        let Entity::Context(row) = row.entity else {
            panic!("expected context")
        };
        assert_eq!(row.value, value);
        assert_eq!(row.created_at, iso_from_epoch_ms(NOW));
        assert!(
            view.get(EntityKind::Context, "temporary")
                .await
                .expect("read deleted row")
                .is_none()
        );
        assert!(
            view.get(EntityKind::Context, "absent")
                .await
                .expect("read missing row")
                .is_none()
        );
        assert!(
            view.list(
                &Filter::Runs {
                    task: None,
                    agent: None,
                    finished_since: None
                },
                &PageRequest::default()
            )
            .await
            .expect("read runs")
            .items
            .is_empty()
        );
        assert!(view.read_leases().await.expect("read leases").is_empty());
        assert!(
            view.read_pending_intents(0, 1)
                .await
                .expect("read intents")
                .is_empty()
        );
    }
    storage.close().await.expect("the reopened fixture closes");
}

#[test]
fn joined_context_changes_are_keyed_revision_checked_and_isolated() {
    within(exercise);
}
