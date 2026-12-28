use super::*;
use crate::ops::authorization::tests::session;
use orch_core::store::Principal;
use orch_proto::handshake::{CallerKind, SessionMode};

fn frame(operation: &str, args: &str) -> RequestFrame3 {
    RequestFrame3::decode(
        format!(r#"{{"id":1,"req":{{"op":"{operation}","args":{args}}}}}"#).as_bytes(),
    )
    .expect("literal fixture request decodes")
}

fn owner(connection: &OpContext, project: &str) -> Authenticated {
    Authenticated {
        session_id: connection.session_id,
        caller: Caller {
            project: project.into(),
            principal: Principal::Owner {
                identity: "owner".into(),
            },
        },
        lease: None,
    }
}

#[test]
fn joined_router_requires_the_authenticated_connection_and_project() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let other = session(CallerKind::Cli, SessionMode::Normal);
    let facts = Served {
        project,
        lease: None,
        now_ms: 0,
    };
    let request = frame("task.list", "{}");

    for record in [
        None,
        Some(owner(&other, project)),
        Some(owner(&connection, "another")),
    ] {
        let error = admit_route(&facts, &connection, record.as_ref(), &request)
            .expect_err("the request has no authenticated record for this connection and project");
        assert_eq!(error.code, ErrorCode::NotPermitted);
        assert_eq!(error.execution, Execution::NotExecuted);
    }
    assert_eq!(
        admit_route(
            &facts,
            &connection,
            Some(&owner(&connection, project)),
            &request
        )
        .expect("the owner can list tasks"),
        Route::Read,
    );
}

#[test]
fn joined_router_returns_not_executed_for_each_unavailable_7_7_control() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let facts = Served {
        project,
        lease: None,
        now_ms: 0,
    };
    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let record = owner(&connection, project);
    let read_only = session(CallerKind::Cli, SessionMode::ReadOnly);
    let readonly_owner = owner(&read_only, project);

    for (name, args) in [
        ("dispatch.tick", "{}"),
        ("dispatch.run_task", r#"{"task_id":"tsk_fake"}"#),
        ("dispatch.run_all", "{}"),
        ("dispatch.until_terminal", "{}"),
    ] {
        let request = frame(name, args);
        let error = admit_route(&facts, &connection, Some(&record), &request)
            .expect_err("this launch is deferred");
        assert_eq!(error.code, ErrorCode::General);
        assert_eq!(error.execution, Execution::NotExecuted);
        assert_eq!(
            error.message.as_str(),
            format!("{name} is not available: joined launch operations are deferred to 7.7"),
        );

        let error = admit_route(&facts, &read_only, Some(&readonly_owner), &request)
            .expect_err("authorization still applies to an unavailable operation");
        assert_eq!(error.code, ErrorCode::NotPermitted);
        assert_eq!(error.execution, Execution::NotExecuted);
    }
    assert_eq!(
        admit_route(
            &facts,
            &connection,
            Some(&record),
            &frame("dispatch.set", r#"{"dispatch":"off"}"#)
        )
        .expect("the switch has a composed host route"),
        Route::DispatchSet,
    );
}

#[test]
fn joined_router_cannot_elevate_a_task_by_declaring_cli() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let lease = orch_core::store::leases::Lease {
        task: "tsk_one".into(),
        agent: "agt_one".into(),
        run: "run_one".into(),
        lineage: "invented".into(),
        epoch: 1,
        expires_at: 100,
    };
    let record = Authenticated {
        caller: Caller {
            project: project.into(),
            principal: Principal::Task {
                identity: "task".into(),
                task: lease.task.clone(),
                run: lease.run.clone(),
                lineage: lease.lineage.clone(),
                epoch: lease.epoch,
            },
        },
        session_id: connection.session_id,
        lease: Some(lease.clone()),
    };
    let facts = Served {
        project,
        lease: Some(&lease),
        now_ms: 100,
    };
    let error = admit_route(
        &facts,
        &connection,
        Some(&record),
        &frame("daemon.stop", "{}"),
    )
    .expect_err("CLI attribution cannot grant owner authority");
    assert_eq!(error.code, ErrorCode::NotPermitted);

    let request = frame("task.list", "{}");
    assert_eq!(
        admit_route(&facts, &connection, Some(&record), &request)
            .expect("the task can read at the lease deadline"),
        Route::Read,
    );
    let expired = Served {
        now_ms: 101,
        ..facts
    };
    let error = admit_route(&expired, &connection, Some(&record), &request)
        .expect_err("the same task cannot read after its lease expires");
    assert_eq!(error.code, ErrorCode::NotPermitted);
}

#[test]
fn joined_router_prepares_the_flag_used_by_request_cancel() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let facts = Served {
        project,
        lease: None,
        now_ms: 0,
    };
    let mut base = session(CallerKind::Cli, SessionMode::Normal);
    base.event_output = Some(crate::hub::EventOutput::new(Arc::new(
        tokio::sync::Semaphore::new(1),
    )));
    let hub = Hub::default();
    let observations = Mutex::new(Observations::new());
    let next = AtomicU64::new(1);
    let connection = Connection::bind(
        &base,
        owner(&base, project),
        &hub,
        &observations,
        &next,
        "invented",
    )
    .expect("the owner is bound to the fixture session");
    let boundary = Arc::new(OperationBoundary::new());
    let request = frame("context.set", r#"{"key":"invented","value":"example"}"#);
    let id = request.id;
    let call = connection.call(facts, &boundary, request, None);
    assert_eq!(call.context().request_id, Some(id));
    assert_eq!(call.context().class, orch_proto::ops::OpClass::Mutate);
    assert!(!call.context().is_cancelled());
    observations
        .lock()
        .expect("the fixture registry is uncontended")
        .insert((base.session_id, id), Arc::clone(&call.context().cancelled));

    let cancel = frame("request.cancel", r#"{"id":1}"#);
    connection
        .controls
        .call(&facts, cancel.req, connection.instance, 0)
        .expect("the session can cancel one of its own requests");
    assert!(call.context().is_cancelled());
    assert!(!base.is_cancelled());
}
