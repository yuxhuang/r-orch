//! `metrics.get` answered while the joined owner runs.
//!
//! The parent fixture's rows are invented and written before the owner starts.
//! No socket is served, nothing records a tick, no work is claimed and dispatch
//! stays saved off.

use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
use orch_proto::v3::metrics_get::MetricsGetFrame;
use serde_json::Value;

use super::{
    COMMIT, Caller, CallerKind, Cell, DataDir, EntityKind, ErrorCode, Lane, NOW, NativeReadError,
    OpContext, Path, SEEDED_TASK, SessionMode, StorageExt, assert_refused, cli, fixture, holder,
    open_storage, owner, record, result, served_facts, session, start, stop_and_reopen, within,
    work_state, worker,
};
use crate::ops::authorization::joined_reads::metrics::last_tick_reply;

/// The second project of the parent fixture.
const OTHER: &str = "synthetic-other";

/// The served project holds its seeded task alone, unchanged, the second project
/// no task, and neither a run, a lease or an intent.
async fn assert_no_work(data: &Path, project: &str) {
    let seeded = vec![(SEEDED_TASK.to_owned(), 1)];
    for (project, expected) in [(project, seeded), (OTHER, vec![])] {
        let (tasks, runs, leases, saved) = work_state(data, &owner(project)).await;
        // The saved switch is one daemon-wide value.
        assert_eq!(
            (tasks, runs, leases, saved),
            (expected, 0, 0, Some(false)),
            "{project}"
        );
    }
    let directory = DataDir::acquire(data, &holder()).expect("the fixture directory reopens");
    let reader = open_connection(&directory, ConnectionRole::Reader, Synchronous::Normal)
        .expect("the offline fixture reader opens");
    for project in [project, OTHER] {
        let intents: i64 = reader
            .query_row(
                "SELECT count(*) FROM intents WHERE project_id = ?1",
                [project],
                |row| row.get(0),
            )
            .expect("all fixture intents can be counted");
        assert_eq!(intents, 0, "no pending or completed intent in {project}");
    }
}

async fn exercise_no_tick() {
    let fixture = fixture().await;
    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let project = fixture.served.key.as_str();
    let served = served_facts(project, None, NOW);
    let request = MetricsGetFrame::decode(br#"{"id":7,"req":{"op":"metrics.get","args":{}}}"#)
        .expect("the literal metrics request decodes");
    let asked = Cell::new(0);
    let answer = |connection: &OpContext, caller: Caller| {
        let authenticated = record(connection, caller, None);
        last_tick_reply(
            &served,
            connection,
            Some(&authenticated),
            &request,
            COMMIT,
            |caller| {
                asked.set(asked.get() + 1);
                runtime.last_tick(caller)
            },
            |caller| runtime.wal_figures(caller),
        )
    };

    for connection in [
        cli(),
        cli(),
        session(CallerKind::Cli, SessionMode::ReadOnly),
    ] {
        let reply = result(answer(&connection, owner(project)));
        assert_eq!(reply["last_tick"], Value::Null);
        // The running owner's log is on disk. What its start committed is not
        // this test's claim.
        assert!(reply["wal_file_bytes"].is_u64(), "{reply}");
        for member in ["writer_commit_seconds", "wal_bytes"] {
            assert!(reply.get(member).is_some(), "{member}: {reply}");
        }
    }
    assert_eq!(asked.get(), 3);

    let mut worker = worker();
    worker.project = project.into();
    for (what, connection, caller) in [
        ("a worker", cli(), worker),
        (
            "an MCP session",
            session(CallerKind::Mcp, SessionMode::Normal),
            owner(project),
        ),
    ] {
        assert_refused(answer(&connection, caller), ErrorCode::NotPermitted, what);
    }
    assert_eq!(asked.get(), 3, "a refused call asks the owner for nothing");
    assert!(matches!(
        runtime.last_tick(&owner(OTHER)),
        Err(NativeReadError::NotPermitted)
    ));
    assert!(matches!(
        runtime.wal_figures(&owner(OTHER)),
        Err(NativeReadError::NotPermitted)
    ));

    stop_and_reopen(runtime, &fixture.data).await;
    assert_no_work(&fixture.data, project).await;

    // A changed row, written through storage, shows that the task comparison
    // above can fail.
    let storage = open_storage(&fixture.data);
    storage
        .transaction(owner(project), Lane::Entities, |unit| {
            let row = unit
                .get(EntityKind::Task, SEEDED_TASK)?
                .expect("the seeded task");
            unit.update(row.entity, row.revision).map(|_| ())
        })
        .await
        .expect("the seeded task is written again");
    storage
        .close()
        .await
        .expect("the inspection storage closes");
    let (tasks, ..) = work_state(&fixture.data, &owner(project)).await;
    assert_eq!(tasks, [(SEEDED_TASK.to_owned(), 2)]);
}

#[test]
fn a_running_joined_owner_answers_metrics_with_no_tick() {
    within(exercise_no_tick);
}
