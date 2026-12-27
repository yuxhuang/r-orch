//! `db.prune` through one served session: the connection's binding and the
//! served runtime's tick facts in front of a real SQLite store (R52–R54, R62,
//! R79). Nothing here is registered or reachable by a connection.

use std::future::pending;

use orch_core::store::Caller;
use orch_domain::RunStatus;
use orch_engine::maintenance::prune::Retention;
use orch_infra::sqlite::{
    ConnectionRole, SqliteStorage, StorageOptions, Synchronous, open_connection,
};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::handshake::{CallerKind, SessionMode};

use super::{PROJECT, owner, session, task, worker};
use crate::ops::OpContext;
use crate::ops::authorization::db_prune::DbPruneBinding;
use crate::ops::authorization::db_prune::reply::tests::{
    BOUND, DAY, FINISH, Fixture, assert_only_pruned, cli, dry, real, reply,
};
use crate::ops::authorization::db_prune::reply::{PruneArgs, PruneReply, ServedPrune};
use crate::ops::authorization::session::Authenticated;

/// A source whose current tick has published `configured`, so that only the
/// authorization of a call stands between it and the events.
fn armed<'a>(project: &'a str, fixture: &'a Fixture, configured: Retention) -> ServedPrune<'a> {
    let mut served = ServedPrune::new(project, &fixture.storage);
    assert!(served.advance(1));
    assert!(served.publish(1, configured));
    served
}

async fn call(
    binding: &DbPruneBinding,
    served: &ServedPrune<'_>,
    connection: &OpContext,
    args: PruneArgs,
) -> Result<PruneReply, ErrorBody> {
    tokio::time::timeout(BOUND, binding.run(served, connection, args, pending()))
        .await
        .expect("the call ends")
}

fn days(success: u32, failed: u32) -> Retention {
    Retention {
        success_days: Some(success),
        failed_days: Some(failed),
    }
}

/// A connection and a binding holding a record that the binding would not make
/// for itself.
fn holding(caller: Caller) -> (DbPruneBinding, OpContext) {
    let connection = cli();
    let binding = DbPruneBinding::injected(Authenticated {
        session_id: connection.session_id,
        caller,
        lease: None,
    });
    (binding, connection)
}

struct Denied {
    what: &'static str,
    binding: DbPruneBinding,
    connection: OpContext,
    served_project: &'static str,
}

fn denied_callers() -> Vec<Denied> {
    let mut denied = Vec::new();
    let mut add = |what, (binding, connection), served_project| {
        denied.push(Denied {
            what,
            binding,
            connection,
            served_project,
        });
    };
    let bound = |kind, mode| {
        let connection = session(kind, mode);
        (
            DbPruneBinding::local_owner(&connection, PROJECT),
            connection,
        )
    };
    for (what, kind) in [
        ("dashboard", CallerKind::Tui),
        ("web", CallerKind::Web),
        ("MCP", CallerKind::Mcp),
        ("agent context", CallerKind::Agent),
    ] {
        add(what, bound(kind, SessionMode::AllowDestructive), PROJECT);
    }
    add(
        "read-only command line",
        bound(CallerKind::Cli, SessionMode::ReadOnly),
        PROJECT,
    );
    add("worker", holding(worker()), PROJECT);
    add("task", holding(task()), PROJECT);
    add("another project's owner", holding(owner("other")), PROJECT);

    add(
        "another served project",
        bound(CallerKind::Cli, SessionMode::Normal),
        "other",
    );
    let connection = cli();
    let binding = DbPruneBinding::local_owner(&connection, "other");
    add(
        "a binding for another project",
        (binding, connection),
        PROJECT,
    );
    let binding = DbPruneBinding::local_owner(&cli(), PROJECT);
    add("another connection", (binding, cli()), PROJECT);
    let connection = cli();
    let mut binding = DbPruneBinding::local_owner(&connection, PROJECT);
    binding.retire();
    add("retired", (binding, connection), PROJECT);
    denied
}

#[tokio::test]
async fn denied_callers_leave_eligible_events_that_the_owner_then_prunes() {
    let fixture = Fixture::new();
    fixture.run(PROJECT, "ok", RunStatus::Succeeded, 3).await;
    fixture.run(PROJECT, "bad", RunStatus::Failed, 2).await;
    fixture.run("other", "ok", RunStatus::Succeeded, 4).await;
    fixture.at(FINISH + 400 * DAY);
    let before = fixture.contents();

    for denied in denied_callers() {
        let served = armed(denied.served_project, &fixture, Retention::default());
        for args in [dry(None), real(None)] {
            let what = format!("{}, {args:?}", denied.what);
            let error = call(&denied.binding, &served, &denied.connection, args)
                .await
                .expect_err(&what);
            assert_eq!(error.code, ErrorCode::NotPermitted, "{what}");
            assert_eq!(error.execution, Execution::NotExecuted, "{what}");
            assert_eq!(fixture.contents(), before, "{what} changed the database");
        }
    }

    // The same data was there to take: each writing command-line mode takes it.
    let served = armed(PROJECT, &fixture, Retention::default());
    let destructive = session(CallerKind::Cli, SessionMode::AllowDestructive);
    let binding = DbPruneBinding::local_owner(&destructive, PROJECT);
    assert_eq!(
        call(&binding, &served, &destructive, dry(None))
            .await
            .unwrap(),
        reply(2, 5, &[])
    );
    assert_eq!(fixture.contents(), before);
    let normal = cli();
    let binding = DbPruneBinding::local_owner(&normal, PROJECT);
    assert_eq!(
        call(&binding, &served, &normal, real(None)).await.unwrap(),
        reply(2, 5, &[])
    );
    assert_only_pruned(&before, &fixture.contents(), &["ok", "bad"]);
    assert_eq!(fixture.events("other", "ok"), 4);
}

const SUCCESS_90: &str = "successful runs: kept for 90 days by configuration; --older-than 30 has no effect. To prune sooner, change retention.events.success_days.";
const FAILED_365_AT_30: &str = "failed runs: kept for 365 days by configuration; --older-than 30 has no effect. To prune sooner, change retention.events.failed_days.";
const FAILED_365_AT_180: &str = "failed runs: kept for 365 days by configuration; --older-than 180 has no effect. To prune sooner, change retention.events.failed_days.";

/// Configured policy, `--older-than`, the two effective ages, explanations.
type AgeCase = (Retention, Option<u32>, u32, u32, &'static [&'static str]);

/// At exactly its effective age a class keeps its events; a millisecond beyond,
/// both modes take them. The success class is `succeeded`; `failed`,
/// `timed-out` and `cancelled` share the other one.
#[tokio::test]
async fn each_class_is_kept_at_its_exact_age_and_pruned_one_millisecond_beyond_it() {
    let cases: [AgeCase; 6] = [
        (Retention::default(), None, 90, 365, &[]),
        (
            Retention::default(),
            Some(30),
            90,
            365,
            &[SUCCESS_90, FAILED_365_AT_30],
        ),
        (
            Retention::default(),
            Some(180),
            180,
            365,
            &[FAILED_365_AT_180],
        ),
        (Retention::default(), Some(400), 400, 400, &[]),
        (days(7, 14), None, 7, 14, &[]),
        (days(0, 0), None, 0, 0, &[]),
    ];
    for (configured, older_than, success, failed, explanations) in cases {
        let case = format!("{configured:?}, older than {older_than:?}");
        // Printed for the case that fails.
        println!("{case}");
        let fixture = Fixture::new();
        for (id, status, events) in [
            ("succeeded", RunStatus::Succeeded, 2),
            ("failed", RunStatus::Failed, 3),
            ("timed-out", RunStatus::TimedOut, 4),
            ("cancelled", RunStatus::Cancelled, 5),
            ("running", RunStatus::Running, 6),
        ] {
            fixture.run(PROJECT, id, status, events).await;
        }
        let other_class: &[&str] = &["failed", "timed-out", "cancelled"];
        let steps: Vec<(u32, u64, u64, Vec<&str>)> = if success < failed {
            vec![
                (success, 1, 2, vec!["succeeded"]),
                (failed, 3, 12, other_class.to_vec()),
            ]
        } else {
            vec![(success, 4, 14, [&["succeeded"], other_class].concat())]
        };
        for (age, runs, events, pruned) in steps {
            let at_the_age = FINISH + i64::from(age) * DAY;
            fixture.at(at_the_age);
            let before = fixture.contents();
            assert_eq!(
                fixture.both(older_than, configured).await,
                reply(0, 0, explanations),
                "{case}: at exactly {age} days"
            );
            assert_eq!(fixture.contents(), before, "{case}: at exactly {age} days");

            fixture.at(at_the_age + 1);
            assert_eq!(
                fixture.both(older_than, configured).await,
                reply(runs, events, explanations),
                "{case}: a millisecond beyond {age} days"
            );
            assert_only_pruned(&before, &fixture.contents(), &pruned);
        }
        assert_eq!(fixture.events(PROJECT, "running"), 6, "{case}");
    }
}

#[tokio::test]
async fn the_largest_flag_keeps_everything() {
    let fixture = Fixture::new();
    fixture.run(PROJECT, "ok", RunStatus::Succeeded, 2).await;
    fixture.run(PROJECT, "bad", RunStatus::Failed, 3).await;
    fixture.at(FINISH + 1_000_000 * DAY);
    let before = fixture.contents();
    assert_eq!(
        fixture.both(Some(u32::MAX), Retention::default()).await,
        reply(0, 0, &[])
    );
    assert_eq!(fixture.contents(), before);
}

#[tokio::test]
async fn repeated_previews_answer_alike_and_a_flag_does_not_outlive_its_call() {
    let fixture = Fixture::new();
    let connection = cli();
    let binding = DbPruneBinding::local_owner(&connection, PROJECT);
    {
        let served = armed(PROJECT, &fixture, Retention::default());
        for args in [dry(None), real(None)] {
            assert_eq!(
                call(&binding, &served, &connection, args).await.unwrap(),
                reply(0, 0, &[]),
                "an empty project, {args:?}"
            );
        }
    }
    fixture.run(PROJECT, "ok", RunStatus::Succeeded, 2).await;
    fixture.run(PROJECT, "bad", RunStatus::Failed, 3).await;
    fixture.at(FINISH + 100 * DAY);
    let before = fixture.contents();
    let served = armed(PROJECT, &fixture, Retention::default());

    for round in 1..=3 {
        assert_eq!(
            call(&binding, &served, &connection, dry(None))
                .await
                .unwrap(),
            reply(1, 2, &[]),
            "preview {round}"
        );
    }
    assert_eq!(
        call(&binding, &served, &connection, dry(Some(180)))
            .await
            .unwrap(),
        reply(0, 0, &[FAILED_365_AT_180])
    );
    assert_eq!(
        call(&binding, &served, &connection, dry(None))
            .await
            .unwrap(),
        reply(1, 2, &[])
    );
    assert_eq!(fixture.contents(), before);
}

/// A preview is no token: the call after it is judged by the tick it runs in.
#[tokio::test]
async fn a_commit_uses_the_current_ticks_policy_and_not_the_previewed_one() {
    let fixture = Fixture::new();
    fixture.run(PROJECT, "ok", RunStatus::Succeeded, 2).await;
    fixture.at(FINISH + 100 * DAY);
    let before = fixture.contents();
    let connection = cli();
    let binding = DbPruneBinding::local_owner(&connection, PROJECT);
    let mut served = armed(PROJECT, &fixture, Retention::default());
    assert_eq!(
        call(&binding, &served, &connection, dry(None))
            .await
            .unwrap(),
        reply(1, 2, &[])
    );

    assert!(served.advance(2));
    let error = call(&binding, &served, &connection, real(None))
        .await
        .expect_err("the new tick has published nothing");
    assert_eq!(error.code, ErrorCode::StorageUnavailable);
    assert_eq!(error.execution, Execution::NotExecuted);
    assert_eq!(fixture.contents(), before);

    assert!(served.publish(2, days(120, 365)));
    assert_eq!(
        call(&binding, &served, &connection, real(None))
            .await
            .unwrap(),
        reply(0, 0, &[])
    );
    assert_eq!(fixture.contents(), before);
}

#[tokio::test]
async fn a_committed_prune_survives_reopening_and_a_repeat_finds_nothing() {
    let mut fixture = Fixture::new();
    fixture.run(PROJECT, "ok", RunStatus::Succeeded, 2).await;
    fixture.run(PROJECT, "bad", RunStatus::Failed, 3).await;
    fixture.at(FINISH + 400 * DAY);
    let before = fixture.contents();
    let connection = cli();
    let binding = DbPruneBinding::local_owner(&connection, PROJECT);
    {
        let served = armed(PROJECT, &fixture, Retention::default());
        assert_eq!(
            call(&binding, &served, &connection, real(None))
                .await
                .unwrap(),
            reply(2, 5, &[])
        );
    }
    let committed = fixture.contents();
    assert_only_pruned(&before, &committed, &["ok", "bad"]);
    assert_eq!(
        fixture.stamped(),
        [
            ("bad".into(), 3, FINISH + 400 * DAY),
            ("ok".into(), 2, FINISH + 400 * DAY),
        ]
    );

    fixture
        .storage
        .close()
        .await
        .expect("the storage closes after the prune");
    let options = StorageOptions {
        clock: fixture.clock.clone(),
        ..StorageOptions::default()
    };
    fixture.storage =
        SqliteStorage::open(fixture.data.clone(), options).expect("the database reopens");
    assert_eq!(fixture.contents(), committed);

    fixture.at(FINISH + 500 * DAY);
    let served = armed(PROJECT, &fixture, Retention::default());
    for args in [dry(None), real(None), dry(None)] {
        assert_eq!(
            call(&binding, &served, &connection, args).await.unwrap(),
            reply(0, 0, &[]),
            "{args:?}"
        );
    }
    assert_eq!(fixture.contents(), committed);
}

/// One run too large for one transaction, whose delete fails past the first: the
/// error leaves earlier commits in place, and the next preview and prune answer
/// for exactly the rest.
#[tokio::test]
async fn after_a_partly_committed_prune_the_next_calls_answer_for_exactly_the_rest() {
    const EVENTS: u64 = 1_200;
    let fixture = Fixture::new();
    fixture.run(PROJECT, "ok", RunStatus::Succeeded, 1).await;
    let writer = open_connection(&fixture.data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("a writer");
    writer
        .execute_batch(&format!(
            "WITH RECURSIVE more(seq) AS (
                 SELECT 2 UNION ALL SELECT seq+1 FROM more WHERE seq<{EVENTS}
             )
             INSERT INTO run_events(project_id,run_id,seq,at,type,payload)
             SELECT '{PROJECT}','ok',seq,0,'agent_output','{{}}' FROM more;
             CREATE TRIGGER stop_at_1100 BEFORE DELETE ON run_events WHEN OLD.seq=1100
             BEGIN SELECT RAISE(ABORT, 'synthetic delete failure'); END"
        ))
        .expect("the large run is stored");
    let first = FINISH + 100 * DAY;
    fixture.at(first);
    let before = fixture.contents();
    let connection = cli();
    let binding = DbPruneBinding::local_owner(&connection, PROJECT);
    let served = armed(PROJECT, &fixture, Retention::default());

    let error = call(&binding, &served, &connection, real(None))
        .await
        .expect_err("a later transaction fails");
    assert_eq!(error.execution, Execution::Unknown);
    let left = fixture.events(PROJECT, "ok");
    assert!(
        left > 0 && left < EVENTS,
        "not a partial commit: {left} left"
    );
    let deleted = i64::try_from(EVENTS - left).expect("a small count");
    let stored: (i64, Option<i64>) = writer
        .query_row(
            "SELECT events_pruned_count,events_pruned_at FROM runs WHERE id='ok'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .expect("the run is read");
    assert_eq!(stored, (deleted, None), "committed, and not yet complete");
    assert_eq!(fixture.contents()["results"], before["results"]);

    writer
        .execute_batch("DROP TRIGGER stop_at_1100")
        .expect("the fault is removed");
    let second = first + DAY;
    fixture.at(second);
    assert_eq!(
        fixture.both(None, Retention::default()).await,
        reply(1, left, &[])
    );
    assert_eq!(
        fixture.stamped(),
        [(
            "ok".into(),
            i64::try_from(EVENTS).expect("a small count"),
            second
        )]
    );
}

/// More runs than one read page. Successive passes account for every event
/// once, and the second pass leaves the first pass's bookkeeping intact.
#[tokio::test]
async fn successive_prunes_report_and_delete_each_event_once() {
    const RUNS: u64 = 70;
    let fixture = Fixture::new();
    for index in 0..RUNS {
        let id = format!("r{index:02}");
        fixture.run(PROJECT, &id, RunStatus::Succeeded, 2).await;
    }
    fixture.at(FINISH + 100 * DAY);
    let before = fixture.contents();
    let served = armed(PROJECT, &fixture, Retention::default());
    let (first, second) = (cli(), cli());
    let first_binding = DbPruneBinding::local_owner(&first, PROJECT);
    let second_binding = DbPruneBinding::local_owner(&second, PROJECT);

    let one = call(&first_binding, &served, &first, real(None))
        .await
        .expect("the first owner prune removes the fixture events");
    let stamps_after_first = fixture.stamped();
    let other = call(&second_binding, &served, &second, real(None))
        .await
        .expect("the second owner prune finds the settled state");
    assert_eq!(other, reply(0, 0, &[]));
    assert_eq!(fixture.stamped(), stamps_after_first);
    assert_eq!(
        one.pruned.events + other.pruned.events,
        RUNS * 2,
        "{one:?}, {other:?}"
    );
    let stamps = fixture.stamped();
    assert_eq!(stamps.len() as u64, RUNS);
    assert!(stamps.iter().all(|stamp| stamp.1 == 2), "{stamps:?}");
    assert_eq!(fixture.contents()["results"], before["results"]);
    assert!(fixture.contents()["run_events"].is_empty());
}
