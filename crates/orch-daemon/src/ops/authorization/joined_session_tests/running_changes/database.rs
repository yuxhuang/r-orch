use std::future::{Future, pending, poll_fn, ready};
use std::task::Poll;

use orch_core::store::ConfigEntry;
use orch_domain::RunStatus;
use orch_engine::maintenance::prune::Retention;
use orch_infra::sqlite::{FAILED_RETENTION_KEY, SUCCESS_RETENTION_KEY};
use orch_proto::v3::db_prune::{DbPruneFrame, DbPruneResult};
use tokio::sync::oneshot;

use super::{
    CallerKind, ConnectionRole, DataDir, Entity, ErrorBody, ErrorCode, Execution, Lane,
    NativeReadError, NativeRuntime, OTHER, Paths, ServedProject, SessionMode, Storage, StorageExt,
    Synchronous, holder, json, open_connection, open_storage, owner, session, start, within,
};
use crate::ops::authorization::db_prune::{
    DbPruneBinding,
    reply::{
        PruneArgs,
        tests::{BOUND, DAY, FINISH, Fixture, assert_only_pruned, cli, dry, real},
    },
};
use crate::ops::authorization::joined_changes::database::prune_events;
use crate::ops::authorization::session::Authenticated;
use crate::ops::authorization::tests::{PROJECT, task, worker};

fn frame(args: PruneArgs) -> DbPruneFrame {
    let frame = json!({
        "id": 1,
        "req": {"op": "db.prune", "args": {"dry_run": args.dry_run, "older_than": args.older_than}}
    });
    DbPruneFrame::decode(frame.to_string().as_bytes()).expect("keyless typed prune request")
}

fn assert_same_error(standalone: &ErrorBody, joined: &ErrorBody) {
    assert_eq!(standalone, joined);
}

async fn joined(
    fixture: &Fixture,
    args: PruneArgs,
    cancelled: impl Future<Output = ()>,
) -> Result<DbPruneResult, ErrorBody> {
    let connection = cli();
    let binding = DbPruneBinding::local_owner(&connection, PROJECT);
    tokio::time::timeout(
        BOUND,
        Box::pin(prune_events(
            &binding,
            PROJECT,
            &connection,
            &frame(args),
            cancelled,
            |caller| {
                fixture
                    .storage
                    .begin_event_prune(caller)
                    .map_err(|e| NativeReadError::Store(e.into()))
            },
        )),
    )
    .await
    .expect("the joined fixture answers")
}

#[tokio::test]
async fn joined_prune_matches_standalone_before_start_and_at_cutoff() {
    for args in [dry(None), real(None)] {
        let fixture = Fixture::new();
        fixture.run(PROJECT, "r", RunStatus::Succeeded, 3).await;
        fixture.at(FINISH + 100 * DAY);
        let rows = fixture.contents();

        let standalone = fixture
            .ask(args, Retention::default(), ready(()))
            .await
            .expect_err("standalone prune refuses cancellation before start");
        let error = joined(&fixture, args, ready(()))
            .await
            .expect_err("joined prune refuses cancellation before start");
        assert_same_error(&standalone, &error);
        assert_eq!(error.execution, Execution::NotExecuted);
        assert_eq!(&*error.message, "event prune interrupted");

        let standalone = fixture
            .ask(args, Retention::default(), fixture.cancel_at_clock_read(1))
            .await
            .expect_err("standalone prune refuses cancellation at cutoff");
        // The two 3C point reads use the clock before the prune cutoff.
        let error = joined(&fixture, args, fixture.cancel_at_clock_read(3))
            .await
            .expect_err("joined prune refuses cancellation at cutoff");
        assert_same_error(&standalone, &error);
        assert_eq!(
            error.execution,
            if args.dry_run {
                Execution::NotExecuted
            } else {
                Execution::Unknown
            }
        );
        assert_eq!(fixture.contents(), rows);
        assert_eq!(
            joined(&fixture, real(None), pending())
                .await
                .expect("uncancelled prune removes the fixture events")
                .events,
            3
        );
        assert_only_pruned(&rows, &fixture.contents(), &["r"]);
        fixture
            .storage
            .close()
            .await
            .expect("close the cancellation fixture");
    }
}

#[tokio::test]
async fn joined_prune_matches_standalone_on_failed_selection_in_both_modes() {
    let fixture = Fixture::new();
    fixture.run(PROJECT, "r", RunStatus::Succeeded, 3).await;
    fixture.at(FINISH + 100 * DAY);
    open_connection(&fixture.data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the failed-selection fixture writer")
        .execute_batch("UPDATE runs SET events_pruned_count=-1 WHERE id='r'")
        .expect("damage the fixture run's prune count");
    let rows = fixture.contents();
    for args in [dry(None), real(None)] {
        let standalone = fixture
            .ask(args, Retention::default(), pending())
            .await
            .expect_err("standalone prune refuses the damaged run");
        let error = joined(&fixture, args, pending())
            .await
            .expect_err("joined prune refuses the damaged run");
        assert_same_error(&standalone, &error);
        assert_eq!(fixture.contents(), rows);
    }
    fixture
        .storage
        .close()
        .await
        .expect("close the failed-selection fixture");
}

async fn interrupt_handed_over_pass(
    fixture: &Fixture,
    joined_route: bool,
    after_commit: bool,
) -> ErrorBody {
    let (submitted, release) = fixture.storage.hold_next_event_prune_receipt(PROJECT);
    let (cancel, cancelled) = oneshot::channel();
    let call = async {
        let cancelled = async { cancelled.await.expect("the test sends the cancellation") };
        if joined_route {
            Box::pin(joined(fixture, real(None), cancelled))
                .await
                .expect_err("the cancelled joined pass is refused")
        } else {
            Box::pin(fixture.ask(real(None), Retention::default(), cancelled))
                .await
                .expect_err("the cancelled standalone pass is refused")
        }
    };
    let interrupt = async {
        tokio::time::timeout(BOUND, async {
            submitted
                .await
                .expect("the pass hands its first batch over");
            if after_commit {
                // The first page has just one eligible run. Observe its
                // committed deletion while its receipt still gates page two.
                while fixture.events(PROJECT, "r00") != 0 {
                    tokio::task::yield_now().await;
                }
                assert_eq!(fixture.events(PROJECT, "r64"), 3);
            }
            cancel
                .send(())
                .expect("the pass still listens for cancellation");
        })
        .await
        .expect("the first batch reached the requested cancellation cut");
    };
    let (error, ()) = tokio::join!(Box::pin(call), interrupt);
    assert_eq!(error.execution, Execution::Unknown);
    assert_eq!(&*error.message, "event prune interrupted");
    assert_eq!(
        fixture.storage.begin_event_prune(owner(PROJECT)).err(),
        Some(orch_infra::sqlite::EventPruneAdmission::Busy)
    );
    release.send(()).expect("the held receipt is still waiting");
    // No contender is started until the original registration retires.
    tokio::time::timeout(BOUND, fixture.storage.drain_event_prune(PROJECT))
        .await
        .expect("the pass registration retires in time")
        .expect("the prune drain settles cleanly");
    error
}

#[tokio::test]
async fn joined_prune_matches_standalone_while_its_handed_over_batch_is_held() {
    let mut expected = None;
    for joined_route in [false, true] {
        let fixture = Fixture::new();
        fixture.run(PROJECT, "r", RunStatus::Succeeded, 3).await;
        fixture.at(FINISH + 100 * DAY);
        let rows = fixture.contents();
        let error = interrupt_handed_over_pass(&fixture, joined_route, false).await;
        if let Some(expected) = &expected {
            assert_same_error(expected, &error);
        }
        expected = Some(error);
        assert_only_pruned(&rows, &fixture.contents(), &["r"]);
        assert_eq!(
            joined(&fixture, real(None), pending())
                .await
                .expect("a new joined pass succeeds after the held receipt settles")
                .events,
            0
        );
        fixture
            .storage
            .close()
            .await
            .expect("close the held-receipt fixture");
    }
}

#[tokio::test]
async fn joined_prune_matches_standalone_between_batches_and_on_continuation() {
    let mut expected = None;
    for joined_route in [false, true] {
        let fixture = Fixture::new();
        for index in 0..65 {
            let status = if matches!(index, 0 | 64) {
                RunStatus::Succeeded
            } else {
                RunStatus::Failed
            };
            fixture
                .run(PROJECT, &format!("r{index:02}"), status, 3)
                .await;
        }
        fixture.at(FINISH + 100 * DAY);
        let rows = fixture.contents();
        let error = interrupt_handed_over_pass(&fixture, joined_route, true).await;
        if let Some(expected) = &expected {
            assert_same_error(expected, &error);
        }
        expected = Some(error);
        assert_only_pruned(&rows, &fixture.contents(), &["r00"]);
        let continued = if joined_route {
            let result = joined(&fixture, real(None), pending())
                .await
                .expect("the joined pass prunes the remaining run");
            (result.runs, result.events)
        } else {
            let result = fixture
                .ask(real(None), Retention::default(), pending())
                .await
                .expect("the standalone pass prunes the remaining run");
            (result.pruned.runs, result.pruned.events)
        };
        assert_eq!(continued, (1, 3));
        assert_only_pruned(&rows, &fixture.contents(), &["r00", "r64"]);
        fixture
            .storage
            .close()
            .await
            .expect("close the between-batches fixture");
    }
}

#[tokio::test]
async fn joined_prune_refuses_callers_before_testing_pass_contention() {
    let fixture = Fixture::new();
    let held = fixture
        .storage
        .begin_event_prune(owner(PROJECT))
        .expect("hold the fixture's first prune pass");
    for (kind, mode, caller) in [
        (CallerKind::Cli, SessionMode::ReadOnly, owner(PROJECT)),
        (CallerKind::Web, SessionMode::Normal, owner(PROJECT)),
        (CallerKind::Tui, SessionMode::Normal, owner(PROJECT)),
        (CallerKind::Mcp, SessionMode::Normal, owner(PROJECT)),
        (CallerKind::Agent, SessionMode::Normal, owner(PROJECT)),
        (CallerKind::Cli, SessionMode::Normal, task()),
        (CallerKind::Cli, SessionMode::Normal, worker()),
        (CallerKind::Cli, SessionMode::Normal, owner(OTHER)),
    ] {
        let connection = session(kind, mode);
        let binding = DbPruneBinding::injected(Authenticated {
            session_id: connection.session_id,
            caller,
            lease: None,
        });
        for args in [dry(None), real(None)] {
            let error = prune_events(
                &binding,
                PROJECT,
                &connection,
                &frame(args),
                pending(),
                |_| panic!("a refused caller reached the pass supplier"),
            )
            .await
            .expect_err("prune refuses the unauthorized caller");
            assert_eq!(error.code, ErrorCode::NotPermitted);
            assert_eq!(error.execution, Execution::NotExecuted);
        }
    }
    for mode in [SessionMode::Normal, SessionMode::AllowDestructive] {
        let connection = session(CallerKind::Cli, mode);
        let binding = DbPruneBinding::local_owner(&connection, PROJECT);
        let mut served =
            crate::ops::authorization::db_prune::reply::ServedPrune::new(PROJECT, &fixture.storage);
        assert!(served.advance(1));
        assert!(served.publish(1, Retention::default()));
        let args = dry(None);
        let standalone = binding
            .run(&served, &connection, args, pending())
            .await
            .expect_err("standalone prune refuses the contending owner");
        let error = prune_events(
            &binding,
            PROJECT,
            &connection,
            &frame(args),
            pending(),
            |caller| {
                fixture
                    .storage
                    .begin_event_prune(caller)
                    .map_err(|e| NativeReadError::Store(e.into()))
            },
        )
        .await
        .expect_err("joined prune refuses the contending owner");
        assert_same_error(&standalone, &error);
        assert_eq!(error.code, ErrorCode::Overloaded);
        assert_eq!(error.execution, Execution::NotExecuted);
    }
    drop(held);
    assert_eq!(
        joined(&fixture, dry(None), pending())
            .await
            .expect("owner can preview after the held pass retires")
            .events,
        0
    );
    fixture
        .storage
        .close()
        .await
        .expect("close the contention fixture");
}

async fn policy(fixture: &Fixture, project: &str, success: &str, failed: &str) {
    let values = [
        (SUCCESS_RETENTION_KEY, success.to_owned()),
        (FAILED_RETENTION_KEY, failed.to_owned()),
    ];
    fixture
        .storage
        .transaction(owner(project), Lane::Entities, move |unit| {
            for (key, value) in values {
                unit.create(Entity::Config(ConfigEntry {
                    key: key.into(),
                    value,
                }))?;
            }
            Ok(())
        })
        .await
        .expect("the retention rows are stored");
}

#[tokio::test]
async fn joined_prune_reads_exact_project_policy_and_preview_matches_apply() {
    let fixture = Fixture::new();
    fixture
        .run(PROJECT, "success", RunStatus::Succeeded, 3)
        .await;
    fixture.run(PROJECT, "failed", RunStatus::Failed, 2).await;
    fixture.run(OTHER, "failed", RunStatus::Failed, 5).await;
    policy(&fixture, PROJECT, r#""never""#, "120").await;
    policy(&fixture, OTHER, "1", "1").await;
    let rows = fixture.contents();
    fixture.at(FINISH + 120 * DAY);
    assert_eq!(
        joined(&fixture, dry(Some(30)), pending())
            .await
            .expect("preview the 30-day fixture policy")
            .events,
        0
    );
    fixture.at(FINISH + 180 * DAY);
    assert_eq!(
        joined(&fixture, dry(Some(180)), pending())
            .await
            .expect("preview at the 180-day cutoff")
            .events,
        0
    );
    fixture.at(FINISH + 180 * DAY + 1);
    let preview = joined(&fixture, dry(Some(180)), pending())
        .await
        .expect("preview after the 180-day cutoff");
    assert_eq!((preview.runs, preview.events), (1, 2));
    assert!(
        preview
            .explanations
            .iter()
            .any(|line| line.contains("never"))
    );
    assert_eq!(fixture.contents(), rows);
    let applied = joined(&fixture, real(Some(180)), pending())
        .await
        .expect("apply after the 180-day cutoff");
    assert_eq!(applied, preview);
    assert_only_pruned(&rows, &fixture.contents(), &["failed"]);
    fixture
        .storage
        .close()
        .await
        .expect("close the project-policy fixture");
}

#[tokio::test]
async fn joined_prune_distinguishes_both_never_from_malformed_policy() {
    for (failed, expected) in [(r#""never""#, true), (r#""forever""#, false)] {
        let fixture = Fixture::new();
        fixture.run(PROJECT, "r", RunStatus::Succeeded, 3).await;
        fixture.at(FINISH + 400 * DAY);
        policy(&fixture, PROJECT, r#""never""#, failed).await;
        let rows = fixture.contents();
        for args in [dry(None), real(None)] {
            let result = joined(&fixture, args, pending()).await;
            if expected {
                let result = result.expect("never-retain policy values are valid");
                assert_eq!(
                    (result.runs, result.events, result.explanations.len()),
                    (0, 0, 2)
                );
            } else {
                assert_eq!(
                    result
                        .expect_err("malformed retention policy is refused")
                        .execution,
                    Execution::NotExecuted
                );
            }
            assert_eq!(fixture.contents(), rows);
        }
        fixture
            .storage
            .close()
            .await
            .expect("close the retention-value fixture");
    }
}

#[test]
fn joined_stop_holds_the_directory_until_the_prune_receipt_settles() {
    within(|| async {
        let root = tempfile::tempdir().expect("an invented project");
        std::fs::create_dir(root.path().join(".orchestry"))
            .expect("create the invented legacy state directory");
        let served = ServedProject::from_root(root.path());
        let data = root.path().join("data");
        let decoy = Paths::new(root.path())
            .run_events_path("r")
            .expect("resolve the decoy event path");
        let file = b"{\"synthetic\":\"file-only\"}\n";
        std::fs::create_dir_all(decoy.parent().expect("the decoy has an event directory"))
            .expect("create the decoy event directory");
        std::fs::write(&decoy, file).expect("write the decoy event file");
        let storage = open_storage(&data);
        // Write the changed row directly through storage, without granting work.
        // The same run id and a distinct event row in the other project give
        // the project filter a positive control.
        seed_old_run(&storage, &served.key, 2).await;
        seed_old_run(&storage, OTHER, 3).await;
        storage.close().await.expect("close the event seed writer");
        drop(storage);

        let runtime: NativeRuntime = Box::pin(start(root.path(), &data, &served)).await;
        let connection = cli();
        let binding = DbPruneBinding::local_owner(&connection, &served.key);
        let request = frame(real(None));
        let (held, control) = oneshot::channel();
        let mut waiter = Box::pin(prune_events(
            &binding,
            &served.key,
            &connection,
            &request,
            pending(),
            |caller| {
                let pass = runtime.begin_event_prune(caller)?;
                let (submitted, release) = pass.hold_next_receipt();
                held.send((submitted, release, pass.observe_drain()))
                    .expect("the fixture waits for the held receipt");
                Ok(pass)
            },
        ));
        let (release, draining) = tokio::select! {
            result = &mut waiter => panic!("the call returned before receipt hold: {result:?}"),
            (release, draining) = async {
                let (submitted, release, draining) = control.await.expect("receive the receipt and drain controls");
                submitted.await.expect("the prune batch was submitted");
                (release, draining)
            } => (release, draining),
        };
        drop(waiter);

        let mut stop = runtime.stop();
        draining.await.expect("Stop reached the prune drain");
        let mut step = Box::pin(stop.wait());
        poll_fn(|cx| {
            assert!(step.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        assert!(
            DataDir::acquire(&data, &holder()).is_err(),
            "the drain still owns the directory"
        );
        release
            .send(())
            .expect("release the receipt retained by Stop");
        assert!(step.await.is_ok());

        let reopened = open_storage(&data);
        for (project, expected_events) in [(&*served.key, 0), (OTHER, 3)] {
            let view = reopened
                .read(owner(project))
                .await
                .expect("open a fresh project snapshot after Stop");
            assert!(
                view.read_leases()
                    .await
                    .expect("read the project's leases after Stop")
                    .is_empty()
            );
            assert_eq!(
                view.read_run_result("r")
                    .await
                    .expect("read the stored result after pruning")
                    .expect("pruning keeps the run result")
                    .summary,
                "kept result"
            );
            drop(view);
            assert_eq!(events(&reopened, project).await, expected_events);
        }
        assert_eq!(
            std::fs::read(&decoy)
                .expect("read the untouched decoy file")
                .as_slice(),
            file
        );
        reopened
            .close()
            .await
            .expect("close the verification storage");
        let directory =
            DataDir::acquire(&data, &holder()).expect("reacquire the fixture directory after Stop");
        let reader = open_connection(&directory, ConnectionRole::Reader, Synchronous::Normal)
            .expect("open the post-Stop intent reader");
        for project in [&*served.key, OTHER] {
            let intents: i64 = reader
                .query_row(
                    "SELECT COUNT(*) FROM intents WHERE project_id=?1",
                    [project],
                    |row| row.get(0),
                )
                .expect("count the project's intents after Stop");
            assert_eq!(intents, 0, "no intent was given out for {project}");
        }
    });
}

async fn seed_old_run(storage: &orch_infra::sqlite::SqliteStorage, project: &str, count: u32) {
    use orch_core::store::events::SequencedEvent;
    use orch_core::store::finish::{RunFinish, RunOutcome, RunResult, TotalsDelta};
    use orch_core::store::leases::ClaimedRunOutcome;
    use orch_domain::{Run, RunEvent, RunEventType};

    let run: Run = serde_json::from_value(json!({
        "id": "r", "task_id": "t-r", "agent_id": "a-r", "attempt": 1,
        "status": "preparing", "started_at": "2020-01-01T00:00:00Z",
        "workspace_path": "/synthetic", "prompt": "synthetic"
    }))
    .expect("the literal fixture run is valid");
    let events: Vec<_> = (1..=u64::from(count))
        .map(|seq| SequencedEvent {
            seq,
            event: RunEvent {
                timestamp: "2020-01-01T00:00:00Z".into(),
                event_type: RunEventType::AgentOutput,
                data: json!({"synthetic": seq}),
            },
        })
        .collect();
    let at = 1_577_836_800_000;
    storage
        .transaction(owner(project), Lane::Claims, move |unit| {
            let ClaimedRunOutcome::Granted { lease, .. } = unit.allocate_claimed_run(run, at)?
            else {
                panic!("fixture run was refused");
            };
            unit.append_events("r", &lease.lineage, lease.epoch, &events)?;
            unit.finish_run(
                &RunFinish {
                    run: lease.run,
                    lineage: lease.lineage,
                    epoch: lease.epoch,
                    outcome: RunOutcome {
                        status: RunStatus::Succeeded,
                        finished_at: "2020-01-01T00:00:00Z".into(),
                        error: None,
                        error_kind: None,
                        tokens: None,
                    },
                    usage: Default::default(),
                    result: Some(RunResult {
                        summary: "kept result".into(),
                    }),
                    task: None,
                    agent: None,
                    retry: None,
                    totals: TotalsDelta::default(),
                    remove_workspace: false,
                },
                at,
            )?;
            Ok(())
        })
        .await
        .expect("the old run is stored and finished");
}

async fn events(storage: &orch_infra::sqlite::SqliteStorage, project: &str) -> usize {
    let data = storage
        .read_event_array(owner(project), "r", None, 4096)
        .await
        .expect("the stored events are readable")
        .expect("the run has stored events");
    serde_json::from_slice::<Vec<serde_json::Value>>(&data)
        .expect("the stored events are a JSON array")
        .len()
}
