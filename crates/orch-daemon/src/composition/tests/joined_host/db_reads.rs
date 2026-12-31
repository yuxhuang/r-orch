//! `db.status` and `db.verify` over a framed session of the dormant composer,
//! with `db.query` and the prune preview where the same gate answers all four.
//! Every case starts an invented project with dispatch saved off and no agent,
//! and no case asks for work. Selected on hosted Linux only.

use super::*;
use orch_core::store::{Lane, StorageExt};
use tokio::io::DuplexStream;

/// A second project in the same database. No start serves it.
const OTHER: &str = "invented-other-project";

/// The rows a read must leave as they were seeded, over every project.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Rows {
    tasks: String,
    runs: i64,
    leases: i64,
    retries: i64,
    intents: i64,
}

struct Seeded {
    fixture: Fixture,
    launched: PathBuf,
    rows: Rows,
}

async fn seed_tasks(fixture: &Fixture, project: &str, count: usize) {
    let data = DataDir::acquire(&fixture.data, &fixture.holder).expect("the directory is free");
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default())
        .expect("open invented storage");
    let owner = Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "local_owner".into(),
        },
    };
    for number in 1..=count {
        let row = serde_json::from_value(json!({
            "id": format!("tsk_s0_{number}"),
            "title": "Invented task",
            "description": "",
            "status": "todo",
            "priority": 2,
            "created_at": "2026-01-01T00:00:00.000Z",
            "updated_at": "2026-01-01T00:00:00.000Z",
            "attempts": 0,
            "max_attempts": 3
        }))
        .expect("the invented row is a task");
        storage
            .transaction(owner.clone(), Lane::Entities, move |unit| {
                unit.create(Entity::Task(Box::new(row)))
            })
            .await
            .expect("store the invented task");
    }
    storage.close().await.expect("close the seeding storage");
}

fn rows(fixture: &Fixture) -> Rows {
    database(fixture, |db| {
        let count = |sql: &str| {
            db.query_row(sql, [], |row| row.get::<_, i64>(0))
                .expect("count the invented rows")
        };
        Rows {
            tasks: db
                .query_row(
                    "SELECT coalesce(group_concat(line, ';'), '') FROM (
                         SELECT project_id || '/' || id || '/' || status || '/' ||
                                attempts || '/' || revision AS line
                           FROM tasks ORDER BY project_id, id)",
                    [],
                    |row| row.get::<_, String>(0),
                )
                .expect("read the invented tasks"),
            runs: count("SELECT count(*) FROM runs"),
            leases: count("SELECT count(*) FROM leases"),
            retries: count("SELECT count(*) FROM retry_queue"),
            intents: count("SELECT count(*) FROM intents"),
        }
    })
}

/// Two tasks in the project the composer will serve and three in [`OTHER`].
async fn seeded() -> Seeded {
    let fixture = Fixture::new();
    let launched = fixture.mark_launches();
    let served = wire_owner(&fixture, fixture.config().euid).project;
    seed_tasks(&fixture, &served, 2).await;
    seed_tasks(&fixture, OTHER, 3).await;
    let rows = rows(&fixture);
    assert_eq!((rows.runs, rows.leases, rows.intents), (0, 0, 0));
    Seeded {
        fixture,
        launched,
        rows,
    }
}

async fn start_off(
    fixture: &Fixture,
    control: Arc<StopControl>,
) -> (Startup, Arc<OperationBoundary>) {
    start(fixture, control, Some(false), fixture.config().euid).await
}

/// What must hold once a case's Stop has been admitted: it ends inside the
/// proof bound, frees the directory, and leaves every seeded row, the saved
/// switch off and no launch.
async fn assert_stopped_unchanged(seeded: &Seeded, mut startup: Startup) {
    assert_clean(within(startup.wait_stopped()).await);
    seeded.fixture.released().await;
    assert_eq!(rows(&seeded.fixture), seeded.rows);
    assert_eq!(saved_row(&seeded.fixture).as_deref(), Some("off:1"));
    assert!(
        !seeded
            .launched
            .try_exists()
            .expect("read the launch marker")
    );
}

async fn session_of(fixture: &Fixture, kind: CallerKind) -> Client {
    let config = fixture.config();
    let caller = WireCaller {
        kind,
        agent_id: None,
        pid: None,
    };
    let mut hello = Hello::session(
        root(&config),
        config.project_id,
        &caller,
        SessionMode::Normal,
    );
    hello.protocol = orch_proto::v3::PROTOCOL;
    let mut client = connect(fixture, Some(hello)).await;
    ready(&mut client).await;
    client
}

/// The four database reads of the joined session.
fn reads() -> [(&'static str, Value); 4] {
    [
        ("db.status", json!({})),
        ("db.verify", json!({"quick": false, "blobs": true})),
        ("db.query", json!({"statement": "SELECT 1", "limit": 1})),
        ("db.prune", json!({"dry_run": true})),
    ]
}

/// Every read answers `ok` on `client`, so a later refusal of the same four
/// frames comes from what changed in between.
async fn assert_reads_answer(client: &mut Client, first_id: u64) {
    for (id, (operation, args)) in (first_id..).zip(reads()) {
        let reply = ask(client, id, operation, args).await;
        assert!(reply["ok"].is_object(), "{operation}: {reply}");
    }
}

#[track_caller]
fn assert_refused_unexecuted(reply: &Value, code: &str) {
    assert_eq!(reply["err"]["code"], code, "{reply}");
    assert_eq!(reply["err"]["execution"], "not_executed", "{reply}");
}

#[tokio::test]
async fn status_counts_the_served_project_at_the_served_commit_sequence() {
    let seeded = seeded().await;
    let (startup, boundary) = start_off(&seeded.fixture, Arc::new(StopControl::new())).await;
    let mut client = session(&seeded.fixture).await;

    let status = ask(&mut client, 1, "db.status", json!({})).await;

    assert_eq!(status["ok"]["tasks"], 2, "{status}");
    assert_eq!(
        status["ok"]["schema_version"],
        migrations::SCHEMA_VERSION,
        "{status}"
    );
    assert_eq!(
        status["commit_seq"],
        boundary.current_commit_seq(),
        "{status}"
    );
    drop(client);
    startup.request_stop(Instant::now());
    assert_stopped_unchanged(&seeded, startup).await;
}

#[tokio::test]
async fn verify_names_planted_check_damage_and_status_still_answers() {
    let seeded = seeded().await;
    database(&seeded.fixture, |db| {
        db.execute_batch(
            "CREATE TABLE synthetic_check(value INTEGER CHECK(value > 0)) STRICT;
             PRAGMA ignore_check_constraints=ON;
             INSERT INTO synthetic_check VALUES (-7);",
        )
        .expect("plant the invented CHECK fault");
    });
    let (startup, _) = start_off(&seeded.fixture, Arc::new(StopControl::new())).await;
    let mut client = session(&seeded.fixture).await;

    let verify = ask(
        &mut client,
        1,
        "db.verify",
        json!({"quick": false, "blobs": true}),
    )
    .await;
    let status = ask(&mut client, 2, "db.status", json!({})).await;

    assert_eq!(
        verify["ok"]["findings"],
        json!([{"kind": "integrity_damage"}]),
        "{verify}"
    );
    assert_eq!(status["ok"]["tasks"], 2, "{status}");
    drop(client);
    startup.request_stop(Instant::now());
    assert_stopped_unchanged(&seeded, startup).await;
}

#[tokio::test]
async fn stop_during_a_parked_verify_answers_shutting_down_unexecuted() {
    let seeded = seeded().await;
    let uid = seeded.fixture.config().euid;
    let (arrived, parked) = oneshot::channel();
    let cancelled = Arc::new(AtomicBool::new(false));
    let observed = Arc::clone(&cancelled);
    let control = Arc::new(StopControl::new());
    // Publishing the Stop's outcome gives every reply writer one second, and
    // the close of the intake follows it. The first hold keeps the outcome
    // unpublished while the reply is read, the second keeps the intake open.
    let (settled, allow_publish) = arm(&control.hooks.after_settlement);
    let (published, allow_close) = arm(&control.hooks.after_outcome);
    let (startup, _) = start_with(
        &seeded.fixture,
        control,
        Some(false),
        uid,
        move |owner, _, caller| {
            Box::pin(async move {
                owner
                    .publish_sources(caller, move |storage, _, _| {
                        storage.before_next_verified_facts_cancellable(move |cancel| {
                            let _ = arrived.send(());
                            // Outlasts the reply's bound, and ends a failing
                            // case so that its runtime can shut down.
                            let until = std::time::Instant::now() + 2 * PROOF_BOUND;
                            while !cancel.is_cancelled() && std::time::Instant::now() < until {
                                std::thread::sleep(POLL);
                            }
                            observed.store(cancel.is_cancelled(), Ordering::SeqCst);
                        });
                    })
                    .await
                    .expect("arm the verification pause");
            })
        },
    )
    .await;
    let mut client = session(&seeded.fixture).await;
    send_request(
        &mut client,
        1,
        "db.verify",
        json!({"quick": false, "blobs": true}),
    )
    .await;
    within(parked)
        .await
        .expect("the healthy verification reached its facts");

    startup.request_stop(Instant::now());
    let reply = frame(&mut client, 1).await;
    within(settled)
        .await
        .expect("the engine's stop ends before the outcome is published");
    allow_publish
        .send(())
        .expect("allow the driver to publish the outcome");
    within(published)
        .await
        .expect("the outcome is published before the intake closes");
    allow_close
        .send(())
        .expect("allow the driver to close the intake");

    assert_refused_unexecuted(&reply, "shutting_down");
    assert_eq!(reply["err"]["message"], "daemon is stopping", "{reply}");
    assert!(
        cancelled.load(Ordering::SeqCst),
        "the Stop, not the pause's own bound, ended the verification"
    );
    drop(client);
    assert_stopped_unchanged(&seeded, startup).await;
}

#[tokio::test]
async fn reads_after_stop_admission_are_refused_by_the_closed_gate() {
    let seeded = seeded().await;
    let control = Arc::new(StopControl::new());
    let (draining, allow_drain) = arm(&control.hooks.before_session_drain);
    let (startup, _) = start_off(&seeded.fixture, control).await;
    let mut client = session(&seeded.fixture).await;
    assert_reads_answer(&mut client, 1).await;

    startup.request_stop(Instant::now());
    // The session is not draining yet, so its frames still reach the runtime.
    within(draining)
        .await
        .expect("Stop is admitted before the session drain");

    for (id, (operation, args)) in (11..).zip(reads()) {
        let reply = ask(&mut client, id, operation, args).await;
        assert_refused_unexecuted(&reply, "shutting_down");
        assert_eq!(
            reply["err"]["message"], "daemon is stopping",
            "{operation}: {reply}"
        );
    }
    drop(client);
    allow_drain.send(()).expect("allow the driver to drain");
    assert_stopped_unchanged(&seeded, startup).await;
}

#[tokio::test]
async fn a_status_read_of_a_damaged_row_answers_unexecuted() {
    let seeded = seeded().await;
    let uid = seeded.fixture.config().euid;
    // Damaged after the build, which stored this row: a composed start reads
    // it and would refuse a damaged one. The session's status takes its own
    // snapshot and reads the row again.
    let (startup, _) = start_with(
        &seeded.fixture,
        Arc::new(StopControl::new()),
        Some(false),
        uid,
        |_, data, _| {
            Box::pin(async move {
                let changed = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
                    .expect("open the invented database")
                    .execute(
                        "UPDATE daemon_config SET value = 'invalid' WHERE key = 'generation'",
                        [],
                    )
                    .expect("damage the stored generation");
                assert_eq!(changed, 1);
            })
        },
    )
    .await;
    let mut client = session(&seeded.fixture).await;

    let reply = ask(&mut client, 1, "db.status", json!({})).await;

    assert_refused_unexecuted(&reply, "general");
    assert_eq!(
        reply["err"]["message"], "storage operation failed",
        "{reply}"
    );
    drop(client);
    startup.request_stop(Instant::now());
    assert_stopped_unchanged(&seeded, startup).await;
}

#[tokio::test]
async fn a_keyed_or_project_naming_read_frame_is_refused_as_invalid() {
    let seeded = seeded().await;
    let (startup, _) = start_off(&seeded.fixture, Arc::new(StopControl::new())).await;
    let mut client = session(&seeded.fixture).await;
    let lines: [&[u8]; 2] = [
        b"{\"id\":1,\"key\":\"00000000-0000-4000-8000-000000000001\",\"req\":{\"op\":\"db.status\",\"args\":{}}}\n",
        b"{\"id\":2,\"key\":\"00000000-0000-4000-8000-000000000002\",\"req\":{\"op\":\"db.verify\",\"args\":{\"quick\":false,\"blobs\":true}}}\n",
    ];

    for (id, line) in (1..).zip(lines) {
        within(client.write_all(line))
            .await
            .expect("send the keyed read");
        let reply = frame(&mut client, id).await;
        assert_refused_unexecuted(&reply, "invalid_arguments");
    }
    let named = ask(&mut client, 3, "db.status", json!({"project": OTHER})).await;
    assert_refused_unexecuted(&named, "invalid_arguments");
    let named = ask(
        &mut client,
        4,
        "db.verify",
        json!({"quick": false, "blobs": true, "project": OTHER}),
    )
    .await;
    assert_refused_unexecuted(&named, "invalid_arguments");

    // The same session still serves the frames without the extra member.
    assert_reads_answer(&mut client, 11).await;
    drop(client);
    startup.request_stop(Instant::now());
    assert_stopped_unchanged(&seeded, startup).await;
}

#[tokio::test]
async fn sessions_of_other_kinds_are_not_permitted_to_read() {
    let seeded = seeded().await;
    let (startup, _) = start_off(&seeded.fixture, Arc::new(StopControl::new())).await;
    let mut command_line = session(&seeded.fixture).await;
    assert_reads_answer(&mut command_line, 1).await;

    for kind in [
        CallerKind::Tui,
        CallerKind::Web,
        CallerKind::Mcp,
        CallerKind::Agent,
    ] {
        let mut client = session_of(&seeded.fixture, kind).await;
        for (id, (operation, args)) in (1..).zip(reads()) {
            let reply = ask(&mut client, id, operation, args).await;
            assert_refused_unexecuted(&reply, "not_permitted");
        }
    }
    drop(command_line);
    startup.request_stop(Instant::now());
    assert_stopped_unchanged(&seeded, startup).await;
}

/// A connection through the start's intake from a peer of `uid`. Its hello
/// waits in the stream before the peer is judged, so that an admitted peer is
/// welcomed and a refused one can see nothing but the close.
async fn dial_as(startup: &Startup, config: &ServerConfig, uid: u32) -> BufReader<DuplexStream> {
    let (mut client, daemon) = tokio::io::duplex(4096);
    send_hello(&mut client, joined_hello(config)).await;
    intake_of(startup).admit(
        daemon,
        Peer {
            uid: Some(uid),
            pid: None,
        },
    );
    BufReader::new(client)
}

#[tokio::test]
async fn a_peer_of_another_uid_is_closed_before_any_byte() {
    let seeded = seeded().await;
    let (startup, _) = start_off(&seeded.fixture, Arc::new(StopControl::new())).await;
    let config = seeded.fixture.config();
    let mut admitted = dial_as(&startup, &config, config.euid).await;
    ready(&mut admitted).await;

    let mut foreign = dial_as(&startup, &config, config.euid.wrapping_add(1)).await;

    assert_eq!(rest(&mut foreign).await, Vec::<u8>::new());
    drop((admitted, foreign));
    startup.request_stop(Instant::now());
    assert_stopped_unchanged(&seeded, startup).await;
}

#[tokio::test]
async fn reopened_rows_are_as_seeded_and_the_comparison_can_fail() {
    let seeded = seeded().await;
    let (startup, _) = start_off(&seeded.fixture, Arc::new(StopControl::new())).await;
    let mut client = session(&seeded.fixture).await;
    assert_reads_answer(&mut client, 1).await;
    drop(client);
    startup.request_stop(Instant::now());
    assert_stopped_unchanged(&seeded, startup).await;

    // Each written row, with nothing dispatched, has to show in the comparison.
    database(&seeded.fixture, |db| {
        let changed = db
            .execute(
                "UPDATE tasks SET status = 'in_progress'
                 WHERE project_id = 'invented-other-project' AND id = 'tsk_s0_1'",
                [],
            )
            .expect("change one invented task");
        assert_eq!(changed, 1);
    });
    let after_task = rows(&seeded.fixture);
    assert_ne!(after_task.tasks, seeded.rows.tasks);
    database(&seeded.fixture, |db| {
        db.execute(
            "INSERT INTO intents (project_id, id, kind, payload, created_at)
             VALUES ('invented-other-project', 1, 'invented', '{}', 0)",
            [],
        )
        .expect("add one invented intent");
    });
    assert_eq!(rows(&seeded.fixture).intents, seeded.rows.intents + 1);
}
