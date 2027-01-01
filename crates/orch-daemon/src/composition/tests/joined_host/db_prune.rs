//! `db.prune` over a framed session of the dormant composer: what a preview
//! counts, what a prune removes, who is refused, and what a Stop does to a
//! prune in flight. Every case starts an invented project with dispatch saved
//! off and no agent, and no case asks for work. Selected on hosted Linux only.

use super::*;
use orch_core::store::events::SequencedEvent;
use orch_core::store::finish::{RunFinish, RunOutcome, RunResult, TotalsDelta};
use orch_core::store::leases::ClaimedRunOutcome;
use orch_core::store::{Lane, StorageExt};
use orch_domain::{Run, RunEvent, RunEventType, RunStatus};
use orch_engine::maintenance::prune::PERIOD_MS;
use orch_infra::sqlite::DueJob;

/// A second project in the same database. No start serves it.
const OTHER: &str = "invented-other-project";
/// A finish older than every configured retention age, in the millisecond
/// form that a stored task requires.
const OLD: &str = "2020-01-01T00:00:00.000Z";
/// A finish that no retention age has reached.
const KEPT: &str = "2999-01-01T00:00:00Z";
/// The time of every seeded claim and finish: that of [`OLD`].
const SEEDED_AT: i64 = 1_577_836_800_000;

/// One finished run of the served project.
struct SeedRun {
    id: String,
    events: u64,
    finished_at: &'static str,
}

fn seed(id: &str, events: u64, finished_at: &'static str) -> SeedRun {
    SeedRun {
        id: id.into(),
        events,
        finished_at,
    }
}

/// The durable rows a prune must remove or keep, over every project.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Rows {
    /// `project|run|seq|at|type|payload`.
    events: Vec<String>,
    /// Every column of a run but the two that a prune writes.
    runs: Vec<String>,
    /// `project|run|count|stamped` of each run that has a prune count.
    stamps: Vec<String>,
    tasks: Vec<String>,
    results: Vec<String>,
    leases: Vec<String>,
    retries: Vec<String>,
    intents: Vec<String>,
}

struct Seeded {
    fixture: Fixture,
    launched: PathBuf,
    served: String,
    rows: Rows,
}

/// One finished run with its events and result, and its task, which is done.
async fn seed_run(storage: &SqliteStorage, project: &str, seeded: &SeedRun) {
    let owner = Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "local_owner".into(),
        },
    };
    let SeedRun {
        id,
        events,
        finished_at,
    } = seeded;
    let run: Run = serde_json::from_value(json!({
        "id": id, "task_id": format!("tsk_{id}"), "agent_id": format!("agt_{id}"),
        "attempt": 1, "status": "preparing", "started_at": OLD,
        "workspace_path": "/synthetic", "prompt": "synthetic"
    }))
    .expect("the invented row is a run");
    let batch: Vec<SequencedEvent> = (1..=*events)
        .map(|seq| SequencedEvent {
            seq,
            event: RunEvent {
                timestamp: OLD.into(),
                event_type: RunEventType::AgentOutput,
                data: json!({"synthetic": seq}),
            },
        })
        .collect();
    let (run_id, finished_at) = (id.clone(), *finished_at);
    storage
        .transaction(owner.clone(), Lane::Claims, move |unit| {
            let ClaimedRunOutcome::Granted { lease, .. } =
                unit.allocate_claimed_run(run, SEEDED_AT)?
            else {
                panic!("a fresh invented run is granted");
            };
            unit.append_events(&run_id, &lease.lineage, lease.epoch, &batch)?;
            unit.finish_run(
                &RunFinish {
                    run: lease.run,
                    lineage: lease.lineage,
                    epoch: lease.epoch,
                    outcome: RunOutcome {
                        status: RunStatus::Succeeded,
                        finished_at: finished_at.into(),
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
                SEEDED_AT,
            )?;
            Ok(())
        })
        .await
        .expect("store the finished invented run");
    let task = serde_json::from_value(json!({
        "id": format!("tsk_{id}"),
        "title": "Invented task",
        "description": "",
        "status": "done",
        "priority": 2,
        "created_at": OLD,
        "updated_at": OLD,
        "attempts": 1,
        "max_attempts": 3
    }))
    .expect("the invented row is a task");
    storage
        .transaction(owner, Lane::Entities, move |unit| {
            unit.create(Entity::Task(Box::new(task)))
        })
        .await
        .expect("store the invented task");
}

/// Each row of `sql` as `column=value` pairs, without the columns in `skipped`.
fn every_column(db: &ConnectionHandle<'_>, sql: &str, skipped: &[&str]) -> Vec<String> {
    let mut statement = db.prepare(sql).expect("prepare the invented read");
    let names: Vec<String> = statement.column_names().map(str::to_owned).collect();
    let mut rows: Vec<String> = statement
        .query_map([], |row| {
            let mut line = String::new();
            for (index, name) in names.iter().enumerate() {
                if !skipped.contains(&name.as_str()) {
                    line.push_str(&format!("{name}={:?};", row.get_ref(index)?));
                }
            }
            Ok(line)
        })
        .expect("read the invented rows")
        .map(|row| row.expect("an invented row"))
        .collect();
    rows.sort();
    rows
}

fn one_column(db: &ConnectionHandle<'_>, sql: &str) -> Vec<String> {
    let mut statement = db.prepare(sql).expect("prepare the invented read");
    let mut rows: Vec<String> = statement
        .query_map([], |row| row.get(0))
        .expect("read the invented rows")
        .map(|row| row.expect("an invented row"))
        .collect();
    rows.sort();
    rows
}

fn rows(fixture: &Fixture) -> Rows {
    database(fixture, |db| Rows {
        events: one_column(
            db,
            "SELECT project_id || '|' || run_id || '|' || seq || '|' || at || '|' ||
                    type || '|' || payload FROM run_events",
        ),
        runs: every_column(
            db,
            "SELECT * FROM runs",
            &["events_pruned_count", "events_pruned_at"],
        ),
        stamps: one_column(
            db,
            "SELECT project_id || '|' || id || '|' || events_pruned_count || '|' ||
                    (events_pruned_at IS NOT NULL)
               FROM runs WHERE events_pruned_count IS NOT NULL",
        ),
        tasks: every_column(db, "SELECT * FROM tasks", &[]),
        results: every_column(db, "SELECT * FROM results", &[]),
        leases: every_column(db, "SELECT * FROM leases", &[]),
        retries: every_column(db, "SELECT * FROM retry_queue", &[]),
        intents: every_column(db, "SELECT * FROM intents", &[]),
    })
}

/// `runs` in the project the composer will serve, and in [`OTHER`] one old run
/// of three events under the id `r00`, which every case also gives the served
/// project.
async fn seeded(runs: &[SeedRun]) -> Seeded {
    let fixture = Fixture::new();
    let launched = fixture.mark_launches();
    let owner = wire_owner(&fixture, fixture.config().euid);
    let served = owner.project.clone();
    let data = DataDir::acquire(&fixture.data, &fixture.holder).expect("the directory is free");
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default())
        .expect("open invented storage");
    for run in runs {
        seed_run(&storage, &served, run).await;
    }
    seed_run(&storage, OTHER, &seed("r00", 3, OLD)).await;
    // Leave the old events eligible for db.prune, with the next scheduled
    // pass half a period away so it cannot take the command's work.
    storage
        .due_times(owner)
        .expect("open the served project's maintenance schedule")
        .save(
            DueJob::PruneEvents,
            SystemClock
                .now_ms()
                .saturating_add_unsigned(PERIOD_MS.get() / 2),
        )
        .await
        .expect("save the next scheduled event prune before startup");
    storage.close().await.expect("close the seeding storage");
    drop(storage);
    let rows = rows(&fixture);
    let events: u64 = runs.iter().map(|run| run.events).sum::<u64>() + 3;
    assert_eq!(rows.events.len() as u64, events);
    assert_eq!(rows.results.len(), runs.len() + 1);
    assert_eq!(rows.tasks.len(), runs.len() + 1);
    assert!(rows.stamps.is_empty() && rows.leases.is_empty() && rows.intents.is_empty());
    Seeded {
        fixture,
        launched,
        served,
        rows,
    }
}

/// An old run of two events, which alone is due, and a kept run of four.
async fn one_due() -> Seeded {
    seeded(&[seed("r00", 2, OLD), seed("r01", 4, KEPT)]).await
}

/// `before` with the served run `r00`, of two events, pruned and nothing else
/// different.
fn with_first_run_pruned(before: &Rows, served: &str) -> Rows {
    let mut expected = before.clone();
    let prefix = format!("{served}|r00|");
    expected.events.retain(|row| !row.starts_with(&prefix));
    assert_eq!(before.events.len() - expected.events.len(), 2);
    expected.stamps = vec![format!("{served}|r00|2|1")];
    expected
}

/// What must hold once a case's Stop has been admitted: it ends inside the
/// proof bound, frees the directory, leaves the rows as `expected`, the saved
/// switch off and no launch.
async fn assert_stopped_with(seeded: &Seeded, mut startup: Startup, expected: &Rows) {
    assert_clean(within(startup.wait_stopped()).await);
    seeded.fixture.released().await;
    assert_eq!(&rows(&seeded.fixture), expected);
    assert_eq!(saved_row(&seeded.fixture).as_deref(), Some("off:1"));
    assert!(
        !seeded
            .launched
            .try_exists()
            .expect("read the launch marker")
    );
}

async fn start_off(
    fixture: &Fixture,
    control: Arc<StopControl>,
) -> (Startup, Arc<OperationBoundary>) {
    start(fixture, control, Some(false), fixture.config().euid).await
}

fn preview() -> Value {
    json!({"dry_run": true})
}

fn apply() -> Value {
    json!({"dry_run": false})
}

/// The counts of the one due run of [`one_due`].
fn one_due_run() -> Value {
    json!({"runs": 1, "events": 2, "explanations": []})
}

#[tokio::test]
async fn a_preview_counts_the_due_served_run_and_changes_nothing() {
    let seeded = one_due().await;
    let (startup, boundary) = start_off(&seeded.fixture, Arc::new(StopControl::new())).await;
    let mut client = session(&seeded.fixture).await;
    let ordinal = boundary.current_commit_seq();

    let reply = ask(&mut client, 1, "db.prune", preview()).await;

    assert_eq!(reply["ok"], one_due_run(), "{reply}");
    assert_eq!(reply["commit_seq"], ordinal, "{reply}");
    drop(client);
    startup.request_stop(Instant::now());
    assert_stopped_with(&seeded, startup, &seeded.rows).await;
}

#[tokio::test]
async fn a_prune_removes_only_the_due_served_events_and_keeps_every_result() {
    let seeded = one_due().await;
    let (startup, _) = start_off(&seeded.fixture, Arc::new(StopControl::new())).await;
    let mut client = session(&seeded.fixture).await;

    let reply = ask(&mut client, 1, "db.prune", apply()).await;

    assert_eq!(reply["ok"], one_due_run(), "{reply}");
    drop(client);
    startup.request_stop(Instant::now());
    let expected = with_first_run_pruned(&seeded.rows, &seeded.served);
    assert_stopped_with(&seeded, startup, &expected).await;
}

#[tokio::test]
async fn a_read_only_session_is_not_permitted_to_prune() {
    let seeded = one_due().await;
    let (startup, _) = start_off(&seeded.fixture, Arc::new(StopControl::new())).await;
    let config = seeded.fixture.config();
    let caller = WireCaller {
        kind: CallerKind::Cli,
        agent_id: None,
        pid: None,
    };
    let mut hello = Hello::session(
        root(&config),
        config.project_id,
        &caller,
        SessionMode::ReadOnly,
    );
    hello.protocol = orch_proto::v3::PROTOCOL;
    let mut read_only = connect(&seeded.fixture, Some(hello)).await;
    ready(&mut read_only).await;
    let status = ask(&mut read_only, 1, "db.status", json!({})).await;
    assert!(status["ok"].is_object(), "{status}");

    let reply = ask(&mut read_only, 2, "db.prune", apply()).await;

    assert_eq!(reply["err"]["code"], "not_permitted", "{reply}");
    assert_eq!(reply["err"]["execution"], "not_executed", "{reply}");
    // The due run is still there for a session that may prune it.
    let mut writing = session(&seeded.fixture).await;
    let due = ask(&mut writing, 3, "db.prune", preview()).await;
    assert_eq!(due["ok"], one_due_run(), "{due}");
    drop((read_only, writing));
    startup.request_stop(Instant::now());
    assert_stopped_with(&seeded, startup, &seeded.rows).await;
}

/// How many events the served run `r00` holds, as `db.query` on `client` says.
async fn first_run_events(client: &mut Client, id: u64) -> String {
    let statement = "SELECT count(*) FROM diag_run_events
                      WHERE run_id = 'r00' AND project_id <> 'invented-other-project'";
    let reply = ask(client, id, "db.query", json!({"statement": statement})).await;
    reply["ok"]["rows"][0][0]["value"]
        .as_str()
        .unwrap_or_else(|| panic!("a count: {reply}"))
        .to_owned()
}

#[tokio::test]
async fn a_stop_during_a_committed_prune_answers_unknown_and_waits_for_its_receipt() {
    // A pass selects 64 runs at a time, so the second due run, the 65th, is
    // left for a batch that only an uninterrupted pass hands over.
    let mut runs = vec![seed("r00", 2, OLD)];
    runs.extend((1..64).map(|number| seed(&format!("r{number:02}"), 1, KEPT)));
    runs.push(seed("r64", 5, OLD));
    let seeded = seeded(&runs).await;
    let control = Arc::new(StopControl::new());
    let (armed, hold) = oneshot::channel();
    let (mut startup, _) = start_with(
        &seeded.fixture,
        Arc::clone(&control),
        Some(false),
        seeded.fixture.config().euid,
        move |owner, _, caller| {
            Box::pin(async move {
                let project = caller.project.clone();
                let held = owner
                    .publish_sources(caller, move |storage, _, _| {
                        storage.hold_next_event_prune_receipt(&project)
                    })
                    .await
                    .expect("arm the receipt hold");
                assert!(armed.send(held).is_ok(), "the case waits for the hold");
            })
        },
    )
    .await;
    let (submitted, release) = within(hold).await.expect("the receipt hold is armed");
    let mut client = session(&seeded.fixture).await;
    let mut observer = session(&seeded.fixture).await;
    assert_eq!(first_run_events(&mut observer, 1).await, "2");

    send_request(&mut client, 1, "db.prune", apply()).await;
    within(submitted)
        .await
        .expect("the first batch is handed to the writer");
    // The writer commits while the receipt of the batch is still held.
    within(async {
        for id in 2.. {
            if first_run_events(&mut observer, id).await == "0" {
                break;
            }
            sleep(POLL).await;
        }
    })
    .await;
    drop(observer);
    startup.request_stop(Instant::now());
    let reply = frame(&mut client, 1).await;
    drop(client);
    // These parts of the native stop do not need the prune, so they end while
    // the receipt is held. Maintenance, which drains the prune, does not.
    let independent = [
        Line::Seats,
        Line::Runs,
        Line::Finishes,
        Line::Disposals,
        Line::SaveInFlight,
        Line::Collectors,
    ];
    within(async {
        while independent
            .into_iter()
            .any(|line| control.ledger.line_is_open(line))
        {
            sleep(POLL).await;
        }
    })
    .await;

    assert_eq!(reply["err"]["code"], "general", "{reply}");
    assert_eq!(
        reply["err"]["message"], "event prune interrupted",
        "{reply}"
    );
    assert_eq!(reply["err"]["execution"], "unknown", "{reply}");
    assert!(
        control.ledger.line_is_open(Line::Maintenance),
        "the Stop still waits for the prune"
    );
    seeded.fixture.assert_held();
    pending(startup.wait_stopped()).await;

    release.send(()).expect("the held receipt is still waiting");

    let expected = with_first_run_pruned(&seeded.rows, &seeded.served);
    assert_stopped_with(&seeded, startup, &expected).await;
}

#[tokio::test]
async fn a_preview_after_stop_admission_is_refused_unexecuted() {
    let seeded = one_due().await;
    let control = Arc::new(StopControl::new());
    let (draining, allow_drain) = arm(&control.hooks.before_session_drain);
    let (startup, _) = start_off(&seeded.fixture, control).await;
    let mut client = session(&seeded.fixture).await;
    let before = ask(&mut client, 1, "db.prune", preview()).await;
    assert_eq!(before["ok"], one_due_run(), "{before}");

    startup.request_stop(Instant::now());
    // The session is not draining yet, so its frames still reach the runtime.
    within(draining)
        .await
        .expect("Stop is admitted before the session drain");
    let reply = ask(&mut client, 2, "db.prune", preview()).await;

    assert_eq!(reply["err"]["code"], "shutting_down", "{reply}");
    assert_eq!(reply["err"]["message"], "daemon is stopping", "{reply}");
    assert_eq!(reply["err"]["execution"], "not_executed", "{reply}");
    drop(client);
    allow_drain.send(()).expect("allow the driver to drain");
    assert_stopped_with(&seeded, startup, &seeded.rows).await;
}
