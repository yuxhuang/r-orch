//! `run.list`, `run.get`, `run.history` and `run.timings` while the joined owner
//! runs. The runs and their events are invented and written through storage, and
//! their leases are released again before the owner starts.

use orch_core::clock::{Clock, epoch_ms_from_iso};
use orch_core::store::events::SequencedEvent;
use orch_core::store::leases::{ClaimOutcome, NewLease};
use orch_domain::{Run, RunEvent, RunEventType};
use orch_infra::clock::SystemClock;
use orch_proto::v3::page::invalid_cursor_error;

use super::{
    Caller, Cell, Cursor, Entity, EntityKind, ErrorCode, Lane, Lease, NOW, Paths, RequestFrame3,
    SqliteStorage, Storage, StorageExt, Value, answer, assert_refused, cli, fixture, frame,
    iso_from_epoch_ms, json, open_storage, owner, record, result, served_facts, start,
    stop_and_reopen, task, task_row, time, within, work_state, worker,
};

/// The run task the matrix fixtures' task principal leases.
const TASK: &str = "tsk_1";

/// The time `second` seconds after the served instant.
fn at(second: i64) -> String {
    iso_from_epoch_ms(NOW + second * 1_000)
}

struct Seed {
    id: &'static str,
    task: &'static str,
    agent: &'static str,
    attempt: u32,
    status: &'static str,
    started: i64,
    finished: Option<i64>,
}

/// In attempt order for `tsk_1`: `run_b`, `run_a`. In start order, newest first:
/// `run_c`, `run_a`, `run_b`. Only `run_c` has no finish time.
const SEEDS: [Seed; 3] = [
    Seed {
        id: "run_a",
        task: TASK,
        agent: "agt_1",
        attempt: 1,
        status: "succeeded",
        started: -20,
        finished: Some(-15),
    },
    Seed {
        id: "run_b",
        task: TASK,
        agent: "agt_2",
        attempt: 2,
        status: "failed",
        started: -30,
        finished: Some(-25),
    },
    Seed {
        id: "run_c",
        task: "tsk_2",
        agent: "agt_1",
        attempt: 1,
        status: "cancelled",
        started: -10,
        finished: None,
    },
];

fn row(seed: &Seed, prompt: &str) -> Run {
    serde_json::from_value(json!({
        "id": seed.id, "task_id": seed.task, "agent_id": seed.agent,
        "attempt": seed.attempt, "status": seed.status, "started_at": at(seed.started),
        "finished_at": seed.finished.map(at), "workspace_path": "invented-workspace",
        "prompt": prompt,
    }))
    .expect("the literal fixture row is a valid run")
}

fn event(seq: u64, second: i64, text: &str) -> SequencedEvent {
    SequencedEvent {
        seq,
        event: RunEvent {
            timestamp: at(second),
            event_type: RunEventType::AgentOutput,
            data: json!(text),
        },
    }
}

/// Store a run and its events under a lease which is released again, so that the
/// owner which starts next has nothing to recover.
async fn add_run(storage: &SqliteStorage, caller: Caller, run: Run, events: Vec<SequencedEvent>) {
    storage
        .transaction(caller, Lane::Claims, move |unit| {
            let new = NewLease {
                task: run.task_id.clone(),
                agent: run.agent_id.clone(),
                run: run.id.clone(),
            };
            unit.create(Entity::Run(Box::new(run)))?;
            let ClaimOutcome::Granted(lease) = unit.claim_lease(&new, NOW)? else {
                panic!("an invented run did not receive a lease");
            };
            unit.append_events(&new.run, &lease.lineage, lease.epoch, &events)?;
            unit.release_lease(&new.task, &lease.lineage, lease.epoch)?;
            Ok(())
        })
        .await
        .expect("the invented run and its events are stored");
}

/// The served project's two tasks and three runs, and a second project's run
/// under the same id.
async fn seed_runs(data: &std::path::Path, project: &str) {
    let storage = open_storage(data);
    storage
        .transaction(owner(project), Lane::Entities, |unit| {
            unit.create(Entity::Task(Box::new(task_row(TASK, "First", "todo"))))?;
            let mut finished = task_row("tsk_2", "Finished", "done");
            finished.updated_at = at(-4);
            unit.create(Entity::Task(Box::new(finished)))
        })
        .await
        .expect("the invented tasks are stored");
    for seed in &SEEDS {
        let events = match seed.id {
            "run_a" => vec![event(1, -19, "a first"), event(2, -16, "a last")],
            "run_b" => vec![event(1, -29, "b only")],
            _ => vec![event(1, -9, "cancelled, not in history")],
        };
        add_run(
            &storage,
            owner(project),
            row(seed, "Invented prompt"),
            events,
        )
        .await;
    }
    add_run(
        &storage,
        owner("synthetic-other"),
        row(&SEEDS[0], "Another project's prompt"),
        vec![event(1, -19, "foreign")],
    )
    .await;
    storage.close().await.expect("the seeding storage closes");
}

fn expected(id: &str) -> Value {
    let seed = SEEDS
        .iter()
        .find(|seed| seed.id == id)
        .expect("a seeded run id");
    let mut value = json!(row(seed, "Invented prompt"));
    value["revision"] = json!(1);
    value
}

fn list(mut args: Value, cursor: Option<&Cursor>) -> RequestFrame3 {
    args["limit"] = json!(1);
    args["with_count"] = json!(true);
    if let Some(cursor) = cursor {
        args["cursor"] = json!(cursor.as_str());
    }
    frame("run.list", args)
}

fn held_lease() -> Lease {
    Lease {
        task: TASK.into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: NOW + 100_000,
    }
}

fn history_entry(run: &str, agent: &str, second: i64, data: &str) -> Value {
    json!({
        "timestamp": at(second), "run_id": run, "agent_id": agent, "task_id": TASK,
        "event_type": "agent_output", "data": data,
    })
}

async fn exercise_run_reads() {
    let fixture = fixture().await;
    let project = fixture.served.key.as_str();
    let caller = owner(project);
    seed_runs(&fixture.data, project).await;
    // A file-only run catches a fallback on a row SQLite does not hold.
    let decoy = Paths::new(fixture.root.path())
        .run_path("run_file_only")
        .expect("a valid run path");
    std::fs::create_dir_all(decoy.parent().expect("a run file has a directory"))
        .expect("the run directory is created");
    let mut file_only = row(&SEEDS[0], "File-only run");
    file_only.id = "run_file_only".into();
    let decoy_bytes = serde_json::to_vec(&file_only).expect("the decoy run serializes");
    std::fs::write(&decoy, &decoy_bytes).expect("the decoy run is written");

    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let connection = cli();
    let held = held_lease();
    let owner_record = record(&connection, caller.clone(), None);
    let mut task_caller = task();
    task_caller.project = project.into();
    let task_record = record(&connection, task_caller, Some(held.clone()));
    let asked = Cell::new(0);

    for (authenticated, lease) in [(&owner_record, None), (&task_record, Some(&held))] {
        let read = async |request: RequestFrame3, now_ms: i64| {
            result(
                answer(
                    &served_facts(project, lease, now_ms),
                    &connection,
                    Some(authenticated),
                    &request,
                    &asked,
                    |caller, work| runtime.read(caller, work),
                )
                .await,
            )
        };

        assert_eq!(
            read(frame("run.get", json!({"id": "run_a"})), NOW).await,
            expected("run_a"),
            "never the other project's run of the same id"
        );
        for id in ["run_absent", "run_file_only"] {
            assert_eq!(
                read(frame("run.get", json!({"id": id})), NOW).await,
                Value::Null
            );
        }

        // Newest start first, attempt order for one task, and ascending id.
        for (args, order) in [
            (json!({}), &["run_c", "run_a", "run_b"][..]),
            (json!({"sort": "id"}), &["run_a", "run_b", "run_c"]),
            (json!({"task_id": TASK}), &["run_b", "run_a"]),
            (json!({"agent_id": "agt_1"}), &["run_c", "run_a"]),
        ] {
            let mut cursor = None;
            for (index, id) in order.iter().enumerate() {
                let page = read(list(args.clone(), cursor.as_ref()), NOW).await;
                assert_eq!(page["total"], order.len(), "{args}");
                assert_eq!(page["items"], json!([expected(id)]), "{args}");
                cursor = page
                    .get("next_cursor")
                    .and_then(Value::as_str)
                    .map(|text| Cursor::new(text).expect("the served cursor is in bounds"));
                assert_eq!(cursor.is_some(), index + 1 < order.len(), "{args}");
            }
        }

        // `run_b` finished 25 s before the served instant and is outside the
        // window. A later page keeps that instant, so `run_a` stays inside it.
        let since = json!({"since_ms": 20_000});
        let first = read(list(since.clone(), None), NOW).await;
        assert_eq!(first["total"], 2);
        assert_eq!(first["items"], json!([expected("run_c")]));
        let cursor = Cursor::new(first["next_cursor"].as_str().expect("a second run remains"))
            .expect("the served cursor is in bounds");
        assert_eq!(time::open(&cursor).expect("a timed cursor").0, NOW);
        let last = read(list(since, Some(&cursor)), NOW + 60_000).await;
        assert_eq!(last["total"], 2);
        assert_eq!(last["items"], json!([expected("run_a")]));
        assert!(last["next_cursor"].is_null());

        // Only succeeded and failed runs, their events in time order.
        assert_eq!(
            read(frame("run.history", json!({})), NOW).await,
            json!({"batches": [[
                history_entry("run_b", "agt_2", -29, "b only"),
                history_entry("run_a", "agt_1", -19, "a first"),
                history_entry("run_a", "agt_1", -16, "a last"),
            ]]})
        );

        let before = SystemClock::new().now_ms();
        let timings = read(frame("run.timings", json!({})), NOW).await;
        let after = SystemClock::new().now_ms();
        let sampled = timings["sampled_at_ms"].as_i64().expect("a sample");
        assert!(
            (before..=after).contains(&sampled),
            "the clock is read during the read, not at admission: {before} {sampled} {after}"
        );
        let started = |second: i64| epoch_ms_from_iso(&at(second)).expect("a fixture time");
        // `tsk_1` is open, so it runs to the sample from its earliest run.
        assert_eq!(
            timings["tasks"][TASK],
            json!({"started_at_ms": started(-30), "elapsed_ms": sampled - started(-30)})
        );
        assert_eq!(
            timings["tasks"]["tsk_2"],
            json!({"started_at_ms": started(-10), "elapsed_ms": 6_000})
        );
        assert_eq!(timings["goals"], json!({}));
    }
    // For each principal: 3 point reads, 10 list pages, 2 timed pages, the
    // history and the timings.
    assert_eq!(asked.get(), 34, "each admitted read asks for one snapshot");
    assert_eq!(
        std::fs::read(&decoy).expect("the decoy is still there"),
        decoy_bytes
    );
    stop_and_reopen(runtime, &fixture.data).await;

    let (mut tasks, runs, leases, saved) = work_state(&fixture.data, &caller).await;
    tasks.sort();
    let mut seeded = [TASK, "tsk_2", super::SEEDED_TASK].map(|id| (id.to_owned(), 1));
    seeded.sort();
    assert_eq!(tasks, seeded);
    assert_eq!((runs, leases, saved), (3, 0, Some(false)));
    let storage = open_storage(&fixture.data);
    let view = storage
        .read(caller)
        .await
        .expect("the released project is readable");
    for seed in &SEEDS {
        let stored = view
            .get(EntityKind::Run, seed.id)
            .await
            .expect("the stored run is readable")
            .expect("reads leave the run in storage");
        assert_eq!(stored.revision.get(), 1);
        assert_eq!(
            stored.entity,
            Entity::Run(Box::new(row(seed, "Invented prompt")))
        );
    }
    assert!(
        view.read_pending_intents(0, 16)
            .await
            .expect("the intents are listed")
            .is_empty()
    );
    drop(view);
    storage.close().await.expect("inspection finishes");
}

#[test]
fn a_running_joined_owner_answers_run_reads_from_its_own_rows() {
    within(exercise_run_reads);
}

async fn exercise_run_refusals() {
    let fixture = fixture().await;
    let project = fixture.served.key.as_str();
    seed_runs(&fixture.data, project).await;
    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let connection = cli();
    let held = held_lease();
    let newer = Lease {
        epoch: 2,
        ..held.clone()
    };
    let in_project = |caller: Caller| Caller {
        project: project.into(),
        ..caller
    };
    let owner_record = record(&connection, owner(project), None);
    let worker_record = record(&connection, in_project(worker()), None);
    let foreign_record = record(&connection, owner("synthetic-other"), None);
    let bound_task = record(&connection, in_project(task()), Some(held.clone()));
    let asked = Cell::new(0);
    let requests = [
        list(json!({}), None),
        frame("run.get", json!({"id": "run_a"})),
        frame("run.history", json!({})),
        frame("run.timings", json!({})),
    ];

    for request in &requests {
        for (what, lease, authenticated) in [
            ("a worker", None, Some(&worker_record)),
            ("another project's owner", None, Some(&foreign_record)),
            ("an older epoch", Some(&newer), Some(&bound_task)),
            ("a lost lease", None, Some(&bound_task)),
            ("no record", None, None),
        ] {
            let reply = answer(
                &served_facts(project, lease, NOW),
                &connection,
                authenticated,
                request,
                &asked,
                |caller, work| runtime.read(caller, work),
            )
            .await;
            assert_refused(reply, ErrorCode::NotPermitted, what);
        }
    }
    let malformed = Cursor::new("not-sealed").expect("the literal cursor is in bounds");
    let reply = answer(
        &served_facts(project, None, NOW),
        &connection,
        Some(&owner_record),
        &list(json!({"since_ms": 1}), Some(&malformed)),
        &asked,
        |caller, work| runtime.read(caller, work),
    )
    .await;
    assert_eq!(
        reply.expect_err("a malformed cursor"),
        invalid_cursor_error()
    );
    assert_eq!(asked.get(), 0, "a refused call asks for no snapshot");

    // A cursor of one filter does not continue another.
    let first = result(
        answer(
            &served_facts(project, None, NOW),
            &connection,
            Some(&owner_record),
            &list(json!({"agent_id": "agt_1"}), None),
            &asked,
            |caller, work| runtime.read(caller, work),
        )
        .await,
    );
    let cursor = Cursor::new(first["next_cursor"].as_str().expect("more runs remain"))
        .expect("the served cursor is in bounds");
    let reply = answer(
        &served_facts(project, None, NOW),
        &connection,
        Some(&owner_record),
        &list(json!({"agent_id": "agt_2"}), Some(&cursor)),
        &asked,
        |caller, work| runtime.read(caller, work),
    )
    .await;
    assert_eq!(reply.expect_err("a changed filter"), invalid_cursor_error());

    let stranger = Caller {
        principal: orch_core::store::Principal::Owner {
            identity: "another-owner".into(),
        },
        project: project.into(),
    };
    for request in &requests {
        let reply = answer(
            &served_facts(project, None, NOW),
            &connection,
            Some(&owner_record),
            request,
            &asked,
            |_, work| runtime.read(stranger.clone(), work),
        )
        .await;
        assert_refused(reply, ErrorCode::NotPermitted, "another caller's snapshot");
    }

    assert!(runtime.shutdown().await.workspace_outstanding.is_empty());
    for request in &requests {
        let reply = answer(
            &served_facts(project, None, NOW),
            &connection,
            Some(&owner_record),
            request,
            &asked,
            |caller, work| runtime.read(caller, work),
        )
        .await;
        assert_refused(reply, ErrorCode::ShuttingDown, request.req.name());
    }
    stop_and_reopen(runtime, &fixture.data).await;
}

#[test]
fn a_running_joined_owner_is_not_asked_for_a_refused_run_read() {
    within(exercise_run_refusals);
}
