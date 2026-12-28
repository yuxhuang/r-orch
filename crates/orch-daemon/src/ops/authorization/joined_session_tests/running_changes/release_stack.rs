//! T24 5.4: the stack that joined changes need on an ordinary runtime worker.
//!
//! Every test is ignored, so no ordinary run or CI pass executes one. Each
//! builds the runtime as the daemon does, with no stack size of its own, and
//! runs one change in a task spawned onto it. The standard default for those
//! threads is 2 MiB and `RUST_MIN_STACK` lowers it, so the smallest value at
//! which a test passes is the stack the run needed. Run one exact test per
//! process, in a release build, with
//! `GLIBC_TUNABLES=glibc.pthread.stack_cache_size=0`: otherwise glibc may hand
//! a later thread a larger cached stack than it asked for.
//!
//! An overflow aborts the process and names the thread. The lines printed
//! around the change say which phase it was in. The result covers every thread
//! of default size in the process, blocking threads included.

#![allow(
    clippy::print_stderr,
    reason = "an overflow aborts the process, so these lines are the record of where it was"
)]

use std::future::Future;
use std::sync::Arc;

use orch_core::store::leases::{ClaimOutcome, NewLease};
use orch_core::store::{Entity, EntityKind, Lane, Storage, StorageExt, UnitOfWork};
use orch_engine::disk_floor::FilesystemSpace;
use orch_infra::ids::NanoIdGenerator;
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::ops::Request;
use orch_proto::v3::attention::AttentionAckFrame;
use orch_proto::v3::request::RequestFrame3;
use serde_json::{Value, json};

use super::super::BOUND;
use super::teams::{self, Fixture, agent_row, team_row};
use super::{
    NOW, ServedProject, assert_no_intents, open_storage, owner, session, start, stop_and_reopen,
};
use crate::ops::authorization::attention::AttentionBinding;
use crate::ops::authorization::joined_changes::AdmittedChange;
use crate::ops::authorization::joined_changes::staging::{StagingChanges, StagingReply};
use crate::ops::authorization::session::{Authenticated, Served};
use crate::ops::protocol3::Executed;

/// What the standard library gives a thread that asks for no size.
const DEFAULT_STACK: usize = 2 * 1024 * 1024;
/// The thread that plays the daemon's main thread. It builds the fixture and
/// waits, and no measured code runs on it.
const DRIVER_STACK: usize = 8 * 1024 * 1024;
const WORKER_NAME: &str = "tokio-rt-worker";
const CONTROL_FRAME: usize = 16 * 1024;
const CONTROL_FRAMES: usize = 64;

/// Builds with `setup` and ends with `finish` on the driver. Only the future
/// that `change` returns is spawned, so a worker polls it.
fn on_default_worker<State, Setup, Change, Done, Finish>(
    label: &'static str,
    setup: impl FnOnce() -> Setup + Send + 'static,
    change: impl FnOnce(State) -> Change + Send + 'static,
    finish: impl FnOnce(Done) -> Finish + Send + 'static,
) where
    Setup: Future<Output = State>,
    Change: Future<Output = Done> + Send + 'static,
    Done: Send + 'static,
    Finish: Future<Output = ()>,
{
    let configured = std::env::var("RUST_MIN_STACK").ok().map(|value| {
        value
            .parse::<usize>()
            .expect("RUST_MIN_STACK is a number of bytes")
    });
    let stack = configured.unwrap_or(DEFAULT_STACK);
    assert!(
        stack <= DEFAULT_STACK,
        "a proof never runs on an enlarged stack"
    );
    let tunables = std::env::var("GLIBC_TUNABLES").unwrap_or_default();
    eprintln!(
        "stack-proof {label}: requested_bytes={stack} lowered={} debug_assertions={} \
         stack_cache_off={}",
        configured.is_some(),
        cfg!(debug_assertions),
        tunables.contains("glibc.pthread.stack_cache_size=0"),
    );

    let driver = std::thread::Builder::new()
        .name("stack-proof-driver".into())
        .stack_size(DRIVER_STACK)
        .spawn(move || {
            // The daemon's own constructor.
            let runtime = tokio::runtime::Runtime::new().expect("the default runtime builds");
            eprintln!("stack-proof {label}: setup start");
            let state = runtime.block_on(async {
                tokio::time::timeout(BOUND, setup())
                    .await
                    .expect("the fixture is built within the bound")
            });
            let change = change(state);
            eprintln!("stack-proof {label}: change start");
            let done = runtime.block_on(async {
                let task = tokio::spawn(async move {
                    let worker = std::thread::current().name().map(str::to_owned);
                    (worker, change.await)
                });
                let (worker, done) = tokio::time::timeout(BOUND, task)
                    .await
                    .expect("the change settles within the bound")
                    .expect("the change task does not panic");
                assert_eq!(worker.as_deref(), Some(WORKER_NAME));
                done
            });
            eprintln!("stack-proof {label}: change done on {WORKER_NAME}");
            runtime.block_on(async {
                tokio::time::timeout(BOUND, finish(done))
                    .await
                    .expect("the stop and the checks end within the bound");
            });
            eprintln!("stack-proof {label}: stop done");
        })
        .expect("the driver thread starts");
    if let Err(panic) = driver.join() {
        std::panic::resume_unwind(panic);
    }
}

/// What one level of [`descend`] saw of itself and of the levels under it.
struct Descent {
    frames: usize,
    this: usize,
    lowest: usize,
}

/// Recursion whose frames are written and read on both sides of the call, so
/// that the compiler keeps every one of them.
#[inline(never)]
fn descend(left: usize) -> Descent {
    let mut frame = [1_u8; CONTROL_FRAME];
    std::hint::black_box(&mut frame);
    let this = frame.as_ptr().addr();
    let below = (left > 1).then(|| descend(left - 1));
    let marked = usize::from(std::hint::black_box(&frame)[CONTROL_FRAME - 1]);
    Descent {
        frames: marked + below.as_ref().map_or(0, |below| below.frames),
        this,
        lowest: below.map_or(this, |below| below.lowest),
    }
}

/// The method's control. It needs a little over 1 MiB, so it passes on the
/// default stack and overflows when `RUST_MIN_STACK` is 1048576. The span it
/// prints is what its frames consumed, so the smallest passing size less that
/// span is what a thread spends before and around them.
#[test]
#[ignore = "T24 5.4 stack proof; run explicitly in the Linux release profile"]
fn a_default_runtime_worker_holds_one_mebibyte_of_frames() {
    on_default_worker(
        "control",
        || async {},
        |()| async { descend(CONTROL_FRAMES) },
        |descent| async move {
            let span = descent.this - descent.lowest;
            eprintln!("stack-proof control: span_bytes={span}");
            assert_eq!(descent.frames, CONTROL_FRAMES);
            assert!(span >= (CONTROL_FRAMES - 1) * CONTROL_FRAME);
        },
    );
}

/// The path that overflowed a test thread in a debug build (PR #1520).
#[test]
#[ignore = "T24 5.4 stack proof; run explicitly in the Linux release profile"]
fn a_team_join_settles_on_a_default_runtime_worker() {
    on_default_worker(
        "team.join",
        || {
            Fixture::new(
                vec![
                    agent_row("agt_lead", "idle"),
                    agent_row("agt_a", "idle"),
                    team_row("team_edit", "Seeded team", "agt_lead"),
                ],
                vec![],
            )
        },
        |fixture| async move {
            let join = teams::request(
                "team.join",
                "stack-join",
                json!({"team_id": "team_edit", "agent_id": "agt_a", "expected_revision": 1}),
            );
            let outcome = fixture
                .admit(&join)
                .run_team_change(|caller, work| fixture.runtime.write(caller, work))
                .await;
            (fixture, outcome)
        },
        |(fixture, outcome)| async move {
            assert!(
                matches!(outcome, Ok(Some(Executed::Applied(_)))),
                "{outcome:?}"
            );
            fixture.finish().await;
        },
    );
}

#[test]
#[ignore = "T24 5.4 stack proof; run explicitly in the Linux release profile"]
fn an_attention_acknowledgement_settles_on_a_default_runtime_worker() {
    on_default_worker(
        "attention.ack",
        || async {
            let root = tempfile::tempdir().expect("an invented project");
            std::fs::create_dir(root.path().join(".orchestry")).expect("create the project marker");
            let served = ServedProject::from_root(root.path());
            let data = root.path().join("data");
            let storage = open_storage(&data);
            storage
                .transaction(owner(&served.key), Lane::Entities, |unit| {
                    let fact = orch_core::store::attention::AttentionFacts::DispatchOffWithWork {
                        waiting_tasks: 2,
                        oldest_waiting_at: NOW - 1,
                    };
                    assert_eq!(unit.open_attention(&fact, NOW)?.id, 1);
                    Ok(())
                })
                .await
                .expect("seed the item to acknowledge");
            storage.close().await.expect("close the seeding storage");
            drop(storage);
            let running = start(root.path(), &data, &served).await;
            (root, data, served.key, running)
        },
        |(root, data, project, running)| async move {
            let cli = session(CallerKind::Cli, SessionMode::Normal);
            let binding = AttentionBinding::local_owner(&cli, &project);
            let request = AttentionAckFrame::decode(
                br#"{"id":7,"key":"synthetic-stack-proof-ack","req":{"op":"attention.ack","args":{"id":1,"expected_revision":1}}}"#,
            )
            .expect("the acknowledgement decodes");
            let outcome = binding
                .ack(&project, &cli, request, NOW, |caller, work| {
                    running.write(caller, work)
                })
                .await;
            (root, data, project, running, outcome)
        },
        |(root, data, project, running, outcome)| async move {
            assert!(matches!(outcome, Ok(Executed::Applied(_))), "{outcome:?}");
            stop_and_reopen(running, &data).await;
            let storage = open_storage(&data);
            let view = storage
                .read(owner(&project))
                .await
                .expect("open the stopped project");
            let item = view
                .read_attention(1)
                .await
                .expect("read the item")
                .expect("the item exists");
            assert!(item.acknowledgement.is_some());
            drop(view);
            storage.close().await.expect("close the reopened fixture");
            drop(storage);
            assert_no_intents(&data, &project).await;
            drop(root);
        },
    );
}

fn unkeyed(op: &str, args: Value) -> Request {
    RequestFrame3::parse(&json!({"id": 7, "req": {"op": op, "args": args}}).to_string())
        .expect("the staging request decodes")
        .req
}

/// The longest source chain: a create that publishes a staged image.
#[test]
#[ignore = "T24 5.4 stack proof; run explicitly in the Linux release profile"]
fn an_attached_task_create_settles_on_a_default_runtime_worker() {
    const ROOMY: FilesystemSpace = FilesystemSpace {
        available_bytes: 1 << 40,
        total_bytes: 1 << 40,
    };
    const IMAGE: &[u8] = b"\x89PNG\r\n\x1a\ninvented-stack-proof";

    on_default_worker(
        "task.create+attachment",
        || async {
            use base64::{Engine as _, engine::general_purpose::STANDARD};
            use sha2::{Digest, Sha256};

            let fixture = Fixture::new(vec![], vec![]).await;
            let staging = StagingChanges::default();
            let authenticated = Authenticated {
                session_id: fixture.connection.session_id,
                caller: owner(fixture.served_key()),
                lease: None,
            };
            let stage = async |request: Request| {
                let facts = Served {
                    project: fixture.served_key(),
                    lease: None,
                    now_ms: NOW,
                };
                staging
                    .apply(
                        &facts,
                        &fixture.connection,
                        Some(&authenticated),
                        &request,
                        async |_| Ok(ROOMY),
                        |caller| fixture.runtime.open_staging(caller),
                    )
                    .await
                    .expect("the staging step succeeds")
            };
            let begin = unkeyed(
                "transfer.begin",
                json!({"purpose": "clipboard_image", "total_bytes": IMAGE.len()}),
            );
            let StagingReply::Transfer(transfer) = stage(begin).await else {
                panic!("begin replies with a transfer token");
            };
            stage(unkeyed(
                "transfer.chunk",
                json!({"token": transfer.token, "n": 0, "data_base64": STANDARD.encode(IMAGE)}),
            ))
            .await;
            stage(unkeyed(
                "transfer.finish",
                json!({"token": transfer.token, "sha256": format!("{:x}", Sha256::digest(IMAGE))}),
            ))
            .await;
            let promote = unkeyed(
                "attachment.stage_image",
                json!({"input_transfer": transfer.token, "format": "png"}),
            );
            let StagingReply::Image(image) = stage(promote).await else {
                panic!("promotion replies with the staged image");
            };
            (fixture, staging, image.path)
        },
        |(fixture, staging, path)| async move {
            let create = teams::request(
                "task.create",
                "stack-attached-create",
                json!({"title": "Invented attached task", "attachments": [path]}),
            );
            let outcome = fixture
                .admit(&create)
                .run_attached_task(
                    &staging,
                    Arc::new(NanoIdGenerator::new()),
                    async |_| Ok(ROOMY),
                    |caller, names, work| {
                        fixture.runtime.check_attachment_names(caller, names, work)
                    },
                    |caller, images| fixture.runtime.publish_attachments(caller, images),
                    |caller, images, work| fixture.runtime.write_attached(caller, images, work),
                )
                .await;
            (fixture, outcome)
        },
        |(fixture, outcome)| async move {
            assert!(
                matches!(outcome, Ok(Some(Executed::Applied(_)))),
                "{outcome:?}"
            );
            fixture.finish().await;
        },
    );
}

const TASK_ID: &str = "tsk_stack";
const AGENT_ID: &str = "agt_stack";
const RUN_ID: &str = "run_stack";

/// An invented run that holds its task, with no process behind it.
fn seed_leased_run(unit: &mut dyn UnitOfWork) -> orch_core::store::Result<()> {
    const AT: &str = teams::SEEDED;
    let task = serde_json::from_value(json!({
        "id": TASK_ID, "title": "Invented task", "description": "", "status": "in_progress",
        "priority": 2, "labels": [], "created_at": AT, "updated_at": AT, "attempts": 0,
        "max_attempts": 3
    }))
    .expect("the invented task is valid");
    let agent = serde_json::from_value(json!({
        "id": AGENT_ID, "name": AGENT_ID, "status": "running", "current_task": TASK_ID,
        "adapter": "shell", "config": {},
        "stats": {"tasks_completed": 0, "tasks_failed": 0, "total_runs": 0, "total_runtime_ms": 0}
    }))
    .expect("the invented agent is valid");
    let run = serde_json::from_value(json!({
        "id": RUN_ID, "task_id": TASK_ID, "agent_id": AGENT_ID, "attempt": 1,
        "status": "preparing", "started_at": AT, "workspace_path": "invented-workspace",
        "prompt": "Invented prompt"
    }))
    .expect("the invented run is valid");
    unit.create(Entity::Task(Box::new(task)))?;
    unit.create(Entity::Agent(Box::new(agent)))?;
    unit.create(Entity::Run(Box::new(run)))?;
    let claim = NewLease {
        task: TASK_ID.into(),
        agent: AGENT_ID.into(),
        run: RUN_ID.into(),
    };
    assert!(matches!(
        unit.claim_lease(&claim, NOW)?,
        ClaimOutcome::Granted(_)
    ));
    Ok(())
}

#[test]
#[ignore = "T24 5.4 stack proof; run explicitly in the Linux release profile"]
fn a_leased_task_cancel_settles_on_a_default_runtime_worker() {
    on_default_worker(
        "task.cancel",
        || async {
            let root = tempfile::tempdir().expect("an invented project");
            std::fs::create_dir(root.path().join(".orchestry")).expect("create the project marker");
            let served = ServedProject::from_root(root.path());
            let data = root.path().join("data");
            let running = start(root.path(), &data, &served).await;
            // Written after the start, so that no recovery holds these rows.
            running
                .write(owner(&served.key), Box::new(seed_leased_run))
                .await
                .expect("the seeding write is admitted")
                .result
                .expect("the seeding write commits");
            (root, data, served.key, running)
        },
        |(root, data, project, running)| async move {
            let connection = session(CallerKind::Cli, SessionMode::Normal);
            let authenticated = Authenticated {
                session_id: connection.session_id,
                caller: owner(&project),
                lease: None,
            };
            let cancel = teams::request("task.cancel", "stack-cancel", json!({"id": TASK_ID}));
            let admitted = {
                let facts = Served {
                    project: &project,
                    lease: None,
                    now_ms: NOW,
                };
                AdmittedChange::admit(&facts, &connection, Some(&authenticated), &cancel)
                    .expect("the owner is admitted")
            };
            let outcome = admitted
                .run_task_cancel(|caller, cancel| running.cancel_task(caller, cancel))
                .await;
            (root, data, project, running, outcome)
        },
        |(root, data, project, running, outcome)| async move {
            assert!(
                matches!(outcome, Ok(Some(Executed::Applied(_)))),
                "{outcome:?}"
            );
            stop_and_reopen(running, &data).await;
            let storage = open_storage(&data);
            let view = storage
                .read(owner(&project))
                .await
                .expect("open the stopped project");
            let row = view
                .get(EntityKind::Run, RUN_ID)
                .await
                .expect("read the run")
                .expect("the run exists");
            assert!(matches!(
                row.entity,
                Entity::Run(run) if run.status == orch_domain::RunStatus::Cancelled
            ));
            assert!(view.read_leases().await.expect("read leases").is_empty());
            drop(view);
            storage.close().await.expect("close the reopened fixture");
            drop(storage);
            assert_no_intents(&data, &project).await;
            drop(root);
        },
    );
}
