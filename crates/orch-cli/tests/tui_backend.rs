//! `DaemonBackend` against a real pointed project and its test daemon.
//!
//! Every case drives the backend the way the dashboard will: constructed on
//! the runtime against a daemon reached over its Unix socket, then used from
//! a plain thread that is **not** driving the runtime, so the
//! `Handle::block_on` inside each method is legal. The daemon's engine is
//! used only to seed and to peek; every assertion about the dashboard goes
//! through the backend.

#[path = "common/switch_fixture.rs"]
pub(crate) mod switch_fixture;
mod tui_support;

use std::collections::{BTreeMap, BTreeSet};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use orch_cli::tui::DaemonBackend;
use orch_core::clock::epoch_ms_from_iso;
use orch_core::storage::GlobalConfigStore;
use orch_core::store::{Entity, ReadSnapshot};
use orch_domain::{
    AgentStatus, ApprovalPolicy, CreateGoalInput, CreateTeamInput, DEFAULT_MESSAGE_TTL_MS,
    GoalStatus, MessageChannel, MessageStatus, NotificationPreferences, OrchestratorEventType,
    ReasoningEffort, Run, RunEvent, RunEventType, RunStatus, TaskStatus, TuiPaletteName,
};
use orch_engine::NativeReadError;
use orch_tui::backend::{
    AgentFields, AgentOpts, CreateTaskOpts, GoalFields, HistoryEntry, MessageTarget, TaskFields,
    TuiBackend,
};
use tui_support::{TestDaemon, on_draw_thread};

/// Serializes the cases that touch a `global.yml`. Each project keeps its own
/// (inside the project directory), so this only guards against a future case
/// sharing one.
static GLOBAL_CONFIG_TESTS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// A configured project and its test daemon (dispatch OFF, no maintenance
/// timer, `global.yml` inside the project).
async fn project() -> (tui_support::switch_fixture::ProjectDir, Arc<TestDaemon>) {
    project_with(orch_daemon::testing::DaemonHarness::builder().maintenance_timer(false)).await
}

/// [`project`] over a daemon built with `builder`'s seams.
async fn project_with(
    builder: orch_daemon::testing::HarnessBuilder,
) -> (tui_support::switch_fixture::ProjectDir, Arc<TestDaemon>) {
    let temp = project_tree();
    let daemon = Arc::new(TestDaemon::start(temp.path(), builder).await);
    daemon
        .configure(&[
            ("project.name", "tui-e2e"),
            ("defaults.agent.adapter", "claude"),
            ("defaults.agent.workspace_mode", "shared"),
            ("scheduling.poll_interval_ms", "100000"),
            ("scheduling.max_concurrent_agents", "6"),
        ])
        .await;
    (temp, daemon)
}

/// [`project`]'s tree, so a test that needs its own daemon seams can start
/// one over it.
fn project_tree() -> tui_support::switch_fixture::ProjectDir {
    let temp = tui_support::switch_fixture::ProjectDir::new();
    orch_core::test_support::assert_hermetic(temp.path());
    orch_infra::storage::fs_utils::clear_ensured_dirs();
    tui_support::init_project(temp.path());
    temp
}

async fn launch(daemon: Arc<TestDaemon>) -> DaemonBackend {
    daemon.launch().await
}

/// Poll the backend until `ready` holds for something it returned, or fail.
async fn poll_until<T, F, P>(
    mut backend: DaemonBackend,
    what: &str,
    poll: F,
    ready: P,
) -> (DaemonBackend, Vec<T>)
where
    T: Send + 'static,
    F: Fn(&mut DaemonBackend) -> Vec<T> + Send + Sync + Copy + 'static,
    P: Fn(&[T]) -> bool,
{
    let mut seen = Vec::new();
    for _ in 0..400 {
        let (returned, polled) = on_draw_thread(backend, move |backend| poll(backend)).await;
        backend = returned;
        seen.extend(polled);
        if ready(&seen) {
            return (backend, seen);
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{what} never arrived");
}

// ── launch ───────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn launch_reports_the_project_context_and_leaves_dispatch_alone() {
    let (temp, engine) = project().await;
    let backend = launch(Arc::clone(&engine)).await;

    let context = backend.context();
    assert_eq!(context.project_name, "tui-e2e");
    assert_eq!(context.version, "9.9.9");
    assert_eq!(context.default_adapter, "claude");
    assert_eq!(context.initial_max_concurrent, Some(6));
    // A fresh daemon starts with dispatch OFF, and opening the dashboard
    // does not change it: the header shows IDLE.
    assert!(!context.initial_watch_active);
    assert!(!context.observer_mode, "there is no observer mode");
    assert_eq!(context.watch_error, None);

    let mut probe = engine.client().await;
    let status = probe.status().await.expect("daemon status");
    assert!(
        !status.dispatch.dispatch_on,
        "the dashboard turned dispatch on"
    );

    drop(backend);
    drop(temp);
}

#[tokio::test(flavor = "multi_thread")]
async fn launch_against_a_daemon_with_dispatch_on_shows_watching() {
    let (temp, engine) = project().await;
    // CHANGED: a SQLite test daemon cannot start with dispatch on, so a client
    // turns the saved switch on before the launch. The project has no task.
    dispatch_on(&engine).await;
    let backend = launch(Arc::clone(&engine)).await;
    assert!(backend.context().initial_watch_active);
    drop(backend);
    drop(temp);
}

#[tokio::test(flavor = "multi_thread")]
async fn launch_reads_the_tui_preferences_out_of_the_global_config() {
    let (temp, engine) = project().await;
    let _serial = GLOBAL_CONFIG_TESTS.lock().await;
    let mut global = engine.global_config().read().await.expect("read global");
    global.tui.palette = TuiPaletteName::Forest;
    global.tui.activity_filter = "errors".to_owned();
    global.tui.notifications = NotificationPreferences {
        toast: false,
        bell: true,
    };
    engine
        .global_config()
        .write(&global)
        .await
        .expect("write global");

    // `ui.bootstrap` reads `global.yml` when the dashboard opens.
    let backend = launch(Arc::clone(&engine)).await;

    let context = backend.context();
    assert_eq!(context.initial_palette, TuiPaletteName::Forest);
    assert_eq!(context.initial_activity_filter, "errors");
    assert!(!context.initial_notifications.toast);
    assert!(context.initial_notifications.bell);

    drop(temp);
}

// ── the pointed harness itself ───────────────────────────────────────────

/// Each harness serves its own project, and stops without the other. A stop
/// also fails the case if the stand-in program image was ever run.
#[tokio::test(flavor = "multi_thread")]
async fn two_pointed_daemons_serve_their_own_work_and_stop_independently() {
    let (first_temp, first) = project().await;
    let (second_temp, mut second) = project().await;
    let first = Arc::try_unwrap(first).unwrap_or_else(|_| panic!("one owner"));
    let task = first.create_task("Only in the first").await;

    let mut client = first.client().await;
    let listed = client
        .request(
            serde_json::from_value::<orch_proto::ops::args::TaskListArgs>(serde_json::json!({}))
                .expect("list args"),
        )
        .await
        .expect("list tasks");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, task.id);
    assert!(second.tasks().await.is_empty());

    drop(client);
    first.shutdown().await;
    second.create_task("After the first stopped").await;
    assert_eq!(second.tasks().await.len(), 1);

    // Test access runs its work while the daemon serves. Once it has stopped,
    // a read and a write are refused as stopping and their work is never run.
    let daemon = Arc::get_mut(&mut second).expect("one owner");
    let (read, write, entered) = use_access(daemon).await;
    assert!(read.is_ok() && write.is_ok(), "{read:?} {write:?}");
    assert_eq!(entered, [true, true]);
    daemon.stop_in_place().await;
    let (read, write, entered) = use_access(daemon).await;
    assert!(matches!(read, Err(NativeReadError::Stopping)), "{read:?}");
    assert!(matches!(write, Err(NativeReadError::Stopping)), "{write:?}");
    assert_eq!(entered, [false, false], "refused work was run");
    drop((first_temp, second_temp));
}

/// An empty read and an empty write through the test access, and whether the
/// work of each was entered.
async fn use_access(
    daemon: &TestDaemon,
) -> (
    Result<(), NativeReadError>,
    Result<(), NativeReadError>,
    [bool; 2],
) {
    let read_entered = Arc::new(AtomicBool::new(false));
    let write_entered = Arc::new(AtomicBool::new(false));
    let entered = Arc::clone(&read_entered);
    let read = daemon
        .access()
        .read(move |_: &dyn ReadSnapshot| {
            entered.store(true, Ordering::SeqCst);
            Box::pin(async {})
        })
        .await;
    let entered = Arc::clone(&write_entered);
    let write = daemon
        .access()
        .write(move |_| {
            entered.store(true, Ordering::SeqCst);
            Ok(())
        })
        .await;
    (
        read,
        write,
        [read_entered, write_entered].map(|flag| flag.load(Ordering::SeqCst)),
    )
}

/// Every entry below `root`, with its mode and, for a file, its bytes.
fn tree(root: &Path) -> BTreeMap<PathBuf, (u32, Vec<u8>)> {
    let mut entries = BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(&directory).expect("list a fixture directory") {
            let path = entry.expect("a fixture entry").path();
            let meta = std::fs::symlink_metadata(&path).expect("inspect a fixture entry");
            let bytes = if meta.is_file() {
                std::fs::read(&path).expect("read a fixture file")
            } else {
                Vec::new()
            };
            if meta.is_dir() {
                pending.push(path.clone());
            }
            entries.insert(path, (meta.mode(), bytes));
        }
    }
    entries
}

/// Fails naming the entries that were added, removed or rewritten.
fn assert_unchanged(
    before: &BTreeMap<PathBuf, (u32, Vec<u8>)>,
    after: &BTreeMap<PathBuf, (u32, Vec<u8>)>,
    why: &str,
) {
    let changed: BTreeSet<&PathBuf> = before
        .keys()
        .chain(after.keys())
        .filter(|path| before.get(*path) != after.get(*path))
        .collect();
    assert!(changed.is_empty(), "{why}: changed {changed:?}");
}

/// A pointed start that is refused is the answer: no file daemon takes over.
#[tokio::test(flavor = "multi_thread")]
async fn a_pointed_start_that_cannot_be_served_is_refused() {
    use orch_daemon::testing::DaemonHarness;

    tui_support::switch_fixture::require_hosted_ci();
    let temp = project_tree();
    let home = temp.path().join(".test-home");
    let data = tui_support::switch_fixture::data_home(temp.path());
    let settings = temp.path().join(".orchestry/global.yml");
    let private = |data_home: bool| {
        let mut vars = vec![("HOME".into(), home.clone().into_os_string())];
        if data_home {
            vars.push(("ORCH_DATA_HOME".into(), data.clone().into_os_string()));
        }
        DaemonHarness::builder().environment(vars)
    };

    for (builder, why) in [
        (
            private(false).global_config_path(&settings),
            "ORCH_DATA_DIR or ORCH_DATA_HOME",
        ),
        (private(true), "ORCHESTRY_GLOBAL_CONFIG_PATH"),
        (
            private(true)
                .global_config_path(&settings)
                .dispatch(orch_daemon::DispatchMode::On),
            "dispatch on",
        ),
    ] {
        // Neither the legacy records in the project nor the database, its
        // records and sockets in the data home may change.
        let before = (tree(temp.path()), tree(&data));
        let refused = builder.on_socket().start_in(temp.path()).await;
        let error = refused.err().expect(why).to_string();
        assert!(error.contains(why), "{error}");
        assert!(!temp.path().join(".orchestry/daemon.json").exists());
        assert_unchanged(&before.0, &tree(temp.path()), why);
        assert_unchanged(&before.1, &tree(&data), why);
    }

    let running = TestDaemon::start_default(temp.path()).await;
    running.create_task("Held by the incumbent").await;
    let pointer = std::fs::read_to_string(temp.path().join(".orch-project")).expect("pointer");
    let store = orch_client::resolve_data_dir(None, &data, pointer.trim_end_matches('\n'))
        .expect("data directory");
    let socket = running.harness().socket().expect("bound socket");
    let owned = || {
        (
            std::fs::read_to_string(store.join("orch.lock")).expect("owner lock record"),
            std::fs::read(store.join("run/daemon.json")).expect("endpoint record"),
            std::fs::symlink_metadata(socket)
                .expect("owner socket")
                .ino(),
        )
    };
    let status = running.client().await.status().await.expect("status");
    let tasks = running.tasks().await;
    let (before, project_before) = (owned(), tree(temp.path()));

    let second = private(true)
        .global_config_path(&settings)
        .on_socket()
        .start_in(temp.path())
        .await;
    let error = second
        .err()
        .expect("a second daemon of one project started");
    assert_eq!(error.exit_code(), 4, "{error}");
    let holder = format!("data directory held by {:?}", before.0);
    assert!(error.to_string().contains(&holder), "{error}");
    assert_eq!(owned(), before, "the refusal touched the owner's records");
    assert_unchanged(&project_before, &tree(temp.path()), "a second daemon");

    let after = running
        .client()
        .await
        .status()
        .await
        .expect("the incumbent still serves");
    assert_eq!(after.instance, status.instance);
    assert_eq!(
        running.tasks().await,
        tasks,
        "the refusal changed the tasks"
    );
    running.shutdown().await;
    drop(temp);
}

// ── tasks ────────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn the_task_lifecycle_round_trips_through_the_real_stores() {
    let (temp, engine) = project().await;
    let backend = launch(Arc::clone(&engine)).await;

    let (backend, task) = on_draw_thread(backend, |backend| {
        backend
            .create_task(
                "Write the thing",
                CreateTaskOpts {
                    priority: Some(1),
                    description: Some("in detail".into()),
                    attachments: None,
                },
            )
            .expect("create")
    })
    .await;
    assert_eq!(task.title, "Write the thing");
    assert_eq!(task.priority, 1);
    assert_eq!(task.description, "in detail");

    let id = task.id.clone();
    let (backend, listed) =
        on_draw_thread(backend, |backend| backend.refresh_tasks().expect("refresh")).await;
    assert_eq!(listed.len(), 1);

    let edit_id = id.clone();
    let (backend, edited) = on_draw_thread(backend, move |backend| {
        backend
            .update_task(
                &edit_id,
                TaskFields {
                    title: Some("Renamed".into()),
                    priority: Some(4),
                    ..Default::default()
                },
            )
            .expect("update")
    })
    .await;
    assert_eq!(edited.title, "Renamed");
    assert_eq!(edited.priority, 4);

    // review → done, which is what the approve callback does directly.
    engine.set_task_status(&id, TaskStatus::InProgress).await;
    engine.set_task_status(&id, TaskStatus::Review).await;

    let approve_id = id.clone();
    let (backend, _) = on_draw_thread(backend, move |backend| {
        backend.approve_task(&approve_id).expect("approve")
    })
    .await;
    assert_eq!(engine.task(&id).await.status, TaskStatus::Done);

    let delete_id = id.clone();
    let (_backend, _) = on_draw_thread(backend, move |backend| {
        backend.delete_task(&delete_id).expect("delete")
    })
    .await;
    assert!(engine.tasks().await.is_empty());

    drop(temp);
}

#[tokio::test(flavor = "multi_thread")]
async fn rejecting_a_reviewed_task_records_the_feedback() {
    let (temp, engine) = project().await;
    let task = engine.create_task("Needs work").await;
    engine
        .set_task_status(&task.id, TaskStatus::InProgress)
        .await;
    engine.set_task_status(&task.id, TaskStatus::Review).await;

    let backend = launch(Arc::clone(&engine)).await;
    let id = task.id.clone();
    let (_backend, _) = on_draw_thread(backend, move |backend| {
        backend.reject_task(&id, Some("add tests")).expect("reject")
    })
    .await;

    let after = engine.task(&task.id).await;
    assert_eq!(after.status, TaskStatus::Todo);
    assert_eq!(after.feedback.as_deref(), Some("add tests"));

    drop(temp);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failing_call_reports_a_message_rather_than_an_exit_code() {
    let (temp, engine) = project().await;
    let backend = launch(Arc::clone(&engine)).await;

    let (_backend, err) = on_draw_thread(backend, |backend| {
        backend
            .update_task("tsk_nope", TaskFields::default())
            .expect_err("missing task")
    })
    .await;
    assert_eq!(err, "Task not found: tsk_nope");

    drop(temp);
}

// ── agents ───────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn the_agent_lifecycle_round_trips_and_parses_its_stringly_typed_fields() {
    let (temp, engine) = project().await;
    let backend = launch(Arc::clone(&engine)).await;

    let (backend, agent) = on_draw_thread(backend, |backend| {
        backend
            .add_agent(
                "claudia",
                "claude",
                AgentOpts {
                    model: Some("claude-sonnet-4-6".into()),
                    effort: Some("high".into()),
                    role: Some("reviewer".into()),
                    approval_policy: Some("manual".into()),
                    // Empty strings are absent.
                    command: Some(String::new()),
                    skills: Some(vec!["review".into()]),
                    prompt_mode: None,
                    role_summary: None,
                },
            )
            .expect("add")
    })
    .await;
    assert_eq!(agent.adapter, "claude");
    assert_eq!(agent.config.effort, Some(ReasoningEffort::High));
    assert_eq!(agent.config.approval_policy, Some(ApprovalPolicy::Manual));
    assert_eq!(agent.config.command, None);
    assert_eq!(agent.role.as_deref(), Some("reviewer"));

    // `Some("")` *clears* on an update, where it meant "absent" on create.
    let id = agent.id.clone();
    let (backend, cleared) = on_draw_thread(backend, move |backend| {
        backend
            .update_agent(
                &id,
                AgentFields {
                    effort: Some(String::new()),
                    model: Some(String::new()),
                    ..Default::default()
                },
            )
            .expect("update")
    })
    .await;
    assert_eq!(cleared.config.effort, None);
    assert_eq!(cleared.config.model, None);

    let id = agent.id.clone();
    let (backend, toggled) = on_draw_thread(backend, move |backend| {
        backend.toggle_autonomous(&id, true).expect("toggle")
    })
    .await;
    assert_eq!(toggled.autonomous, Some(true));

    let id = agent.id.clone();
    let (backend, _) = on_draw_thread(backend, move |backend| {
        backend.disable_agent(&id).expect("disable")
    })
    .await;
    assert_eq!(engine.agent(&agent.id).await.status, AgentStatus::Disabled);

    let id = agent.id.clone();
    let (backend, _) = on_draw_thread(backend, move |backend| {
        backend.enable_agent(&id).expect("enable")
    })
    .await;
    assert_eq!(engine.agent(&agent.id).await.status, AgentStatus::Idle);

    let id = agent.id.clone();
    let (_backend, _) = on_draw_thread(backend, move |backend| {
        backend.delete_agent(&id).expect("delete")
    })
    .await;
    assert!(engine.agents().await.is_empty());

    drop(temp);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unparseable_enum_is_reported_before_anything_is_written() {
    let (temp, engine) = project().await;
    let backend = launch(Arc::clone(&engine)).await;

    let (backend, err) = on_draw_thread(backend, |backend| {
        backend
            .add_agent(
                "broken",
                "claude",
                AgentOpts {
                    effort: Some("extreme".into()),
                    ..Default::default()
                },
            )
            .expect_err("bad effort")
    })
    .await;
    assert_eq!(err, "Unknown effort: \"extreme\"");

    let (_backend, err) = on_draw_thread(backend, |backend| {
        backend
            .add_agent(
                "broken",
                "claude",
                AgentOpts {
                    approval_policy: Some("whenever".into()),
                    ..Default::default()
                },
            )
            .expect_err("bad policy")
    })
    .await;
    assert_eq!(err, "Unknown approval policy: \"whenever\"");
    // Nothing was created by either attempt.
    assert!(engine.agents().await.is_empty());

    drop(temp);
}

// ── teams and goals ──────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn teams_and_goals_round_trip() {
    let (temp, engine) = project().await;
    let lead = engine.create_shell_agent("lead").await;
    let member = engine.create_shell_agent("member").await;

    let backend = launch(Arc::clone(&engine)).await;

    let lead_id = lead.id.clone();
    let (backend, team) = on_draw_thread(backend, move |backend| {
        backend
            .create_team(CreateTeamInput {
                name: "core".into(),
                lead_agent_id: lead_id,
                ..Default::default()
            })
            .expect("create team")
    })
    .await;

    let (team_id, member_id) = (team.id.clone(), member.id.clone());
    let (backend, joined) = on_draw_thread(backend, move |backend| {
        backend.join_team(&team_id, &member_id).expect("join")
    })
    .await;
    assert_eq!(joined.members.len(), 2);

    let (team_id, member_id) = (team.id.clone(), member.id.clone());
    let (backend, promoted) = on_draw_thread(backend, move |backend| {
        backend
            .set_team_lead(&team_id, &member_id)
            .expect("set lead")
    })
    .await;
    assert_eq!(promoted.lead_agent_id, member.id);

    let (team_id, lead_id) = (team.id.clone(), lead.id.clone());
    let (backend, left) = on_draw_thread(backend, move |backend| {
        backend.leave_team(&team_id, &lead_id).expect("leave")
    })
    .await;
    assert_eq!(left.members.len(), 1);

    let team_id = team.id.clone();
    let (backend, _) = on_draw_thread(backend, move |backend| {
        backend.disband_team(&team_id).expect("disband")
    })
    .await;
    let (backend, teams) =
        on_draw_thread(backend, |backend| backend.list_teams().expect("list teams")).await;
    assert_eq!(teams.len(), 1);
    assert_eq!(teams[0].status, orch_domain::TeamStatus::Disbanded);

    // Goals.
    let (backend, goal) = on_draw_thread(backend, |backend| {
        backend
            .create_goal(CreateGoalInput {
                title: "Ship it".into(),
                description: Some("by Friday".into()),
                assignee: None,
            })
            .expect("create goal")
    })
    .await;

    let id = goal.id.clone();
    let (backend, edited) = on_draw_thread(backend, move |backend| {
        backend
            .update_goal(
                &id,
                GoalFields {
                    title: Some("Ship it twice".into()),
                    ..Default::default()
                },
            )
            .expect("update goal")
    })
    .await;
    assert_eq!(edited.title, "Ship it twice");

    // No progress note has been written, which is not a failure.
    let id = goal.id.clone();
    let (backend, progress) = on_draw_thread(backend, move |backend| {
        backend.goal_progress(&id).expect("progress")
    })
    .await;
    assert_eq!(progress, "");

    let id = goal.id.clone();
    let (backend, achieved) = on_draw_thread(backend, move |backend| {
        backend
            .update_goal_status(&id, GoalStatus::Achieved, false)
            .expect("achieve")
    })
    .await;
    assert_eq!(achieved.status, GoalStatus::Achieved);

    let id = goal.id.clone();
    let (_backend, _) = on_draw_thread(backend, move |backend| {
        backend.delete_goal(&id).expect("delete")
    })
    .await;
    assert!(engine.goals().await.is_empty());

    drop(temp);
}

// ── messaging ────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn a_direct_message_lands_in_the_recipients_inbox_with_the_cli_defaults() {
    let (temp, engine) = project().await;
    let one = engine.create_shell_agent("one").await;
    let two = engine.create_shell_agent("two").await;
    let backend = launch(Arc::clone(&engine)).await;

    let to = one.id.clone();
    let (_backend, ids) = on_draw_thread(backend, move |backend| {
        backend
            .send_message(MessageTarget::Agent(to), "ship it")
            .expect("send")
    })
    .await;
    assert_eq!(ids.len(), 1, "a direct send is always one message");

    let inbox = engine.pending_messages(&one.id).await;
    assert_eq!(inbox.len(), 1);
    let message = &inbox[0];
    // The id handed back is the id stored.
    assert_eq!(message.id, ids[0]);
    assert_eq!(message.channel, MessageChannel::Direct);
    assert_eq!(message.body, "ship it");
    assert_eq!(message.status, MessageStatus::Pending);
    // The three `orch msg send` defaults, mirrored: sender `cli`, no subject
    // (which the service renders as `(no subject)`) and the 24-hour TTL.
    assert_eq!(message.from_agent_id, "cli");
    assert_eq!(message.subject, "(no subject)");
    let created = epoch_ms_from_iso(&message.created_at).expect("created_at");
    let expires = epoch_ms_from_iso(message.expires_at.as_deref().expect("expires_at"))
        .expect("expires_at parses");
    assert_eq!(expires - created, DEFAULT_MESSAGE_TTL_MS as i64);

    // Addressed to `one` only.
    assert!(engine.pending_messages(&two.id).await.is_empty());

    drop(temp);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_broadcast_fans_out_to_every_enabled_agent() {
    let (temp, engine) = project().await;
    let one = engine.create_shell_agent("one").await;
    let two = engine.create_shell_agent("two").await;
    let off = engine.create_shell_agent("off").await;
    engine.disable_agent(&off.id).await;
    let backend = launch(Arc::clone(&engine)).await;

    let (backend, ids) = on_draw_thread(backend, |backend| {
        backend
            .send_message(MessageTarget::Broadcast, "all hands")
            .expect("broadcast")
    })
    .await;
    // One id per recipient, and a disabled agent is not one. `cli` is not an
    // agent, so nothing is dropped as the sender either.
    assert_eq!(ids.len(), 2);
    // Fan-out follows the agent list's order, which is observable.
    let stored = engine.messages().await;
    let addressed: Vec<&str> = ids
        .iter()
        .map(|id| {
            stored
                .iter()
                .find(|m| &m.id == id)
                .and_then(|m| m.to_agent_id.as_deref())
                .expect("every returned id is stored and addressed")
        })
        .collect();
    assert_eq!(addressed, vec![one.id.as_str(), two.id.as_str()]);

    for agent in [&one, &two] {
        let inbox = engine.pending_messages(&agent.id).await;
        assert_eq!(inbox.len(), 1, "{} got {inbox:?}", agent.name);
        assert_eq!(inbox[0].channel, MessageChannel::Broadcast);
        assert_eq!(inbox[0].body, "all hands");
        assert!(ids.contains(&inbox[0].id));
    }
    assert!(engine.pending_messages(&off.id).await.is_empty());

    // Naming a disabled agent *directly*, on the other hand, delivers: only
    // the fan-out skips them, and the message waits in the inbox.
    let to = off.id.clone();
    let (_backend, ids) = on_draw_thread(backend, move |backend| {
        backend
            .send_message(MessageTarget::Agent(to), "wake up")
            .expect("a disabled agent can still be messaged directly")
    })
    .await;
    assert_eq!(ids.len(), 1);
    assert_eq!(engine.pending_messages(&off.id).await.len(), 1);

    drop(temp);
}

/// The same body sent through the dashboard and through `orch msg send` has to
/// produce the same stored record.
///
/// The CLI side is the real `orch msg send` binary, a daemon client like the
/// dashboard, pointed at this test's in-process daemon through the socket
/// environment a fixture gives it (`ORCH_SOCKET`, refused outside
/// `ORCH_TEST_SOCKET_ROOT`). It is a client process only: nothing it does can
/// start a daemon.
#[tokio::test(flavor = "multi_thread")]
async fn a_tui_sent_message_is_the_same_record_as_a_cli_sent_one() {
    let (temp, engine) = project().await;
    let one = engine.create_shell_agent("one").await;
    let backend = launch(Arc::clone(&engine)).await;

    let to = one.id.clone();
    let (_backend, ids) = on_draw_thread(backend, move |backend| {
        backend
            .send_message(MessageTarget::Agent(to), "same body, same record")
            .expect("send")
    })
    .await;

    let socket = engine.harness().socket().expect("bound socket");
    let home = tempfile::tempdir().expect("home");
    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_orch"))
        .args(["msg", "send", one.id.as_str(), "same body, same record"])
        .current_dir(temp.path())
        .env_remove("ORCH_AGENT_ID")
        .env_remove("ORCH_AGENT_NAME")
        .env_remove("ORCH_TASK_ID")
        .env("HOME", home.path())
        .env_remove("ORCH_DATA_DIR")
        .env(
            "ORCH_DATA_HOME",
            tui_support::switch_fixture::data_home(temp.path()),
        )
        .env("ORCH_PROJECT_ROOT", temp.path())
        .env("ORCH_SOCKET", socket)
        .env(
            "ORCH_TEST_SOCKET_ROOT",
            socket.parent().expect("socket dir"),
        )
        .output()
        .await
        .expect("run orch msg send");
    assert!(
        output.status.success(),
        "orch msg send failed: {}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let stored = engine.messages().await;
    assert_eq!(stored.len(), 2, "one from each path");
    let record = |from_tui: bool| {
        let message = stored
            .iter()
            .find(|m| (m.id == ids[0]) == from_tui)
            .expect("one record from each path");
        serde_json::to_value(message).expect("a message is JSON")
    };
    let (from_tui, from_cli) = (record(true), record(false));
    // Everything but the id and the two timestamps, which cannot match.
    for volatile in ["id", "created_at", "expires_at"] {
        assert!(
            from_tui.get(volatile).is_some(),
            "{volatile} is missing, so excluding it proves nothing"
        );
    }
    assert_eq!(without_volatile(from_tui), without_volatile(from_cli));

    drop(temp);
}

fn without_volatile(mut message: serde_json::Value) -> serde_json::Value {
    let object = message.as_object_mut().expect("a JSON object");
    for volatile in ["id", "created_at", "expires_at"] {
        object.remove(volatile);
    }
    message
}

#[tokio::test(flavor = "multi_thread")]
async fn a_body_over_the_cap_is_cut_by_the_service_and_not_by_the_backend() {
    let (temp, engine) = project().await;
    let one = engine.create_shell_agent("one").await;
    let backend = launch(Arc::clone(&engine)).await;

    let to = one.id.clone();
    let (_backend, ids) = on_draw_thread(backend, move |backend| {
        backend
            .send_message(MessageTarget::Agent(to), &"b".repeat(5_000))
            .expect("send")
    })
    .await;

    // 4000 UTF-16 units, applied by the service's `truncate_utf16` — the
    // backend hands it the raw 5000 and never cuts anything itself.
    let inbox = engine.pending_messages(&one.id).await;
    assert_eq!(inbox[0].id, ids[0]);
    let utf16_len: usize = inbox[0].body.chars().map(char::len_utf16).sum();
    assert_eq!(utf16_len, 4_000);

    drop(temp);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_message_reports_the_services_own_text_and_writes_nothing() {
    let (temp, engine) = project().await;
    let one = engine.create_shell_agent("one").await;
    let backend = launch(Arc::clone(&engine)).await;

    let to = one.id.clone();
    let (backend, errors) = on_draw_thread(backend, move |backend| {
        [
            backend
                .send_message(MessageTarget::Agent(to), "   ")
                .expect_err("empty body"),
            backend
                .send_message(MessageTarget::Broadcast, "")
                .expect_err("empty body"),
            backend
                .send_message(MessageTarget::Agent("agt_ghost".into()), "hello?")
                .expect_err("unknown recipient"),
        ]
    })
    .await;
    assert_eq!(
        errors,
        [
            "Message body is required",
            "Message body is required",
            "Recipient agent not found: agt_ghost",
        ]
    );
    assert!(engine.messages().await.is_empty());

    // Nobody to tell, on the other hand, is a success: `orch msg broadcast`
    // prints `0 agent(s)` and exits 0 rather than failing.
    engine.remove_agent(&one.id).await;
    let (_backend, ids) = on_draw_thread(backend, |backend| {
        backend
            .send_message(MessageTarget::Broadcast, "anyone?")
            .expect("an empty fan-out is not a failure")
    })
    .await;
    assert!(ids.is_empty());

    drop(temp);
}

// ── settings ─────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn the_settings_writes_persist_where_the_next_launch_will_read_them() {
    let (temp, engine) = project().await;
    let _serial = GLOBAL_CONFIG_TESTS.lock().await;
    let backend = launch(Arc::clone(&engine)).await;

    let (backend, _) = on_draw_thread(backend, |backend| {
        backend
            .save_palette(TuiPaletteName::Ocean)
            .expect("palette");
        backend
            .save_activity_filter("tools")
            .expect("activity filter");
        backend
            .save_notifications(NotificationPreferences {
                toast: false,
                bell: true,
            })
            .expect("notifications");
        backend.save_max_concurrent(3).expect("max concurrent");
        backend.complete_onboarding().expect("onboarding");
    })
    .await;

    let global = engine.global_config().read().await.expect("read global");
    assert_eq!(global.tui.palette, TuiPaletteName::Ocean);
    assert_eq!(global.tui.activity_filter, "tools");
    assert!(!global.tui.notifications.toast);
    assert!(global.tui.notifications.bell);

    // The cap went to `config.yml`, so the *next* launch reports it; the
    // running orchestrator keeps its own clone.
    assert_eq!(
        engine
            .config_value("scheduling.max_concurrent_agents")
            .await,
        Some(serde_json::json!(3))
    );
    assert_eq!(
        engine
            .client()
            .await
            .request(orch_proto::ops::args::StateGetArgs {})
            .await
            .expect("read state")
            .onboarding_completed,
        Some(true)
    );
    assert_eq!(backend.context().initial_max_concurrent, Some(6));

    // An unrecognized preset is refused by the daemon now (it was stored as
    // given when the dashboard wrote the file itself), and nothing changes.
    let (_backend, refused) =
        on_draw_thread(backend, |backend| backend.save_activity_filter("nonsense")).await;
    let error = refused.expect_err("an unknown preset is refused");
    assert!(error.contains("unknown preset"), "{error}");
    assert_eq!(
        engine
            .global_config()
            .read()
            .await
            .expect("read global")
            .tui
            .activity_filter,
        "tools"
    );

    drop(temp);
}

// ── polled streams ───────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn poll_events_surfaces_what_the_daemon_emitted() {
    let (temp, engine) = project().await;
    let backend = launch(Arc::clone(&engine)).await;

    let (backend, _) = on_draw_thread(backend, |backend| {
        backend.poll_events();
        backend
            .create_task("Observed", CreateTaskOpts::default())
            .expect("create");
    })
    .await;

    // The feed is a second session (`logs.follow`), so the event arrives a
    // moment after the reply that created it.
    let (_backend, events) = poll_until(
        backend,
        "task:created",
        |backend| backend.poll_events(),
        |events| {
            events
                .iter()
                .any(|event| event.event_type() == OrchestratorEventType::TaskCreated)
        },
    )
    .await;
    assert!(!events.is_empty());
    drop(temp);
}

#[tokio::test(flavor = "multi_thread")]
async fn poll_history_delivers_the_two_batches_newest_runs_first() {
    let (temp, engine) = project().await;

    // Twelve finished runs; only ten are read, three in the first batch and
    // seven in the second.
    for index in 0..12u32 {
        let run = Run {
            id: format!("run_{index:02}"),
            task_id: format!("tsk_{index:02}"),
            agent_id: "agt_1".into(),
            attempt: 1,
            status: if index % 2 == 0 {
                RunStatus::Succeeded
            } else {
                RunStatus::Failed
            },
            // Ascending, so run_11 is the newest.
            started_at: orch_core::clock::iso_from_epoch_ms(
                1_700_000_000_000 + index as i64 * 1000,
            ),
            finished_at: None,
            workspace_path: "/tmp/ws".into(),
            prompt: "p".into(),
            pid: None,
            process_start: None,
            error: None,
            error_kind: None,
            tokens: None,
        };
        engine.save_run(run.clone()).await;
        engine
            .append_event(
                &run,
                RunEvent {
                    timestamp: run.started_at.clone(),
                    event_type: RunEventType::AgentOutput,
                    data: serde_json::Value::String(format!("line {index}")),
                },
            )
            .await;
    }
    // A `preparing` run is not history: only succeeded/failed are kept.
    engine
        .save_run(Run {
            id: "run_preparing".into(),
            task_id: "tsk_p".into(),
            agent_id: "agt_1".into(),
            attempt: 1,
            status: RunStatus::Preparing,
            started_at: orch_core::clock::iso_from_epoch_ms(1_800_000_000_000),
            finished_at: None,
            workspace_path: "/tmp/ws".into(),
            prompt: "p".into(),
            pid: None,
            process_start: None,
            error: None,
            error_kind: None,
            tokens: None,
        })
        .await;

    let backend = launch(Arc::clone(&engine)).await;

    // The load is spawned at launch; poll until both batches have landed.
    let mut batches: Vec<Vec<HistoryEntry>> = Vec::new();
    let mut backend = backend;
    for _ in 0..200 {
        let (returned, polled) = on_draw_thread(backend, |backend| backend.poll_history()).await;
        backend = returned;
        batches.extend(polled);
        if batches.len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    assert_eq!(batches.len(), 2, "expected a first and a second batch");
    // One event per run: three newest, then the next seven.
    assert_eq!(batches[0].len(), 3);
    assert_eq!(batches[1].len(), 7);

    let first_runs: Vec<&str> = batches[0]
        .iter()
        .map(|entry| entry.run_id.as_str())
        .collect();
    // Runs are selected newest-first, but each batch is sorted oldest-first
    // before delivery.
    assert_eq!(first_runs, vec!["run_09", "run_10", "run_11"]);
    assert!(
        batches[0]
            .windows(2)
            .all(|pair| pair[0].timestamp <= pair[1].timestamp)
    );
    assert!(
        !batches[1]
            .iter()
            .any(|entry| entry.run_id == "run_preparing")
    );

    let entry = &batches[0][2];
    assert_eq!(entry.run_id, "run_11");
    assert_eq!(entry.task_id, "tsk_11");
    assert_eq!(entry.agent_id, "agt_1");
    assert_eq!(entry.event_type, "agent_output");
    // The payload is the already-serialized string, not a re-encoded JSON
    // value.
    assert_eq!(entry.data, "line 11");

    drop(temp);
}

#[tokio::test(flavor = "multi_thread")]
async fn poll_history_is_empty_for_a_project_with_no_finished_runs() {
    let (temp, engine) = project().await;
    let backend = launch(Arc::clone(&engine)).await;

    tokio::time::sleep(Duration::from_millis(50)).await;
    let (_backend, batches) = on_draw_thread(backend, |backend| backend.poll_history()).await;
    assert!(batches.is_empty());

    drop(temp);
}

// `poll_model_catalog` has no test here on purpose: the first poll starts a
// real probe, which execs `claude --help`, `cursor-agent --list-models` and six
// more, and reads the developer's `~/.codex`. No test may touch the real HOME,
// and the property an earlier version of this test asserted — "not probed until
// polled" — is not a contract: the dashboard loads the catalog on mount,
// and `App::tick` polls on the very first tick, so the
// deferral only spares a facade consumer that never polls at all.

// ── watch mode = the daemon's dispatch switch (design D8) ────────────────

#[tokio::test(flavor = "multi_thread")]
async fn watch_and_pause_move_the_daemons_dispatch_switch() {
    let (temp, engine) = project().await;
    let backend = launch(Arc::clone(&engine)).await;
    let mut probe = engine.client().await;

    let (backend, started) = on_draw_thread(backend, |backend| backend.start_watch()).await;
    started.expect("/watch");
    assert!(probe.status().await.expect("status").dispatch.dispatch_on);

    let (_backend, paused) = on_draw_thread(backend, |backend| backend.stop_watch()).await;
    paused.expect("/pause");
    assert!(!probe.status().await.expect("status").dispatch.dispatch_on);
    drop(temp);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_run_comes_back_to_the_caller() {
    let (temp, engine) = project().await;
    let backend = launch(Arc::clone(&engine)).await;

    // The dashboard has no renderer for `orchestrator:error`, so a refusal
    // that is knowable before any agent starts must be this call's result
    // (BACKEND.md §3).
    let (backend, refused) =
        on_draw_thread(backend, |backend| backend.run_task("tsk_missing")).await;
    let error = refused.expect_err("a missing task cannot run");
    assert_eq!(error, "task is not eligible for launch");
    // An ordinary refusal does not end the session.
    assert_eq!(backend.session_loss().failure(), None);
    close_off_the_runtime(backend).await;
    drop(temp);
}

/// Drop the dashboard off the runtime, as the product's draw thread does. A
/// backend that has sent a launch waits for its observer with `block_on` when
/// it is dropped, and that panics on a runtime thread.
async fn close_off_the_runtime(backend: DaemonBackend) {
    tokio::task::spawn_blocking(move || drop(backend))
        .await
        .expect("drop the dashboard off the runtime");
}

/// The shell agent the dispatch tests launch: a real child that waits.
async fn sleeper(engine: &TestDaemon) -> (orch_domain::Agent, orch_domain::Task) {
    let mut client = engine.client().await;
    let root = engine.root().to_str().expect("utf-8 root").to_owned();
    let agent = client
        .request(
            serde_json::from_value::<orch_proto::ops::args::AgentCreateArgs>(serde_json::json!({
                "name": "sleeper", "adapter": "shell", "command": "exec /bin/sleep 60",
                "workspace_mode": "shared",
                "env": [{"name": "HOME", "value": root},
                        {"name": "PATH", "value": "/usr/bin:/bin"}]
            }))
            .expect("agent args"),
        )
        .await
        .expect("create the sleeper")
        .agent;
    let task = client
        .request(
            serde_json::from_value::<orch_proto::ops::args::TaskCreateArgs>(
                serde_json::json!({"title": "sleep", "assignee": agent.id}),
            )
            .expect("task args"),
        )
        .await
        .expect("create the task");
    (agent, task)
}

/// R10 through the dashboard: `run` launches a real child in the daemon and
/// returns without waiting for it; `cancel` stops that live process before it
/// answers, whichever client asked.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_from_the_dashboard_kills_the_live_agent_process() {
    // The harness's stand-in image cannot launch an agent; use the real one.
    let (temp, engine) = project_with(
        orch_daemon::testing::DaemonHarness::builder()
            .maintenance_timer(false)
            .agent_image(env!("CARGO_BIN_EXE_orch")),
    )
    .await;
    let (_agent, task) = sleeper(&engine).await;
    let backend = launch(Arc::clone(&engine)).await;

    let id = task.id.clone();
    let (backend, ran) = on_draw_thread(backend, move |backend| backend.run_task(&id)).await;
    ran.expect("run the task");
    cancel_kills_the_agent(&engine, backend, &task.id).await;
    drop(temp);
}

/// CHANGED CONTROL, no conversion credit for the case above: the daemon's own
/// dispatch starts the agent instead of the dashboard's `run`. It proves only
/// the cancel: a live process, dead when `cancel` answers.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_from_the_dashboard_kills_an_agent_the_dispatch_switch_started() {
    let temp = project_tree();
    let engine = Arc::new(
        TestDaemon::start(
            temp.path(),
            orch_daemon::testing::DaemonHarness::builder()
                .maintenance_timer(false)
                .with_automatic_scheduling()
                .agent_image(env!("CARGO_BIN_EXE_orch")),
        )
        .await,
    );
    engine
        .configure(&[("scheduling.poll_interval_ms", "100")])
        .await;
    let (_agent, task) = sleeper(&engine).await;
    let backend = launch(Arc::clone(&engine)).await;
    dispatch_on(&engine).await;
    cancel_kills_the_agent(&engine, backend, &task.id).await;
    drop(temp);
}

async fn dispatch_on(engine: &TestDaemon) {
    let state = engine
        .client()
        .await
        .dispatch(orch_proto::ops::args::DispatchSwitch::On)
        .await
        .expect("turn dispatch on");
    assert!(state.dispatch_on);
}

/// Whether `pid` still names a process, a zombie included.
fn alive(pid: u32) -> bool {
    let pid = nix::unistd::Pid::from_raw(i32::try_from(pid).expect("PID fits pid_t"));
    nix::sys::signal::kill(pid, None) != Err(nix::errno::Errno::ESRCH)
}

/// Wait for the task's live agent, cancel it from the dashboard, and require
/// the process to be gone by the time the cancel has answered.
async fn cancel_kills_the_agent(engine: &TestDaemon, backend: DaemonBackend, task: &str) {
    let mut pid = None;
    for _ in 0..3_000 {
        pid = engine.runs(task).await.iter().find_map(|run| run.pid);
        if pid.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let pid = pid.expect("the daemon launched the task");
    assert!(alive(pid), "the agent is running");

    let id = task.to_owned();
    let (backend, cancelled) =
        on_draw_thread(backend, move |backend| backend.cancel_task(&id)).await;
    cancelled.expect("cancel");
    assert!(
        !alive(pid),
        "cancel answered while the agent process was still alive"
    );
    assert_eq!(engine.task(task).await.status, TaskStatus::Cancelled);
    close_off_the_runtime(backend).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_reads_the_daemons_current_state_every_time() {
    let (temp, engine) = project().await;
    let backend = launch(Arc::clone(&engine)).await;
    let (backend, before) = on_draw_thread(backend, |backend| backend.refresh_state()).await;
    assert_ne!(before.expect("state").onboarding_completed, Some(true));

    // Another client changes it.
    let mut other = engine.client().await;
    other
        .request(orch_proto::ops::args::StateCompleteOnboardingArgs {})
        .await
        .expect("complete onboarding");

    let (_backend, after) = on_draw_thread(backend, |backend| backend.refresh_state()).await;
    assert_eq!(after.expect("state").onboarding_completed, Some(true));
    drop(temp);
}

// ── no daemon (goal row 3; spec R4–R6) ───────────────────────────────────

const LOSS_TIMEOUT: Duration = Duration::from_secs(10);
const DAEMON_UNREACHABLE: &str = "the orch daemon is no longer reachable";
// The request deadline records the same warning as a lost reply, so the two
// waits on a lost reply, for the relay and for the call, must end before it.
const _: () =
    assert!(2 * LOSS_TIMEOUT.as_secs() < orch_cli::tui::backend::REQUEST_TIMEOUT.as_secs());

#[derive(Clone, Copy)]
enum LostLane {
    Observation,
    MutationReply,
}

/// Gate only the selected lane. Both lanes still use the synthetic daemon for
/// handshake and bootstrap, and the eager history connection can finish
/// normally. The gate is a relay on a socket of its own, so the dashboard
/// opens its sessions exactly as it does in production.
async fn launch_with_loss_gate(
    daemon: &TestDaemon,
    lane: LostLane,
) -> (DaemonBackend, Arc<AtomicBool>, LossGate) {
    let target = match lane {
        LostLane::Observation => 0,
        LostLane::MutationReply => 1,
    };
    let scratch = tui_support::short_scratch();
    let relayed = scratch.path().join("s");
    let listener = tokio::net::UnixListener::bind(&relayed).expect("relay socket");
    let mut config = daemon.client_config();
    let socket = config.socket.replace(relayed).expect("fixture socket");
    assert_eq!(socket.parent(), config.test_socket_root.as_deref());
    config.test_socket_root = Some(scratch.path().to_path_buf());
    let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
    let accept = tokio::spawn(async move {
        // Launch subscribes first, opens the foreground client second, and
        // starts history only after bootstrap.
        for opened in 0..=u32::MAX {
            let (mut client, _) = listener.accept().await.expect("relay accept");
            let mut server = tokio::net::UnixStream::connect(&socket)
                .await
                .expect("synthetic daemon socket");
            if opened == target {
                let (trigger, triggered) = tokio::sync::oneshot::channel();
                let task = tokio::spawn(relay_until_loss(lane, client, server, triggered));
                send.send((trigger, task))
                    .unwrap_or_else(|_| panic!("loss gate receiver dropped before launch"));
            } else {
                tokio::spawn(async move {
                    let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
                });
            }
        }
    });
    let stop = Arc::new(AtomicBool::new(false));
    let backend = DaemonBackend::launch(
        orch_cli::tui::Connector::from_config(config, orch_proto::handshake::CallerKind::Tui),
        "9.9.9",
        daemon.root().to_path_buf(),
        Arc::clone(&stop),
    )
    .await
    .expect("launch");
    let (trigger, task) = receive.try_recv().expect("selected transport was gated");
    let gate = LossGate {
        trigger: Some(trigger),
        task,
        accept,
        _scratch: scratch,
    };
    (backend, stop, gate)
}

struct LossGate {
    trigger: Option<tokio::sync::oneshot::Sender<tokio::sync::oneshot::Sender<()>>>,
    task: tokio::task::JoinHandle<()>,
    accept: tokio::task::JoinHandle<()>,
    _scratch: tempfile::TempDir,
}

impl LossGate {
    async fn arm(&mut self) {
        let (ready, armed) = tokio::sync::oneshot::channel();
        self.trigger
            .take()
            .expect("trigger once")
            .send(ready)
            .unwrap();
        tokio::time::timeout(LOSS_TIMEOUT, armed)
            .await
            .expect("relay armed the loss")
            .expect("relay acknowledged the trigger");
    }

    async fn join(&mut self) {
        tokio::time::timeout(LOSS_TIMEOUT, &mut self.task)
            .await
            .expect("gated relay closed")
            .expect("gated relay succeeded");
    }
}

impl Drop for LossGate {
    fn drop(&mut self) {
        self.task.abort();
        self.accept.abort();
    }
}

async fn relay_until_loss(
    lane: LostLane,
    mut relay: tokio::net::UnixStream,
    mut server: tokio::net::UnixStream,
    triggered: tokio::sync::oneshot::Receiver<tokio::sync::oneshot::Sender<()>>,
) {
    use orch_proto::{frame::MAX_FRAME_BYTES, ndjson::FrameReader};
    use tokio::io::{AsyncWriteExt, BufReader};

    let ready = tokio::select! {
        result = triggered => result.expect("test triggered the loss gate"),
        result = tokio::io::copy_bidirectional(&mut relay, &mut server) => {
            panic!("gated connection closed before the test triggered loss: {result:?}");
        }
    };
    ready.send(()).expect("test is waiting for the gate");
    if matches!(lane, LostLane::MutationReply) {
        // The test arms the relay after bootstrap and waits for readiness
        // before sending the mutation, so no request bytes are in transit
        // when the bidirectional copy is cancelled.
        let mut request = FrameReader::new(BufReader::new(&mut relay))
            .read_line(MAX_FRAME_BYTES)
            .await
            .expect("read mutation frame")
            .expect("mutation frame");
        request.push(b'\n');
        server.write_all(&request).await.expect("forward mutation");
        FrameReader::new(BufReader::new(&mut server))
            .read_line(MAX_FRAME_BYTES)
            .await
            .expect("read daemon reply")
            .expect("daemon replied to mutation");
    }
    // EOF reaches only the gated client. In the mutation case the daemon
    // has replied, but the client has received none of that reply.
}

async fn wait_for_session_stop(stop: &AtomicBool) {
    tokio::time::timeout(LOSS_TIMEOUT, async {
        while !stop.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the draw loop stopped without a foreground call");
}

#[tokio::test(flavor = "multi_thread")]
async fn observation_loss_first_freezes_the_restart_message() {
    let temp = project_tree();
    let daemon = TestDaemon::start_default(temp.path()).await;
    let (backend, stop, mut gate) = launch_with_loss_gate(&daemon, LostLane::Observation).await;
    gate.arm().await;
    gate.join().await;
    wait_for_session_stop(&stop).await;

    let expected = format!(
        "  ✕ No orch daemon is running for {} (connection lost)\n    Start it with: orch daemon start",
        daemon.root().display()
    );
    let loss = backend.session_loss();
    assert_eq!(loss.failure().as_deref(), Some(expected.as_str()));

    let (backend, later) = on_draw_thread(backend, |backend| backend.refresh_tasks()).await;
    assert_eq!(later.unwrap_err(), DAEMON_UNREACHABLE);
    assert_eq!(loss.failure().as_deref(), Some(expected.as_str()));
    drop(backend);
    tokio::time::timeout(LOSS_TIMEOUT, daemon.shutdown())
        .await
        .expect("synthetic daemon shut down");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_mutation_reply_lost_first_freezes_the_unknown_outcome_warning() {
    const TITLE: &str = "Synthetic task with a lost reply";

    let temp = project_tree();
    let daemon = TestDaemon::start_default(temp.path()).await;
    let (backend, stop, mut gate) = launch_with_loss_gate(&daemon, LostLane::MutationReply).await;
    gate.arm().await;

    let call = tokio::spawn(on_draw_thread(backend, |backend| {
        backend.create_task(TITLE, CreateTaskOpts::default())
    }));
    gate.join().await;
    let (backend, result) = tokio::time::timeout(LOSS_TIMEOUT, call)
        .await
        .expect("the draw call ended on the lost reply")
        .expect("draw call task");
    assert_eq!(result.unwrap_err(), DAEMON_UNREACHABLE);
    assert!(stop.load(Ordering::SeqCst));
    let expected = format!(
        "  ✕ Cannot confirm the orch request outcome for {} (request outcome unknown)\n    the request may have been applied; inspect state before retrying.",
        daemon.root().display()
    );
    let loss = backend.session_loss();
    assert_eq!(loss.failure().as_deref(), Some(expected.as_str()));

    let (backend, later) = on_draw_thread(backend, |backend| {
        backend.create_task(TITLE, CreateTaskOpts::default())
    })
    .await;
    assert_eq!(later.unwrap_err(), DAEMON_UNREACHABLE);
    let tasks = daemon.tasks().await;
    let titles: Vec<_> = tasks.iter().map(|task| task.title.as_str()).collect();
    assert_eq!(titles, [TITLE], "the lost mutation applied only once");
    assert_eq!(loss.failure().as_deref(), Some(expected.as_str()));
    drop(backend);
    tokio::time::timeout(LOSS_TIMEOUT, daemon.shutdown())
        .await
        .expect("synthetic daemon shut down");
}

#[test]
fn session_loss_keeps_the_first_record_after_a_late_failure_in_either_order() {
    use orch_cli::tui::backend::SessionLoss;
    use orch_proto::error::NoDaemonDetail;

    let render =
        |detail| orch_client::NoDaemon::no_daemon("synthetic-project", detail).render(false);
    let observation = render(NoDaemonDetail::ConnectionLost);
    let mutation = render(NoDaemonDetail::RequestOutcomeUnknown);
    for (first, late) in [(&observation, &mutation), (&mutation, &observation)] {
        let loss = SessionLoss::new(Arc::new(AtomicBool::new(false)));
        loss.record(first.clone());
        loss.record(late.clone());
        assert_eq!(loss.failure().as_ref(), Some(first));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn daemon_shutdown_stops_the_session_without_a_foreground_call() {
    let temp = project_tree();
    let daemon = TestDaemon::start_default(temp.path()).await;
    let stop = Arc::new(AtomicBool::new(false));
    let backend = DaemonBackend::launch(
        daemon.connector(),
        "9.9.9",
        daemon.root().to_path_buf(),
        Arc::clone(&stop),
    )
    .await
    .expect("launch");
    let loss = backend.session_loss();
    tokio::time::timeout(LOSS_TIMEOUT, daemon.shutdown())
        .await
        .expect("synthetic daemon shut down");
    // Observation and eager history are both allowed to report shutdown.
    // Their relative order is irrelevant to whether an idle dashboard stops.
    wait_for_session_stop(&stop).await;
    let first = loss.failure().expect("shutdown recorded a session failure");

    let (_backend, later) = on_draw_thread(backend, |backend| backend.refresh_goals()).await;
    assert_eq!(later.unwrap_err(), DAEMON_UNREACHABLE);
    assert_eq!(loss.failure().as_deref(), Some(first.as_str()));
}

#[tokio::test(flavor = "multi_thread")]
async fn launching_with_no_daemon_is_the_frozen_message_and_exit_seven() {
    let temp = project_tree();
    let scratch = tui_support::short_scratch();
    let root = temp.path().canonicalize().expect("root");
    let connector = tui_support::absent_daemon_connector(&root, scratch.path());

    let error = DaemonBackend::launch(
        connector,
        "9.9.9",
        root.clone(),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
    )
    .await
    .expect_err("no daemon answers");
    assert_eq!(error.exit_code(), 7);
    assert_eq!(
        error.render(false),
        format!(
            "  ✕ No orch daemon is running for {} (no socket)\n    Start it with: orch daemon start",
            root.display()
        )
    );
    // A stale socket file (nothing accepts on it) is the same message with
    // its own detail.
    let stale = std::os::unix::net::UnixListener::bind(scratch.path().join("s")).expect("bind");
    drop(stale);
    let error = DaemonBackend::launch(
        tui_support::absent_daemon_connector(&root, scratch.path()),
        "9.9.9",
        root.clone(),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
    )
    .await
    .expect_err("a stale socket answers nothing");
    assert_eq!(error.exit_code(), 7);
    let text = error.render(false);
    assert!(text.contains("No orch daemon is running for"), "{text}");
    assert!(text.ends_with("Start it with: orch daemon start"), "{text}");
    drop(temp);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_daemon_of_another_protocol_names_both_versions_and_the_restart() {
    let temp = project_tree();
    let daemon = TestDaemon::start(
        temp.path(),
        orch_daemon::testing::DaemonHarness::builder()
            .maintenance_timer(false)
            .versions(orch_proto::v3::PROTOCOL + 1, "0.99.0"),
    )
    .await;
    let error = DaemonBackend::launch(
        daemon.connector(),
        "9.9.9",
        daemon.root().to_path_buf(),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
    )
    .await
    .expect_err("skew is refused");
    assert_eq!(error.exit_code(), 7);
    let text = error.render(false);
    assert!(text.contains("daemon is orch 0.99.0 protocol"), "{text}");
    assert!(
        text.ends_with("Start it with: orch daemon stop, then orch daemon start"),
        "{text}"
    );
    drop(temp);
}

// ── Timings (R11, R15) ───────────────────────────────────────────────────

/// A round instant with room either side; every number below is an offset
/// from it, so the assertions read as the durations they are.
const TIMING_BASE: i64 = 1_700_000_000_000;

fn at(offset_ms: i64) -> String {
    orch_core::clock::iso_from_epoch_ms(TIMING_BASE + offset_ms)
}

/// A run record for `task_id` started at `started_at`, which is the only
/// field the timings read. The id is a counter because a run id is a
/// filename: an ISO timestamp in it is rejected as an identifier.
fn timing_run(task_id: &str, started_at: &str) -> Run {
    static SEQ: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    Run {
        id: format!("run_{seq:04}"),
        task_id: task_id.to_owned(),
        started_at: started_at.to_owned(),
        ..orch_core::test_support::make_run()
    }
}

/// A task whose status and last update the timings read; the store never
/// sees it, because `refresh_timings` is told which entities a refresh
/// committed.
fn timing_task(id: &str, status: TaskStatus, updated_at: &str) -> orch_domain::Task {
    orch_domain::Task {
        id: id.to_owned(),
        status,
        updated_at: updated_at.to_owned(),
        ..orch_core::test_support::make_task()
    }
}

/// Task Started is the earliest **retained** run start, from every run record
/// on disk plus the live `running` entry — never the ten-run history sample,
/// which cannot see an old first attempt.
#[tokio::test(flavor = "multi_thread")]
async fn task_start_times() {
    let (temp, engine) = project().await;
    // `run.timings` samples this, so the test holds it. CHANGED: a held sample
    // in place of the harness clock, which the joined read does not take.
    let sample = orch_daemon::testing::hold_timing_sample(TIMING_BASE + 9_000);

    // CHANGED: SQLite has no state document, so a live attempt is its run
    // record; and it stores no unreadable time, so those two rows are proved
    // in `ops/timings_reply/tests.rs`.
    let tasks = vec![
        timing_task("tsk_retry", TaskStatus::InProgress, &at(3_000)),
        // Dispatched, only the live attempt's record written.
        timing_task("tsk_live", TaskStatus::InProgress, &at(4_000)),
        timing_task("tsk_cold", TaskStatus::Todo, &at(0)),
        timing_task("tsk_old", TaskStatus::Done, &at(60_500)),
        timing_task("tsk_future", TaskStatus::InProgress, &at(9_500)),
    ];
    for task in &tasks {
        engine
            .put("save the task", Entity::Task(Box::new(task.clone())))
            .await;
    }

    // A retried task: two runs, and a third attempt live.
    for offset in [1_000, 3_000, 4_000] {
        engine.save_run(timing_run("tsk_retry", &at(offset))).await;
    }
    engine.save_run(timing_run("tsk_live", &at(4_000))).await;
    // The oldest run in the project, plus a much later retry. Ten newer runs
    // follow, so this first start is outside any ten-run sample.
    for offset in [500, 40_000] {
        engine.save_run(timing_run("tsk_old", &at(offset))).await;
    }
    for index in 0..10 {
        engine
            .save_run(timing_run("tsk_fill", &at(10_000 + index * 1_000)))
            .await;
    }
    engine.save_run(timing_run("tsk_future", &at(9_500))).await;

    let backend = launch(Arc::clone(&engine)).await;
    let (backend, near) = on_draw_thread(backend, |backend| {
        backend.refresh_timings(&[], &[], None, 0).expect("timings")
    })
    .await;
    sample.set_ms(TIMING_BASE + 9_000_000);
    let (_backend, far) = on_draw_thread(backend, |backend| {
        backend.refresh_timings(&[], &[], None, 0).expect("timings")
    })
    .await;
    assert_eq!(near.sampled_at_ms, TIMING_BASE + 9_000);

    let timing = |snapshot: &orch_tui::backend::TimingSnapshot, id: &str| {
        let timing = snapshot.tasks[id];
        (
            timing.started_at_ms.map(|ms| ms - TIMING_BASE),
            timing.elapsed_ms,
        )
    };

    // The earliest run wins over the later retry and over the live attempt.
    assert_eq!(timing(&near, "tsk_retry"), (Some(1_000), Some(8_000)));
    // Live only: the live attempt is the start.
    assert_eq!(timing(&near, "tsk_live"), (Some(4_000), Some(5_000)));
    // Never started is blank, not a zero-length run.
    assert_eq!(timing(&near, "tsk_cold"), (None, None));
    // Outside any ten-run sample, and still the start.
    assert_eq!(timing(&near, "tsk_old"), (Some(500), Some(60_000)));
    // A terminal span ends at the last update, so `now` cannot move it.
    assert_eq!(timing(&far, "tsk_old"), (Some(500), Some(60_000)));
    // A start in the future clamps to zero rather than going negative.
    assert_eq!(timing(&near, "tsk_future"), (Some(9_500), Some(0)));
    assert_eq!(timing(&far, "tsk_future"), (Some(9_500), Some(8_990_500)));

    drop(temp);
}

/// The `Elapsed*` contract (R15): a terminal row's span ends at its **last
/// update**, so `now` never moves it and a later metadata edit does — through
/// the real `TaskService`/`GoalService` update paths, and the same after a
/// fresh backend reopens the project.
///
/// CHANGED WINDOW: SQLite storage writes its own clock, so no test clock holds
/// the updates. Each span is compared exactly with the stored times, and the
/// edit comes a few milliseconds after the end, not a day.
#[tokio::test(flavor = "multi_thread")]
async fn terminal_elapsed_follows_last_update_edits() {
    const DAY: i64 = 86_400_000;
    let ms = |text: &str| epoch_ms_from_iso(text).expect("a stored time");

    let (temp, engine) = project().await;
    let task = engine.create_task("Terminal task").await;
    let goal = engine.create_goal("Terminal goal").await;
    // The goal starts when it was created; the task's start is its run record,
    // at the same instant.
    let start = ms(&goal.created_at);
    engine
        .save_run(Run {
            status: RunStatus::Succeeded,
            ..timing_run(&task.id, &goal.created_at)
        })
        .await;

    // Both end through the real status transitions.
    tokio::time::sleep(Duration::from_millis(20)).await;
    engine.cancel_task(&task.id).await;
    engine
        .set_goal_status(&goal.id, GoalStatus::Abandoned)
        .await;
    let spans_of = async |engine: &TestDaemon| {
        let task = engine.task(&task.id).await;
        let goals = engine.goals().await;
        let updated = goals[0].updated_at.as_deref().expect("an updated goal");
        (
            Some(ms(&task.updated_at) - start),
            Some(ms(updated) - start),
        )
    };
    let ended = spans_of(&engine).await;
    let ended_ms = start + ended.0.expect("ended");

    let backend = launch(Arc::clone(&engine)).await;
    let (backend, spans) = on_draw_thread(backend, move |backend| {
        let at_end = timing_spans(backend, ended_ms);
        // `now` alone, a tick and a whole day later: a terminal span is
        // frozen against the clock.
        let later = timing_spans(backend, ended_ms + 2_000);
        let much_later = timing_spans(backend, start + DAY);
        (at_end, later, much_later)
    })
    .await;
    assert_eq!(spans.0, ended, "at the last update");
    assert_eq!(spans.1, ended, "two seconds later");
    assert_eq!(spans.2, ended, "a day later");

    // A title edit moves `updated_at`, and with it the span. That is the
    // disclosed behaviour, not a completion duration.
    tokio::time::sleep(Duration::from_millis(20)).await;
    let (task_id, goal_id) = (task.id.clone(), goal.id.clone());
    let (backend, edited) = on_draw_thread(backend, move |backend| {
        backend
            .update_task(
                &task_id,
                TaskFields {
                    title: Some("Terminal task, retitled".into()),
                    ..Default::default()
                },
            )
            .expect("edit task");
        backend
            .update_goal(
                &goal_id,
                GoalFields {
                    title: Some("Terminal goal, retitled".into()),
                    ..Default::default()
                },
            )
            .expect("edit goal");
        timing_spans(backend, start + DAY)
    })
    .await;
    assert_eq!(
        edited,
        spans_of(&engine).await,
        "the edit moved the last update, so the span follows it"
    );
    assert!(
        edited.0 > ended.0 && edited.1 > ended.1,
        "{edited:?} {ended:?}"
    );
    drop(backend);

    // A fresh dashboard over the same daemon reads the same spans: the value
    // comes from `updated_at` in the store, not from anything the session held.
    let backend = launch(Arc::clone(&engine)).await;
    let (_backend, reread) =
        on_draw_thread(backend, move |backend| timing_spans(backend, start + DAY)).await;
    assert_eq!(reread, edited, "a fresh backend over the same store");

    drop(temp);
}

/// The one task's and the one goal's `Elapsed*` span at `now_ms`, read the way
/// a refresh does: entities first, then the timings for them.
fn timing_spans(backend: &mut DaemonBackend, now_ms: i64) -> (Option<i64>, Option<i64>) {
    let tasks = backend.refresh_tasks().expect("tasks");
    let goals = backend.refresh_goals().expect("goals");
    let state = backend.refresh_state().expect("state");
    let snapshot = backend
        .refresh_timings(&tasks, &goals, Some(&state), now_ms)
        .expect("timings");
    (
        snapshot.tasks[&tasks[0].id].elapsed_ms,
        snapshot.goals[&goals[0].id].elapsed_ms,
    )
}

/// An unreadable run record fails the refresh. The dashboard then shows
/// "Task timings unavailable" and leaves every span unknown, rather than
/// asserting that nothing ever started.
#[tokio::test(flavor = "multi_thread")]
async fn refresh_timings_reports_an_unreadable_run_store() {
    let (temp, engine) = project().await;
    engine.save_run(timing_run("tsk_1", &at(0))).await;

    let backend = launch(Arc::clone(&engine)).await;
    // CHANGED: SQLite storage has no run file to corrupt, so the daemon's read
    // of its runs is failed instead, and the error names that fault's category.
    let fault = orch_daemon::testing::fail_run_reads();
    let (_backend, error) = on_draw_thread(backend, |backend| {
        let tasks = backend.refresh_tasks().expect("tasks");
        backend
            .refresh_timings(&tasks, &[], None, TIMING_BASE)
            .err()
    })
    .await;
    drop(fault);
    let error = error.expect("an unreadable run store is an error");
    assert!(error.contains("storage unavailable"), "{error}");

    drop(temp);
}

// ---------------------------------------------------------------------------
// `orch web`'s daemon preflight (plan Q0b): the page and the websocket answer
// 503 with the frozen text while no daemon answers. Served over a real TCP
// listener exactly as `orch web` serves it; the pty command is never reached.
// ---------------------------------------------------------------------------

const WEB_TOKEN: &str = "0123456789abcdef0123456789abcdef";

async fn serve_web(
    auth: orch_cli::web::Auth,
    connector: orch_cli::tui::Connector,
) -> std::net::SocketAddr {
    use orch_cli::web::{HostPolicy, SpawnSpec, WebState, router};
    let state = Arc::new(WebState::new(
        &auth,
        HostPolicy::new(true, Vec::new()),
        SpawnSpec {
            program: "/nonexistent/never-run".into(),
            args: Vec::new(),
            cwd: std::env::temp_dir(),
        },
        connector,
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let service = router(state).into_make_service_with_connect_info::<std::net::SocketAddr>();
    tokio::spawn(async move {
        let _ = axum::serve(listener, service).await;
    });
    addr
}

/// One HTTP/1.1 GET; the whole raw response.
async fn web_get(addr: std::net::SocketAddr, path: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(addr).await.expect("connect");
    let request = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.expect("write");
    let mut raw = String::new();
    stream.read_to_string(&mut raw).await.expect("read");
    raw
}

fn status_line(raw: &str) -> &str {
    raw.lines().next().unwrap_or_default()
}

fn body(raw: &str) -> &str {
    raw.split_once("\r\n\r\n").map_or("", |(_, body)| body)
}

#[tokio::test(flavor = "multi_thread")]
async fn web_without_a_daemon_answers_503_with_the_frozen_message() {
    let temp = project_tree();
    let scratch = tui_support::short_scratch();
    let root = temp.path().canonicalize().expect("root");
    let addr = serve_web(
        orch_cli::web::Auth::Token(WEB_TOKEN.into()),
        tui_support::absent_daemon_web_connector(&root, scratch.path()),
    )
    .await;

    let raw = web_get(addr, &format!("/?token={WEB_TOKEN}")).await;
    assert_eq!(
        status_line(&raw),
        "HTTP/1.1 503 Service Unavailable",
        "{raw}"
    );
    assert!(
        raw.to_ascii_lowercase()
            .contains("content-type: text/plain; charset=utf-8"),
        "{raw}"
    );
    assert_eq!(
        body(&raw),
        format!(
            "  ✕ No orch daemon is running for {} (no socket)\n    Start it with: orch daemon start\n",
            root.display()
        )
    );
    // The websocket route is behind the same preflight.
    let raw = web_get(addr, &format!("/ws?token={WEB_TOKEN}")).await;
    assert_eq!(
        status_line(&raw),
        "HTTP/1.1 503 Service Unavailable",
        "{raw}"
    );

    // Without the credential the answer is the credential failure: the
    // project path is never shown to a request that did not authenticate.
    let raw = web_get(addr, "/?token=wrong").await;
    assert_eq!(status_line(&raw), "HTTP/1.1 401 Unauthorized", "{raw}");
    assert!(!raw.contains(&root.display().to_string()), "{raw}");
    // The static assets carry no state and stay reachable.
    let raw = web_get(addr, "/xterm.css").await;
    assert_eq!(status_line(&raw), "HTTP/1.1 200 OK");
    drop(temp);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_open_web_server_answers_503_without_naming_the_project() {
    let temp = project_tree();
    let scratch = tui_support::short_scratch();
    let root = temp.path().canonicalize().expect("root");
    let addr = serve_web(
        orch_cli::web::Auth::Open,
        tui_support::absent_daemon_web_connector(&root, scratch.path()),
    )
    .await;
    let raw = web_get(addr, "/").await;
    assert_eq!(
        status_line(&raw),
        "HTTP/1.1 503 Service Unavailable",
        "{raw}"
    );
    assert_eq!(body(&raw), "orch daemon unavailable\n");
    assert!(!raw.contains(&root.display().to_string()), "{raw}");
    drop(temp);
}

#[tokio::test(flavor = "multi_thread")]
async fn web_serves_the_page_while_the_daemon_answers_and_503_once_it_stops() {
    let (temp, daemon) = project().await;
    let addr = serve_web(
        orch_cli::web::Auth::Token(WEB_TOKEN.into()),
        daemon.web_connector(),
    )
    .await;
    let raw = web_get(addr, &format!("/?token={WEB_TOKEN}")).await;
    assert_eq!(status_line(&raw), "HTTP/1.1 200 OK", "{raw}");

    let socket_dir = daemon
        .harness()
        .socket()
        .and_then(std::path::Path::parent)
        .expect("socket dir")
        .to_path_buf();
    let daemon = Arc::try_unwrap(daemon).unwrap_or_else(|_| panic!("one owner"));
    daemon.shutdown().await;
    // The harness removes its private socket directory on stop; a real
    // project's socket directory outlives its daemon, so put it back (empty)
    // to leave exactly "the daemon went away".
    std::fs::create_dir_all(&socket_dir).expect("recreate the socket dir");
    let raw = web_get(addr, &format!("/?token={WEB_TOKEN}")).await;
    assert_eq!(
        status_line(&raw),
        "HTTP/1.1 503 Service Unavailable",
        "{raw}"
    );
    let text = body(&raw);
    assert!(text.contains("No orch daemon is running for"), "{text}");
    assert!(
        text.trim_end()
            .ends_with("Start it with: orch daemon start"),
        "{text}"
    );
    std::fs::remove_dir(&socket_dir).expect("remove the recreated socket dir");
    drop(temp);
}
