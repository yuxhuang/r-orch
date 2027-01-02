//! #1591: a cancel whose reply is lost on a real connection, sent again under
//! the same key to the next joined daemon of the same project.
//!
//! [`a_lost_merge_refusal_replays_after_a_joined_restart`] gives work out, so
//! it belongs to hosted CI alone. Its child is a script of this test and its
//! Git is parked by a hook of the invented repository. The pre-gate Stop case
//! and the two Stop cases at a completion cut also give out work and are hosted
//! only. The dispatch-off control uses no agent.
//!
//! The cuts are the three holds of `orch-engine/joined-cut-barrier` (E925),
//! handed to the runtime before its automatic loop starts.

use super::*;

use crate::ops::authorization::{Composed, fixture_facts, joined_front};
use orch_core::process::{EnvInheritance, ProcessManager, SpawnOptions, StdioMode};
use orch_core::store::{Entity, Filter, Lane, PageRequest, ReadSnapshot, Record, StorageExt};
use orch_domain::{Agent, ApprovalPolicy, Run, RunStatus, Task, TaskStatus, WorkspaceMode};
use orch_engine::container::{JoinedRequestHandle, NativeReadError};
use orch_proto::{
    error::{ErrorCode, Execution},
    v3::{
        page::Page,
        response::{ErrFrame3, OkFrame3},
        revision::Versioned,
    },
};
use serde_json::json;

const TASK: &str = "tsk_served1591";
const AGENT: &str = "agt_served1591";
const KEY: &str = "served-1591-lost-reply";
/// The same bytes every time: one request, sent again.
const CANCEL: &str = "{\"id\":7,\"key\":\"served-1591-lost-reply\",\
    \"req\":{\"op\":\"task.cancel\",\"args\":{\"id\":\"tsk_served1591\"}}}\n";
/// Each wait ends on something observed. A loaded host may take long to get
/// there; only a lost step runs this out.
const HANG: Duration = Duration::from_secs(120);
/// How long the cancel is watched for an answer while Git is parked.
const PARKED: Duration = Duration::from_secs(2);

async fn build_served(project: PathBuf, data: Arc<DataDir>) -> Result<NativeRuntime> {
    let environment = EnvSnapshot {
        base: vec![
            ("HOME".into(), project.as_os_str().into()),
            (
                "PATH".into(),
                std::env::join_paths([project.as_path(), Path::new("/usr/bin")])
                    .expect("the fixture path joins"),
            ),
            ("GIT_CONFIG_NOSYSTEM".into(), "1".into()),
            ("LANG".into(), "C.UTF-8".into()),
            ("LC_ALL".into(), "C.UTF-8".into()),
        ],
        forced: vec![],
    };
    NativeRuntime::build_checked(
        project.clone(),
        data,
        caller(),
        project.join("held-image"),
        environment,
        EngineSeams {
            global_config_path: Some(project.join("global.yml")),
            claude_prompt_directory: Some(project.join("claude-prompts")),
            ..Default::default()
        },
        |_| async { Ok(()) },
    )
    .await
}

/// The engine's end of one cut: it reports the arrival and waits.
type Cut = (oneshot::Sender<()>, oneshot::Receiver<()>);

/// This test's end of the same cut.
struct Held {
    arrived: oneshot::Receiver<()>,
    release: oneshot::Sender<()>,
}

impl Held {
    async fn arrived(&mut self) {
        timeout(HANG, &mut self.arrived)
            .await
            .expect("the runtime reaches the cut in time")
            .expect("the runtime holds at the cut");
    }

    fn release(self) {
        self.release
            .send(())
            .expect("the runtime still waits at the cut");
    }
}

fn cut() -> (Cut, Held) {
    let (arrive, arrived) = oneshot::channel();
    let (release, released) = oneshot::channel();
    ((arrive, released), Held { arrived, release })
}

/// The cuts one start arms. The default arms none.
#[derive(Default)]
struct Cuts {
    before_merge_warning: Option<Cut>,
    before_merge_git: Option<Cut>,
    before_cancel_gate: Option<Cut>,
}

/// One start of the whole daemon over the fixture, serving the joined front on
/// its socket. With `dispatch` true the automatic loop is the daemon's own.
async fn serve(fixture: &Fixture, dispatch: Option<bool>) -> (Startup, JoinedRequestHandle) {
    serve_armed(fixture, dispatch, Cuts::default()).await
}

async fn serve_armed(
    fixture: &Fixture,
    dispatch: Option<bool>,
    cuts: Cuts,
) -> (Startup, JoinedRequestHandle) {
    let control = Arc::new(StopControl {
        automatic: true,
        ..StopControl::new()
    });
    let config = fixture.config();
    let root = fixture.project.clone();
    let mut front = fixture.front();
    front.dispatch = dispatch;
    let (observe, observer) = oneshot::channel();
    front.serve = Box::new(move |runtime: &NativeRuntime, stop: &Arc<StopControl>| {
        runtime.arm_joined_cuts(
            cuts.before_merge_warning,
            cuts.before_merge_git,
            cuts.before_cancel_gate,
        );
        assert!(observe.send(runtime.joined_request_handle()).is_ok());
        Some(Server::joined(
            config,
            joined_front(
                runtime.joined_request_handle(),
                Composed {
                    project: caller().project,
                    instance: "composer-test".into(),
                    hub: Arc::default(),
                    boundary: Arc::default(),
                    clock: Arc::new(orch_infra::clock::SystemClock),
                    host: fixture_facts(
                        &root,
                        Box::new(|| Box::pin(async { panic!("no probes are asked for") })),
                        stop.clone(),
                    ),
                },
            ),
        ))
    });
    let project = fixture.project.clone();
    let mut startup = Startup::begin(
        control,
        fixture.locks(),
        fixture.listener(),
        front,
        injected().1,
        |_| Ok(()),
        move |data| build_served(project, data),
    );
    timeout(HANG, startup.wait_ready())
        .await
        .expect("the daemon starts in time")
        .expect("READY was published");
    (
        startup,
        observer
            .await
            .expect("the served runtime published its read handle"),
    )
}

/// Stop the daemon and wait until the next one may take its locks. Answers what
/// the stop reported, which a failed worker makes unclean.
async fn stop(fixture: &Fixture, mut startup: Startup, completed: usize, failed: usize) {
    startup.request_stop(Instant::now());
    let outcome = timeout(HANG, startup.wait_stopped())
        .await
        .expect("the daemon stops in time");
    released(fixture).await;
    let report = outcome
        .as_ref()
        .expect("the daemon joined its workers and closed storage")
        .as_ref()
        .expect("the started runtime returned its report");
    assert_eq!(
        *report,
        NativeShutdown {
            completed,
            failed,
            restart_remaining: 0,
            workspace_outstanding: Vec::new(),
        }
    );
}

async fn owner_session(fixture: &Fixture) -> Client {
    let mut client = connect(fixture, Some(joined_hello(&fixture.config()))).await;
    let welcome = reply(&mut client).await;
    assert!(
        matches!(welcome, Reply::Welcome(ref welcome) if welcome.compatible),
        "{welcome:?}"
    );
    client
}

async fn send(client: &mut Client, frame: &str) {
    within(client.get_mut().write_all(frame.as_bytes()))
        .await
        .expect("the daemon is reading");
}

/// Read the reply as a verifier and drop the client before acting on it.
async fn lose_reply(mut client: Client) -> String {
    assert!(client.buffer().is_empty(), "part of the reply was read");
    let line = answer(&mut client).await;
    assert!(line.ends_with('\n'), "the terminal frame must end with LF");
    drop(client);
    line
}

async fn answer(client: &mut Client) -> String {
    let mut line = String::new();
    let read = timeout(HANG, client.read_line(&mut line))
        .await
        .expect("the daemon answers in time")
        .expect("the socket is readable");
    assert!(read > 0, "the daemon closed the connection");
    line
}

/// Send the lost request again, twice, to the daemon now running.
async fn resend(fixture: &Fixture) -> String {
    let mut client = owner_session(fixture).await;
    send(&mut client, CANCEL).await;
    let first = answer(&mut client).await;
    send(&mut client, CANCEL).await;
    assert_eq!(answer(&mut client).await, first, "one key, one answer");
    first
}

/// Task, agent, run and ownership rows observed together in one snapshot.
#[derive(Debug, PartialEq)]
struct Rows {
    tasks: Vec<Record>,
    agents: Vec<Record>,
    runs: Vec<Record>,
    leases: usize,
    intents: usize,
}

impl Rows {
    fn task(&self) -> &Task {
        match &self.tasks[..] {
            [
                Record {
                    entity: Entity::Task(task),
                    ..
                },
            ] => task,
            other => panic!("one task was seeded: {other:?}"),
        }
    }

    fn run(&self) -> &Run {
        match &self.runs[..] {
            [
                Record {
                    entity: Entity::Run(run),
                    ..
                },
            ] => run,
            other => panic!("one run was expected: {other:?}"),
        }
    }

    fn run_revision(&self) -> u64 {
        self.runs[0].revision.get()
    }
}

fn open(fixture: &Fixture) -> SqliteStorage {
    let data =
        Arc::new(DataDir::acquire(&fixture.data, &fixture.holder).expect("the directory is free"));
    SqliteStorage::open(data, StorageOptions::default()).expect("open the fixture database")
}

/// A storage closes on its own thread: wait until it has let the directory go.
async fn released(fixture: &Fixture) {
    timeout(HANG, fixture.released())
        .await
        .expect("the directory is given back");
}

async fn rows(fixture: &Fixture) -> Rows {
    let storage = open(fixture);
    let view = storage.read(caller()).await.expect("read the fixture");
    let stored = snapshot_rows(view.as_ref()).await;
    drop(view);
    drop(storage);
    released(fixture).await;
    stored
}

async fn live_rows(handle: &JoinedRequestHandle) -> Rows {
    handle
        .read(caller(), |view| Box::pin(snapshot_rows(view)))
        .await
        .expect("take a private snapshot of the joined SQLite database")
}

async fn snapshot_rows(view: &dyn ReadSnapshot) -> Rows {
    let mut pages = Vec::new();
    for filter in [
        Filter::Tasks {
            status: None,
            goal: None,
        },
        Filter::Agents,
        Filter::Runs {
            task: None,
            agent: None,
            finished_since: None,
        },
    ] {
        let page = view
            .list(&filter, &PageRequest::default())
            .await
            .expect("list the fixture rows");
        assert!(page.next_cursor.is_none(), "the fixture exceeded one page");
        pages.push(page.items);
    }
    let [tasks, agents, runs] = pages.try_into().expect("three entity pages");
    let leases = view.read_leases().await.expect("read the leases").len();
    let intents = view
        .read_pending_intents(0, 10)
        .await
        .expect("read the intents")
        .len();
    Rows {
        tasks,
        agents,
        runs,
        leases,
        intents,
    }
}

async fn assert_served_run(client: &mut Client, stored: &Rows, error: Option<&str>) {
    let mut expected = stored.run().clone();
    expected.error = error.map(str::to_owned);
    let get = json!({"id": 8, "req": {"op": "run.get", "args": {"id": expected.id}}});
    send(client, &format!("{get}\n")).await;
    let get: OkFrame3 = serde_json::from_str(&answer(client).await).expect("run.get succeeds");
    assert_eq!(get.id.0.get(), 8);
    let got: Versioned<Run> =
        serde_json::from_str(get.ok.get()).expect("run.get returns a versioned run");
    assert_eq!(got.entity, expected, "run.get projection");
    assert_eq!(got.revision.get(), stored.run_revision());

    send(
        client,
        "{\"id\":9,\"req\":{\"op\":\"run.list\",\"args\":{}}}\n",
    )
    .await;
    let list: OkFrame3 = serde_json::from_str(&answer(client).await).expect("run.list succeeds");
    assert_eq!(list.id.0.get(), 9);
    let page: Page<Versioned<Run>> =
        serde_json::from_str(list.ok.get()).expect("run.list returns a versioned run page");
    assert_eq!(page.items, [got], "run.list projects the same row");
    assert!(page.next_cursor.is_none());
}

fn invented_task() -> Task {
    let mut task: Task = serde_json::from_value(json!({
        "id": TASK, "title": "Invented #1591 task", "description": "", "status": "todo",
        "priority": 2, "labels": [], "attempts": 0, "max_attempts": 3,
        "created_at": "2026-01-01T00:00:00.000Z", "updated_at": "2026-01-01T00:00:00.000Z"
    }))
    .expect("a valid invented task");
    task.workspace_mode = Some(WorkspaceMode::Worktree);
    task
}

/// An agent whose child commits one file on its own branch.
fn invented_agent(hold_child: bool) -> Agent {
    let mut agent: Agent = serde_json::from_value(json!({
        "id": AGENT, "name": AGENT, "adapter": "shell", "status": "idle", "autonomous": true,
        "config": {},
        "stats": {"tasks_completed": 0, "tasks_failed": 0, "total_runs": 0,
                  "total_runtime_ms": 0}
    }))
    .expect("a valid invented agent");
    agent.config.approval_policy = Some(ApprovalPolicy::Auto);
    let body = r#"
printf body > child-output
/usr/bin/git add child-output
/usr/bin/git -c user.name=Synthetic -c user.email=synthetic@example.invalid commit -m child >/dev/null || exit 71
"#;
    let tail = if hold_child {
        r#"
trap 'exit 143' TERM
printf '%s\n' "$$" >> "$HOME/child.starts"
waited=0
while [ "$waited" -lt 2400 ]; do
    /bin/sleep 0.05
    waited=$((waited + 1))
done
exit 72
"#
    } else {
        r#"
printf '%s\n' "$$" >> "$HOME/child.starts"
printf 'joined output\n'
"#
    };
    agent.config.command = Some(format!("{body}{tail}"));
    agent
}

/// Git through the gated process manager: a test may not build a process of its
/// own (the daemon's spawn gate). `env -i` closes the inherited environment.
async fn git(root: &Path, args: &[&str]) {
    let closed = [
        "-i",
        "GIT_CONFIG_GLOBAL=/dev/null",
        "GIT_CONFIG_NOSYSTEM=1",
        "/usr/bin/git",
    ];
    let args: Vec<String> = closed.iter().chain(args).map(ToString::to_string).collect();
    let child = orch_infra::process::SystemProcessManager
        .spawn(
            "/usr/bin/env",
            &args,
            SpawnOptions {
                cwd: root.to_owned(),
                env: Default::default(),
                stdin: StdioMode::Ignore,
                inherit_env: EnvInheritance::Full,
            },
        )
        .expect("run git");
    let mut stdout = child.stdout.expect("piped stdout");
    let mut stderr = child.stderr.expect("piped stderr");
    let (mut output, mut error) = (Vec::new(), Vec::new());
    let (read, logged, exit) = timeout(HANG, async {
        tokio::join!(
            stdout.read_to_end(&mut output),
            stderr.read_to_end(&mut error),
            child.exit.wait(),
        )
    })
    .await
    .expect("git finishes");
    read.expect("read git output");
    logged.expect("read git errors");
    assert_eq!(
        exit.code,
        Some(0),
        "git {args:?}: {}",
        String::from_utf8_lossy(&error)
    );
}

fn private(path: &Path) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
        .expect("keep the fixture private");
}

/// A private read-only copy of the `orch` built beside this test binary, which
/// the child is launched through. The build output itself may be group
/// writable, and the held process manager refuses that. The engine's shared
/// copy is in another crate's tests, which this one may not load.
fn place_image(at: &Path) {
    let test = std::env::current_exe().expect("this test binary");
    let built = test
        .parent()
        .and_then(Path::parent)
        .expect("the target directory")
        .join("orch");
    std::fs::copy(&built, at)
        .unwrap_or_else(|error| panic!("run cargo build -p orch-cli --bin orch: {error}"));
    std::fs::set_permissions(at, std::fs::Permissions::from_mode(0o500)).expect("seal the image");
}

/// A repository in the invented project, the held launch image, and a merge hook
/// that waits for `merge.release` and then refuses. The wait is bounded, so that
/// a failed test leaves no process behind for long.
async fn repository(project: &Path) {
    std::fs::write(project.join("bash"), b"#!/bin/sh\nexec /bin/sh -c \"$2\"\n")
        .expect("write the fixture shell");
    private(project);
    private(&project.join("bash"));
    place_image(&project.join("held-image"));
    git(project, &["init", "-b", "main"]).await;
    git(project, &["config", "--local", "user.name", "Synthetic"]).await;
    git(
        project,
        &[
            "config",
            "--local",
            "user.email",
            "synthetic@example.invalid",
        ],
    )
    .await;
    git(project, &["commit", "--allow-empty", "-m", "base"]).await;
    let hook = project.join(".git/hooks/pre-merge-commit");
    std::fs::create_dir_all(project.join(".git/hooks")).expect("make the hook directory");
    let at = project.to_str().expect("the fixture path is UTF-8");
    std::fs::write(
        &hook,
        format!(
            r#"#!/bin/sh
printf 'merge\n' >> '{at}/merge.calls'
: > '{at}/merge.entered'
waited=0
while [ ! -f '{at}/merge.release' ] && [ "$waited" -lt 2400 ]; do
    /bin/sleep 0.05
    waited=$((waited + 1))
done
exit 1
"#
        ),
    )
    .expect("write the merge hook");
    private(&hook);
}

fn lines(path: &Path) -> usize {
    std::fs::read_to_string(path)
        .expect("the fixture wrote its count")
        .lines()
        .count()
}

/// Control of the harness of the next test, with nothing to give out: the lost
/// reply is an applied cancel, and the next daemon answers it from the row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_cancel_reply_replays_over_the_socket_after_a_restart_with_dispatch_off() {
    let fixture = Fixture::new();
    // The image a start must find. It exits at once and is never asked to run.
    std::os::unix::fs::symlink(
        fixture.project.join("inert-image"),
        fixture.project.join("held-image"),
    )
    .expect("name the inert image");
    let (created, _) = serve(&fixture, Some(false)).await;
    stop(&fixture, created, 0, 0).await;
    open(&fixture)
        .transaction(caller(), Lane::Entities, |unit| {
            unit.create(Entity::Task(Box::new(invented_task())))?;
            Ok(())
        })
        .await
        .expect("seed one waiting task");
    released(&fixture).await;

    let (first, _) = serve(&fixture, Some(false)).await;
    let mut lost = owner_session(&fixture).await;
    send(&mut lost, CANCEL).await;
    let initial: OkFrame3 =
        serde_json::from_str(&lose_reply(lost).await).expect("the initial cancel succeeds");
    assert_eq!(initial.id.0.get(), 7);
    assert!(!initial.replayed);
    let cancelled: Versioned<Task> = serde_json::from_str(initial.ok.get())
        .expect("the initial cancel returns a versioned task");
    stop(&fixture, first, 0, 0).await;
    let committed = rows(&fixture).await;
    assert_eq!(committed.task().status, TaskStatus::Cancelled);
    assert_eq!(cancelled.entity, *committed.task());

    let (second, _) = serve(&fixture, None).await;
    let replayed: OkFrame3 = serde_json::from_str(&resend(&fixture).await)
        .expect("the restart replays a successful cancel");
    stop(&fixture, second, 0, 0).await;
    assert_eq!(replayed.id, initial.id);
    assert!(replayed.replayed);
    let echoed: Versioned<Task> =
        serde_json::from_str(replayed.ok.get()).expect("the replay returns the versioned task");
    assert_eq!(echoed, cancelled);
    assert_eq!(rows(&fixture).await, committed, "the resend wrote a row");
}

async fn seed_worker(fixture: &Fixture, hold_child: bool) {
    repository(&fixture.project).await;
    let (created, _) = serve(fixture, Some(false)).await;
    stop(fixture, created, 0, 0).await;
    let mut task = invented_task();
    if hold_child {
        task.max_attempts = 1;
    }
    open(fixture)
        .transaction(caller(), Lane::Entities, move |unit| {
            unit.create(Entity::Task(Box::new(task)))?;
            unit.create(Entity::Agent(Box::new(invented_agent(hold_child))))?;
            unit.create(Entity::Config(orch_core::store::ConfigEntry {
                key: "preapproval".into(),
                value: "true".into(),
            }))?;
            Ok(())
        })
        .await
        .expect("seed one task and its agent");
    released(fixture).await;
}

async fn wait_for_file(path: &Path) {
    timeout(HANG, async {
        while !path.exists() {
            sleep(POLL).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("fixture did not reach {}", path.display()));
}

/// Hosted only. The child has committed and is still live, with its lease and
/// no warning, when Stop is admitted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_before_the_completion_gate_settles_the_run_without_git() {
    let fixture = Fixture::new();
    seed_worker(&fixture, true).await;
    let (startup, observer) = serve(&fixture, Some(true)).await;
    wait_for_file(&fixture.project.join("child.starts")).await;
    let live = live_rows(&observer).await;
    assert_eq!(live.task().status, TaskStatus::InProgress);
    assert_eq!(live.run().status, RunStatus::Running);
    assert!(live.run().pid.is_some(), "the child is still published");
    assert!(live.run().error.is_none());
    assert_eq!((live.leases, live.intents), (1, 0));

    stop(&fixture, startup, 1, 0).await;
    let stopped = rows(&fixture).await;
    assert_eq!(stopped.task().status, TaskStatus::Failed);
    assert_eq!(stopped.task().attempts, 1);
    assert_eq!(stopped.run().id, live.run().id);
    assert_eq!(stopped.run().status, RunStatus::Cancelled);
    assert_eq!(
        stopped.run().error.as_deref(),
        Some("Agent interrupted by daemon shutdown")
    );
    assert!(stopped.run().finished_at.is_some());
    assert_eq!((stopped.leases, stopped.intents), (0, 0));
    assert!(
        !fixture.project.join("merge.calls").exists(),
        "zero Git merges"
    );
    assert_eq!(lines(&fixture.project.join("child.starts")), 1);
}

/// Stop is admitted while an admitted completion is held at one of its two
/// cuts. It withdraws nothing: the warning is written, Git runs once and the
/// run settles as it would with no Stop.
async fn stop_at_a_completion_cut(warning_written: bool) {
    let fixture = Fixture::new();
    let project = fixture.project.clone();
    seed_worker(&fixture, false).await;
    // The hook refuses at once: the cut holds the completion, not Git.
    std::fs::write(project.join("merge.release"), b"release").expect("let the merge fail");
    let (armed, mut held) = cut();
    let mut cuts = Cuts::default();
    if warning_written {
        cuts.before_merge_git = Some(armed);
    } else {
        cuts.before_merge_warning = Some(armed);
    }
    let (startup, observer) = serve_armed(&fixture, Some(true), cuts).await;
    held.arrived().await;
    let live = live_rows(&observer).await;
    assert_eq!(live.task().status, TaskStatus::InProgress);
    assert_eq!(live.run().status, RunStatus::Running);
    assert_eq!(
        live.run().pending_workspace_merge().is_some(),
        warning_written,
        "the warning at this cut"
    );
    assert_eq!(live.run().error.is_some(), warning_written);
    assert_eq!((live.leases, live.intents), (1, 0));
    assert!(!project.join("merge.calls").exists(), "Git has not started");

    // The seal runs before the request returns, and from then on the handle
    // refuses: the completion is released into an admitted Stop.
    startup.request_stop(Instant::now());
    let refused = observer
        .read(caller(), |view| Box::pin(snapshot_rows(view)))
        .await;
    assert!(
        matches!(refused, Err(NativeReadError::Stopping)),
        "{refused:?}"
    );
    held.release();
    stop(&fixture, startup, 0, 1).await;

    let stopped = rows(&fixture).await;
    assert_eq!(stopped.task().status, TaskStatus::Review);
    assert_eq!(stopped.task().attempts, 1);
    assert_eq!(stopped.run().id, live.run().id);
    assert_eq!(stopped.run().status, RunStatus::Succeeded);
    assert!(stopped.run().finished_at.is_some());
    let error = stopped.run().error.as_deref().expect("the warning stays");
    let warning = error.lines().next().expect("a warning line");
    assert!(warning.starts_with(Run::MERGE_STARTED_PREFIX), "{warning}");
    if warning_written {
        assert_eq!(Some(warning), live.run().pending_workspace_merge());
    }
    assert_eq!((stopped.leases, stopped.intents), (0, 0));
    assert_eq!(lines(&project.join("merge.calls")), 1);
    assert_eq!(lines(&project.join("child.starts")), 1);
}

/// Hosted only.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_before_the_merge_warning_leaves_the_admitted_completion() {
    stop_at_a_completion_cut(false).await;
}

/// Hosted only.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_between_the_merge_warning_and_git_leaves_the_admitted_completion() {
    stop_at_a_completion_cut(true).await;
}

/// The refusal of a cancel that waited out a failing merge is committed, its
/// reply is lost, and the daemon stops. The next daemon gives the same refusal
/// to the same key and writes nothing more: no cancel, no second run, no second
/// merge.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_merge_refusal_replays_after_a_joined_restart() {
    assert!(CANCEL.contains(KEY) && CANCEL.contains(TASK));
    let fixture = Fixture::new();
    let project = fixture.project.clone();
    seed_worker(&fixture, false).await;
    let (armed, mut admitted) = cut();
    let cuts = Cuts {
        before_cancel_gate: Some(armed),
        ..Cuts::default()
    };
    let (first, observer) = serve_armed(&fixture, Some(true), cuts).await;
    wait_for_file(&project.join("merge.entered")).await;
    let live = live_rows(&observer).await;
    assert_eq!(live.task().status, TaskStatus::InProgress);
    assert_eq!(live.run().status, RunStatus::Running);
    assert!(live.run().pending_workspace_merge().is_some());
    assert_eq!(live.leases, 1);
    let mut reader = owner_session(&fixture).await;
    assert_served_run(&mut reader, &live, None).await;
    drop(reader);
    let mut lost = owner_session(&fixture).await;
    send(&mut lost, CANCEL).await;
    // Admitted while Git is parked, so its refusal is one met after the wait.
    admitted.arrived().await;
    assert_eq!(live_rows(&observer).await, live, "nothing moved before it");
    admitted.release();
    // Pacing only: the admission above is what the cut proves.
    assert!(
        timeout(PARKED, lost.fill_buf()).await.is_err(),
        "the cancel waits behind the parked merge"
    );
    std::fs::write(project.join("merge.release"), b"release").expect("let the merge fail");
    let initial: ErrFrame3 = serde_json::from_str(&lose_reply(lost).await)
        .expect("the waiting cancel receives a terminal refusal");
    assert_eq!(initial.id.0.get(), 7);
    assert_eq!(initial.err.code, ErrorCode::Conflict);
    assert_eq!(initial.err.execution, Execution::NotExecuted);
    stop(&fixture, first, 0, 1).await;

    let committed = rows(&fixture).await;
    let error = committed.run().error.clone().expect("the warning stays");
    let warning = error.lines().next().expect("a warning line");
    assert_eq!(Some(warning), live.run().pending_workspace_merge());
    assert_eq!(committed.task().status, TaskStatus::Review);
    assert_eq!(committed.task().id, TASK);
    assert_eq!(committed.task().attempts, 1);
    assert_eq!(committed.task().workspace, live.task().workspace);
    let live_proof = live.task().proof.as_ref().expect("live worktree proof");
    let proof = committed
        .task()
        .proof
        .as_ref()
        .expect("settled worktree proof");
    assert_eq!(proof.branch, live_proof.branch);
    assert_eq!(proof.files_changed, live_proof.files_changed);
    assert_eq!(committed.run().id, live.run().id);
    assert_eq!(committed.run().status, RunStatus::Succeeded);
    assert!(committed.run().finished_at.is_some());
    assert_eq!((committed.leases, committed.intents), (0, 0));
    assert_eq!(
        initial.err.message.as_str(),
        format!("Task is review; {warning}")
    );

    let (second, _) = serve(&fixture, None).await;
    let mut reader = owner_session(&fixture).await;
    assert_served_run(&mut reader, &committed, Some(&error)).await;
    drop(reader);
    let replayed: ErrFrame3 = serde_json::from_str(&resend(&fixture).await)
        .expect("the restart replays a terminal refusal");
    let mut mismatch = owner_session(&fixture).await;
    let different = CANCEL.replace(TASK, "tsk_served1591_other");
    send(&mut mismatch, &different).await;
    let rejected: ErrFrame3 = serde_json::from_str(&answer(&mut mismatch).await)
        .expect("the restarted daemon rejects a new body under the stored key");
    assert_eq!(rejected.id, initial.id);
    assert_eq!(rejected.err.code, ErrorCode::Conflict);
    assert_eq!(rejected.err.execution, Execution::NotExecuted);
    assert_eq!(
        rejected.err.message.as_str(),
        "this request key was used with a different request"
    );
    drop(mismatch);
    stop(&fixture, second, 0, 0).await;
    assert_eq!(replayed, initial);
    assert_eq!(rows(&fixture).await, committed, "the resend wrote a row");
    assert_eq!(lines(&project.join("merge.calls")), 1);
    assert_eq!(lines(&project.join("child.starts")), 1);
}
