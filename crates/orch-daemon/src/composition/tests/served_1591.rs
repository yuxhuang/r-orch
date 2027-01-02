//! #1591: a cancel whose reply is lost on a real connection, sent again under
//! the same key to the next joined daemon of the same project.
//!
//! [`a_lost_merge_refusal_replays_after_a_joined_restart`] gives work out, so
//! it belongs to hosted CI alone. Its child is a script of this test and its
//! Git is parked by a hook of the invented repository. The other test runs the
//! same connect, loss, restart and resend with dispatch off and no agent.

use super::*;

use crate::ops::authorization::{Composed, fixture_facts, joined_front};
use orch_core::process::{EnvInheritance, ProcessManager, SpawnOptions, StdioMode};
use orch_core::store::{Entity, Filter, Lane, PageRequest, Record, StorageExt};
use orch_domain::{Agent, ApprovalPolicy, Run, Task, TaskStatus, WorkspaceMode};
use serde_json::{Value, json};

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

/// One start of the whole daemon over the fixture, serving the joined front on
/// its socket. With `dispatch` true the automatic loop is the daemon's own.
async fn serve(fixture: &Fixture, dispatch: Option<bool>) -> Startup {
    let control = Arc::new(StopControl {
        automatic: true,
        ..StopControl::new()
    });
    let config = fixture.config();
    let root = fixture.project.clone();
    let mut front = fixture.front();
    front.dispatch = dispatch;
    front.serve = Box::new(move |runtime: &NativeRuntime, stop: &Arc<StopControl>| {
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
    startup
}

/// Stop the daemon and wait until the next one may take its locks. Answers what
/// the stop reported, which a failed worker makes unclean.
async fn stop(fixture: &Fixture, mut startup: Startup) -> String {
    startup.request_stop(Instant::now());
    let outcome = timeout(HANG, startup.wait_stopped())
        .await
        .expect("the daemon stops in time");
    let reported = format!("{outcome:?}");
    released(fixture).await;
    reported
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

enum FirstCancelOutcome {
    Cancelled,
    MergeRefused,
}

/// Verify the expected first outcome before discarding the reply, so the retry
/// has to recover the outcome from the restarted daemon.
async fn lose_reply(mut client: Client, expected: FirstCancelOutcome) {
    use orch_proto::error::{ErrorCode, Execution};
    use orch_proto::v3::response::{ErrFrame3, OkFrame3};
    use orch_proto::v3::revision::Versioned;

    assert!(client.buffer().is_empty(), "part of the reply was read");
    let line = answer(&mut client).await;
    assert!(line.ends_with('\n'), "the terminal frame must end with LF");
    match expected {
        FirstCancelOutcome::Cancelled => {
            let frame: OkFrame3 =
                serde_json::from_str(&line).expect("expected a terminal cancel success");
            assert_eq!(frame.id.0.get(), 7, "the reply belongs to the cancel");
            assert!(!frame.replayed, "this is the first cancel");
            let cancelled: Versioned<Task> =
                serde_json::from_str(frame.ok.get()).expect("the cancel returns a versioned task");
            assert_eq!(cancelled.entity.id, TASK);
            assert_eq!(cancelled.entity.status, TaskStatus::Cancelled);
        }
        FirstCancelOutcome::MergeRefused => {
            let frame: ErrFrame3 =
                serde_json::from_str(&line).expect("expected a terminal merge refusal");
            assert_eq!(frame.id.0.get(), 7, "the reply belongs to the cancel");
            assert_eq!(frame.err.code, ErrorCode::Conflict);
            assert_eq!(frame.err.execution, Execution::NotExecuted);
            assert!(
                frame
                    .err
                    .message
                    .strip_prefix("Task is review; ")
                    .is_some_and(|warning| warning.starts_with(Run::MERGE_STARTED_PREFIX)),
                "the cancel was refused behind the merge: {:?}",
                frame.err
            );
        }
    }
    drop(client);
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
async fn resend(fixture: &Fixture) -> Value {
    let mut client = owner_session(fixture).await;
    send(&mut client, CANCEL).await;
    let first = answer(&mut client).await;
    send(&mut client, CANCEL).await;
    assert_eq!(answer(&mut client).await, first, "one key, one answer");
    serde_json::from_str(&first).expect("a reply is JSON")
}

/// Every row a cancel could write, read while no daemon holds the directory.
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
    drop(view);
    drop(storage);
    released(fixture).await;
    Rows {
        tasks,
        agents,
        runs,
        leases,
        intents,
    }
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
fn invented_agent() -> Agent {
    let mut agent: Agent = serde_json::from_value(json!({
        "id": AGENT, "name": AGENT, "adapter": "shell", "status": "idle", "autonomous": true,
        "config": {},
        "stats": {"tasks_completed": 0, "tasks_failed": 0, "total_runs": 0,
                  "total_runtime_ms": 0}
    }))
    .expect("a valid invented agent");
    agent.config.approval_policy = Some(ApprovalPolicy::Auto);
    agent.config.command = Some(
        r#"
printf body > child-output
/usr/bin/git add child-output
/usr/bin/git -c user.name=Synthetic -c user.email=synthetic@example.invalid commit -m child >/dev/null || exit 71
printf '%s\n' "$$" >> "$HOME/child.starts"
printf 'joined output\n'"#
            .into(),
    );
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
    let created = serve(&fixture, Some(false)).await;
    stop(&fixture, created).await;
    open(&fixture)
        .transaction(caller(), Lane::Entities, |unit| {
            unit.create(Entity::Task(Box::new(invented_task())))?;
            Ok(())
        })
        .await
        .expect("seed one waiting task");
    released(&fixture).await;

    let first = serve(&fixture, Some(false)).await;
    let mut lost = owner_session(&fixture).await;
    send(&mut lost, CANCEL).await;
    lose_reply(lost, FirstCancelOutcome::Cancelled).await;
    stop(&fixture, first).await;
    let committed = rows(&fixture).await;
    assert_eq!(committed.task().status, TaskStatus::Cancelled);

    let second = serve(&fixture, None).await;
    let replayed = resend(&fixture).await;
    stop(&fixture, second).await;
    assert_eq!(replayed["id"], 7, "{replayed}");
    assert!(replayed.get("err").is_none(), "{replayed}");
    assert_eq!(rows(&fixture).await, committed, "the resend wrote a row");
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
    repository(&project).await;
    let created = serve(&fixture, Some(false)).await;
    stop(&fixture, created).await;
    open(&fixture)
        .transaction(caller(), Lane::Entities, |unit| {
            unit.create(Entity::Task(Box::new(invented_task())))?;
            unit.create(Entity::Agent(Box::new(invented_agent())))?;
            unit.create(Entity::Config(orch_core::store::ConfigEntry {
                key: "preapproval".into(),
                value: "true".into(),
            }))?;
            Ok(())
        })
        .await
        .expect("seed one task and its agent");
    released(&fixture).await;

    let first = serve(&fixture, Some(true)).await;
    timeout(HANG, async {
        while !project.join("merge.entered").exists() {
            sleep(POLL).await;
        }
    })
    .await
    .expect("the run reaches its merge");
    let mut lost = owner_session(&fixture).await;
    send(&mut lost, CANCEL).await;
    assert!(
        timeout(PARKED, lost.fill_buf()).await.is_err(),
        "the cancel waits behind the parked merge"
    );
    std::fs::write(project.join("merge.release"), b"release").expect("let the merge fail");
    lose_reply(lost, FirstCancelOutcome::MergeRefused).await;
    let stopped = stop(&fixture, first).await;

    let committed = rows(&fixture).await;
    let error = committed.run().error.clone().expect("the warning stays");
    let warning = error.lines().next().expect("a warning line");
    assert!(
        warning.starts_with(Run::MERGE_STARTED_PREFIX),
        "{error} after {stopped}"
    );
    assert_eq!(committed.task().status, TaskStatus::Review, "{stopped}");
    assert_eq!((committed.leases, committed.intents), (0, 0), "{stopped}");

    let second = serve(&fixture, None).await;
    let replayed = resend(&fixture).await;
    stop(&fixture, second).await;

    assert_eq!(replayed["id"], 7, "{replayed}");
    assert_eq!(replayed["err"]["code"], "conflict", "{replayed}");
    assert_eq!(replayed["err"]["execution"], "not_executed", "{replayed}");
    assert_eq!(
        replayed["err"]["message"],
        format!("Task is review; {warning}"),
        "{replayed}"
    );
    assert_eq!(rows(&fixture).await, committed, "the resend wrote a row");
    assert_eq!(lines(&project.join("merge.calls")), 1);
    assert_eq!(lines(&project.join("child.starts")), 1);
}
