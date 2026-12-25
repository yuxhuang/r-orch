//! R37 retention (E464): cancelling a running task stops its process and keeps
//! its directory, Git registration and branch, on SQLite and on the file
//! reference. The control shows the same observer seeing the live owner remove
//! an approved run's workspace.
//!
//! The process is real: a shell child of the assembled lifecycle in a real Git
//! worktree. The cancellation releases the lease, so the next renewal is
//! refused, and the worker that owns the child sees the cancelled run and reaps
//! the child at once. The R28 replay of the committed `process.stop` intent has
//! no production caller and is not driven here.
use std::{
    future::Future,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use orch_core::process::{EnvInheritance, SpawnOptions, StdioMode};
use orch_core::store::{
    Caller, ConfigEntry, Entity, EntityKind, Lane, Principal, Storage, StorageExt,
    intents::{Intent, IntentPayload},
};
use orch_domain::{AgentStatus, ApprovalPolicy, RunStatus, TaskStatus, WorkspaceMode};
use tokio::io::AsyncReadExt;

use super::super::{Outcome, Request};
use crate::{
    container::{
        EngineSeams,
        assembly::{FileInactive, Inactive, build_file_native, build_inactive_sqlite},
    },
    orchestrator::lifecycle_v2::{
        assembly::{Job, Lifecycle, Request as Dispatch, recovery_fixture},
        coordinator::tests::gated_processes,
    },
};

const TARGET: &str = "tsk_keptcut";
const OTHER: &str = "tsk_keptoth";
const APPROVED: &str = "tsk_keptapp";
const WAIT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy)]
enum Backend {
    Sqlite,
    File,
}

/// The composition that owns the data directory for as long as a test runs.
enum Owner {
    Sqlite(Box<Inactive>),
    File(Box<FileInactive>),
}

struct Daemon {
    lifecycle: Arc<Lifecycle>,
    storage: Arc<dyn Storage>,
    owner: Owner,
}

fn caller() -> Caller {
    Caller {
        project: "synthetic-cancel-retention".into(),
        principal: Principal::Owner {
            identity: "owner".into(),
        },
    }
}

/// Git through the gated process manager: a test may not build a process of its
/// own (the daemon's spawn gate). `env -i` closes the inherited environment.
async fn git(root: &Path, args: &[&str]) -> String {
    let home = format!("HOME={}", root.display());
    let closed = [
        "-i",
        home.as_str(),
        "GIT_CONFIG_GLOBAL=/dev/null",
        "GIT_CONFIG_NOSYSTEM=1",
        "/usr/bin/git",
    ];
    let args: Vec<String> = closed.iter().chain(args).map(ToString::to_string).collect();
    let options = SpawnOptions {
        cwd: root.to_owned(),
        env: Default::default(),
        stdin: StdioMode::Ignore,
        inherit_env: EnvInheritance::Full,
    };
    let child = gated_processes()
        .spawn("/usr/bin/env", &args, options)
        .unwrap();
    let mut stdout = child.stdout.expect("piped stdout");
    let mut stderr = child.stderr.expect("piped stderr");
    let (mut output, mut error) = (String::new(), String::new());
    let (read, logged, exit) = within("git", async {
        tokio::join!(
            stdout.read_to_string(&mut output),
            stderr.read_to_string(&mut error),
            child.exit.wait(),
        )
    })
    .await;
    read.unwrap();
    logged.unwrap();
    assert!(exit.success(), "{error}");
    output
}

/// A private project: its configuration and a repository with one commit.
async fn project() -> tempfile::TempDir {
    let root = tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let path = root.path();
    std::fs::create_dir(path.join(".orchestry")).unwrap();
    std::fs::write(
        path.join(".orchestry/config.yml"),
        "scheduling:\n  max_concurrent_agents: 2\n",
    )
    .unwrap();
    std::fs::write(path.join("base"), b"synthetic").unwrap();
    git(path, &["init", "-b", "main"]).await;
    git(path, &["config", "user.name", "Synthetic"]).await;
    git(path, &["config", "user.email", "synthetic@example.invalid"]).await;
    git(path, &["add", "base"]).await;
    git(path, &["commit", "-m", "base"]).await;
    root
}

/// Leaves uncommitted work, then runs until it is stopped. It ends by itself
/// only once its project is gone.
fn stays_alive(root: &Path) -> String {
    format!(
        "printf work > uncommitted; printf up > up; \
         while [ -f '{}/.orchestry/config.yml' ]; do /bin/sleep 0.02; done",
        root.display()
    )
}

/// Commits its work and succeeds, so that an auto-approving project lands it.
const SUCCEEDS: &str = "printf done > marker; /usr/bin/git add marker; \
    /usr/bin/git commit -qm agent; printf done";

async fn within<F: Future>(what: &str, future: F) -> F::Output {
    tokio::time::timeout(WAIT, future)
        .await
        .unwrap_or_else(|_| panic!("timed out: {what}"))
}

fn agent_of(task: &str) -> String {
    format!("agt_{}", &task[4..])
}

fn workspace(root: &Path, task: &str) -> PathBuf {
    root.join(".orchestry/workspaces").join(task)
}

/// What exists of one task's workspace.
#[derive(Debug, PartialEq, Eq)]
struct Workspace {
    directory: bool,
    registered: bool,
    /// The task's branch and the commit it names.
    branch: Option<String>,
    /// The work its run left uncommitted.
    uncommitted: Option<String>,
}

const REMOVED: Workspace = Workspace {
    directory: false,
    registered: false,
    branch: None,
    uncommitted: None,
};

async fn observe(root: &Path, task: &str) -> Workspace {
    let path = workspace(root, task);
    let branch = git(
        root,
        &[
            "for-each-ref",
            "--format=%(refname) %(objectname)",
            &format!("refs/heads/orchestry/{task}"),
        ],
    )
    .await;
    Workspace {
        directory: path.is_dir(),
        registered: git(root, &["worktree", "list", "--porcelain"])
            .await
            .lines()
            .any(|line| line == format!("worktree {}", path.display())),
        branch: Some(branch.trim().to_owned()).filter(|line| !line.is_empty()),
        uncommitted: std::fs::read_to_string(path.join("uncommitted")).ok(),
    }
}

/// Probes only a child this fixture's own run recorded.
fn alive(pid: u32) -> bool {
    gated_processes().is_alive(pid)
}

impl Daemon {
    async fn open(backend: Backend, root: &Path) -> Self {
        let data = recovery_fixture::data(&root.join("data"));
        let image = root.join("held-image");
        crate::container::held_image::place(&image);
        // Children get an empty environment: the fixture names no agent CLI.
        let seams = EngineSeams {
            global_config_path: Some(root.join("global.yml")),
            claude_prompt_directory: Some(root.join("claude-prompts")),
            ..Default::default()
        };
        match backend {
            Backend::Sqlite => {
                let engine = build_inactive_sqlite(
                    root.into(),
                    data,
                    caller(),
                    image,
                    Default::default(),
                    seams,
                )
                .await
                .unwrap();
                Self {
                    lifecycle: engine.lifecycle.clone(),
                    storage: engine.storage.clone(),
                    owner: Owner::Sqlite(Box::new(engine)),
                }
            }
            Backend::File => {
                let engine = build_file_native(
                    root.into(),
                    data,
                    caller(),
                    image,
                    Default::default(),
                    seams,
                    Default::default(),
                    None,
                )
                .await
                .unwrap();
                Self {
                    lifecycle: engine.lifecycle.clone(),
                    storage: engine.storage.clone(),
                    owner: Owner::File(Box::new(engine)),
                }
            }
        }
    }

    /// Cancels whatever still runs and releases the data directory.
    async fn close(self) {
        within("lifecycle shutdown", self.lifecycle.shutdown()).await;
        match self.owner {
            Owner::Sqlite(engine) => drop(engine),
            Owner::File(engine) => within("file shutdown", engine.shutdown()).await.unwrap(),
        }
    }

    /// One task and its own shell agent, under a pre-approving project when
    /// `preapproved`.
    async fn seed(&self, task: &str, command: String, preapproved: bool) {
        let task = task.to_owned();
        self.storage
            .transaction(caller(), Lane::Entities, move |unit| {
                if preapproved {
                    unit.create(Entity::Config(ConfigEntry {
                        key: "preapproval".into(),
                        value: "true".into(),
                    }))?;
                }
                let mut row = orch_core::test_support::make_task();
                row.id = task.clone();
                row.status = TaskStatus::Todo;
                row.attempts = 0;
                row.assignee = None;
                row.review_criteria = None;
                row.workspace_mode = Some(WorkspaceMode::Worktree);
                unit.create(Entity::Task(Box::new(row)))?;
                let mut row = orch_core::test_support::make_agent();
                row.id = agent_of(&task);
                row.adapter = "shell".into();
                row.status = AgentStatus::Idle;
                row.current_task = None;
                row.config.command = Some(command);
                row.config.approval_policy = Some(ApprovalPolicy::Auto);
                unit.create(Entity::Agent(Box::new(row)))?;
                Ok(())
            })
            .await
            .unwrap();
    }

    async fn dispatch(&self, task: &str) -> Job {
        self.lifecycle
            .dispatch(Dispatch {
                task: task.into(),
                agent: agent_of(task),
                key: format!("synthetic-retention-{task}"),
                explicit: false,
            })
            .await
            .unwrap()
    }

    async fn lease_run(&self, task: &str) -> Option<String> {
        let view = self.storage.read(caller()).await.unwrap();
        view.read_lease(task).await.unwrap().map(|lease| lease.run)
    }

    async fn run(&self, id: &str) -> orch_domain::Run {
        let view = self.storage.read(caller()).await.unwrap();
        match view.get(EntityKind::Run, id).await.unwrap().unwrap().entity {
            Entity::Run(run) => *run,
            other => panic!("{other:?}"),
        }
    }

    async fn task(&self, id: &str) -> (orch_core::store::Revision, TaskStatus) {
        let view = self.storage.read(caller()).await.unwrap();
        let row = view.get(EntityKind::Task, id).await.unwrap().unwrap();
        match row.entity {
            Entity::Task(task) => (row.revision, task.status),
            other => panic!("{other:?}"),
        }
    }

    /// Every intent written by a short fixture, finished ones included.
    async fn intents(storage: &dyn Storage) -> Vec<Intent> {
        let view = storage.read(caller()).await.unwrap();
        let mut seen = Vec::new();
        for id in 1..=32 {
            if let Some(intent) = view.read_intent(id).await.unwrap() {
                seen.push(intent);
            }
        }
        seen
    }

    /// Waits until the child has written its files and its run records it.
    async fn running(&self, root: &Path, task: &str) -> (String, u32) {
        within("child start", async {
            loop {
                if workspace(root, task).join("up").exists()
                    && let Some(id) = self.lease_run(task).await
                {
                    let run = self.run(&id).await;
                    if run.status == RunStatus::Running
                        && let Some(pid) = run.pid
                    {
                        break (id, pid);
                    }
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
    }
}

async fn r37_cancel_stops_and_keeps(backend: Backend) {
    let root = project().await;
    let path = root.path();
    let daemon = Daemon::open(backend, path).await;
    daemon.seed(OTHER, stays_alive(path), false).await;
    let _other = daemon.dispatch(OTHER).await;
    let (other_run, other_pid) = daemon.running(path, OTHER).await;
    daemon.seed(TARGET, stays_alive(path), false).await;
    let job = daemon.dispatch(TARGET).await;
    let (run, pid) = daemon.running(path, TARGET).await;

    let before = observe(path, TARGET).await;
    assert!(before.directory && before.registered, "{before:?}");
    assert!(before.branch.is_some(), "{before:?}");
    assert_eq!(before.uncommitted.as_deref(), Some("work"));
    assert!(alive(pid), "a real running child");

    let (revision, _) = daemon.task(TARGET).await;
    let answer = daemon
        .lifecycle
        .cancel_unleased(Request {
            task: TARGET.into(),
            revision,
            key: "synthetic-retention-cancel".into(),
        })
        .await
        .unwrap();
    assert_eq!(answer, Outcome::Cancelled);
    // Nothing else can end this child: its project still exists.
    within("the cancellation stops the process", async {
        while alive(pid) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    // Only the end of the run is awaited: how the worker names that end is not
    // part of retention.
    within("cancelled run", job.wait()).await.unwrap();

    assert_eq!(daemon.task(TARGET).await.1, TaskStatus::Cancelled);
    assert_eq!(daemon.run(&run).await.status, RunStatus::Cancelled);
    assert_eq!(daemon.lease_run(TARGET).await, None);
    let intents = Daemon::intents(daemon.storage.as_ref()).await;
    assert!(
        intents
            .iter()
            .any(|i| i.payload == IntentPayload::ProcessStop { run: run.clone() }),
        "R37 commits the stop: {intents:?}"
    );
    let removal = IntentPayload::WorkspaceRemove {
        task: TARGET.into(),
    };
    assert!(
        intents.iter().all(|i| i.payload != removal),
        "no removal is asked for: {intents:?}"
    );
    assert_eq!(observe(path, TARGET).await, before, "the workspace is kept");
    assert!(alive(other_pid), "the unrelated child is not stopped");
    assert_eq!(daemon.run(&other_run).await.status, RunStatus::Running);

    let storage = daemon.storage.clone();
    daemon.close().await;
    assert_eq!(observe(path, TARGET).await, before, "shutdown keeps it too");
    let intents = Daemon::intents(storage.as_ref()).await;
    assert!(
        intents.iter().all(|i| i.payload != removal),
        "shutdown asks for no removal: {intents:?}"
    );
}

/// Control: the live owner removes an approved workspace, and this observer
/// sees every part of it go.
async fn approved_run_is_removed(backend: Backend) {
    let root = project().await;
    let path = root.path();
    let daemon = Daemon::open(backend, path).await;
    daemon.seed(APPROVED, SUCCEEDS.into(), true).await;

    let job = daemon.dispatch(APPROVED).await;
    within("approved run", job.wait()).await.unwrap();

    assert_eq!(daemon.task(APPROVED).await.1, TaskStatus::Done);
    assert_eq!(observe(path, APPROVED).await, REMOVED);
    let intents = Daemon::intents(daemon.storage.as_ref()).await;
    let removal = IntentPayload::WorkspaceRemove {
        task: APPROVED.into(),
    };
    assert!(
        intents
            .iter()
            .any(|i| i.payload == removal && i.done_at.is_some()),
        "the live owner finished its removal: {intents:?}"
    );
    daemon.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r37_cancel_of_a_running_task_stops_it_and_keeps_its_workspace_sqlite() {
    r37_cancel_stops_and_keeps(Backend::Sqlite).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r37_cancel_of_a_running_task_stops_it_and_keeps_its_workspace_file() {
    r37_cancel_stops_and_keeps(Backend::File).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn control_the_live_owner_removes_an_approved_workspace_sqlite() {
    approved_run_is_removed(Backend::Sqlite).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn control_the_live_owner_removes_an_approved_workspace_file() {
    approved_run_is_removed(Backend::File).await;
}
