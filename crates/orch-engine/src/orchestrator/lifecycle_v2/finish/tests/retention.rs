//! E464 retention through the assembled local lifecycle and real Git worktrees.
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
    retries::Retry,
};
use orch_domain::{AgentStatus, ApprovalPolicy, RunStatus, TaskStatus, WorkspaceMode};
use tokio::io::AsyncReadExt;

use crate::{
    container::{
        EngineSeams,
        assembly::{FileInactive, Inactive, build_file_native, build_inactive_sqlite},
    },
    orchestrator::lifecycle_v2::{
        assembly::{
            Job, Lifecycle, Request as Dispatch, recovery_fixture,
            typed::{Finish, Settled},
        },
        coordinator::tests::gated_processes,
    },
};

const ROOT: &str = "tsk_root";
const CHILD: &str = "tsk_child";
const LEAF: &str = "tsk_leaf";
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
    // Git's checked merge runs with a cleared environment.
    git(path, &["config", "--local", "user.name", "Synthetic"]).await;
    git(
        path,
        &[
            "config",
            "--local",
            "user.email",
            "synthetic@example.invalid",
        ],
    )
    .await;
    git(path, &["add", "base"]).await;
    git(path, &["commit", "-m", "base"]).await;
    root
}

// The marker lets the test observe a live workspace and lease before the
// process returns its final exit. The child also has its own wait bound.
const WAIT_FOR_RELEASE: &str =
    "/usr/bin/timeout 35 /bin/sh -c 'while [ ! -f release ]; do /bin/sleep 0.05; done'";
const COMMIT: &str = "printf committed > marker && /usr/bin/git add marker && \
    /usr/bin/git -c user.name=Synthetic -c user.email=synthetic@example.invalid commit -qm agent";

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
                row.max_attempts = 1;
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

    async fn task(&self, id: &str) -> orch_domain::Task {
        let view = self.storage.read(caller()).await.unwrap();
        let row = view.get(EntityKind::Task, id).await.unwrap().unwrap();
        match row.entity {
            Entity::Task(task) => *task,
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

    async fn running(&self, root: &Path) -> String {
        within("child start", async {
            loop {
                if workspace(root, ROOT).join("ready").exists()
                    && let Some(id) = self.lease_run(ROOT).await
                    && self.run(&id).await.status == RunStatus::Running
                {
                    break id;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
    }

    async fn seed_dependents(&self, root: &Path) {
        for id in [CHILD, LEAF] {
            let path = workspace(root, id);
            git(
                root,
                &[
                    "worktree",
                    "add",
                    "-b",
                    &format!("orchestry/{id}"),
                    path.to_str().unwrap(),
                ],
            )
            .await;
            std::fs::write(path.join("marker"), id).unwrap();
            git(&path, &["add", "marker"]).await;
            git(&path, &["commit", "-m", "dependent work"]).await;
            std::fs::write(path.join("uncommitted"), id).unwrap();
        }
        self.storage
            .transaction(caller(), Lane::Entities, |unit| {
                for (id, parent, status) in [
                    (CHILD, ROOT, TaskStatus::Retrying),
                    (LEAF, CHILD, TaskStatus::Todo),
                ] {
                    let row = orch_domain::Task {
                        id: id.into(),
                        depends_on: vec![parent.into()],
                        status,
                        attempts: u32::from(status == TaskStatus::Retrying),
                        workspace_mode: Some(WorkspaceMode::Worktree),
                        ..orch_core::test_support::make_task()
                    };
                    unit.create(Entity::Task(Box::new(row)))?;
                }
                unit.put_retry(&Retry {
                    task: CHILD.into(),
                    attempt: 2,
                    due_at: 0,
                    error: "synthetic retry".into(),
                })?;
                Ok(())
            })
            .await
            .unwrap();
    }
}

async fn failed_workspaces_are_retained(backend: Backend, cascade: bool) {
    let root = project().await;
    let path = root.path();
    let daemon = Daemon::open(backend, path).await;
    if cascade {
        daemon.seed_dependents(path).await;
    }
    let command = format!(
        "{COMMIT} && printf work > uncommitted && /usr/bin/touch ready && {WAIT_FOR_RELEASE} && exit 1"
    );
    daemon.seed(ROOT, command, false).await;
    let job = daemon.dispatch(ROOT).await;
    let run = daemon.running(path).await;

    assert_eq!(daemon.task(ROOT).await.attempts, 1);
    let tasks: &[_] = if cascade {
        &[ROOT, CHILD, LEAF]
    } else {
        &[ROOT]
    };
    let mut before = Vec::new();
    for &id in tasks {
        before.push((id, observe(path, id).await));
    }
    for (id, workspace) in &before {
        assert!(
            workspace.directory && workspace.registered,
            "{id}: {workspace:?}"
        );
        assert!(workspace.branch.is_some(), "{id}: {workspace:?}");
        let dirty = if *id == ROOT { "work" } else { id };
        assert_eq!(workspace.uncommitted.as_deref(), Some(dirty));
    }
    if cascade {
        assert_eq!(daemon.task(CHILD).await.status, TaskStatus::Retrying);
        assert_eq!(daemon.task(LEAF).await.status, TaskStatus::Todo);
        let view = daemon.storage.read(caller()).await.unwrap();
        assert!(view.read_retry(CHILD).await.unwrap().is_some());
    }

    std::fs::write(workspace(path, ROOT).join("release"), b"").unwrap();
    let answer = within("failed run settlement", job.wait()).await.unwrap();
    assert_eq!(answer.typed(), Settled::Finished(Finish::Committed));
    assert_eq!(daemon.run(&run).await.status, RunStatus::Failed);
    for (id, expected) in &before {
        assert_eq!(daemon.task(id).await.status, TaskStatus::Failed, "{id}");
        let view = daemon.storage.read(caller()).await.unwrap();
        assert!(view.read_lease(id).await.unwrap().is_none(), "{id}");
        assert!(view.read_retry(id).await.unwrap().is_none(), "{id}");
        assert_eq!(
            &observe(path, id).await,
            expected,
            "failure retention for {id}"
        );
    }
    let storage = daemon.storage.clone();
    let removals: Vec<_> = Daemon::intents(storage.as_ref())
        .await
        .into_iter()
        .filter(|i| {
            matches!(&i.payload, IntentPayload::WorkspaceRemove { task }
            if tasks.contains(&task.as_str()))
        })
        .collect();
    daemon.close().await;
    for (id, expected) in &before {
        assert_eq!(
            &observe(path, id).await,
            expected,
            "shutdown retention for {id}"
        );
    }
    let after_shutdown: Vec<_> = Daemon::intents(storage.as_ref())
        .await
        .into_iter()
        .filter(|i| matches!(i.payload, IntentPayload::WorkspaceRemove { .. }))
        .collect();
    assert!(
        removals.is_empty() && after_shutdown.is_empty(),
        "E464 forbids workspace removal intents, settled: {removals:?}, shutdown: {after_shutdown:?}"
    );
}

/// The same observer sees a live owner's approved removal and its done intent.
async fn approved_workspace_is_removed(backend: Backend) {
    let root = project().await;
    let path = root.path();
    let daemon = Daemon::open(backend, path).await;
    daemon
        .seed(
            ROOT,
            format!(
                "{COMMIT} && /usr/bin/touch ready && {WAIT_FOR_RELEASE} && /bin/rm ready release"
            ),
            true,
        )
        .await;
    let job = daemon.dispatch(ROOT).await;
    let run = daemon.running(path).await;
    let before = observe(path, ROOT).await;
    assert!(before.directory && before.registered && before.branch.is_some());

    std::fs::write(workspace(path, ROOT).join("release"), b"").unwrap();
    let answer = within("approved run settlement", job.wait()).await.unwrap();
    assert_eq!(answer.typed(), Settled::Finished(Finish::Committed));
    assert_eq!(daemon.run(&run).await.status, RunStatus::Succeeded);
    assert_eq!(daemon.task(ROOT).await.status, TaskStatus::Done);
    assert_eq!(observe(path, ROOT).await, REMOVED);
    assert!(
        Daemon::intents(daemon.storage.as_ref())
            .await
            .iter()
            .any(|i| {
                matches!(&i.payload, IntentPayload::WorkspaceRemove { task } if task == ROOT)
                    && i.done_at.is_some()
            }),
        "approved workspace removal was completed"
    );
    daemon.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn permanent_failure_keeps_worktree_without_removal_sqlite() {
    failed_workspaces_are_retained(Backend::Sqlite, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn permanent_failure_keeps_worktree_without_removal_file() {
    failed_workspaces_are_retained(Backend::File, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r39_cascade_keeps_dependent_worktrees_without_removal_sqlite() {
    failed_workspaces_are_retained(Backend::Sqlite, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r39_cascade_keeps_dependent_worktrees_without_removal_file() {
    failed_workspaces_are_retained(Backend::File, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn approved_run_removes_worktree_and_completes_intent_sqlite() {
    approved_workspace_is_removed(Backend::Sqlite).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn approved_run_removes_worktree_and_completes_intent_file() {
    approved_workspace_is_removed(Backend::File).await;
}
