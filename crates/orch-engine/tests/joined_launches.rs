//! Hosted-only proofs using a fresh project, private fake shell and no daemon.

#![cfg(target_os = "linux")]

#[path = "common/held_image.rs"]
#[allow(dead_code, reason = "this suite only uses the shared bootstrap image")]
mod held_image;

use std::future::Future;
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use orch_core::clock::Clock;
use orch_core::store::{
    Caller, Entity, EntityKind, Filter, PageRequest, Principal, ReadSnapshot, Record,
    Result as StoreResult, Storage, retries::Retry,
};
use orch_core::test_support::{assert_hermetic, make_agent, make_task};
use orch_domain::{RunStatus, TaskStatus, WorkspaceMode};
use orch_engine::attention::inputs::DiskProbe;
use orch_engine::container::{
    EngineSeams, JoinedRequestHandle, LaunchError, LaunchKind, LaunchTicket, NativeRuntime, Round,
};
use orch_engine::disk_floor::FilesystemSpace;
use orch_engine::joined_controls::{BatchRefusal, Controls, Setting};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::process::EnvSnapshot;
use orch_infra::sqlite::{
    ConnectionRole, SqliteStorage, StorageOptions, Synchronous, open_connection,
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

const WAIT: Duration = Duration::from_secs(30);
const WAKE_ONLY_MS: u64 = 600_000;
const TASK: &str = "tsk_test1";
const SECOND_TASK: &str = "tsk_test2";
const SECOND_AGENT: &str = "agt_test2";
const GIB: u64 = 1024 * 1024 * 1024;

fn caller() -> Caller {
    Caller {
        project: "synthetic-launch".into(),
        principal: Principal::Owner {
            identity: "owner".into(),
        },
    }
}

fn holder() -> Holder {
    Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic".into(),
    }
}

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(WAIT, future)
        .await
        .expect("hosted launch proof timed out")
}

#[derive(Debug, Clone, Copy)]
enum Space {
    Healthy,
    Low,
    Unavailable,
    Held,
    HoldAfterFirst,
    LostAfterFirst,
    Lost,
}

struct Probe {
    mode: Space,
    entered: Notify,
    clear: CancellationToken,
    visits: Mutex<Vec<PathBuf>>,
}

impl Probe {
    fn new(mode: Space) -> Arc<Self> {
        Arc::new(Self {
            mode,
            entered: Notify::new(),
            clear: CancellationToken::new(),
            visits: Mutex::default(),
        })
    }
}

#[async_trait::async_trait]
impl DiskProbe for Probe {
    async fn space(&self, path: &Path) -> io::Result<FilesystemSpace> {
        let calls = {
            let mut visits = self.visits.lock().expect("probe visits");
            visits.push(path.to_path_buf());
            visits.len()
        };
        let available_bytes = match self.mode {
            Space::Healthy => 8 * GIB,
            Space::Low => 4 * GIB,
            Space::Unavailable => return Err(io::Error::other("synthetic sample unavailable")),
            Space::HoldAfterFirst | Space::LostAfterFirst if calls <= 2 => 8 * GIB,
            Space::Held | Space::HoldAfterFirst => {
                self.entered.notify_one();
                self.clear.cancelled().await;
                8 * GIB
            }
            Space::Lost | Space::LostAfterFirst => {
                panic!("synthetic start worker lost at disk sample")
            }
        };
        Ok(FilesystemSpace {
            available_bytes,
            total_bytes: 16 * GIB,
        })
    }
}

struct Project {
    root: tempfile::TempDir,
    runtime: NativeRuntime,
    controls: Arc<Controls>,
    data: Arc<DataDir>,
}

impl Project {
    async fn new() -> Self {
        Project::with_first_workspace(WorkspaceMode::Shared).await
    }

    /// The fixture is no Git repository, so a first task that asks for a
    /// worktree fails its start before any agent runs.
    async fn with_first_workspace(mode: WorkspaceMode) -> Self {
        let root = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .expect("invented project");
        let path = root.path();
        assert_hermetic(path);
        std::fs::create_dir(path.join(".orchestry")).expect("initialized project");
        if mode == WorkspaceMode::Worktree {
            // Drive both rounds by wake. The timer and first retry stay beyond
            // the sum of the test's bounded reads, waits, and clean stop.
            std::fs::write(
                path.join(".orchestry/config.yml"),
                format!(
                    "scheduling: {{poll_interval_ms: {WAKE_ONLY_MS}, retry_base_delay_ms: {WAKE_ONLY_MS}, retry_max_delay_ms: {WAKE_ONLY_MS}}}\n"
                ),
            )
            .expect("configure wake-driven dispatch and retry");
        }
        let bash = path.join("bash");
        std::fs::write(&bash, "#!/bin/sh\nexec /bin/sh -c \"$2\"\n").expect("fake shell");
        std::fs::set_permissions(bash, std::fs::Permissions::from_mode(0o700))
            .expect("executable fake shell");
        let (runtime, directory) = Self::open(path).await;
        let task = orch_domain::Task {
            workspace_mode: Some(mode),
            assignee: Some(make_agent().id),
            ..make_task()
        };
        let agent = held_agent(make_agent(), "ready");
        runtime
            .write(
                caller(),
                Box::new(move |unit| {
                    unit.create(Entity::Task(Box::new(task)))?;
                    unit.create(Entity::Agent(Box::new(agent)))?;
                    Ok(())
                }),
            )
            .await
            .expect("seed receipt")
            .result
            .expect("seed a task and idle agent");
        Self {
            root,
            runtime,
            controls: Arc::new(Controls::new(Instant::now)),
            data: directory,
        }
    }

    async fn open(path: &Path) -> (NativeRuntime, Arc<DataDir>) {
        let directory =
            Arc::new(DataDir::acquire(&path.join("data"), &holder()).expect("data lock"));
        let runtime = NativeRuntime::build(
            path.to_path_buf(),
            directory.clone(),
            caller(),
            held_image::shared(),
            EnvSnapshot {
                base: vec![
                    ("PATH".into(), path.as_os_str().into()),
                    ("HOME".into(), path.as_os_str().into()),
                ],
                forced: Vec::new(),
            },
            EngineSeams {
                global_config_path: Some(path.join("global.yml")),
                claude_prompt_directory: Some(path.join("claude-prompts")),
                ..EngineSeams::default()
            },
        )
        .await
        .expect("invented runtime");
        (runtime, directory)
    }

    async fn reopen(root: tempfile::TempDir) -> Self {
        let (runtime, data) = Self::open(root.path()).await;
        Self {
            root,
            runtime,
            controls: Arc::new(Controls::new(Instant::now)),
            data,
        }
    }

    async fn seed_second(&self) {
        self.runtime
            .write(
                caller(),
                Box::new(|unit| {
                    let agent = held_agent(
                        orch_domain::Agent {
                            id: SECOND_AGENT.into(),
                            name: "second-shell".into(),
                            ..make_agent()
                        },
                        "ready-second",
                    );
                    let task = orch_domain::Task {
                        id: SECOND_TASK.into(),
                        assignee: Some(agent.id.clone()),
                        workspace_mode: Some(WorkspaceMode::Shared),
                        ..make_task()
                    };
                    unit.create(Entity::Agent(Box::new(agent)))?;
                    unit.create(Entity::Task(Box::new(task)))?;
                    Ok(())
                }),
            )
            .await
            .expect("second pair receipt")
            .result
            .expect("second task and agent");
    }

    async fn serve(&self, enabled: bool, disk: Arc<Probe>) {
        self.runtime
            .serve_dispatch(self.controls.clone(), false, Some(enabled), None)
            .await
            .expect("settled switch writer");
        self.runtime
            .install_launches(disk)
            .expect("paired launch installation");
        self.controls.step(|book, seen| book.activate(seen));
    }

    fn handle(&self) -> JoinedRequestHandle {
        self.runtime.joined_request_handle()
    }

    async fn ticket(&self, kind: LaunchKind) -> LaunchTicket {
        within(self.handle().open_launch(caller(), kind))
            .await
            .expect("owner ticket")
    }

    async fn stop(self) -> (tempfile::TempDir, usize) {
        drop(self.data);
        let mut stop = self.runtime.stop();
        let report = within(stop.wait()).await.as_ref().expect("settled stop");
        let failed = report.failed;
        let data = DataDir::acquire(&self.root.path().join("data"), &holder())
            .expect("stop released the data directory");
        drop(data);
        (self.root, failed)
    }

    fn start_keys(&self) -> i64 {
        let connection = open_connection(&self.data, ConnectionRole::Reader, Synchronous::Normal)
            .expect("open the synthetic database");
        connection
            .query_row(
                "SELECT count(*) FROM request_keys WHERE op = 'run.start'",
                [],
                |row| row.get(0),
            )
            .expect("count durable reservations")
    }

    fn saved_row(&self) -> (String, i64) {
        let connection = open_connection(&self.data, ConnectionRole::Reader, Synchronous::Normal)
            .expect("open the invented saved row for inspection");
        connection
            .query_row(
                "SELECT value, revision FROM daemon_config WHERE key = 'dispatch'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("inspect the saved switch and revision")
    }
}

fn held_agent(mut agent: orch_domain::Agent, marker: &str) -> orch_domain::Agent {
    agent.config.command = Some(format!(
        r#"printf ready > "$HOME/{marker}"; while [ ! -e "$HOME/release" ]; do /bin/sleep 0.02; done; printf finished"#
    ));
    agent
}

#[derive(Debug, PartialEq, Eq)]
struct Rows {
    records: Vec<Record>,
    leases: usize,
    intents: usize,
}

async fn rows(handle: &JoinedRequestHandle) -> Rows {
    within(handle.read(caller(), |view| Box::pin(snapshot_rows(view))))
        .await
        .expect("admit the snapshot read")
        .expect("read task, agent, run, lease and intent rows")
}

async fn snapshot_rows(view: &dyn ReadSnapshot) -> StoreResult<Rows> {
    let mut records = Vec::new();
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
        let mut request = PageRequest::default();
        loop {
            let page = view.list(&filter, &request).await?;
            records.extend(page.items);
            let Some(after) = page.next_cursor else {
                break;
            };
            request.cursor = Some(after);
        }
    }
    Ok(Rows {
        records,
        leases: view.read_leases().await?.len(),
        intents: view.read_pending_intents(0, 16).await?.len(),
    })
}

/// The retry row of `task`, as of one snapshot.
async fn retry(handle: &JoinedRequestHandle, task: &'static str) -> Option<Retry> {
    within(handle.read(caller(), |view| Box::pin(view.read_retry(task))))
        .await
        .expect("admit the snapshot read")
        .expect("read the retry row")
}

/// The runs of `task` among `rows`.
fn runs_of<'a>(rows: &'a Rows, task: &str) -> Vec<&'a orch_domain::Run> {
    rows.records
        .iter()
        .filter_map(|row| match &row.entity {
            Entity::Run(run) if run.task_id == task => Some(run.as_ref()),
            _ => None,
        })
        .collect()
}

async fn rows_after_stop(root: &Path) -> Rows {
    let data =
        Arc::new(DataDir::acquire(&root.join("data"), &holder()).expect("invented data lock"));
    let store =
        SqliteStorage::open(data, StorageOptions::default()).expect("reopen the invented store");
    let snapshot = store.read(caller()).await.expect("snapshot after Stop");
    let rows = snapshot_rows(snapshot.as_ref())
        .await
        .expect("settled rows");
    drop(snapshot);
    store.close().await.expect("retire the verification reader");
    rows
}

#[tokio::test]
async fn installed_owner_ticks_answer_before_finish_and_explicit_observes() {
    let project = Project::new().await;
    let disk = Probe::new(Space::Healthy);
    assert!(matches!(
        project.runtime.install_launches(disk.clone()),
        Err(LaunchError::NotInstalled)
    ));
    project.serve(false, disk.clone()).await;
    assert!(
        project
            .runtime
            .install_launches(Probe::new(Space::Unavailable))
            .is_err()
    );

    let handle = project.handle();
    let before = rows(&handle).await;
    let first = project.ticket(LaunchKind::Owner).await;
    let second = project.ticket(LaunchKind::Owner).await;
    let (one, two) = within(async {
        tokio::join!(
            handle.launch_round(&first, Round::Tick),
            handle.launch_round(&second, Round::Tick)
        )
    })
    .await;
    let released: Vec<_> = [one.expect("first tick"), two.expect("second tick")]
        .into_iter()
        .flat_map(|round| round.launched)
        .collect();
    assert_eq!(released.len(), 1);
    assert!(!released[0].observed);
    let active = rows(&handle).await;
    assert_ne!(active, before, "the row witness sees an admitted start");
    assert_eq!(active.leases, 1);
    assert!(active.records.iter().any(|record| matches!(
        &record.entity,
        Entity::Run(run) if run.id == released[0].run && run.status == RunStatus::Running
    )));
    assert_eq!(
        *disk.visits.lock().expect("trusted sample paths"),
        [
            project.root.path().join("data"),
            project.root.path().join(".orchestry/workspaces")
        ]
    );

    let observation = project.ticket(LaunchKind::Owner).await;
    let observed = within(handle.launch_round(
        &observation,
        Round::Tasks {
            ids: vec![TASK.into()],
            explicit: true,
        },
    ))
    .await
    .expect("explicit observation");
    assert_eq!(observed.launched.len(), 1);
    assert!(observed.launched[0].observed);
    assert_eq!(observed.launched[0].run, released[0].run);
    assert!(!observed.sample.effect_possible);
    assert_eq!(rows(&handle).await, active);
    std::fs::write(project.root.path().join("release"), []).expect("let only the fake child exit");
    within(async {
        loop {
            if rows(&handle).await.leases == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert_eq!(project.stop().await.1, 0);
}

async fn release_and_wait_for_status(project: &Project, expected: TaskStatus) -> Rows {
    let handle = project.handle();
    std::fs::write(project.root.path().join("release"), []).expect("release the synthetic child");
    within(async {
        loop {
            let current = rows(&handle).await;
            if current.records.iter().any(|row| {
                matches!(
                    &row.entity, Entity::Task(task) if task.id == TASK && task.status == expected
                )
            }) {
                break current;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
}

#[tokio::test]
async fn installed_batch_ticks_start_a_run_and_reach_terminal_with_dispatch_off() {
    let project = Project::new().await;
    within(project.runtime.write(
        caller(),
        Box::new(|unit| {
            unit.create(Entity::Config(orch_core::store::ConfigEntry {
                key: "preapproval".into(),
                value: "true".into(),
            }))?;
            Ok(())
        }),
    ))
    .await
    .expect("preapproval receipt")
    .result
    .expect("enable synthetic automatic approval so the task can reach Done");
    project.serve(false, Probe::new(Space::Healthy)).await;
    let handle = project.handle();
    let saved = project.saved_row();
    assert_eq!(saved.0, "off");
    assert!(runs_of(&rows(&handle).await, TASK).is_empty());

    let batch = project.ticket(LaunchKind::Batch).await;
    assert!(handle.dispatch_sample().batch_active);
    let first = within(handle.launch_round(&batch, Round::Tick))
        .await
        .expect("batch tick");
    assert_eq!(first.ended_by, None);
    let [launch] = first.launched.as_slice() else {
        panic!("the batch must release one fresh run: {first:?}");
    };
    assert_eq!(launch.task, TASK);
    assert!(!launch.observed);
    assert_eq!(project.start_keys(), 1);
    let active = rows(&handle).await;
    assert_eq!(active.leases, 1);
    let [run] = runs_of(&active, TASK)[..] else {
        panic!("the batch must reserve exactly one run");
    };
    assert_eq!(run.id, launch.run);
    assert_eq!(run.status, RunStatus::Running);

    let during = within(handle.launch_round(&batch, Round::Tick))
        .await
        .expect("the active batch can tick while its child runs");
    assert_eq!(during.ended_by, None);
    assert!(during.launched.is_empty());

    let terminal = release_and_wait_for_status(&project, TaskStatus::Done).await;
    let final_tick = within(handle.launch_round(&batch, Round::Tick))
        .await
        .expect("the terminal batch has nothing more to launch");
    assert_eq!(final_tick.ended_by, None);
    assert!(final_tick.launched.is_empty());
    assert_eq!(rows(&handle).await, terminal);
    assert!(handle.dispatch_sample().batch_active);
    assert_eq!(project.saved_row(), saved);
    assert_eq!(terminal.leases, 0);
    assert_eq!(terminal.intents, 0);
    let [run] = runs_of(&terminal, TASK)[..] else {
        panic!("the terminal batch must retain exactly one run");
    };
    assert_eq!(run.id, launch.run);
    assert_eq!(run.status, RunStatus::Succeeded);
    assert_eq!(batch.sample().runs.as_slice(), [run.id.as_str()]);
    drop(batch);
    assert!(!handle.dispatch_sample().batch_active);
    let (root, failed) = project.stop().await;
    assert_eq!(failed, 0);
    assert_eq!(rows_after_stop(root.path()).await, terminal);
}

#[tokio::test]
async fn an_owner_tick_refuses_a_recreated_task_from_a_later_page() {
    recreated_selection_is_stale(EntityKind::Task, TASK).await;
}

#[tokio::test]
async fn an_owner_tick_refuses_a_recreated_agent_from_a_later_page() {
    recreated_selection_is_stale(EntityKind::Agent, "agt_test1").await;
}

async fn recreated_selection_is_stale(kind: EntityKind, id: &'static str) {
    let project = Project::new().await;
    // Move the only runnable pair behind the first 256 task and agent rows.
    within(project.runtime.write(
        caller(),
        Box::new(|unit| {
            let task = unit.get(EntityKind::Task, TASK)?.expect("initial task");
            let agent = unit
                .get(EntityKind::Agent, "agt_test1")?
                .expect("initial agent");
            unit.delete(EntityKind::Task, TASK, task.revision)?;
            unit.delete(EntityKind::Agent, "agt_test1", agent.revision)?;
            for index in 0..256 {
                unit.create(Entity::Task(Box::new(orch_domain::Task {
                    id: format!("tsk_padding_{index:03}"),
                    status: TaskStatus::Done,
                    ..make_task()
                })))?;
                unit.create(Entity::Agent(Box::new(orch_domain::Agent {
                    id: format!("agt_padding_{index:03}"),
                    name: format!("padding-{index:03}"),
                    ..make_agent()
                })))?;
            }
            unit.create(agent.entity)?;
            unit.create(task.entity)?;
            Ok(())
        }),
    ))
    .await
    .expect("seed receipt")
    .result
    .expect("seed the later pages");
    let disk = Probe::new(Space::Held);
    project.serve(false, disk.clone()).await;
    let handle = project.handle();
    let ticket = project.ticket(LaunchKind::Owner).await;
    assert!(
        project
            .runtime
            .last_tick(&caller())
            .expect("read sample")
            .is_none()
    );
    let round = handle.launch_round(&ticket, Round::Tick);
    within(disk.entered.notified()).await;
    let first_sample = project
        .runtime
        .last_tick(&caller())
        .expect("read sample")
        .expect("planned tick");
    assert_eq!(first_sample.open_tasks.get(TaskStatus::Todo), 1);

    within(project.runtime.write(
        caller(),
        Box::new(move |unit| {
            let row = unit.get(kind, id)?.expect("selected row");
            unit.delete(kind, id, row.revision)?;
            let recreated = unit.create(row.entity.clone())?;
            assert_eq!(recreated.entity, row.entity);
            assert_eq!(recreated.revision, row.revision);
            assert_ne!(recreated.position, row.position);
            Ok(())
        }),
    ))
    .await
    .expect("replacement receipt")
    .result
    .expect("recreate exactly one selected row");
    let before = rows(&handle).await;
    let keys = project.start_keys();
    disk.clear.cancel();
    let refused = within(round).await.expect("stale selection");
    assert!(refused.launched.is_empty());
    assert!(!refused.sample.effect_possible);
    assert!(refused.sample.runs.is_empty());
    assert_eq!(rows(&handle).await, before);
    assert_eq!(project.start_keys(), keys);
    assert_eq!(retry(&handle, TASK).await, None);
    assert_eq!(
        project.runtime.last_tick(&caller()).expect("read sample"),
        Some(first_sample)
    );
    assert!(!project.root.path().join("ready").exists());

    let next = project.ticket(LaunchKind::Owner).await;
    let accepted = within(handle.launch_round(&next, Round::Tick))
        .await
        .expect("fresh plan sees the new incarnation");
    let [launch] = accepted.launched.as_slice() else {
        panic!("the fresh plan must release one child: {accepted:?}");
    };
    assert_eq!(launch.task, TASK);
    assert!(!launch.observed);
    let active = rows(&handle).await;
    let [run] = runs_of(&active, TASK)[..] else {
        panic!("one reservation");
    };
    assert_eq!(run.id, launch.run);
    assert_eq!(run.agent_id, "agt_test1");
    assert_eq!(active.leases, 1);
    assert_eq!(project.start_keys(), keys + 1);

    std::fs::write(project.root.path().join("release"), []).expect("release the synthetic child");
    let (root, failed) = project.stop().await;
    assert_eq!(failed, 0);
    let persisted = rows_after_stop(root.path()).await;
    assert_eq!(runs_of(&persisted, TASK).len(), 1);
    assert_eq!(persisted.leases, 0);
    assert_eq!(persisted.intents, 0);
}

#[tokio::test]
async fn a_shifted_retry_preserves_its_row_until_a_fresh_tick_can_claim() {
    let project = Project::new().await;
    let due = Retry {
        task: TASK.into(),
        attempt: 2,
        due_at: 0,
        error: "prior synthetic failure".into(),
    };
    let due_at_plan = due.clone();
    within(project.runtime.write(
        caller(),
        Box::new(move |unit| {
            let record = unit.get(EntityKind::Task, TASK)?.expect("retry task");
            let Entity::Task(mut task) = record.entity else {
                panic!("expected the retry task");
            };
            task.status = TaskStatus::Retrying;
            task.attempts = 1;
            unit.update(Entity::Task(task), record.revision)?;
            unit.put_retry(&due_at_plan)?;
            Ok(())
        }),
    ))
    .await
    .expect("seed retry receipt")
    .result
    .expect("seed the due retry");
    let disk = Probe::new(Space::Held);
    project.serve(false, disk.clone()).await;
    let handle = project.handle();
    let owner = project.ticket(LaunchKind::Owner).await;
    let round = handle.launch_round(&owner, Round::Tick);
    within(disk.entered.notified()).await;

    let shifted = Retry {
        due_at: i64::MAX,
        ..due.clone()
    };
    let put_shifted = shifted.clone();
    within(
        project
            .runtime
            .write(caller(), Box::new(move |unit| unit.put_retry(&put_shifted))),
    )
    .await
    .expect("shifted retry receipt")
    .result
    .expect("move only the retry deadline");
    let before = rows(&handle).await;
    disk.clear.cancel();
    let answer = within(round)
        .await
        .expect("the writer answers the earlier plan");
    assert!(answer.launched.is_empty());
    assert!(!answer.sample.effect_possible);
    assert_eq!(rows(&handle).await, before);
    assert_eq!(retry(&handle, TASK).await, Some(shifted));
    assert_eq!(project.start_keys(), 0);

    within(
        project
            .runtime
            .write(caller(), Box::new(move |unit| unit.put_retry(&due))),
    )
    .await
    .expect("restored retry receipt")
    .result
    .expect("the retry is due again");
    let owner = project.ticket(LaunchKind::Owner).await;
    let later = within(handle.launch_round(&owner, Round::Tick))
        .await
        .expect("a fresh tick claims the due retry");
    let [launch] = later.launched.as_slice() else {
        panic!("one due retry should launch: {later:?}");
    };
    assert!(!launch.observed);
    let active = rows(&handle).await;
    let [run] = runs_of(&active, TASK)[..] else {
        panic!("one run on attempt two");
    };
    assert_eq!(run.id, launch.run);
    assert_eq!(run.attempt, 2);
    assert_eq!(active.leases, 1);
    assert_eq!(retry(&handle, TASK).await, None);
    assert_eq!(project.start_keys(), 1);

    std::fs::write(project.root.path().join("release"), []).expect("release the synthetic child");
    assert_eq!(project.stop().await.1, 0);
}

#[tokio::test]
async fn a_competing_tick_keeps_the_single_seat_and_the_reopened_tick_picks_the_higher_scorer() {
    let project = Project::new().await;
    project.seed_second().await;
    within(project.runtime.write(
        caller(),
        Box::new(|unit| {
            for (id, priority) in [(TASK, 2), (SECOND_TASK, 3)] {
                let record = unit.get(EntityKind::Task, id)?.expect("seeded task");
                let Entity::Task(mut task) = record.entity else {
                    panic!("expected a task");
                };
                task.assignee = None;
                task.priority = priority;
                unit.update(Entity::Task(task), record.revision)?;
            }
            unit.create(Entity::Config(orch_core::store::ConfigEntry {
                key: "run_cap".into(),
                value: "1".into(),
            }))?;
            Ok(())
        }),
    ))
    .await
    .expect("fixture receipt")
    .result
    .expect("two eligible unassigned tasks for one seat");
    let disk = Probe::new(Space::Held);
    project.serve(false, disk.clone()).await;
    let handle = project.handle();
    let first = project.ticket(LaunchKind::Owner).await;
    let competing = project.ticket(LaunchKind::Owner).await;
    let newest = handle.launch_round(&first, Round::Tick);
    within(disk.entered.notified()).await;
    // Give the competing tick a different first choice so it reaches the
    // capacity check instead of waiting on the first task's registration.
    within(project.runtime.write(
        caller(),
        Box::new(|unit| {
            let record = unit
                .get(EntityKind::Task, SECOND_TASK)?
                .expect("second task");
            let Entity::Task(mut task) = record.entity else {
                panic!("expected a task");
            };
            task.priority = 1;
            unit.update(Entity::Task(task), record.revision)?;
            Ok(())
        }),
    ))
    .await
    .expect("priority update receipt")
    .result
    .expect("put the competing proposal ahead of the held task");
    let before = rows(&handle).await;
    let loser = within(handle.launch_round(&competing, Round::Tick))
        .await
        .expect("the competing tick has no free seat");
    assert!(loser.launched.is_empty());
    assert!(!loser.sample.effect_possible);
    assert_eq!(rows(&handle).await, before);
    assert_eq!(project.start_keys(), 0);
    disk.clear.cancel();

    let winner = within(newest).await.expect("the original tick can claim");
    let [launch] = winner.launched.as_slice() else {
        panic!("one winner owns the seat: {winner:?}");
    };
    assert_eq!(launch.task, TASK);
    let active = rows(&handle).await;
    assert_eq!(active.leases, 1);
    assert_eq!(runs_of(&active, TASK)[0].agent_id, "agt_test1");
    assert!(runs_of(&active, SECOND_TASK).is_empty());
    assert_eq!(project.start_keys(), 1);
    let terminal = release_and_wait_for_status(&project, TaskStatus::Review).await;
    assert_eq!(terminal.leases, 0);
    assert_eq!(runs_of(&terminal, TASK)[0].status, RunStatus::Succeeded);

    let (root, failed) = project.stop().await;
    assert_eq!(failed, 0);
    std::fs::remove_file(root.path().join("release")).expect("hold the next child");
    let reopened = Project::reopen(root).await;
    reopened.serve(false, Probe::new(Space::Healthy)).await;
    let handle = reopened.handle();
    assert!(matches!(
        within(handle.launch_round(&first, Round::Tick)).await,
        Err(LaunchError::Runtime(
            orch_engine::NativeReadError::NotPermitted
        ))
    ));
    let foreign = Caller {
        project: "synthetic-foreign".into(),
        ..caller()
    };
    assert!(matches!(
        within(handle.open_launch(foreign, LaunchKind::Owner)).await,
        Err(LaunchError::Runtime(
            orch_engine::NativeReadError::NotPermitted
        ))
    ));
    assert_eq!(rows(&handle).await, terminal);
    assert_eq!(reopened.start_keys(), 1);
    let next = reopened.ticket(LaunchKind::Owner).await;
    let accepted = within(handle.launch_round(&next, Round::Tick))
        .await
        .expect("tick on the new owner");
    let [launch] = accepted.launched.as_slice() else {
        panic!("the free seat now belongs to the other task: {accepted:?}");
    };
    assert_eq!(launch.task, SECOND_TASK);
    assert!(!launch.observed);
    let active = rows(&handle).await;
    // After its one success the first agent scores 30, against 20 without history.
    assert_eq!(runs_of(&active, SECOND_TASK)[0].agent_id, "agt_test1");
    assert_eq!(active.leases, 1);
    assert_eq!(reopened.start_keys(), 2);
    std::fs::write(reopened.root.path().join("release"), []).expect("release the next child");
    assert_eq!(reopened.stop().await.1, 0);
}

#[tokio::test]
async fn ownership_loss_while_a_tick_waits_refuses_the_claim_before_stop() {
    let project = Project::new().await;
    let disk = Probe::new(Space::Held);
    project.serve(false, disk.clone()).await;
    let handle = project.handle();
    let owner = project.ticket(LaunchKind::Owner).await;
    let before = rows(&handle).await;
    let round = handle.launch_round(&owner, Round::Tick);
    within(disk.entered.notified()).await;
    project.controls.fences().publish_loss();
    assert!(project.controls.fences().t0().is_none());
    disk.clear.cancel();
    let refused = within(round)
        .await
        .expect("refusal after the authority changed");
    assert_eq!(refused.ended_by, Some("ownership_lost"));
    assert!(refused.launched.is_empty());
    assert!(!refused.sample.effect_possible);
    assert_eq!(rows(&handle).await, before);
    assert_eq!(project.start_keys(), 0);
    let (root, failed) = project.stop().await;
    assert_eq!(failed, 0);
    assert_eq!(rows_after_stop(root.path()).await, before);
    assert!(!root.path().join("ready").exists());
}

#[tokio::test]
async fn disk_floor_and_unavailable_refuse_without_rows() {
    for (space, reason) in [
        (Space::Low, "disk_floor"),
        (Space::Unavailable, "disk_unavailable"),
    ] {
        let project = Project::new().await;
        project.serve(false, Probe::new(space)).await;
        let handle = project.handle();
        let before = rows(&handle).await;
        let ticket = project.ticket(LaunchKind::Owner).await;
        let refused = within(handle.launch_round(&ticket, Round::Tick))
            .await
            .expect("disk refusal");
        assert_eq!(refused.ended_by, Some(reason));
        assert!(!refused.sample.effect_possible);
        assert_eq!(rows(&handle).await, before);
        // Falsify the row witness with a storage-only revision change.
        project
            .runtime
            .write(
                caller(),
                Box::new(|unit| {
                    let record = unit.get(EntityKind::Task, TASK)?.expect("seeded task");
                    let Entity::Task(mut task) = record.entity else {
                        panic!("task row")
                    };
                    task.title.push_str(" revised");
                    unit.update(Entity::Task(task), record.revision)?;
                    Ok(())
                }),
            )
            .await
            .expect("control receipt")
            .result
            .expect("storage-only control");
        assert_ne!(rows(&handle).await, before);
        assert_eq!(project.stop().await.1, 0);
    }
}

#[tokio::test]
async fn a_set_ends_the_active_batch_without_admitting_its_held_start() {
    let project = Project::new().await;
    let disk = Probe::new(Space::Held);
    project.serve(false, disk.clone()).await;
    let handle = project.handle();
    let before = rows(&handle).await;
    let saved = project.saved_row();
    let ticket = project.ticket(LaunchKind::Batch).await;
    assert!(matches!(
        handle.open_launch(caller(), LaunchKind::Batch).await,
        Err(LaunchError::Batch(BatchRefusal::Busy))
    ));
    let round = handle.launch_round(&ticket, Round::Tick);
    within(disk.entered.notified()).await;
    // Enter on synchronously at the Book, while the disk sample owns the gate.
    project
        .controls
        .step(|book, seen| book.admit_set(Setting::On, seen))
        .expect("enter dispatch.set");
    disk.clear.cancel();
    let answer = within(round).await.expect("interrupted batch");
    assert_eq!(answer.ended_by, Some("interrupted"));
    assert!(!answer.sample.effect_possible);
    assert_eq!(rows(&handle).await, before);
    assert_eq!(project.saved_row(), saved);
    drop(ticket);
    assert_eq!(project.stop().await.1, 0);
}

#[tokio::test]
async fn stop_joins_the_automatic_loop_while_it_awaits_a_start_receipt() {
    let project = Project::new().await;
    let disk = Probe::new(Space::Held);
    project.serve(true, disk.clone()).await;
    let handle = project.handle();
    assert!(matches!(
        handle.open_launch(caller(), LaunchKind::Batch).await,
        Err(LaunchError::Batch(BatchRefusal::DispatchOn))
    ));
    handle.start_automatic().expect("one loop");
    assert!(handle.start_automatic().is_err());
    let before = rows(&handle).await;
    handle.wake_automatic();
    within(disk.entered.notified()).await;
    assert_eq!(before.leases, 0);
    let (root, failed) = project.stop().await;
    assert_eq!(failed, 0);
    assert_eq!(rows_after_stop(root.path()).await, before);
    assert!(!root.path().join("ready").exists());
}

struct SavedOff(Arc<Notify>);

impl tracing::Subscriber for SavedOff {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.name() == "automatic_launch_saved_off"
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        if self.enabled(event.metadata()) {
            self.0.notify_one();
        }
    }
}

#[tokio::test]
async fn saved_off_leaves_the_automatic_loop_idle_through_stop() {
    let project = Project::new().await;
    let disk = Probe::new(Space::Healthy);
    project.serve(false, disk.clone()).await;
    let handle = project.handle();
    let before = rows(&handle).await;
    let observed = Arc::new(Notify::new());
    {
        // This test and its retained loop run on the same current-thread
        // executor. Only the loop's saved-Off decision can signal this.
        let _capture = tracing::subscriber::set_default(SavedOff(observed.clone()));
        handle.start_automatic().expect("one automatic loop");
        handle.wake_automatic();
        within(observed.notified()).await;
    }
    assert_eq!(project.saved_row().0, "off");
    let (root, failed) = project.stop().await;
    assert_eq!(failed, 0);
    assert!(
        disk.visits
            .lock()
            .expect("automatic disk visits")
            .is_empty()
    );
    assert_eq!(rows_after_stop(root.path()).await, before);
}

#[tokio::test]
async fn losing_the_round_reply_after_a_claim_preserves_unknown_and_custody() {
    let project = Project::new().await;
    project.seed_second().await;
    let disk = Probe::new(Space::HoldAfterFirst);
    project.serve(false, disk.clone()).await;
    let handle = project.handle();
    let ticket = project.ticket(LaunchKind::Owner).await;
    let round = handle.launch_round(
        &ticket,
        Round::Tasks {
            ids: vec![TASK.into(), SECOND_TASK.into()],
            explicit: false,
        },
    );
    within(disk.entered.notified()).await;
    drop(round);
    let sample = ticket.sample();
    assert_eq!(
        sample.certainty(orch_engine::joined_controls::Certainty::NotExecuted),
        orch_engine::joined_controls::Certainty::Unknown
    );
    assert_eq!(sample.runs.len(), 1);
    let before = rows(&handle).await;
    assert_eq!(before.leases, 1);
    assert_eq!(project.start_keys(), 1);
    assert!(runs_of(&before, SECOND_TASK).is_empty());
    disk.clear.cancel();
    // Stop is still absent. A fresh owner round needs the claim gate that the
    // lost second start holds, so it can only run after that start ended. It
    // starts the second task itself only if the lost start was refused: an
    // admitted one would have left that task running and the round idle.
    let follow_up = project.ticket(LaunchKind::Owner).await;
    let follow = within(handle.launch_round(&follow_up, Round::Tick))
        .await
        .expect("round after the lost observer");
    assert_eq!(follow.launched.len(), 1);
    assert_eq!(follow.launched[0].task, SECOND_TASK);
    assert!(!follow.launched[0].observed);
    let second = &follow.launched[0].run;
    within(async {
        while !project.root.path().join("ready").exists()
            || !project.root.path().join("ready-second").exists()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let active = rows(&handle).await;
    assert_eq!(active.leases, 2);
    assert_eq!(project.start_keys(), 2);
    assert_eq!(runs_of(&active, TASK)[..], runs_of(&before, TASK)[..]);
    assert!(active.records.iter().any(|row| matches!(
        &row.entity,
        Entity::Run(run) if run.id == sample.runs[0] && run.status == RunStatus::Running
    )));
    assert!(active.records.iter().any(|row| matches!(
        &row.entity,
        Entity::Run(run) if &run.id == second && run.agent_id == SECOND_AGENT
            && run.status == RunStatus::Running
    )));
    std::fs::write(project.root.path().join("release"), []).expect("let the children settle");
    let (root, failed) = project.stop().await;
    assert_eq!(failed, 0);
    let after = rows_after_stop(root.path()).await;
    assert_eq!(
        after
            .records
            .iter()
            .filter(|row| matches!(row.entity, Entity::Run(_)))
            .count(),
        2
    );
    assert_eq!(after.leases, 0);
    assert_eq!(after.intents, 0);
}

#[tokio::test]
async fn a_lost_start_receipt_does_not_retry() {
    let project = Project::new().await;
    let disk = Probe::new(Space::Lost);
    project.serve(true, disk.clone()).await;
    let handle = project.handle();
    let ticket = project.ticket(LaunchKind::Owner).await;
    assert!(matches!(
        within(handle.launch_round(&ticket, Round::Tick)).await,
        Err(LaunchError::Lost)
    ));
    assert_eq!(disk.visits.lock().expect("one worker attempt").len(), 1);
    let (root, _) = project.stop().await;
    assert!(!root.path().join("ready").exists());
}

#[tokio::test]
async fn a_lost_start_receipt_after_a_claim_returns_unknown_without_retry() {
    let project = Project::new().await;
    project.seed_second().await;
    let disk = Probe::new(Space::LostAfterFirst);
    project.serve(false, disk.clone()).await;
    let handle = project.handle();
    let ticket = project.ticket(LaunchKind::Owner).await;
    let reply = within(handle.launch_round(
        &ticket,
        Round::Tasks {
            ids: vec![TASK.into(), SECOND_TASK.into()],
            explicit: false,
        },
    ))
    .await;
    assert!(matches!(reply, Err(LaunchError::Lost)));
    let sample = ticket.sample();
    assert_eq!(
        sample.certainty(orch_engine::joined_controls::Certainty::NotExecuted),
        orch_engine::joined_controls::Certainty::Unknown
    );
    assert_eq!(sample.runs.len(), 1);
    assert_eq!(disk.visits.lock().expect("exact start samples").len(), 3);
    let active = rows(&handle).await;
    assert_eq!(active.leases, 1);
    assert!(active.records.iter().any(|row| matches!(
        &row.entity,
        Entity::Run(run) if run.id == sample.runs[0] && run.task_id == TASK
            && run.status == RunStatus::Running
    )));
    assert!(!active.records.iter().any(|row| matches!(
        &row.entity,
        Entity::Run(run) if run.task_id == SECOND_TASK
    )));
    assert_eq!(project.start_keys(), 1);
    within(project.runtime.write(
        caller(),
        Box::new(|unit| {
            assert_eq!(unit.delete_expired_request_keys(i64::MAX, 10)?, 1);
            Ok(())
        }),
    ))
    .await
    .expect("expiry receipt")
    .result
    .expect("expire the committed request key");
    assert_eq!(project.start_keys(), 0);
    assert_eq!(rows(&handle).await, active);
    let next = project.ticket(LaunchKind::Owner).await;
    assert!(matches!(
        within(handle.launch_round(&next, Round::Tick)).await,
        Err(LaunchError::Lost)
    ));
    assert!(!next.sample().effect_possible);
    assert_eq!(rows(&handle).await, active);
    assert_eq!(project.start_keys(), 0);

    std::fs::write(project.root.path().join("release"), []).expect("let the first child settle");
    let (root, _) = project.stop().await;
    let settled = rows_after_stop(root.path()).await;
    assert_eq!(settled.leases, 0);
    assert_eq!(settled.intents, 0);
    assert_eq!(runs_of(&settled, TASK).len(), 1);
    assert!(runs_of(&settled, SECOND_TASK).is_empty());
}

#[tokio::test]
async fn unreadable_switch_refuses_a_ticket_and_an_existing_owner_round() {
    let project = Project::new().await;
    let disk = Probe::new(Space::Healthy);
    project.serve(true, disk.clone()).await;
    let handle = project.handle();
    let ticket = project.ticket(LaunchKind::Owner).await;
    let before = rows(&handle).await;
    let connection = open_connection(&project.data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open only this invented database");
    assert_eq!(
        connection
            .execute(
                "UPDATE daemon_config SET value = 'invalid' WHERE key = 'dispatch'",
                [],
            )
            .expect("damage the invented saved state"),
        1
    );
    drop(connection);
    assert!(matches!(
        handle.open_launch(caller(), LaunchKind::Owner).await,
        Err(LaunchError::Unreadable(_))
    ));
    assert!(matches!(
        within(handle.launch_round(&ticket, Round::Tick)).await,
        Err(LaunchError::Unreadable(_))
    ));
    assert!(!ticket.sample().effect_possible);
    assert!(
        disk.visits
            .lock()
            .expect("probe was never reached")
            .is_empty()
    );
    assert_eq!(rows(&handle).await, before);
    let _ = project.stop().await;
}

/// The first task's worktree cannot be filled from a fixture that is no Git
/// repository: its run fails before any agent runs. That failure is settled
/// as one attempt with a back-off, the round ends on it, and the loop goes on
/// to give out the second task. Before, the loop read the failed start as a
/// lost answer and ended for good.
#[tokio::test]
async fn a_failed_preparation_backs_off_and_the_loop_gives_out_the_next_task() {
    let project = Project::with_first_workspace(WorkspaceMode::Worktree).await;
    project.seed_second().await;
    let disk = Probe::new(Space::Healthy);
    project.serve(true, disk.clone()).await;
    let handle = project.handle();
    handle.start_automatic().expect("one automatic loop");
    handle.wake_automatic();
    let failed = within(async {
        loop {
            let seen = rows(&handle).await;
            let runs = runs_of(&seen, TASK);
            if let [run] = runs.as_slice()
                && run.status == RunStatus::Failed
            {
                break orch_domain::Run::clone(run);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert_eq!(failed.status, RunStatus::Failed);
    assert_eq!(failed.attempt, 1);
    assert!(
        failed
            .error
            .as_deref()
            .is_some_and(|error| !error.is_empty())
    );
    assert!(
        !project.root.path().join("ready").exists(),
        "no agent of the first task ran"
    );
    assert!(
        !project.root.path().join("ready-second").exists(),
        "the round ended at the failed start"
    );
    // One attempt and a pending retry: the task waits out its back-off.
    let settled = rows(&handle).await;
    assert_eq!(settled.leases, 0, "the failed start holds no claim");
    let first = settled.records.iter().find_map(|row| match &row.entity {
        Entity::Task(task) if task.id == TASK => Some(task.as_ref()),
        _ => None,
    });
    let first = first.expect("the first task");
    assert_eq!((first.status, first.attempts), (TaskStatus::Retrying, 1));
    let pending = retry(&handle, TASK).await.expect("a pending retry");
    assert_eq!(pending.task, TASK);
    assert_eq!(pending.attempt, 2, "the next attempt is the second");
    let finished = orch_core::clock::epoch_ms_from_iso(
        failed
            .finished_at
            .as_deref()
            .expect("a failed run is finished"),
    )
    .expect("the finish time");
    assert_eq!(
        pending.due_at - finished,
        i64::try_from(WAKE_ONLY_MS).expect("back-off is in range"),
        "the configured back-off"
    );
    assert!(pending.due_at > orch_infra::SystemClock::new().now_ms());
    // The next round plans again: the second task starts while the first
    // waits. The wake is the loop's own trigger beside its tick.
    handle.wake_automatic();
    within(async {
        while !project.root.path().join("ready-second").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let active = rows(&handle).await;
    assert_eq!(active.leases, 1);
    assert!(active.records.iter().any(|row| matches!(
        &row.entity,
        Entity::Run(run) if run.task_id == SECOND_TASK
            && run.agent_id == SECOND_AGENT
            && run.status == RunStatus::Running
    )));
    assert_eq!(
        runs_of(&active, TASK).len(),
        1,
        "nothing retried the first task"
    );
    assert_eq!(retry(&handle, TASK).await, Some(pending));
    std::fs::write(project.root.path().join("release"), []).expect("let the second child settle");
    within(async {
        while rows(&handle).await.leases != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let (root, failed) = project.stop().await;
    assert_eq!(failed, 0, "a settled failed start is no worker failure");
    let after = rows_after_stop(root.path()).await;
    assert_eq!(after.leases, 0);
    assert_eq!(after.intents, 0);
    assert_eq!(runs_of(&after, TASK).len(), 1);
    assert_eq!(runs_of(&after, SECOND_TASK).len(), 1);
    assert!(after.records.iter().any(|row| matches!(
        &row.entity,
        Entity::Run(run) if run.task_id == SECOND_TASK && run.status == RunStatus::Succeeded
    )));
    assert!(!root.path().join("ready").exists());
}

struct WaitingForRegistration(Arc<Notify>);

impl tracing::Subscriber for WaitingForRegistration {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.name() == "launch_waiting_for_registered_start"
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        if self.enabled(event.metadata()) {
            self.0.notify_one();
        }
    }
}

#[tokio::test]
async fn an_owner_tick_that_sees_a_retiring_registration_replans_and_launches_once() {
    let project = Project::new().await;
    let disk = Probe::new(Space::Held);
    project.serve(false, disk.clone()).await;
    let handle = project.handle();
    let first = project.ticket(LaunchKind::Owner).await;
    let follow_up = project.ticket(LaunchKind::Owner).await;
    let abandoned = handle.launch_round(&first, Round::Tick);
    within(disk.entered.notified()).await;
    drop(abandoned);
    assert!(!first.sample().effect_possible);

    let observed = Arc::new(Notify::new());
    let answer = {
        // The current-thread round signals only after it receives the old
        // worker's registration. The old worker cannot retire while its disk
        // sample is held.
        let _capture = tracing::subscriber::set_default(WaitingForRegistration(observed.clone()));
        let round = handle.launch_round(&follow_up, Round::Tick);
        within(async {
            tokio::pin!(round);
            tokio::select! {
                () = observed.notified() => {}
                answer = &mut round => panic!("tick ended before observing retirement: {answer:?}"),
            }
            assert_eq!(rows(&handle).await.leases, 0);
            assert!(!disk.clear.is_cancelled());
            disk.clear.cancel();
            round.await.expect("tick after retirement")
        })
        .await
    };
    assert_eq!(answer.launched.len(), 1, "the same tick must replan");
    let launch = &answer.launched[0];
    assert_eq!(launch.task, TASK);
    assert!(!launch.observed);
    assert!(first.sample().runs.is_empty());
    assert_eq!(project.saved_row().0, "off");

    let active = rows(&handle).await;
    let runs = runs_of(&active, TASK);
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].id, launch.run);
    assert_eq!(runs[0].status, RunStatus::Running);
    assert_eq!(active.leases, 1);
    std::fs::write(project.root.path().join("release"), []).expect("let the one fake child settle");
    let (root, failed) = project.stop().await;
    assert_eq!(failed, 0);
    let settled = rows_after_stop(root.path()).await;
    assert_eq!(runs_of(&settled, TASK).len(), 1);
    assert_eq!(settled.leases, 0);
    assert_eq!(settled.intents, 0);
}
