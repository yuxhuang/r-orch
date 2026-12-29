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

use orch_core::store::{
    Caller, Entity, EntityKind, Filter, PageRequest, Principal, ReadSnapshot, Record,
    Result as StoreResult, Storage,
};
use orch_core::test_support::{assert_hermetic, make_agent, make_task};
use orch_domain::{RunStatus, WorkspaceMode};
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
        let root = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .expect("invented project");
        let path = root.path();
        assert_hermetic(path);
        std::fs::create_dir(path.join(".orchestry")).expect("initialized project");
        let bash = path.join("bash");
        std::fs::write(&bash, "#!/bin/sh\nexec /bin/sh -c \"$2\"\n").expect("fake shell");
        std::fs::set_permissions(bash, std::fs::Permissions::from_mode(0o700))
            .expect("executable fake shell");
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
        let task = orch_domain::Task {
            workspace_mode: Some(WorkspaceMode::Shared),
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
        records.extend(view.list(&filter, &PageRequest::default()).await?.items);
    }
    Ok(Rows {
        records,
        leases: view.read_leases().await?.len(),
        intents: view.read_pending_intents(0, 16).await?.len(),
    })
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
    assert_eq!(rows(&handle).await.leases, 1);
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
    std::fs::write(project.root.path().join("release"), []).expect("let the first child settle");
    let (root, _) = project.stop().await;
    assert_eq!(rows_after_stop(root.path()).await.leases, 0);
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
