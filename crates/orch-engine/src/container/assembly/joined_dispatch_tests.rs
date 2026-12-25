//! A saved dispatch off across a joined stop and a new runtime (R44), on an
//! invented folder. Each generation has a Tokio runtime of its own, so only the
//! folder carries anything over.
//!
//! The test calls the start policy and the saved-state adapter itself: no
//! product code builds either, the origin of the data is an input, and the
//! runtime has no dispatch switch. No work is ever asked for here.

use super::tests::{environment, fixture_root, holder, seams};
use super::*;
use crate::maintenance::dispatch::{
    DataOrigin, DispatchReason, SavedDispatch, StartupDispatch, start as start_dispatch,
};
use orch_core::store::{Entity, EntityKind, Filter, Lane, PageRequest, Record, StorageExt};
use orch_domain::{AgentStatus, TaskStatus, WorkspaceMode};
use std::{os::unix::fs::PermissionsExt, path::Path, sync::mpsc, time::Duration};

/// How long one joined stop may take before it is named as the failure.
const STOP: Duration = Duration::from_secs(10);
const TASK: &str = "tsk_off00001";
const AGENT: &str = "agt_off00001";

fn caller() -> Caller {
    Caller {
        project: "synthetic-saved-off".into(),
        principal: Principal::Owner {
            identity: "synthetic-owner".into(),
        },
    }
}

/// The policy's port over the SQLite adapter. It holds no value of its own.
struct Saved(SavedDispatchStore);

impl Saved {
    fn of(runtime: &NativeRuntime) -> Self {
        Self(runtime.inner.storage.saved_dispatch(caller()).unwrap())
    }
}

#[async_trait::async_trait]
impl SavedDispatch for Saved {
    async fn load(&self) -> orch_core::store::Result<Option<bool>> {
        self.0.load().await
    }

    async fn save(&self, enabled: bool) -> orch_core::store::Result<()> {
        self.0.save(enabled).await
    }
}

/// A new runtime over the folder's data lock. Its image would start nothing.
async fn open(root: &Path, data: Arc<DataDir>) -> NativeRuntime {
    let image = root.join("inert-image");
    std::fs::write(&image, b"#!/bin/sh\nexit 97\n").unwrap();
    std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700)).unwrap();
    NativeRuntime::build(
        root.to_path_buf(),
        data,
        caller(),
        image,
        environment(root),
        seams(root),
    )
    .await
    .unwrap()
}

fn lock(root: &Path) -> Arc<DataDir> {
    Arc::new(DataDir::acquire(&root.join("data"), &holder()).unwrap())
}

/// Stop and join the runtime, then take its data lock back with one attempt: no
/// wait and no retry, so a holder left behind fails here.
async fn stop_and_retake(runtime: NativeRuntime, root: &Path) -> Arc<DataDir> {
    let mut stop = runtime.stop();
    let report = tokio::time::timeout(STOP, stop.wait())
        .await
        .expect("the joined stop did not end");
    assert_eq!(
        report,
        &Ok(NativeShutdown {
            completed: 0,
            failed: 0,
            restart_remaining: 0,
            workspace_outstanding: vec![],
        })
    );
    lock(root)
}

/// The persisted setting and its revision, read by a reader of the test's own.
fn saved_row(data: &DataDir) -> (String, i64) {
    open_connection(data, ConnectionRole::Reader, Synchronous::Normal)
        .unwrap()
        .query_row(
            "SELECT value, revision FROM daemon_config WHERE key = 'dispatch'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap()
}

/// Every task and agent record, whole, with its revision and position.
async fn records(storage: &SqliteStorage) -> Vec<Record> {
    let view = storage.read(caller()).await.unwrap();
    let tasks = Filter::Tasks {
        status: None,
        goal: None,
    };
    let mut records = Vec::new();
    for filter in [tasks, Filter::Agents] {
        let page = view.list(&filter, &PageRequest::default()).await.unwrap();
        records.extend(page.items);
    }
    records
}

/// The records as seeded, and no run, lease or pending intent beside them.
async fn assert_nothing_given_out(storage: &SqliteStorage, seeded: &[Record]) {
    assert_eq!(records(storage).await, seeded);
    let view = storage.read(caller()).await.unwrap();
    let runs = Filter::Runs {
        task: None,
        agent: None,
        finished_since: None,
    };
    let runs = view.list(&runs, &PageRequest::default()).await.unwrap();
    assert!(runs.items.is_empty(), "{:?}", runs.items);
    assert!(view.read_leases().await.unwrap().is_empty());
    assert!(view.read_pending_intents(0, 16).await.unwrap().is_empty());
}

/// A ready task and an idle local agent: work that could be given out.
async fn seed(storage: &SqliteStorage) {
    let mut task = orch_core::test_support::make_task();
    task.id = TASK.into();
    task.status = TaskStatus::Todo;
    task.attempts = 0;
    task.assignee = None;
    task.workspace_mode = Some(WorkspaceMode::Shared);
    let mut agent = orch_core::test_support::make_agent();
    agent.id = AGENT.into();
    agent.adapter = "shell".into();
    agent.status = AgentStatus::Idle;
    agent.current_task = None;
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            unit.create(Entity::Task(Box::new(task)))?;
            unit.create(Entity::Agent(Box::new(agent)))?;
            Ok(())
        })
        .await
        .unwrap();
}

#[test]
fn a_saved_off_survives_a_joined_stop_and_a_new_runtime() {
    let root = fixture_root();
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    let (keep, kept) = mpsc::channel();

    // Saved on, so that a later build or stop which forces off would show.
    let path = root.path().to_path_buf();
    with_stop_test_runtime(move || async move {
        let runtime = open(&path, lock(&path)).await;
        seed(&runtime.inner.storage).await;
        let seeded = records(&runtime.inner.storage).await;
        assert_eq!(seeded.len(), 2, "{seeded:?}");
        Saved::of(&runtime).save(true).await.unwrap();
        assert_nothing_given_out(&runtime.inner.storage, &seeded).await;
        let data = stop_and_retake(runtime, &path).await;
        assert_eq!(saved_row(&data), ("on".to_owned(), 1));
        keep.send(seeded).unwrap();
    });
    let seeded: Vec<Record> = kept.recv().unwrap();

    // A new runtime resumes nothing by itself, and a start after a restore
    // turns the setting off.
    let path = root.path().to_path_buf();
    let expected = seeded.clone();
    with_stop_test_runtime(move || async move {
        let runtime = open(&path, lock(&path)).await;
        assert_eq!(Saved::of(&runtime).load().await.unwrap(), Some(true));
        let started = start_dispatch(&Saved::of(&runtime), DataOrigin::Restore, false, None)
            .await
            .unwrap();
        assert_eq!(
            started,
            StartupDispatch {
                enabled: false,
                reason: DispatchReason::Restore,
            }
        );
        assert_nothing_given_out(&runtime.inner.storage, &expected).await;
        let data = stop_and_retake(runtime, &path).await;
        assert_eq!(saved_row(&data), ("off".to_owned(), 2));
    });

    // The next ordinary start takes the saved off.
    let path = root.path().to_path_buf();
    with_stop_test_runtime(move || async move {
        let runtime = open(&path, lock(&path)).await;
        let started = start_dispatch(&Saved::of(&runtime), DataOrigin::Existing, false, None)
            .await
            .unwrap();
        assert_eq!(
            started,
            StartupDispatch {
                enabled: false,
                reason: DispatchReason::Saved,
            }
        );
        assert_nothing_given_out(&runtime.inner.storage, &seeded).await;
        let data = stop_and_retake(runtime, &path).await;
        assert_eq!(saved_row(&data), ("off".to_owned(), 2));

        // No runtime follows the last stop, so its effect on the records is read
        // through a storage opened only after the join.
        let storage = SqliteStorage::open(data, StorageOptions::default()).unwrap();
        assert_nothing_given_out(&storage, &seeded).await;
        // The record check can fail: the attempt that a claim would count,
        // written through storage, differs from what was seeded.
        storage
            .transaction(caller(), Lane::Entities, |unit| {
                let row = unit.get(EntityKind::Task, TASK)?.expect("seeded task");
                let Entity::Task(mut task) = row.entity else {
                    panic!("the seeded task changed kind");
                };
                task.attempts += 1;
                unit.update(Entity::Task(task), row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
        assert_ne!(records(&storage).await, seeded);
        storage.close().await.unwrap();
    });
}
