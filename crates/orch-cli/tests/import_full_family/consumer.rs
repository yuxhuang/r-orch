//! Synthetic completion interruption followed by the inactive joined status read.

use super::completion::all_rows;
use super::legacy_runs::{run, unfinished};
use orch_core::store::{Caller, Entity, EntityKind, Principal, Record, Storage, StoreError};
use orch_core::test_support::{make_agent, make_task};
use orch_domain::{AgentStatus, ApprovalPolicy, TaskStatus};
use orch_engine::container::{EngineSeams, NativeRuntime};
use orch_engine::db_status::Origin;
use orch_infra::data_dir::{DataDir, Holder, LockKind, paths};
use orch_infra::process::EnvSnapshot;
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use serde_json::json;
use std::{fs, path::Path, sync::Arc, time::Duration};

#[path = "../../../orch-engine/tests/common/held_image.rs"]
mod held_image;

const RECORDS: [(EntityKind, &str); 3] = [
    (EntityKind::Task, "tsk_done"),
    (EntityKind::Task, "tsk_cancelled"),
    (EntityKind::Agent, "agt_test1"),
];

fn lock(destination: &Path) -> Arc<DataDir> {
    Arc::new(
        DataDir::acquire(
            destination,
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "joined import fixture".into(),
            },
        )
        .unwrap(),
    )
}

async fn records_and_saved_dispatch(
    destination: &Path,
    caller: &Caller,
) -> (Vec<Record>, Option<bool>) {
    let storage = SqliteStorage::open(lock(destination), StorageOptions::default()).unwrap();
    let snapshot = storage.read(caller.clone()).await.unwrap();
    let mut records = Vec::new();
    for (kind, id) in RECORDS {
        records.push(snapshot.get(kind, id).await.unwrap().unwrap());
    }
    drop(snapshot);
    let saved = storage
        .saved_dispatch(caller.clone())
        .unwrap()
        .load()
        .await
        .unwrap();
    storage.close().await.unwrap();
    (records, saved)
}

#[tokio::test]
async fn a_resumed_import_is_read_by_the_joined_owner_with_dispatch_still_off() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let source = root.join("source");
    let legacy = source.join(".orchestry");
    fs::create_dir_all(legacy.join("tasks")).unwrap();
    fs::create_dir_all(legacy.join("agents")).unwrap();
    let mut agent = make_agent();
    agent.config.approval_policy = Some(ApprovalPolicy::Manual);
    let documents = [
        ("config.yml", b"project:\n  name: synthetic\n".to_vec()),
        (
            "tasks/tsk_done.yml",
            serde_json::to_vec(&orch_domain::Task {
                id: "tsk_done".into(),
                status: TaskStatus::Done,
                ..make_task()
            })
            .unwrap(),
        ),
        (
            "tasks/tsk_cancelled.yml",
            serde_json::to_vec(&orch_domain::Task {
                id: "tsk_cancelled".into(),
                status: TaskStatus::Cancelled,
                ..make_task()
            })
            .unwrap(),
        ),
        ("agents/agt_test1.yml", serde_json::to_vec(&agent).unwrap()),
    ];
    for (path, bytes) in &documents {
        fs::write(legacy.join(path), bytes).unwrap();
    }

    let project = paths::default_name(&source).unwrap();
    let destination = root.join("data").join(&project);
    let db = destination.join("orch.db");
    let pointer = source.join(".orch-project");
    let caller = Caller {
        project: project.clone(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };

    unfinished(root, &[]);
    assert!(!pointer.exists());
    let pending = all_rows(&db);
    assert_eq!(pending["tasks"].as_array().unwrap().len(), 2);
    let marker = format!("import:{project}");
    assert!(
        pending["daemon_config"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row[0] == marker)
    );
    {
        let storage = SqliteStorage::open(lock(&destination), StorageOptions::default()).unwrap();
        // This is the Task count's refusal, on the marked project only.
        let error = storage.database_status(caller.clone()).await.unwrap_err();
        assert!(matches!(error, StoreError::Backend(_)));
        assert_eq!(error.to_string(), "SQLite storage operation failed");
        let other = Caller {
            project: "other".into(),
            ..caller.clone()
        };
        assert_eq!(storage.database_status(other).await.unwrap().tasks, 0);
        storage.close().await.unwrap();
    }
    assert_eq!(all_rows(&db), pending, "refused status preserves the rows");
    assert!(!pointer.exists());

    let resumed = run(root, &["--resume"], 0);
    assert_eq!(resumed["unfinished"], false, "{resumed}");
    let published = fs::read_to_string(&pointer).unwrap();
    assert_eq!(published.trim(), project);
    let (before, saved) = records_and_saved_dispatch(&destination, &caller).await;
    assert_eq!(saved, Some(false));
    assert!(matches!(&before[0].entity, Entity::Task(task) if task.status == TaskStatus::Done));
    assert!(
        matches!(&before[1].entity, Entity::Task(task) if task.status == TaskStatus::Cancelled)
    );
    assert!(matches!(&before[2].entity, Entity::Agent(agent) if agent.status == AgentStatus::Idle));

    let image = root.join("held-image");
    held_image::place(&image);
    let runtime = tokio::time::timeout(
        Duration::from_secs(30),
        NativeRuntime::build(
            source,
            lock(&destination),
            caller.clone(),
            image,
            EnvSnapshot {
                base: vec![
                    ("HOME".into(), root.as_os_str().into()),
                    ("PATH".into(), root.as_os_str().into()),
                ],
                forced: vec![],
            },
            EngineSeams {
                global_config_path: Some(root.join("global.yml")),
                ..EngineSeams::default()
            },
        ),
    )
    .await
    .expect("joined owner starts within 30 seconds")
    .unwrap();
    let status = tokio::time::timeout(
        Duration::from_secs(30),
        runtime.db_status(caller.clone(), Origin::Local),
    )
    .await;
    let mut stop = runtime.stop();
    tokio::time::timeout(Duration::from_secs(30), stop.wait())
        .await
        .expect("joined owner stops within 30 seconds")
        .as_ref()
        .unwrap();
    assert_eq!(
        status
            .expect("joined status within 30 seconds")
            .unwrap()
            .tasks,
        2
    );

    assert_eq!(
        records_and_saved_dispatch(&destination, &caller).await,
        (before, saved)
    );
    let stopped = all_rows(&db);
    for table in ["runs", "leases", "intents"] {
        assert_eq!(stopped[table], json!([]), "expected no stored {table}");
    }
    for (path, bytes) in &documents {
        assert_eq!(&fs::read(legacy.join(path)).unwrap(), bytes, "{path}");
    }

    let replay = run(root, &["--resume"], 0);
    assert_eq!(replay["unfinished"], false, "{replay}");
    assert_eq!(replay["detail"], "import already complete");
    assert_eq!(
        all_rows(&db),
        stopped,
        "completed replay preserves every row"
    );
    assert_eq!(fs::read_to_string(pointer).unwrap(), published);
    for (path, bytes) in &documents {
        assert_eq!(&fs::read(legacy.join(path)).unwrap(), bytes, "{path}");
    }
}
