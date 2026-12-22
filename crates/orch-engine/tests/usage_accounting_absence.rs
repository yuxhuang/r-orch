//! T20 evidence for ordinary Codex finishes through the inactive native owner.
#![cfg(target_os = "linux")]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use orch_core::adapter::Adapter;
use orch_core::store::{Caller, Entity, Lane, Principal, Storage, StorageExt};
use orch_core::test_support::{make_agent, make_task};
use orch_core::usage::RunUsage;
use orch_domain::{RunStatus, WorkspaceMode};
use orch_engine::container::{EngineSeams, NativeDispatch, NativeRuntime};
use orch_infra::adapters::CodexAdapter;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::process::{EnvSnapshot, SnapshotEnvProcessManager};
use orch_infra::sqlite::{
    ConnectionRole, SqliteStorage, StorageOptions, Synchronous, open_connection,
};

const PROJECT: &str = "usage-accounting";
const AGENT: &str = "agt_usage0001";
const SUCCESS: &str = "tsk_usage0001";
const FAILURE: &str = "tsk_usage0002";
const BOUND: Duration = Duration::from_secs(30);

fn caller() -> Caller {
    Caller {
        project: PROJECT.into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

fn acquire(root: &Path) -> Arc<DataDir> {
    Arc::new(
        DataDir::acquire(
            &root.join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .expect("the previous owner released the same data directory"),
    )
}

async fn seed(storage: &SqliteStorage) {
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            for id in [SUCCESS, FAILURE] {
                let mut task = make_task();
                task.id = id.into();
                task.workspace_mode = Some(WorkspaceMode::Shared);
                task.max_attempts = 1;
                unit.create(Entity::Task(Box::new(task)))?;
            }
            let mut agent = make_agent();
            agent.id = AGENT.into();
            agent.adapter = "codex".into();
            agent.config.model = Some("synthetic-requested-model".into());
            unit.create(Entity::Agent(Box::new(agent)))?;
            Ok(())
        })
        .await
        .unwrap();
}

fn watch_version_writes(data: &DataDir) {
    // Install the observer with the native writer offline. A committed
    // write-and-clear leaves a witness even if every snapshot sees NULL.
    let writer = open_connection(data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    writer
        .execute_batch(
            "CREATE TABLE usage_version_writes (run_id TEXT NOT NULL) STRICT;
             CREATE TRIGGER watch_version_insert AFTER INSERT ON runs
             WHEN NEW.adapter_version IS NOT NULL
             BEGIN INSERT INTO usage_version_writes VALUES (NEW.id); END;
             CREATE TRIGGER watch_version_update AFTER UPDATE ON runs
             WHEN NEW.adapter_version IS NOT NULL
             BEGIN INSERT INTO usage_version_writes VALUES (NEW.id); END;",
        )
        .unwrap();
}

fn version_write_count(data: &DataDir) -> i64 {
    let reader = open_connection(data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
    reader
        .query_row("SELECT count(*) FROM usage_version_writes", [], |row| {
            row.get(0)
        })
        .unwrap()
}

fn check_write_observer(data: &DataDir, run: &str) {
    {
        let writer = open_connection(data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        let tx = writer.unchecked_transaction().unwrap();
        assert_eq!(
            tx.execute(
                "UPDATE runs SET adapter_version = '' WHERE project_id = ?1 AND id = ?2",
                [PROJECT, run],
            )
            .unwrap(),
            1
        );
        tx.execute(
            "UPDATE runs SET adapter_version = NULL WHERE project_id = ?1 AND id = ?2",
            [PROJECT, run],
        )
        .unwrap();
        tx.commit().unwrap();
    }
    assert_eq!(
        version_write_count(data),
        1,
        "the audit sees a committed write-and-clear"
    );
}

fn fixture(root: &Path) -> PathBuf {
    let binary = std::env::current_exe()
        .unwrap()
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("orch");
    let image = root.join("held-image");
    std::fs::copy(binary, &image).expect("build the workspace orch binary for the held launch");
    std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::create_dir(root.join(".orchestry")).unwrap();

    // A private PATH prevents any launch from reaching an installed agent CLI.
    // The fixture logs receipt before branching so an unexpected invocation
    // is visible even when the adapter suppresses its error.
    let codex = root.join("codex");
    std::fs::write(
        &codex,
        r#"#!/bin/sh
printf '%s\n' "${1:-missing}" >> "$HOME/arrivals"
case "${1:-}" in
    --version)
        printf 'codex synthetic-v%s\n' "$GENERATION"
        [ "$GENERATION" = 1 ]
        ;;
    exec)
        /bin/cat >/dev/null
        printf '%s\n' '{"type":"thread.started","thread_id":"synthetic","model":"ignored-start","usage":{"input_tokens":999}}'
        if [ "$GENERATION" = 1 ]; then
            printf '%s\n' '{"type":"item.completed","item":{"id":"item_0","type":"agent_message","text":"synthetic result"}}'
            printf '%s\n' '{"type":"turn.completed","usage":{"input_tokens":11,"output_tokens":7}}'
        else
            printf '%s\n' '{"type":"turn.failed","error":{"message":"synthetic failure"},"model":"synthetic-reported-model","usage":{"input_tokens":0,"cached_input_tokens":3}}'
            exit 1
        fi
        ;;
    *) exit 97 ;;
esac
"#,
    )
    .unwrap();
    std::fs::set_permissions(codex, std::fs::Permissions::from_mode(0o700)).unwrap();
    image
}

fn environment(root: &Path, generation: &str) -> EnvSnapshot {
    EnvSnapshot {
        base: vec![
            ("HOME".into(), root.as_os_str().into()),
            ("PATH".into(), root.as_os_str().into()),
            ("GENERATION".into(), generation.into()),
        ],
        forced: vec![],
    }
}

fn arrivals(root: &Path) -> String {
    std::fs::read_to_string(root.join("arrivals")).unwrap()
}

fn committed_run(data: &DataDir, task: &str, expected: RunStatus) -> String {
    let reader = open_connection(data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
    let rows = reader
        .prepare(
            "SELECT id, status, adapter_version IS NULL FROM runs
             WHERE project_id = ?1 AND task_id_form = 0 AND task_id = ?2",
        )
        .unwrap()
        .query_map([PROJECT, task], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, bool>(2)?,
            ))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let [(run, status, is_null)] = rows.as_slice() else {
        panic!("expected one committed run for {task}, got {rows:?}");
    };
    assert_eq!(status, expected.as_str(), "status of {run}");
    assert!(*is_null, "expected SQL NULL adapter_version for {run}");
    run.clone()
}

async fn run_generation(
    root: &Path,
    image: &Path,
    data: Arc<DataDir>,
    task: &str,
    status: RunStatus,
    generation: &str,
) -> String {
    let environment = environment(root, generation);
    let native = NativeRuntime::build(
        root.into(),
        data.clone(),
        caller(),
        image.into(),
        environment.clone(),
        EngineSeams {
            global_config_path: Some(root.join("global.yml")),
            claude_prompt_directory: Some(root.join("claude-prompts")),
            ..EngineSeams::default()
        },
    )
    .await
    .unwrap();

    // Explicit, independently wired diagnostic. It uses the same fixture as
    // the ordinary held launch and is the positive control for its ledger.
    let diagnostic = CodexAdapter::new(Arc::new(SnapshotEnvProcessManager::new(environment)));
    let result = diagnostic.test().await;
    assert_eq!(result.ok, generation == "1", "{result:?}");
    if result.ok {
        assert_eq!(result.version.as_deref(), Some("codex synthetic-v1"));
    }

    let finished = native
        .dispatch(NativeDispatch {
            task: task.into(),
            agent: AGENT.into(),
            key: format!("synthetic-usage-{generation}"),
            explicit: false,
        })
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(!finished.blocked() && !finished.replayed(), "{finished:?}");
    let run = committed_run(&data, task, status);

    let shutdown = native.shutdown().await;
    assert_eq!(shutdown.restart_remaining, 0, "{shutdown:?}");
    assert!(shutdown.workspace_outstanding.is_empty(), "{shutdown:?}");
    let after_shutdown = diagnostic.test().await;
    assert_eq!(after_shutdown, result);
    drop(native);
    assert_eq!(committed_run(&data, task, status), run);
    assert_eq!(version_write_count(&data), 0, "no committed version writes");
    run
}

#[tokio::test]
async fn native_codex_finishes_keep_sql_null_across_diagnostics_and_physical_reopen() {
    tokio::time::timeout(BOUND, async {
        let root = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap();
        let root = root.path();
        let image = fixture(root);
        let data = acquire(root);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        seed(&storage).await;
        storage.close().await.unwrap();
        drop(storage);
        watch_version_writes(&data);

        let success = run_generation(root, &image, data, SUCCESS, RunStatus::Succeeded, "1").await;
        assert_eq!(arrivals(root), "--version\nexec\n--version\n");

        let data = acquire(root);
        assert_eq!(committed_run(&data, SUCCESS, RunStatus::Succeeded), success);
        let failure = run_generation(root, &image, data, FAILURE, RunStatus::Failed, "2").await;
        assert_eq!(
            arrivals(root),
            "--version\nexec\n--version\n--version\nexec\n--version\n"
        );

        let data = acquire(root);
        assert_eq!(committed_run(&data, SUCCESS, RunStatus::Succeeded), success);
        assert_eq!(committed_run(&data, FAILURE, RunStatus::Failed), failure);
        assert_eq!(version_write_count(&data), 0);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let view = storage.read(caller()).await.unwrap();
        assert_eq!(
            view.read_run_usage(&success).await.unwrap(),
            Some(RunUsage {
                model: Some("synthetic-requested-model".into()),
                tokens_input: Some(11),
                tokens_output: Some(7),
                ..RunUsage::default()
            })
        );
        assert_eq!(
            view.read_run_usage(&failure).await.unwrap(),
            Some(RunUsage {
                model: Some("synthetic-reported-model".into()),
                tokens_input: Some(0),
                tokens_cache_read: Some(3),
                ..RunUsage::default()
            })
        );
        drop(view);
        storage.close().await.unwrap();
        drop(storage);
        check_write_observer(&data, &success);
        assert_eq!(committed_run(&data, SUCCESS, RunStatus::Succeeded), success);
    })
    .await
    .expect("native launch, finish and shutdown must complete");
}
