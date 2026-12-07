//! Candidate regressions: the report preview is never a load manifest.
use super::*;
use orch_core::store::{Entity, EntityKind};
use std::fs;

async fn load(
    prepared: Arc<PreparedImport>,
    index: usize,
) -> Result<super::super::ImportRow, PreflightError> {
    tokio::task::spawn_blocking(move || prepared.load_row(index))
        .await
        .unwrap()
}

#[tokio::test]
async fn complete_order_and_exact_names_survive_the_report_cutoff() {
    let root = tempfile::tempdir().unwrap();
    let context = root.path().join(".orchestry/context");
    fs::create_dir_all(&context).unwrap();
    let mut ids: Vec<_> = (0..1002).map(|i| format!("key{i:04}")).collect();
    ids.push("x".repeat(240));
    for id in &ids {
        fs::write(context.join(format!("{id}.json")), serde_json::json!({
            "key": id, "value": "file value", "created_at": "2025-01-01T00:00:00.000Z", "updated_at": "2025-01-01T00:00:00.000Z"
        }).to_string()).unwrap();
    }
    ids.reverse();
    fs::write(
        context.join("_index.json"),
        serde_json::to_vec(
            &ids.iter()
                .map(|id| serde_json::json!({"key": id}))
                .collect::<Vec<_>>(),
        )
        .unwrap(),
    )
    .unwrap();
    let prepared = Arc::new(
        prepare(
            root.path().to_owned(),
            Options::default(),
            Arc::new(SystemProbe),
        )
        .await
        .unwrap(),
    );
    assert!(!prepared.report.refused());
    assert_eq!(prepared.report.order.listed.len(), REPORT_LIMIT);
    assert_eq!(prepared.report.order.more, 3);
    let inventory = prepared.inventory();
    let selected = prepared
        .inventory_with_budget(&super::super::memory::Budget::new(Default::default()))
        .unwrap();
    assert_eq!(
        selected.iter().collect::<Vec<_>>(),
        inventory.iter().collect::<Vec<_>>()
    );
    for (index, id) in ids.iter().enumerate() {
        assert_eq!(
            inventory[&(EntityKind::Context, id.clone())].1,
            Some(index as u64 + 1)
        );
        let row = load(prepared.clone(), index).await.unwrap();
        assert_eq!(row.entity.id(), id);
        assert!(matches!(row.entity, Entity::Context(ref value) if value.value == "file value"));
    }
}

#[tokio::test]
async fn known_settings_preserve_types_and_extensions_cannot_smuggle_policy() {
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join(".orchestry")).unwrap();
    let path = root.path().join(".orchestry/config.yml");
    fs::write(&path, "project: {name: synthetic}\nscheduling: {max_concurrent_agents: 2}\npreapproval: true\nrun_cap: 99\nprompt: {template: custom, extension: ignored}\n").unwrap();
    let prepared = Arc::new(
        prepare(
            root.path().to_owned(),
            Options::default(),
            Arc::new(SystemProbe),
        )
        .await
        .unwrap(),
    );
    assert!(!prepared.report.refused());
    let mut settings = std::collections::BTreeMap::new();
    for index in 0..prepared.row_count() {
        let Entity::Config(row) = load(prepared.clone(), index).await.unwrap().entity else {
            panic!("config row");
        };
        settings.insert(
            row.key,
            serde_json::from_str::<serde_json::Value>(&row.value).unwrap(),
        );
    }
    assert_eq!(settings["run_cap"], 2);
    assert_eq!(settings["project.name"], "synthetic");
    assert_eq!(settings["defaults.agent.max_turns"], 50);
    assert_eq!(settings["prompt.template"], "custom");
    assert!(!settings.contains_key("preapproval"));
    assert!(!settings.contains_key("scheduling.max_concurrent_agents"));
    assert!(!settings.contains_key("prompt.extension"));
    assert_eq!(
        settings["legacy.config"],
        serde_json::json!({"preapproval":true,"run_cap":99,"prompt":{"extension":"ignored"}})
    );
    fs::write(path, "{}\n").unwrap();
    assert!(load(prepared, 0).await.is_err());
}

#[tokio::test]
async fn a_missing_config_cannot_become_present_after_preflight() {
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join(".orchestry")).unwrap();
    let prepared = Arc::new(
        prepare(
            root.path().to_owned(),
            Options::default(),
            Arc::new(SystemProbe),
        )
        .await
        .unwrap(),
    );
    let settings = prepared.inventory();
    assert!(settings.contains_key(&(EntityKind::Config, "run_cap".into())));
    fs::write(root.path().join(".orchestry/config.yml"), "{}\n").unwrap();
    assert!(load(prepared, 0).await.is_err());
}

#[tokio::test]
async fn native_load_refuses_same_length_changes_after_prepare() {
    let root = tempfile::tempdir().unwrap();
    let tasks = root.path().join(".orchestry/tasks");
    fs::create_dir_all(&tasks).unwrap();
    let path = tasks.join("retained.yml");
    let original = "id: retained\ntitle: original\ndescription: source file\nstatus: todo\npriority: 1\ncreated_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\nattempts: 0\nmax_attempts: 3\n";
    fs::write(&path, original).unwrap();
    let prepared = Arc::new(
        prepare(
            root.path().to_owned(),
            Options::default(),
            Arc::new(SystemProbe),
        )
        .await
        .unwrap(),
    );
    assert!(!prepared.report.refused());
    let row = load(prepared.clone(), 0).await.unwrap();
    assert!(matches!(row.entity, Entity::Task(ref task) if task.title == "original"));
    let changed = original.replace("original", "modified");
    assert_eq!(changed.len(), original.len());
    fs::write(&path, changed).unwrap();
    assert!(
        matches!(load(prepared, 0).await, Err(PreflightError::Source(detail)) if detail == "entity changed since preflight")
    );
}

#[tokio::test]
async fn missing_indexed_file_and_unlisted_files_resume_with_dense_ranks() {
    use crate::data_dir::{DataDir, Holder, LockKind};
    use crate::import::ImportBatch;
    use crate::sqlite::{SqliteStorage, StorageOptions, WriteOutcome};
    use orch_core::store::{
        Caller, Filter, PageRequest, Principal, Record, Revision, Sort, Storage,
    };

    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    let tasks = source.join(".orchestry/tasks");
    fs::create_dir_all(&tasks).unwrap();
    for id in ["zulu", "alpha", "unlisted_z", "unlisted_a"] {
        fs::write(tasks.join(format!("{id}.yml")), format!("id: {id}\ntitle: synthetic\ndescription: source file\nstatus: todo\npriority: 1\ncreated_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\nattempts: 0\nmax_attempts: 3\n")).unwrap();
    }
    fs::write(
        tasks.join("_index.json"),
        r#"[{"id":"zulu"},{"id":"missing"},{"id":"alpha"}]"#,
    )
    .unwrap();
    let prepared = Arc::new(
        prepare(source.clone(), Options::default(), Arc::new(SystemProbe))
            .await
            .unwrap(),
    );
    assert!(!prepared.report.refused());
    let caller = Caller {
        project: "synthetic".into(),
        principal: Principal::Owner {
            identity: "local_owner".into(),
        },
    };
    let data = Arc::new(
        DataDir::acquire(
            &root.path().join("destination"),
            &Holder {
                kind: LockKind::Import,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "orch import".into(),
            },
        )
        .unwrap(),
    );
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
    let ids = ["zulu", "alpha", "unlisted_a", "unlisted_z"];
    for (index, id) in ids.iter().enumerate() {
        let row = load(prepared.clone(), index).await.unwrap();
        assert_eq!(row.entity.id(), *id);
        let attempt = storage
            .import_batch(
                caller.clone(),
                ImportBatch {
                    source: source.to_string_lossy().into_owned(),
                    rows: vec![row],
                },
            )
            .await
            .unwrap();
        assert_eq!(attempt.outcome, WriteOutcome::Committed);
        attempt.result.unwrap();
    }
    drop(prepared);
    let resumed = Arc::new(
        prepare(source.clone(), Options::default(), Arc::new(SystemProbe))
            .await
            .unwrap(),
    );
    assert!(!resumed.report.refused());
    let inventory = resumed.inventory();
    assert!(!inventory.contains_key(&(EntityKind::Task, "missing".into())));
    // Use the actual preflight inventory, so raw index gaps cannot pass resume.
    let checked = storage
        .check_import_source(
            caller.clone(),
            source.to_string_lossy().into_owned(),
            inventory.clone(),
        )
        .await
        .unwrap();
    assert_eq!(checked.outcome, WriteOutcome::Committed);
    checked.result.unwrap();
    let filter = Filter::Tasks {
        status: None,
        goal: None,
    };
    let page = PageRequest {
        limit: 10,
        cursor: None,
        sort: Sort::Default,
        with_count: true,
    };
    let view = storage.read(caller.clone()).await.unwrap();
    let mut before = Vec::new();
    for (index, id) in ids.iter().enumerate() {
        assert_eq!(
            inventory[&(EntityKind::Task, (*id).into())].1,
            Some(index as u64 + 1)
        );
        assert!(view.get(EntityKind::Task, id).await.is_err());
        // Strict importer hydration compares the complete payload privately;
        // check_import_source above independently checks each retained position.
        let row = load(resumed.clone(), index).await.unwrap();
        let checked = storage
            .validate_import_batch(
                caller.clone(),
                ImportBatch {
                    source: source.to_string_lossy().into_owned(),
                    rows: vec![row.clone()],
                },
            )
            .await
            .unwrap();
        assert_eq!(checked.outcome, WriteOutcome::Committed);
        checked.result.unwrap();
        before.push(Record {
            entity: row.entity,
            revision: Revision::ONE,
            position: index as u64 + 1,
        });
    }
    assert!(view.get(EntityKind::Task, "missing").await.is_err());
    assert!(view.list(&filter, &page).await.is_err());
    drop(view);
    for index in 0..ids.len() {
        let row = load(resumed.clone(), index).await.unwrap();
        let attempt = storage
            .import_batch(
                caller.clone(),
                ImportBatch {
                    source: source.to_string_lossy().into_owned(),
                    rows: vec![row],
                },
            )
            .await
            .unwrap();
        assert_eq!(attempt.outcome, WriteOutcome::Committed);
        attempt.result.unwrap();
    }
    // Simulate only the completion marker transition in this synthetic fixture;
    // this is not importer-completion or pointer-publication acceptance.
    let view = storage.read(caller.clone()).await.unwrap();
    assert!(view.get(EntityKind::Task, "zulu").await.is_err());
    let conn = rusqlite::Connection::open(data.database_path()).unwrap();
    for (index, id) in ids.iter().enumerate() {
        let bootstrap: (i64, i64, String) = conn.query_row(
            "SELECT revision,position,created_by_kind FROM tasks WHERE project_id='synthetic' AND id=?1", [id],
            |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
        ).unwrap();
        assert_eq!(bootstrap, (1, index as i64 + 1, "owner".into()));
    }
    assert_eq!(
        conn.execute("DELETE FROM daemon_config WHERE key='import:synthetic'", [])
            .unwrap(),
        1
    );
    drop(conn);
    // The established snapshot must continue to refuse both ordinary paths.
    assert!(view.get(EntityKind::Task, "zulu").await.is_err());
    assert!(view.list(&filter, &page).await.is_err());
    drop(view);
    let view = storage.read(caller).await.unwrap();
    for (id, expected) in ids.iter().zip(before) {
        assert_eq!(
            view.get(EntityKind::Task, id).await.unwrap().unwrap(),
            expected
        );
    }
    assert!(
        view.get(EntityKind::Task, "missing")
            .await
            .unwrap()
            .is_none()
    );
    let selected = view.list(&filter, &page).await.unwrap();
    assert_eq!(selected.items.len(), ids.len());
    assert_eq!(selected.total, Some(ids.len() as u64));
    drop(view);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn teams_retain_every_filename_rank_and_recheck_hash_and_cancellation() {
    let root = tempfile::tempdir().unwrap();
    let teams = root.path().join(".orchestry/teams");
    fs::create_dir_all(&teams).unwrap();
    let mut ids: Vec<_> = (0..1002).rev().map(|i| format!("t{i:04}")).collect();
    ids.extend(["a".into(), "a-b".into()]);
    for id in &ids {
        fs::write(teams.join(format!("{id}.yml")), format!("id: {id}\nname: original\nstatus: active\nmembers: []\ntask_pool: []\nlead_agent_id: absent\ncreated_at: opaque\nupdated_at: opaque\nconfig: {{auto_claim: false}}\n")).unwrap();
    }
    ids.sort_by_key(|id| format!("{id}.yml"));
    let options = Options::default();
    let cancel = options.cancel.clone();
    let prepared = Arc::new(
        prepare(root.path().to_owned(), options, Arc::new(SystemProbe))
            .await
            .unwrap(),
    );
    assert!(!prepared.report.refused());
    let inventory = prepared.inventory();
    for (index, id) in ids.iter().enumerate() {
        assert_eq!(
            inventory.get(&(EntityKind::Team, id.clone())).map(|v| v.1),
            Some(Some(index as u64 + 1))
        );
        let row = load(prepared.clone(), index).await.unwrap();
        assert_eq!(row.entity.id(), id);
        assert!(matches!(row.entity, Entity::Team(ref t) if t.name == "original"));
    }
    let path = teams.join(format!("{}.yml", ids[0]));
    let original = fs::read_to_string(&path).unwrap();
    fs::write(&path, original.replace("original", "modified")).unwrap();
    assert!(
        matches!(load(prepared.clone(), 0).await, Err(PreflightError::Source(s)) if s == "entity changed since preflight")
    );
    cancel.store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(matches!(
        load(prepared, 1).await,
        Err(PreflightError::Cancelled)
    ));
}

#[tokio::test]
async fn run_inventory_reloads_legacy_identity_only_after_original_hash_check() {
    use sha2::{Digest, Sha256};
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join(".orchestry/runs");
    fs::create_dir_all(&dir).unwrap();
    for identity in [
        serde_json::json!(123),
        serde_json::json!("linux:boot:123"),
        serde_json::json!({"pid":123}),
    ] {
        let value = serde_json::json!({"id":"run_a","task_id":"missing","agent_id":"missing", "attempt":0,
            "status":"succeeded","started_at":"opaque","workspace_path":"/never/open","prompt":"exact é", "pid":123,
            "process_start":identity,"tokens":{"input":0,"output":0,"reasoning":0,"total":18446744073709551615u64,"cache_read":0,"cache_write":0}});
        let bytes = serde_json::to_vec(&value).unwrap();
        fs::write(dir.join("run_a.json"), &bytes).unwrap();
        let prepared = Arc::new(
            prepare(
                root.path().into(),
                Options::default(),
                Arc::new(SystemProbe),
            )
            .await
            .unwrap(),
        );
        assert!(!prepared.report.refused());
        assert!(
            prepared
                .inventory()
                .contains_key(&(EntityKind::Run, "run_a".into())),
            "Run must be in retained inventory"
        );
        let row = load(prepared.clone(), 0).await.unwrap();
        assert_eq!(row.source_sha256, format!("{:x}", Sha256::digest(&bytes)));
        let Entity::Run(run) = row.entity else {
            panic!("Run row")
        };
        assert_eq!(run.process_start, None);
        assert_eq!(run.tokens.unwrap().total, u64::MAX);
        let mut changed = value;
        changed["process_start"] = serde_json::json!(false);
        fs::write(
            dir.join("run_a.json"),
            serde_json::to_vec(&changed).unwrap(),
        )
        .unwrap();
        assert!(
            load(prepared, 0).await.is_err(),
            "ignored fields still participate in source hash"
        );
    }
}

#[tokio::test]
async fn task_load_refuses_byte_identical_file_or_directory_replacement() {
    for replace_directory in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let tasks = root.path().join(".orchestry/tasks");
        fs::create_dir_all(&tasks).unwrap();
        let path = tasks.join("retained.yml");
        let bytes = "id: retained\ntitle: synthetic\ndescription: source file\nstatus: todo\npriority: 1\ncreated_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\nattempts: 0\nmax_attempts: 3\n";
        fs::write(&path, bytes).unwrap();
        let prepared = Arc::new(
            prepare(
                root.path().to_owned(),
                Options::default(),
                Arc::new(SystemProbe),
            )
            .await
            .unwrap(),
        );
        assert!(!prepared.report.refused(), "{:?}", prepared.report);
        assert!(load(prepared.clone(), 0).await.is_ok());
        if replace_directory {
            fs::rename(&tasks, root.path().join("old-tasks")).unwrap();
            fs::create_dir(&tasks).unwrap();
            fs::write(&path, bytes).unwrap();
        } else {
            // Keep the old inode alive: a new inode cannot be immediately reused.
            fs::rename(&path, tasks.join("old.yml")).unwrap();
            fs::write(&path, bytes).unwrap();
        }
        assert!(
            matches!(load(prepared, 0).await, Err(PreflightError::Source(_))),
            "byte-identical replacement must not adopt new source identity"
        );
    }
}

async fn staged_task_source(
    labels: usize,
    external: bool,
) -> (
    tempfile::TempDir,
    std::path::PathBuf,
    Arc<PreparedImport>,
    super::super::ImportRow,
) {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    let tasks = source.join(".orchestry/tasks");
    fs::create_dir_all(&tasks).unwrap();
    let mut task = orch_core::test_support::make_task();
    task.id = "staged".into();
    task.created_at = "2025-01-01T00:00:00.000Z".into();
    task.updated_at = task.created_at.clone();
    task.labels = (0..labels).map(|i| format!("label{i:05}")).collect();
    if external {
        task.description = "external detail é".repeat(8000);
        task.labels.push("x".repeat(70_000));
        task.labels.push("label00000".into());
        task.depends_on = vec![
            "dep_b".into(),
            "dep_a".into(),
            "dep_a".into(),
            "d".repeat(70_000),
        ];
        task.scope = Some(vec![
            "z/**".into(),
            "a/**".into(),
            "a/**".into(),
            "s".repeat(70_000),
        ]);
    }
    fs::write(
        tasks.join("staged.yml"),
        serde_yaml_ng::to_string(&task).unwrap(),
    )
    .unwrap();
    let prepared = Arc::new(
        prepare(source.clone(), Options::default(), Arc::new(SystemProbe))
            .await
            .unwrap(),
    );
    assert!(!prepared.report.refused(), "{:?}", prepared.report);
    let row = load(prepared.clone(), 0).await.unwrap();
    (root, source, prepared, row)
}

fn staging_data() -> (tempfile::TempDir, crate::data_dir::DataDir) {
    use crate::data_dir::{DataDir, Holder, LockKind};
    let root = tempfile::tempdir().unwrap();
    let data = DataDir::acquire(
        &root.path().join("data"),
        &Holder {
            kind: LockKind::Import,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "orch import".into(),
        },
    )
    .unwrap();
    (root, data)
}

fn staging_storage(
    data: Arc<crate::data_dir::DataDir>,
    changes: Arc<std::sync::atomic::AtomicU64>,
) -> crate::sqlite::SqliteStorage {
    let mut options = crate::sqlite::StorageOptions::default();
    // The commit probe observes SQLite's actual count, including WITHOUT
    // ROWID refs and duplicate registration updates, without extra SQL writes.
    let mut previous = 0;
    options.writer_commit_probe = Some(Box::new(move |tx| {
        let total = tx.total_changes();
        changes.store(total - previous, std::sync::atomic::Ordering::SeqCst);
        previous = total;
        None
    }));
    crate::sqlite::SqliteStorage::open(data, options).unwrap()
}
fn staging_caller() -> orch_core::store::Caller {
    orch_core::store::Caller {
        project: "synthetic".into(),
        principal: orch_core::store::Principal::Owner {
            identity: "local_owner".into(),
        },
    }
}
fn staging_sql(data: &crate::data_dir::DataDir) -> rusqlite::Connection {
    rusqlite::Connection::open(data.database_path()).unwrap()
}

#[tokio::test]
async fn task_stages_bound_real_mutations_reopen_seal_and_replay_without_writes() {
    use crate::sqlite::WriteOutcome;
    use orch_core::store::{Revision, Storage};
    use std::sync::atomic::{AtomicU64, Ordering};
    for (labels, external) in [
        (995, false),
        (996, false),
        (997, false),
        (1001, false),
        (1994, false),
        (1995, false),
        (1996, false),
        (1001, true),
    ] {
        let (_root, source, prepared, row) = staged_task_source(labels, external).await;
        let (_dest, data) = staging_data();
        let data = Arc::new(data);
        let changes = Arc::new(AtomicU64::new(0));
        let mut storage = staging_storage(data.clone(), changes.clone());
        let mut budgets = Vec::new();
        loop {
            changes.store(0, Ordering::SeqCst);
            let (attempt, sealed) = storage
                .stage_import_task(
                    staging_caller(),
                    source.to_string_lossy().into_owned(),
                    load(prepared.clone(), 0).await.unwrap(),
                    false,
                )
                .await
                .unwrap();
            assert_eq!(attempt.outcome, WriteOutcome::Committed);
            attempt.result.unwrap();
            let mutations = changes.load(Ordering::SeqCst);
            assert!(mutations <= 1000, "{mutations}");
            budgets.push(mutations);
            let conn = staging_sql(&data);
            let manifests: i64 = conn
                .query_row(
                    "SELECT count(*) FROM import_manifest WHERE entity='task'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(manifests, i64::from(sealed));
            let value: String = conn
                .query_row(
                    "SELECT value FROM daemon_config WHERE key='import:synthetic'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            let cursor: serde_json::Value = serde_json::from_str(&value).unwrap();
            if !sealed {
                assert_eq!(cursor["task"]["phase"], "projections");
                assert_eq!(cursor["task"]["position"], 1);
                assert_eq!(cursor["task"]["sha256"], row.source_sha256);
            } else {
                assert!(cursor.get("task").is_none());
            }
            drop(conn);
            let view = storage.read(staging_caller()).await.unwrap();
            assert!(view.get(EntityKind::Task, "staged").await.is_err());
            drop(view);
            storage.close().await.unwrap();
            // Reopen across every committed prefix and seal.
            storage = staging_storage(data.clone(), changes.clone());
            if sealed {
                break;
            }
        }
        if labels == 995 {
            assert_eq!(budgets, vec![1000]);
        }
        if labels >= 996 {
            assert!(budgets.iter().sum::<u64>() > 1000);
        }
        changes.store(0, Ordering::SeqCst);
        let (attempt, sealed) = storage
            .stage_import_task(
                staging_caller(),
                source.to_string_lossy().into_owned(),
                row.clone(),
                false,
            )
            .await
            .unwrap();
        attempt.result.unwrap();
        assert!(sealed);
        assert_eq!(
            changes.load(Ordering::SeqCst),
            0,
            "completed replay must not touch progress or registrations"
        );
        let conn = staging_sql(&data);
        let count: i64 = conn
            .query_row("SELECT count(*) FROM task_labels", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            count, labels as i64,
            "long labels are represented in native references, not truncated memberships"
        );
        let bootstrap: (i64,i64,String,i64) = conn.query_row("SELECT revision,position,created_by_kind,(SELECT value FROM counters WHERE name='position:task') FROM tasks",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).unwrap();
        assert_eq!(bootstrap, (1, 1, "owner".into(), 1));
        conn.execute("DELETE FROM daemon_config WHERE key='import:synthetic'", [])
            .unwrap();
        drop(conn);
        storage.close().await.unwrap();
        storage = staging_storage(data.clone(), changes.clone());
        let view = storage.read(staging_caller()).await.unwrap();
        let retained = view.get(EntityKind::Task, "staged").await.unwrap().unwrap();
        assert_eq!(retained.entity, row.entity);
        assert_eq!(retained.revision, Revision::ONE);
        assert_eq!(retained.position, 1);
        drop(view);
        storage.close().await.unwrap();
        eprintln!(
            "Task staging labels={labels} external={external}: physical committed transactions={budgets:?}"
        );
    }
}

#[tokio::test]
async fn task_stage_refuses_source_cursor_prefix_and_absent_suffix_drift_without_writes() {
    use std::sync::atomic::{AtomicU64, Ordering};
    for drift in [
        "DELETE FROM task_labels WHERE label='label00001'",
        "INSERT INTO task_labels VALUES('synthetic','staged','absent-suffix')",
        "INSERT INTO task_labels VALUES('synthetic','staged','label01000')",
        "UPDATE tasks SET revision=2",
        "UPDATE tasks SET created_by_kind='daemon'",
        "UPDATE tasks SET landing_attempts=1",
        "UPDATE counters SET value=2 WHERE name='position:task'",
        "UPDATE task_details SET detail_sha256=printf('%064d',0)",
        "UPDATE daemon_config SET value=json_set(value,'$.task.next',1)",
        "UPDATE daemon_config SET value=json_set(value,'$.task.encoding','changed')",
        "UPDATE daemon_config SET value=json_set(value,'$.task.position',2)",
        "UPDATE daemon_config SET value=json_set(value,'$.task.source.bytes',1)",
        "UPDATE daemon_config SET value=json_remove(value,'$.task')",
        "UPDATE daemon_config SET value=json_object('source',json_extract(value,'$.source'),'status','unfinished')",
    ] {
        let (_root, source, prepared, row) = staged_task_source(1001, false).await;
        let (_dest, data) = staging_data();
        let data = Arc::new(data);
        let changes = Arc::new(AtomicU64::new(0));
        let storage = staging_storage(data.clone(), changes.clone());
        let (attempt, sealed) = storage
            .stage_import_task(
                staging_caller(),
                source.to_string_lossy().into_owned(),
                row,
                false,
            )
            .await
            .unwrap();
        attempt.result.unwrap();
        assert!(!sealed);
        storage.close().await.unwrap();
        let conn = staging_sql(&data);
        let drift_sql = if drift.starts_with("UPDATE daemon_config ") {
            format!("{drift} WHERE key='import:synthetic'")
        } else {
            drift.to_owned()
        };
        conn.execute_batch(&drift_sql).unwrap();
        drop(conn);
        let storage = staging_storage(data, changes.clone());
        changes.store(0, Ordering::SeqCst);
        let (attempt, _) = storage
            .stage_import_task(
                staging_caller(),
                source.to_string_lossy().into_owned(),
                load(prepared, 0).await.unwrap(),
                false,
            )
            .await
            .unwrap();
        assert!(attempt.result.is_err(), "drift accepted: {drift}");
        assert_eq!(
            changes.load(Ordering::SeqCst),
            0,
            "drift was detected after writes: {drift}"
        );
        storage.close().await.unwrap();
    }
}

#[tokio::test]
async fn task_stage_and_seal_commit_faults_leave_reopenable_prefixes() {
    use crate::sqlite::{SqliteStorage, StorageOptions, WriteOutcome};
    use std::sync::atomic::AtomicU64;
    let (_root, source, prepared, row) = staged_task_source(1001, true).await;
    let (_dest, data) = staging_data();
    let data = Arc::new(data);
    let changes = Arc::new(AtomicU64::new(0));
    for before_seal in [false, true] {
        let options = StorageOptions {
            writer_commit_probe: Some(Box::new(|_| Some(Err(rusqlite::Error::InvalidQuery)))),
            ..StorageOptions::default()
        };
        let storage = SqliteStorage::open(data.clone(), options).unwrap();
        let (attempt, _) = storage
            .stage_import_task(
                staging_caller(),
                source.to_string_lossy().into_owned(),
                row.clone(),
                false,
            )
            .await
            .unwrap();
        assert!(attempt.result.is_err());
        assert_eq!(attempt.outcome, WriteOutcome::RolledBack);
        storage.close().await.unwrap();
        let conn = staging_sql(&data);
        let manifest: i64 = conn
            .query_row("SELECT count(*) FROM import_manifest", [], |r| r.get(0))
            .unwrap();
        assert_eq!(manifest, 0);
        let parents: i64 = conn
            .query_row("SELECT count(*) FROM tasks", [], |r| r.get(0))
            .unwrap();
        assert_eq!(parents, i64::from(before_seal));
        drop(conn);
        let storage = staging_storage(data.clone(), changes.clone());
        let (attempt, sealed) = storage
            .stage_import_task(
                staging_caller(),
                source.to_string_lossy().into_owned(),
                load(prepared.clone(), 0).await.unwrap(),
                false,
            )
            .await
            .unwrap();
        attempt.result.unwrap();
        assert_eq!(sealed, before_seal);
        storage.close().await.unwrap();
    }
    let conn = staging_sql(&data);
    assert_eq!(
        conn.query_row("SELECT count(*) FROM import_manifest", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn task_resume_rejects_replaced_or_changed_source_and_damaged_reference_bytes() {
    use std::sync::atomic::{AtomicU64, Ordering};
    for change in [
        "replacement",
        "size",
        "hash",
        "order",
        "directory",
        "blob",
        "registration",
        "reference",
    ] {
        let (_root, source, prepared, row) = staged_task_source(1001, true).await;
        let (_dest, data) = staging_data();
        let data = Arc::new(data);
        let changes = Arc::new(AtomicU64::new(0));
        let storage = staging_storage(data.clone(), changes.clone());
        let (attempt, sealed) = storage
            .stage_import_task(
                staging_caller(),
                source.to_string_lossy().into_owned(),
                row,
                false,
            )
            .await
            .unwrap();
        attempt.result.unwrap();
        assert!(!sealed);
        storage.close().await.unwrap();
        drop(prepared);
        let task = source.join(".orchestry/tasks/staged.yml");
        let original = fs::read(&task).unwrap();
        match change {
            "replacement" => {
                fs::rename(&task, source.join("old-source.yml")).unwrap();
                fs::write(&task, original).unwrap();
            }
            "size" => {
                let mut changed = original;
                changed.push(b'\n');
                fs::write(&task, changed).unwrap();
            }
            "hash" => {
                let changed = String::from_utf8(original)
                    .unwrap()
                    .replace("Test task", "Next task");
                fs::write(&task, changed).unwrap();
            }
            "order" => {
                let changed = String::from_utf8(original)
                    .unwrap()
                    .replace("id: staged", "id: earlier");
                fs::write(source.join(".orchestry/tasks/earlier.yml"), changed).unwrap();
            }
            "directory" => {
                let dir = source.join(".orchestry/tasks");
                fs::rename(&dir, source.join("old-tasks")).unwrap();
                fs::create_dir(&dir).unwrap();
                fs::write(&task, original).unwrap();
            }
            "blob" => {
                let conn = staging_sql(&data);
                let hash: String = conn
                    .query_row("SELECT sha256 FROM task_blob_refs LIMIT 1", [], |r| {
                        r.get(0)
                    })
                    .unwrap();
                assert!(
                    crate::blob::DiskBlobStore::open(data.root())
                        .unwrap()
                        .remove(&hash.parse().unwrap())
                        .unwrap()
                );
            }
            "registration" => {
                staging_sql(&data).execute("DELETE FROM blobs", []).unwrap();
            }
            "reference" => {
                staging_sql(&data)
                    .execute(
                        "DELETE FROM task_blob_refs WHERE locator='/description'",
                        [],
                    )
                    .unwrap();
            }
            _ => unreachable!(),
        }
        let prepared = Arc::new(
            prepare(source.clone(), Options::default(), Arc::new(SystemProbe))
                .await
                .unwrap(),
        );
        assert!(
            !prepared.report.refused(),
            "{change}: {:?}",
            prepared.report
        );
        let index = usize::from(change == "order");
        let storage = staging_storage(data, changes.clone());
        changes.store(0, Ordering::SeqCst);
        let (attempt, _) = storage
            .stage_import_task(
                staging_caller(),
                source.to_string_lossy().into_owned(),
                load(prepared, index).await.unwrap(),
                false,
            )
            .await
            .unwrap();
        assert!(
            attempt.result.is_err(),
            "source/reference change accepted: {change}"
        );
        assert_eq!(changes.load(Ordering::SeqCst), 0, "{change}");
        storage.close().await.unwrap();
    }
}

#[tokio::test]
async fn sealed_tasks_verify_canonical_rows_and_bootstrap_before_zero_write_replay() {
    use std::sync::atomic::{AtomicU64, Ordering};
    for drift in [
        "UPDATE tasks SET created_by_kind='daemon'",
        "UPDATE tasks SET landing_attempts=1",
        "UPDATE tasks SET revision=2",
        "UPDATE tasks SET landing_state='pending',accepted_run_id='forged'",
        "DELETE FROM task_labels WHERE label='label00001'",
        "INSERT INTO task_labels VALUES('synthetic','staged','extra')",
        "UPDATE counters SET value=2 WHERE name='position:task'",
    ] {
        let (_root, source, _prepared, row) = staged_task_source(995, false).await;
        let (_dest, data) = staging_data();
        let data = Arc::new(data);
        let changes = Arc::new(AtomicU64::new(0));
        let storage = staging_storage(data.clone(), changes.clone());
        let (attempt, sealed) = storage
            .stage_import_task(
                staging_caller(),
                source.to_string_lossy().into_owned(),
                row.clone(),
                false,
            )
            .await
            .unwrap();
        attempt.result.unwrap();
        assert!(sealed);
        storage.close().await.unwrap();
        staging_sql(&data).execute_batch(drift).unwrap();
        let storage = staging_storage(data, changes.clone());
        changes.store(0, Ordering::SeqCst);
        let (attempt, _) = storage
            .stage_import_task(
                staging_caller(),
                source.to_string_lossy().into_owned(),
                row,
                false,
            )
            .await
            .unwrap();
        assert!(attempt.result.is_err(), "sealed drift accepted: {drift}");
        assert_eq!(changes.load(Ordering::SeqCst), 0);
        storage.close().await.unwrap();
    }
}

#[tokio::test]
async fn staged_source_prefix_allows_appends_and_keeps_completed_task_positions() {
    let (_root, source, prepared, row) = staged_task_source(1001, false).await;
    let Entity::Task(mut second) = row.entity.clone() else {
        unreachable!()
    };
    second.id = "successor".into();
    second.labels.clear();
    second.status = orch_domain::TaskStatus::Done;
    fs::write(
        source.join(".orchestry/tasks/successor.yml"),
        serde_yaml_ng::to_string(&second).unwrap(),
    )
    .unwrap();
    drop(prepared);
    let prepared = Arc::new(
        prepare(source.clone(), Options::default(), Arc::new(SystemProbe))
            .await
            .unwrap(),
    );
    assert!(!prepared.report.refused());
    let (_dest, data) = staging_data();
    let data = Arc::new(data);
    let changes = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let storage = staging_storage(data.clone(), changes.clone());
    for index in 0..2 {
        loop {
            let (attempt, sealed) = storage
                .stage_import_task(
                    staging_caller(),
                    source.to_string_lossy().into_owned(),
                    load(prepared.clone(), index).await.unwrap(),
                    false,
                )
                .await
                .unwrap();
            attempt.result.unwrap();
            if sealed {
                break;
            }
            assert_eq!(index, 0);
            changes.store(0, std::sync::atomic::Ordering::SeqCst);
            let (blocked, _) = storage
                .stage_import_task(
                    staging_caller(),
                    source.to_string_lossy().into_owned(),
                    load(prepared.clone(), 1).await.unwrap(),
                    false,
                )
                .await
                .unwrap();
            assert!(
                blocked.result.is_err(),
                "a second Task cannot replace the active cursor"
            );
            assert_eq!(changes.load(std::sync::atomic::Ordering::SeqCst), 0);
        }
    }
    drop(prepared);
    second.id = "third".into();
    fs::write(
        source.join(".orchestry/tasks/third.yml"),
        serde_yaml_ng::to_string(&second).unwrap(),
    )
    .unwrap();
    let prepared = Arc::new(
        prepare(source.clone(), Options::default(), Arc::new(SystemProbe))
            .await
            .unwrap(),
    );
    assert!(!prepared.report.refused());
    for index in 0..2 {
        let (attempt, sealed) = storage
            .stage_import_task(
                staging_caller(),
                source.to_string_lossy().into_owned(),
                load(prepared.clone(), index).await.unwrap(),
                true,
            )
            .await
            .unwrap();
        attempt.result.unwrap();
        assert!(sealed);
    }
    let (attempt, sealed) = storage
        .stage_import_task(
            staging_caller(),
            source.to_string_lossy().into_owned(),
            load(prepared, 2).await.unwrap(),
            false,
        )
        .await
        .unwrap();
    attempt.result.unwrap();
    assert!(sealed);
    let conn = staging_sql(&data);
    let positions = conn
        .prepare("SELECT id,position,revision,landing_state FROM tasks ORDER BY position")
        .unwrap()
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, Option<String>>(3)?,
            ))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        positions,
        vec![
            ("staged".into(), 1, 1, None),
            ("successor".into(), 2, 1, Some("skipped".into())),
            ("third".into(), 3, 1, Some("skipped".into()))
        ]
    );
    drop(conn);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn retained_v1_999_projection_prefix_resumes_with_reserved_seal_capacity() {
    use std::sync::atomic::{AtomicU64, Ordering};
    let (_root, source, prepared, row) = staged_task_source(1995, false).await;
    let (_dest, data) = staging_data();
    let data = Arc::new(data);
    let changes = Arc::new(AtomicU64::new(0));
    let storage = staging_storage(data.clone(), changes.clone());
    let (attempt, sealed) = storage
        .stage_import_task(
            staging_caller(),
            source.to_string_lossy().into_owned(),
            row,
            false,
        )
        .await
        .unwrap();
    attempt.result.unwrap();
    assert!(!sealed);
    storage.close().await.unwrap();
    // Seed the exact prefix shape committed by the preceding v1 writer: parent,
    // watermark, detail and996 labels, next999, same verified source/encoding.
    // This does not manufacture or adopt provenance in production.
    let conn = staging_sql(&data);
    conn.execute(
        "INSERT INTO task_labels VALUES('synthetic','staged','label00995')",
        [],
    )
    .unwrap();
    conn.execute("UPDATE daemon_config SET value=json_set(value,'$.task.next',999) WHERE key='import:synthetic'",[]).unwrap();
    drop(conn);
    let storage = staging_storage(data.clone(), changes.clone());
    let mut budgets = Vec::new();
    loop {
        changes.store(0, Ordering::SeqCst);
        let (attempt, sealed) = storage
            .stage_import_task(
                staging_caller(),
                source.to_string_lossy().into_owned(),
                load(prepared.clone(), 0).await.unwrap(),
                false,
            )
            .await
            .unwrap();
        attempt.result.unwrap();
        budgets.push(changes.load(Ordering::SeqCst));
        if sealed {
            break;
        }
    }
    assert_eq!(budgets, vec![999, 3]);
    assert_eq!(
        staging_sql(&data)
            .query_row("SELECT count(*) FROM task_labels", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        1995
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn state_source_pins_presence_original_metadata_size_and_descriptor_identity() {
    use sha2::{Digest, Sha256};
    for case in ["absent", "bytes", "size", "identity"] {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join(".orchestry")).unwrap();
        let path = root.path().join(".orchestry/state.json");
        let bytes =
            br#"{"version":44,"pid":123,"started_at":"metadata","onboardingCompleted":false}"#;
        if case != "absent" {
            fs::write(&path, bytes).unwrap();
        }
        let prepared = prepare(
            root.path().into(),
            Options::default(),
            Arc::new(SystemProbe),
        )
        .await
        .unwrap();
        assert!(!prepared.report.refused());
        prepared.verify_state_source().unwrap();
        let pin = &prepared.state_plan().source;
        assert_eq!(pin.file.is_some(), case != "absent");
        assert_eq!(
            pin.bytes,
            if case == "absent" {
                0
            } else {
                bytes.len() as u64
            }
        );
        assert_eq!(
            pin.sha256,
            format!(
                "{:x}",
                Sha256::digest(if case == "absent" {
                    &[][..]
                } else {
                    &bytes[..]
                })
            )
        );
        match case {
            "absent" => fs::write(&path, b"{}").unwrap(),
            "bytes" => fs::write(
                &path,
                String::from_utf8(bytes.to_vec())
                    .unwrap()
                    .replace("44", "45"),
            )
            .unwrap(),
            "size" => fs::write(&path, b"{}").unwrap(),
            "identity" => {
                fs::rename(&path, path.with_extension("old")).unwrap();
                fs::write(&path, bytes).unwrap();
            }
            _ => unreachable!(),
        }
        assert!(prepared.verify_state_source().is_err(), "{case}");
    }
}

#[tokio::test]
async fn event_source_change_after_first_batch_never_yields_unverified_bytes() {
    use std::io::{Seek, SeekFrom, Write};

    let root = tempfile::tempdir().unwrap();
    let runs = root.path().join(".orchestry/runs");
    fs::create_dir_all(&runs).unwrap();
    let path = runs.join("run_events.jsonl");
    let line = b"{\"timestamp\":\"opaque\",\"type\":\"done\",\"data\":null}\n";
    let original = line.repeat(30_000);
    fs::write(&path, &original).unwrap();
    let prepared = prepare(
        root.path().to_owned(),
        Options::default(),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    assert!(!prepared.report.refused(), "{:?}", prepared.report);
    let selected = prepared
        .event_inventory_with_budget(&super::super::memory::Budget::new(Default::default()))
        .unwrap();
    assert_eq!(selected.len(), 1);
    assert_eq!(
        selected.iter().collect::<Vec<_>>(),
        prepared.event_inventory().iter().collect::<Vec<_>>()
    );
    let mut stream = prepared.open_events(0).unwrap();
    assert_eq!(stream.next_batch().unwrap().unwrap().items.len(), 64);

    // Beyond the buffered prefix: preserve inode and length, just as an
    // in-place editor can while the legacy owner lock is held by the importer.
    let mut file = fs::OpenOptions::new().write(true).open(&path).unwrap();
    file.seek(SeekFrom::Start((20_000 * line.len()) as u64))
        .unwrap();
    file.write_all(b"{\"timestamp\":\"opaque\",\"type\":\"done\",\"data\":true}\n")
        .unwrap();
    file.sync_all().unwrap();

    loop {
        match stream.next_batch() {
            Err(_) | Ok(None) => break,
            Ok(Some(batch)) => {
                for item in batch.items {
                    if let super::super::ImportEvent::Event { value, .. } = item {
                        assert!(
                            value.data.is_null(),
                            "changed bytes must never be admitted under the original source SHA"
                        );
                    }
                }
            }
        }
    }
    // Restoring the original must still permit an exact complete replay.
    fs::write(&path, original).unwrap();
    let mut stream = prepared.open_events(0).unwrap();
    let mut count = 0;
    while let Some(batch) = stream.next_batch().unwrap() {
        count += batch.items.len();
    }
    assert_eq!(count, 30_000);
}

#[tokio::test]
async fn attachments_use_listed_names_and_recheck_identity_size_and_raw_hash() {
    let root = tempfile::tempdir().unwrap();
    let state = root.path().join(".orchestry");
    fs::create_dir_all(state.join("tasks")).unwrap();
    fs::create_dir_all(state.join("attachments/attached")).unwrap();
    let mut task = orch_core::test_support::make_task();
    task.id = "attached".into();
    task.attachments = Some(vec![
        "bytes.bin".into(),
        "bytes.bin".into(),
        "../never-opened".into(),
    ]);
    fs::write(
        state.join("tasks/attached.yml"),
        serde_yaml_ng::to_string(&task).unwrap(),
    )
    .unwrap();
    let path = state.join("attachments/attached/bytes.bin");
    fs::write(&path, b"\0\xffexact\r\n").unwrap();
    fs::write(state.join("attachments/attached/extra"), b"unused").unwrap();
    let prepared = prepare(
        root.path().into(),
        Options::default(),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    assert!(!prepared.report.refused(), "{:?}", prepared.report);
    assert_eq!(prepared.attachment_count(), 1);
    let selected = prepared
        .attachment_inventory_with_budget(&super::super::memory::Budget::new(Default::default()))
        .unwrap();
    assert_eq!(
        selected.iter().collect::<Vec<_>>(),
        prepared.attachment_inventory().iter().collect::<Vec<_>>()
    );
    let loaded = prepared.load_attachment(0).unwrap();
    assert_eq!(loaded.bytes, b"\0\xffexact\r\n");
    assert_eq!(loaded.name, "bytes.bin");
    fs::write(&path, b"\0\xffother\r\n").unwrap();
    assert!(prepared.load_attachment(0).is_err());
    fs::write(&path, b"\0\xffexact\r\n").unwrap();
    assert_eq!(prepared.load_attachment(0).unwrap().bytes, loaded.bytes);
    // Keep the original inode allocated so this tests replacement, rather than
    // an allowed identical-byte rewrite on an immediately recycled inode.
    fs::rename(&path, path.with_extension("retained")).unwrap();
    fs::write(&path, loaded.bytes).unwrap();
    assert!(prepared.load_attachment(0).is_err());
}

#[tokio::test]
async fn legacy_baseline_pins_discarded_indexes_and_absence() {
    let root = tempfile::tempdir().unwrap();
    let tasks = root.path().join(".orchestry/tasks");
    fs::create_dir_all(&tasks).unwrap();
    fs::write(tasks.join("_index.json"), b"not json").unwrap();
    let prepared = prepare(
        root.path().to_owned(),
        Options::default(),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    assert!(!prepared.report.refused());
    prepared.verify_legacy_sources().unwrap();
    let pins = prepared.legacy_pins();
    assert_eq!(pins.len(), 6);
    let index = pins.iter().find(|p| p.path == "tasks/_index.json").unwrap();
    assert_eq!(index.size, 8);
    assert_eq!(index.manifest().unwrap().sha256.len(), 64);
    fs::write(tasks.join("_index.json"), b"bad json").unwrap();
    assert!(prepared.verify_legacy_sources().is_err());
    fs::write(tasks.join("_index.json"), b"not json").unwrap();
    prepared.verify_legacy_sources().unwrap();
    fs::write(root.path().join(".orchestry/state.json"), b"{}").unwrap();
    assert!(prepared.verify_legacy_sources().is_err());
}

#[test]
fn completed_repair_guard_pins_existing_and_absent_legacy_locks() {
    for existing in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let orch = root.path().join(".orchestry");
        fs::create_dir(&orch).unwrap();
        let lock = orch.join(".daemon-owner.lock");
        if existing {
            fs::write(&lock, b"original owner").unwrap();
        }
        let guard = RepairGuard::acquire(root.path().to_owned()).unwrap();
        guard.verify().unwrap();
        if existing {
            fs::rename(&lock, orch.join("old-owner")).unwrap();
        }
        fs::write(&lock, b"new owner").unwrap();
        assert!(guard.verify().is_err());
    }
}

#[tokio::test]
async fn selected_catalogue_producers_fit_equality_and_refuse_one_over_without_source_changes() {
    use super::super::memory::{Budget, CatalogueError, MemoryLimit};
    let root = tempfile::tempdir().unwrap();
    let state = root.path().join(".orchestry");
    fs::create_dir_all(state.join("templates")).unwrap();
    fs::write(state.join("templates/exact.md"), "synthetic").unwrap();
    for config in [None, Some("project: {name: synthetic}\n")] {
        if let Some(config) = config {
            fs::write(state.join("config.yml"), config).unwrap();
        }
        let prepared = prepare(
            root.path().into(),
            Options::default(),
            Arc::new(SystemProbe),
        )
        .await
        .unwrap();
        assert!(!prepared.report.refused(), "{:?}", prepared.report);
        let legacy = prepared.inventory();
        let count = legacy.len() as u64;
        let key_bytes = legacy.keys().map(|k| k.1.len() as u64).sum();
        let value_bytes = legacy.iter().map(|(_, v)| v.0.len() as u64).sum();
        let entity =
            super::super::AdmittedImportInventory::working_bytes(count, key_bytes, value_bytes)
                .unwrap();
        let event = super::super::AdmittedEventInventory::working_bytes(0, 0, 0).unwrap();
        let attachment = super::super::AdmittedAttachmentInventory::working_bytes(0, 0, 0).unwrap();
        let exact = entity + event + attachment;
        let budget = Budget::new(exact.to_string().parse().unwrap());
        let selected = prepared.inventory_with_budget(&budget).unwrap();
        assert_eq!(
            selected.iter().collect::<Vec<_>>(),
            legacy.iter().collect::<Vec<_>>()
        );
        let events = prepared.event_inventory_with_budget(&budget).unwrap();
        let attachments = prepared.attachment_inventory_with_budget(&budget).unwrap();
        assert_eq!(budget.remaining().unwrap(), 0);
        let clone = selected.clone();
        drop(selected);
        assert_eq!(budget.remaining().unwrap(), 0);
        drop((clone, events, attachments));
        assert_eq!(budget.remaining().unwrap(), exact);
        let small = Budget::new((exact - 1).to_string().parse().unwrap());
        let selected = prepared.inventory_with_budget(&small).unwrap();
        let events = prepared.event_inventory_with_budget(&small).unwrap();
        assert!(matches!(
            prepared.attachment_inventory_with_budget(&small),
            Err(CatalogueError::Memory(_))
        ));
        drop((selected, events));
        assert_eq!(small.remaining().unwrap(), exact - 1);
        assert_eq!(
            fs::read(state.join("templates/exact.md")).unwrap(),
            b"synthetic"
        );
        assert!(!state.join("orch.db").exists());
        assert_eq!(
            Budget::new(MemoryLimit::DEFAULT).limit().bytes(),
            1_073_741_824
        );
    }
}
