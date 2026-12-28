//! T23 on invented data: the real standalone producer, then R138 steps 2 to 5
//! into a fresh data directory, which is reopened only after the marker is gone.
//!
//! Step 1 is synthetic: nothing builds its facts from a backup, so the test sets
//! its four checks and the generation numbers by hand. No daemon, engine or
//! command takes part.
use super::*;
use crate::{
    blob::INLINE_TEXT_MAX_BYTES,
    data_dir::RESTORE_MARKER,
    sqlite::{
        SqliteStorage, StorageOptions,
        backup::standalone::run as produce,
        restore::{
            Confirmation, Generations, Preconditions,
            finish::finish,
            stage,
            swap::{Record, swap},
        },
    },
};
use orch_core::{
    store::{
        Caller, Entity, EntityKind, Lane, Principal, StorageExt, StoreError,
        leases::{ClaimedRunOutcome, Lease},
        retries::Retry,
    },
    test_support::{make_agent, make_run, make_task},
};
use orch_domain::{AgentStatus, RunStatus, TaskStatus};
use rusqlite::types::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::Arc,
};

const NOW: i64 = 1_767_225_600_000;

type Tables = BTreeMap<String, Vec<Vec<Value>>>;

fn owner() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "local_owner".into(),
        },
    }
}

fn hold(path: &Path, kind: LockKind) -> DataDir {
    DataDir::acquire(
        path,
        &Holder {
            kind,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "test".into(),
        },
    )
    .unwrap()
}

/// A running agent and task holding one lease and a retry, written by the
/// product adapter. The description is long enough to be stored as an object.
async fn seed_work(data: &Arc<DataDir>, description: String) -> Lease {
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
    let lease = storage
        .transaction(owner(), Lane::Maintenance, move |u| {
            let mut agent = make_agent();
            agent.status = AgentStatus::Running;
            agent.current_task = Some("tsk_test1".into());
            u.create(Entity::Agent(Box::new(agent)))?;
            let mut task = make_task();
            task.status = TaskStatus::InProgress;
            task.assignee = Some("agt_test1".into());
            task.description = description;
            u.create(Entity::Task(Box::new(task)))?;
            let ClaimedRunOutcome::Granted { lease, record } =
                u.allocate_claimed_run(make_run(), 0)?
            else {
                panic!("the run was not claimed");
            };
            let Entity::Run(mut run) = record.entity else {
                panic!("not a run");
            };
            run.status = RunStatus::Running;
            u.update(Entity::Run(run), record.revision)?;
            u.put_retry(&Retry {
                task: "tsk_test1".into(),
                attempt: 1,
                due_at: 0,
                error: "synthetic".into(),
            })?;
            Ok(lease)
        })
        .await
        .unwrap();
    storage.close().await.unwrap();
    lease
}

fn read_only(database: &Path) -> Connection {
    Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
}

/// Every row of every table, in an order both databases share.
fn tables(db: &Connection) -> Tables {
    let names: Vec<String> = db
        .prepare("SELECT name FROM sqlite_schema WHERE type='table'")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    names
        .into_iter()
        .map(|table| {
            let select = format!("SELECT * FROM \"{table}\"");
            let width = db.prepare(&select).unwrap().column_count();
            let order: Vec<_> = (1..=width).map(|column| column.to_string()).collect();
            let rows = db
                .prepare(&format!("{select} ORDER BY {}", order.join(",")))
                .unwrap()
                .query_map([], |row| {
                    (0..width)
                        .map(|at| row.get::<_, Value>(at))
                        .collect::<rusqlite::Result<Vec<_>>>()
                })
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            (table, rows)
        })
        .collect()
}

fn pairs(db: &Connection, sql: &str) -> BTreeMap<String, String> {
    db.prepare(sql)
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

/// Every path below `root` with a file's bytes; a directory has none.
fn contents(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    let mut pending = vec![root.to_owned()];
    while let Some(dir) = pending.pop() {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let bytes = if path.is_dir() {
                pending.push(path.clone());
                Vec::new()
            } else {
                fs::read(&path).unwrap()
            };
            found.insert(path.strip_prefix(root).unwrap().to_owned(), bytes);
        }
    }
    found
}

#[tokio::test]
async fn a_standalone_backup_is_restored_into_a_fresh_data_directory_and_reopened() {
    let temp = tempfile::tempdir().unwrap();
    let source = Arc::new(hold(&temp.path().join("source"), LockKind::Daemon));
    let mut conn = open_connection(&source, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    migrate(&source, &mut conn).unwrap();
    seed_project(&conn);
    drop(conn);
    let description = "d".repeat(INLINE_TEXT_MAX_BYTES + 1);
    let lease = seed_work(&source, description.clone()).await;

    let writer = open_connection(&source, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    writer
        .execute(
            "INSERT INTO daemon_config VALUES('dispatch','on',7),('generation',?1,1)",
            [GENERATION],
        )
        .unwrap();
    let store = DiskBlobStore::open(source.root()).unwrap();
    // The product adapter stored these two itself: the long description and the
    // run's rendered prompt.
    let mut objects: BTreeMap<_, _> = [description.clone(), make_run().prompt]
        .map(|text| (BlobHash::of(text.as_bytes()).to_string(), text.into_bytes()))
        .into();
    for (bytes, names) in [
        (&b"shared synthetic object"[..], &["one", "two"][..]),
        (&[0, 255, 10][..], &["three"][..]),
    ] {
        let hash = store.put(bytes).unwrap().to_string();
        register(&writer, "p", &hash, bytes.len());
        for name in names {
            writer
                .execute(
                    "INSERT INTO task_attachments VALUES ('p','tsk_test1',?1,?2)",
                    [*name, &hash],
                )
                .unwrap();
        }
        objects.insert(hash, bytes.to_vec());
    }

    let state = FailureState::new();
    let exclusion = DeletionExclusion::default();
    let copy = produce(&Standalone {
        data: &source,
        project: "p",
        generation: GENERATION,
        exclusion: &exclusion,
        keeper: &writer,
        state: &state,
        proceed: &|_| Ok(()),
    })
    .unwrap();
    let at_backup = tables(&writer);
    // What the source gains from here on is not in the restore point.
    seed_check_canary(&writer);
    let late = store.put(b"after the backup").unwrap().to_string();
    register(&writer, "p", &late, b"after the backup".len());

    let backups = source.database_path().with_file_name("backups");
    let root = backups.join(&copy.directory);
    manifest_matches(&root, &copy);
    let original = contents(&root);
    assert!(entries(&root.join("repos")).is_empty());
    let backed_up = read_only(&root.join("orch.db"));
    let copied = tables(&backed_up);
    assert_eq!(copied, at_backup);
    let backup = ConfinedDir::open(&root).unwrap();
    let manifest = restore::manifest::read(
        &backup,
        restore::manifest::Limits {
            bytes: 4096,
            files: 1 + objects.len(),
        },
    )
    .unwrap();
    let files = manifest.entries();

    // A location that has never held a database.
    let location = temp.path().join("target");
    let target = hold(&location, LockKind::Restore);
    let target_root = target.database_path().parent().unwrap().to_owned();
    assert!(!target.database_path().exists());
    let untouched = contents(&target_root);
    let mut pre = Preconditions {
        backup: &backup,
        kind: restore::Kind::Full,
        schema_version: manifest.schema_version,
        files: &files,
        task_ids_and_workspaces_checked: true,
        no_recorded_process_alive: true,
        confirmed: false,
        space_checked: true,
        generations: Generations {
            replaced_file: 0,
            replaced_database: 0,
            backup: 1,
        },
        project_directory: None,
    };
    let refused = stage(&target, &pre, NOW).unwrap_err().to_string();
    assert!(refused.contains("restore step 1"), "{refused}");
    assert_eq!(contents(&target_root), untouched);
    pre.confirmed = true;
    let staged = stage(&target, &pre, NOW).unwrap();
    let manifest_sha256 = BlobHash::of(&fs::read(root.join("manifest.json")).unwrap()).to_string();
    let record = Record {
        backup: &copy.directory,
        manifest_sha256: &manifest_sha256,
        destination_sha256: &"12".repeat(32),
        confirmation: Confirmation::Typed,
    };
    swap(&target, &pre, &record, &staged).unwrap();
    // The restore is unfinished while this stands.
    assert!(target_root.join(RESTORE_MARKER).exists());
    finish(&target).unwrap();
    assert!(!target_root.join(RESTORE_MARKER).exists());
    for name in [staged.directory.as_str(), "orch.db-wal", "orch.db-shm"] {
        assert!(!target_root.join(name).exists(), "{name}");
    }
    // What the fresh directory held went aside. It had no database to keep.
    assert_eq!(
        entries(&target_root.join("backups").join(&staged.pre_restore)),
        ["blobs", "repos", "spool"]
    );

    assert!(entries(&target_root.join("repos")).is_empty());
    assert!(entries(&target_root.join("spool")).is_empty());
    let blobs = target_root.join("blobs");
    let installed_objects: BTreeMap<_, _> = contents(&blobs)
        .into_iter()
        .filter(|(path, _)| blobs.join(path).is_file())
        .map(|(path, bytes)| (format!("blobs/{}", path.display()), bytes))
        .collect();
    let expected: BTreeMap<_, _> = objects
        .iter()
        .map(|(hash, bytes)| (blob_name(hash), bytes.clone()))
        .collect();
    assert_eq!(installed_objects, expected);
    assert_eq!(
        BlobHash::of(&fs::read(target.database_path()).unwrap()).to_string(),
        staged.database_sha256
    );
    assert_eq!(
        fs::read(target_root.join("generation")).unwrap(),
        staged.generation.as_bytes()
    );

    let restored_db = read_only(&target.database_path());
    let restored = tables(&restored_db);
    let registered: BTreeSet<(String, i64)> = restored_db
        .prepare("SELECT sha256, size FROM blobs")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(
        registered,
        objects
            .iter()
            .map(|(hash, bytes)| (hash.clone(), bytes.len() as i64))
            .collect()
    );
    assert_eq!(restored["task_attachments"].len(), 3);
    assert!(restored.keys().eq(copied.keys()));
    // Every other table is the backup's, row for row.
    let changed: Vec<_> = copied
        .iter()
        .filter(|(table, rows)| restored[*table] != **rows)
        .map(|(table, _)| table.as_str())
        .collect();
    assert_eq!(
        changed,
        [
            "agents",
            "daemon_config",
            "entity_details",
            "leases",
            "retry_queue",
            "runs",
            "task_details",
            "tasks",
        ]
    );
    assert_eq!(
        (copied["leases"].len(), restored["leases"].len()),
        (1, 0),
        "leases"
    );
    assert_eq!(
        (copied["retry_queue"].len(), restored["retry_queue"].len()),
        (1, 0),
        "retry_queue"
    );
    assert_eq!(staged.ended, [("p".to_owned(), lease.clone())]);
    assert_eq!(
        pairs(
            &restored_db,
            "SELECT 'run', status FROM runs UNION ALL SELECT 'task', status FROM tasks
             UNION ALL SELECT 'agent', status FROM agents",
        ),
        BTreeMap::from(
            [
                ("agent", "idle"),
                ("run", "cancelled"),
                ("task", "cancelled")
            ]
            .map(|(kind, status)| (kind.to_owned(), status.to_owned()))
        )
    );
    const CONFIG: &str = "SELECT key, value FROM daemon_config";
    let before = pairs(&backed_up, CONFIG);
    let mut stamped = before.clone();
    stamped.insert("dispatch".into(), "off".into());
    stamped.insert("dispatch-reason".into(), "restore".into());
    stamped.insert("generation".into(), staged.generation.clone());
    stamped.insert("lineage".into(), staged.lineage.clone());
    assert_eq!(pairs(&restored_db, CONFIG), stamped);
    assert_ne!(before["lineage"], staged.lineage);
    assert_ne!(staged.generation, GENERATION);
    drop(restored_db);
    // Neither the backup nor the source's saved state was written.
    drop(backed_up);
    assert_eq!(contents(&root), original);
    assert_eq!(pairs(&writer, CONFIG)["dispatch"], "on");
    assert_eq!(pairs(&writer, CONFIG)["lineage"], before["lineage"]);

    // The restore lock goes, and the location is opened as it stands.
    drop(target);
    let reopened = Arc::new(hold(&location, LockKind::Daemon));
    let open = || SqliteStorage::open(reopened.clone(), StorageOptions::default()).unwrap();
    open().close().await.unwrap();
    assert_eq!(tables(&read_only(&reopened.database_path())), restored);
    let product_blobs = DiskBlobStore::open(reopened.root()).unwrap();
    for (hash, bytes) in &objects {
        assert_eq!(&product_blobs.get(&hash.parse().unwrap()).unwrap(), bytes);
    }

    let storage = open();
    let old = lease.clone();
    let (held, unheld, read, next, stale, renewed) = storage
        .transaction(owner(), Lane::Maintenance, move |u| {
            let held = u.list_leases()?;
            let unheld = u.renew_lease("tsk_test1", &old.lineage, old.epoch, 2);
            let record = u.get(EntityKind::Task, "tsk_test1")?.unwrap();
            let Entity::Task(mut task) = record.entity else {
                panic!("not a task");
            };
            let read = task.description.clone();
            task.status = TaskStatus::Todo;
            u.update(Entity::Task(task), record.revision)?;
            let mut run = make_run();
            run.id = "run_test2".into();
            let ClaimedRunOutcome::Granted { lease: next, .. } = u.allocate_claimed_run(run, 1)?
            else {
                panic!("the restored task was not claimed");
            };
            // The old token, the old lineage under the new number and the new
            // lineage under the old number.
            let stale = [
                (&old.lineage, old.epoch),
                (&old.lineage, next.epoch),
                (&next.lineage, old.epoch),
            ]
            .map(|(lineage, epoch)| u.renew_lease("tsk_test1", lineage, epoch, 2));
            let renewed = u.renew_lease("tsk_test1", &next.lineage, next.epoch, 2)?;
            Ok((held, unheld, read, next, stale, renewed))
        })
        .await
        .unwrap();
    storage.close().await.unwrap();
    assert!(held.is_empty());
    assert_eq!(read, description);
    assert_eq!(next.lineage, staged.lineage);
    assert!(next.epoch > lease.epoch, "{} {}", next.epoch, lease.epoch);
    for refusal in [unheld].into_iter().chain(stale) {
        assert!(
            matches!(refusal, Err(StoreError::StaleEpoch)),
            "{refusal:?}"
        );
    }
    assert_eq!(renewed.run, "run_test2");
}
