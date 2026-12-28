use super::*;
use crate::import::{
    ImportBatch,
    completion::{FinishImport, ImportComplete},
    preflight::{Options, SystemProbe, prepare},
};
use crate::sqlite::{SqliteStorage, StorageOptions, open_connection, test_data};
use orch_core::store::{Caller, Principal};
use std::{fs, path::Path, sync::Arc};

const PROJECT: &str = "synthetic";
const SUCCESSOR: &str = "CREATE TABLE migration_sentinel (value INTEGER) STRICT";

// Use the production import preflight, state writer and completion transaction.
// This fixture deliberately has no Tasks; its test removes the projects row.
async fn completed_import(data: Arc<DataDir>, source: &Path) {
    let legacy = source.join(".orchestry");
    fs::create_dir(&legacy).unwrap();
    fs::write(
        legacy.join("state.json"),
        br#"{"onboardingCompleted":true}"#,
    )
    .unwrap();
    let prepared = prepare(source.into(), Options::default(), Arc::new(SystemProbe))
        .await
        .unwrap();
    assert!(!prepared.report.refused(), "{:?}", prepared.report);
    let storage = SqliteStorage::open(data, StorageOptions::default()).unwrap();
    let caller = Caller {
        project: PROJECT.into(),
        principal: Principal::Owner {
            identity: "local_owner".into(),
        },
    };
    let source = source.to_str().unwrap().to_owned();
    storage
        .pin_import_legacy(caller.clone(), source.clone(), prepared.legacy_pins())
        .await
        .unwrap()
        .result
        .unwrap();
    for index in 0..prepared.row_count() {
        storage
            .import_batch(
                caller.clone(),
                ImportBatch {
                    source: source.clone(),
                    rows: vec![prepared.load_row(index).unwrap()],
                },
            )
            .await
            .unwrap()
            .result
            .unwrap();
    }
    storage
        .import_state_step(
            caller.clone(),
            source.clone(),
            prepared.state_plan(),
            Vec::new(),
        )
        .await
        .unwrap()
        .result
        .unwrap();
    storage
        .finish_import(
            caller,
            FinishImport {
                source,
                inventory: prepared.inventory(),
                state: prepared.state_plan(),
                events: prepared.event_inventory(),
                attachments: prepared.attachment_inventory(),
                directory: prepared.project_identity().unwrap(),
                preapproval: true,
            },
        )
        .await
        .unwrap()
        .result
        .unwrap();
    storage.close().await.unwrap();
}

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
    version: u32,
    ledger: Vec<(u32, i64)>,
    projects: u32,
    tasks: u32,
    marker: String,
    onboarding: String,
    sentinel: bool,
}

fn snapshot(conn: &Connection) -> Snapshot {
    Snapshot {
        version: conn
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .unwrap(),
        ledger: conn
            .prepare("SELECT version, applied_at FROM schema_migrations ORDER BY version")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap(),
        projects: conn
            .query_row("SELECT count(*) FROM projects", [], |r| r.get(0))
            .unwrap(),
        tasks: conn
            .query_row("SELECT count(*) FROM tasks", [], |r| r.get(0))
            .unwrap(),
        marker: conn
            .query_row(
                "SELECT value FROM daemon_config WHERE key=?1",
                [ImportComplete::key(PROJECT)],
                |r| r.get(0),
            )
            .unwrap(),
        onboarding: conn
            .query_row(
                "SELECT value FROM project_config WHERE project_id=?1 AND key='onboarding_completed'",
                [PROJECT],
                |r| r.get(0),
            )
            .unwrap(),
        sentinel: conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='migration_sentinel')",
                [],
                |r| r.get(0),
            )
            .unwrap(),
    }
}

fn read_only(path: &Path) -> Connection {
    Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
}

#[test]
fn empty_database_keeps_migrating_without_a_copy() {
    let (_root, data) = test_data();
    let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let no_space = DiskSpace {
        total: 200 << 30,
        available: 0,
    };
    apply_migrations(&data, &mut conn, &[INITIAL_SCHEMA], no_space).unwrap();
    apply_migrations(&data, &mut conn, &[INITIAL_SCHEMA, SUCCESSOR], no_space).unwrap();
    let version: u32 = conn
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap();
    assert_eq!(version, 2);
    let backups = data.database_path().with_file_name("backups");
    assert!(fs::read_dir(backups).unwrap().next().is_none());
}

#[tokio::test]
async fn pending_migration_protects_a_completed_import_without_projects_rows() {
    let source = tempfile::tempdir().unwrap();
    let (_root, original) = test_data();
    let original = Arc::new(original);
    completed_import(original.clone(), source.path()).await;
    // Make the completed import self-contained before making physical copies.
    // Import writes can still be in the WAL after the storage handle closes.
    let conn = open_connection(&original, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    // An import completed before completion registered its project left no row.
    conn.execute("DELETE FROM projects", [])
        .expect("the registered row is removed");
    let checkpoint = conn
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap();
    assert_eq!(checkpoint, 0);
    let predecessor = snapshot(&conn);
    assert_eq!(predecessor.version as usize, SCHEMA_VERSION);
    assert_eq!(predecessor.version, 13);
    assert_eq!(
        predecessor
            .ledger
            .iter()
            .map(|row| row.0)
            .collect::<Vec<_>>(),
        (1..=predecessor.version).collect::<Vec<_>>()
    );
    assert_eq!((predecessor.projects, predecessor.tasks), (0, 0));
    assert!(!predecessor.sentinel);
    assert_eq!(predecessor.onboarding, "true");
    let marker: ImportComplete = serde_json::from_str(&predecessor.marker).unwrap();
    assert_eq!(marker.project_id, PROJECT);
    assert_eq!(marker.legacy_files, ["state.json"]);
    drop(conn);
    let original_bytes = fs::read(original.database_path()).unwrap();

    let (_root, data) = test_data();
    data.root()
        .create_file("orch.db")
        .unwrap()
        .write_all(&original_bytes)
        .unwrap();
    let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    assert_eq!(snapshot(&conn), predecessor);
    let steps = [SHIPPED_STEPS.as_slice(), &[SUCCESSOR]].concat();
    let pages: u32 = conn
        .pragma_query_value(None, "page_count", |r| r.get(0))
        .unwrap();
    let page_size: u32 = conn
        .pragma_query_value(None, "page_size", |r| r.get(0))
        .unwrap();
    let total = 200 << 30;
    let required = (10 << 30) + u64::from(pages) * u64::from(page_size);
    let short = DiskSpace {
        total,
        available: required - 1,
    };
    let backups = data.database_path().with_file_name("backups");
    apply_migrations(&data, &mut conn, &SHIPPED_STEPS, short).unwrap();
    assert!(fs::read_dir(&backups).unwrap().next().is_none());
    let error = apply_migrations(&data, &mut conn, &steps, short).unwrap_err();
    let SqliteError::DiskFloor {
        available,
        required: needed,
    } = error
    else {
        panic!("expected DiskFloor, got {error:?}");
    };
    assert_eq!((available, needed), (required - 1, required));
    assert!(fs::read_dir(&backups).unwrap().next().is_none());
    assert_eq!(snapshot(&conn), predecessor);
    drop(conn);
    assert_eq!(fs::read(data.database_path()).unwrap(), original_bytes);

    let (_root, data) = test_data();
    data.root()
        .create_file("orch.db")
        .unwrap()
        .write_all(&original_bytes)
        .unwrap();
    let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    apply_migrations(
        &data,
        &mut conn,
        &steps,
        DiskSpace {
            total,
            available: required,
        },
    )
    .unwrap();
    let upgraded = snapshot(&conn);
    assert_eq!(upgraded.version, predecessor.version + 1);
    assert_eq!(upgraded.ledger.len(), SCHEMA_VERSION + 1);
    assert_eq!(upgraded.ledger[..SCHEMA_VERSION], predecessor.ledger);
    assert_eq!(upgraded.ledger[SCHEMA_VERSION].0, upgraded.version);
    assert!(upgraded.sentinel);
    assert_eq!(upgraded.marker, predecessor.marker);
    assert_eq!(upgraded.onboarding, predecessor.onboarding);

    let backups = data.database_path().with_file_name("backups");
    let mut entries = fs::read_dir(backups).unwrap();
    let copy = entries.next().unwrap().unwrap();
    assert!(entries.next().is_none());
    assert!(
        copy.file_name()
            .to_str()
            .unwrap()
            .starts_with(&format!("pre-migration-v{SCHEMA_VERSION}-"))
    );
    let manifest: Manifest =
        serde_json::from_slice(&fs::read(copy.path().join("manifest.json")).unwrap()).unwrap();
    assert_eq!(manifest.kind, "database_only");
    assert_eq!(manifest.schema_version, SCHEMA_VERSION);
    assert_eq!(manifest.files.len(), 1);
    let file = &manifest.files[0];
    assert_eq!(file.name, "orch.db");
    let path = copy.path().join("orch.db");
    let bytes = fs::read(&path).unwrap();
    assert_eq!(file.size, bytes.len() as u64);
    assert_eq!(file.sha256, format!("{:x}", Sha256::digest(&bytes)));
    assert_eq!(fs::read_dir(copy.path()).unwrap().count(), 2);
    let copy = read_only(&path);
    let integrity: String = copy
        .pragma_query_value(None, "integrity_check", |r| r.get(0))
        .unwrap();
    assert_eq!(integrity, "ok");
    assert_eq!(snapshot(&copy), predecessor);
}
