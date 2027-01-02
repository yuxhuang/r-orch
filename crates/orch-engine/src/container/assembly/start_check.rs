//! The one check a caller of the joined build may run between the storage open
//! and recovery: it is lent the recorded import and may refuse the start (R121).

use futures::future::BoxFuture;
use orch_core::{
    error::{Error, Result},
    store::Caller,
};
use orch_infra::{
    data_dir::DataDir,
    import::completion::{CompletionError, ImportComplete, LegacyFile},
    sqlite::{SqliteStorage, StartBinding},
};

/// The served project's finished import as the database recorded it. `None` is
/// a database no import wrote.
pub(super) type RecordedImport = Option<(ImportComplete, Vec<LegacyFile>)>;

/// A caller's check of one start. An error refuses the start.
pub(super) type StartCheck =
    Box<dyn FnOnce(RecordedImport) -> BoxFuture<'static, Result<()>> + Send>;

/// Verify project binding and import barrier on a stopped, locked data
/// directory via bounded read-only access BEFORE database creation, backup,
/// writable open or migration (SR-2). Writes nothing and creates no files.
pub(super) fn require_binding_before_open(data: &DataDir, caller: &Caller) -> Result<()> {
    classify_binding(
        &caller.project,
        SqliteStorage::inspect_start_binding(data, caller),
    )
}

/// Refuses a start whose database holds an unfinished import of the selected
/// project, or belongs to another project, naming what the owner must act on.
/// This comes before [`run`], whose reads refuse either state without saying
/// which. Any refusal closes `storage` before it is returned. Writes nothing.
pub(super) async fn require_binding(storage: &SqliteStorage, caller: Caller) -> Result<()> {
    let selected = caller.project.clone();
    let outcome = classify_binding(&selected, storage.start_binding(caller).await);
    if outcome.is_err()
        && let Err(error) = storage.close().await
    {
        // The refusal is what the caller has to act on.
        tracing::warn!(%error, "could not close storage after a refused start");
    }
    outcome
}

fn classify_binding(selected: &str, result: orch_core::store::Result<StartBinding>) -> Result<()> {
    match result {
        Ok(StartBinding::Admitted) => Ok(()),
        Ok(StartBinding::UnfinishedImport) => Err(Error::other(unfinished_import(selected))),
        Ok(StartBinding::OtherProject { database }) => {
            Err(Error::other(other_project(selected, &database)))
        }
        Ok(StartBinding::AbsentDatabase) => Err(Error::other(absent_database(selected))),
        Ok(StartBinding::Uninitialized) => Err(Error::other(uninitialized_database(selected))),
        Err(error) => Err(Error::other(error.to_string())),
    }
}

pub(super) fn unfinished_import(project: &str) -> String {
    format!(
        "the import of project {project} into this data directory has not finished; \
         run orch import --resume --from the 1.0 project directory to finish it, then start again"
    )
}

fn other_project(selected: &str, database: &str) -> String {
    format!(
        "this data directory belongs to project {database}, but startup selected project \
         {selected}; point ORCH_DATA_DIR and the .orch-project pointer at the same project"
    )
}

fn absent_database(selected: &str) -> String {
    format!(
        "this data directory has no database for project {selected}; \
         run orch init or orch import, or point ORCH_DATA_DIR at this project's data directory"
    )
}

fn uninitialized_database(selected: &str) -> String {
    format!(
        "this data directory has no initialized binding for project {selected}; \
         run orch init or orch import, or point ORCH_DATA_DIR at this project's data directory"
    )
}

/// Refuses an unreadable or unbound completed import before asking `check`.
/// Any refusal closes `storage` before it is returned. Nothing here writes a
/// row, but the storage may have migrated the database when it opened.
pub(super) async fn run(storage: &SqliteStorage, caller: Caller, check: StartCheck) -> Result<()> {
    let outcome = match storage.database_records_for_start(caller).await {
        Ok((_, true)) => Err(Error::other(
            CompletionError::MissingProjectDirectory.to_string(),
        )),
        Ok((records, false)) => check(records.import).await,
        Err(error) => Err(Error::other(error.to_string())),
    };
    if outcome.is_err()
        && let Err(error) = storage.close().await
    {
        // The refusal is what the caller has to act on.
        tracing::warn!(%error, "could not close storage after a refused start");
    }
    outcome
}

#[cfg(test)]
mod tests {
    use std::{os::unix::fs::MetadataExt, path::Path, sync::Arc};

    use orch_core::store::Principal;
    use orch_infra::{
        data_dir::DataDir,
        sqlite::{ConnectionRole, StorageOptions, Synchronous, open_connection},
    };

    use super::super::{
        start_checked, start_draft_checked,
        tests::{fixture_root, holder},
    };
    use super::*;

    fn owner() -> Caller {
        Caller {
            project: "synthetic-import-start".into(),
            principal: Principal::Owner {
                identity: "owner".into(),
            },
        }
    }

    async fn imported_database(root: &Path, keep_binding: bool) -> Arc<DataDir> {
        std::fs::create_dir(root.join(".orchestry")).unwrap();
        let data = Arc::new(DataDir::acquire(&root.join("data"), &holder()).unwrap());
        SqliteStorage::open(data.clone(), StorageOptions::default())
            .unwrap()
            .close()
            .await
            .unwrap();

        let project_dir = root.canonicalize().unwrap();
        let metadata = project_dir.metadata().unwrap();
        let completion = ImportComplete {
            version: 1,
            project_id: owner().project,
            project_dir_dev: metadata.dev(),
            project_dir_ino: metadata.ino(),
            completed_at: 1_700_000_000_000,
            legacy_files: vec![],
        };
        let writer = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        writer
            .execute(
                "INSERT INTO daemon_config(key,value,revision) VALUES(?1,?2,1)",
                (
                    ImportComplete::key(&completion.project_id),
                    serde_json::to_string(&completion).unwrap(),
                ),
            )
            .unwrap();
        writer
            .execute(
                "INSERT INTO daemon_config(key,value,revision) VALUES('project-directory',?1,1)",
                [project_dir.to_str().unwrap()],
            )
            .unwrap();
        if !keep_binding {
            assert_eq!(
                writer
                    .execute(
                        "DELETE FROM daemon_config WHERE key='project-directory'",
                        []
                    )
                    .unwrap(),
                1
            );
        }
        drop(writer);
        data
    }

    fn recovery_rows(data: &DataDir) -> [i64; 4] {
        open_connection(data, ConnectionRole::Reader, Synchronous::Normal)
            .unwrap()
            .query_row(
                "SELECT (SELECT count(*) FROM restart_sessions),
                        (SELECT count(*) FROM restart_head),
                        (SELECT count(*) FROM leases),
                        (SELECT count(*) FROM runs)",
                [],
                |row| Ok([row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?]),
            )
            .unwrap()
    }

    /// R67 and the project binding: the draft's refusal names what the owner
    /// does, before recovery writes a row and before the caller's check runs.
    async fn marked_database(root: &Path, marker: &str) -> Arc<DataDir> {
        std::fs::create_dir(root.join(".orchestry")).unwrap();
        let data = Arc::new(DataDir::acquire(&root.join("data"), &holder()).unwrap());
        SqliteStorage::open(data.clone(), StorageOptions::default())
            .unwrap()
            .close()
            .await
            .unwrap();
        let writer = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        writer
            .execute(
                "INSERT INTO daemon_config(key,value,revision) VALUES(?1,'{}',1)",
                [marker],
            )
            .unwrap();
        drop(writer);
        data
    }

    #[tokio::test]
    async fn draft_start_names_the_unfinished_import_and_the_other_project() {
        for (marker, expected) in [
            (
                "import:synthetic-import-start",
                "the import of project synthetic-import-start into this data directory has not \
                 finished; run orch import --resume --from the 1.0 project directory to finish \
                 it, then start again",
            ),
            (
                "import:synthetic-stranger",
                "this data directory belongs to project synthetic-stranger, but startup selected \
                 project synthetic-import-start; point ORCH_DATA_DIR and the .orch-project \
                 pointer at the same project",
            ),
        ] {
            let root = fixture_root();
            let data = marked_database(root.path(), marker).await;
            let before = recovery_rows(&data);
            let refused = Box::pin(start_draft_checked(
                root.path(),
                data.clone(),
                owner(),
                |_, _| async { Err(Error::other("caller check ran")) },
            ))
            .await
            .err()
            .expect("a start on a barred database was admitted");

            assert_eq!(refused.to_string(), expected);
            assert_eq!(Arc::strong_count(&data), 1, "the refused start holds data");
            assert_eq!(recovery_rows(&data), before);
        }
    }

    fn backup_inventory(data: &DataDir) -> Vec<String> {
        let dir = data.database_path().with_file_name("backups");
        let mut names: Vec<String> = match std::fs::read_dir(dir) {
            Ok(entries) => entries
                .map(|entry| {
                    entry
                        .expect("read backup directory entry")
                        .file_name()
                        .to_string_lossy()
                        .into_owned()
                })
                .collect(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => panic!("cannot read backups directory: {error}"),
        };
        names.sort();
        names
    }

    fn schema_version_header(bytes: &[u8]) -> usize {
        u32::from_be_bytes(
            bytes
                .get(60..64)
                .expect("SQLite header bytes 60..64")
                .try_into()
                .expect("4-byte user_version"),
        ) as usize
    }

    fn schema_version_reader(data: &DataDir) -> usize {
        open_connection(data, ConnectionRole::Reader, Synchronous::Normal)
            .expect("open reader for user_version")
            .query_row("PRAGMA user_version", [], |row| row.get::<_, u32>(0))
            .expect("read user_version") as usize
    }

    fn older_project_database(root: &Path, project: &str, version: usize) -> Arc<DataDir> {
        std::fs::create_dir(root.join(".orchestry")).expect("create project marker dir");
        let data = Arc::new(
            DataDir::acquire(&root.join("data"), &holder()).expect("acquire synthetic data dir"),
        );
        let mut writer = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open writer for predecessor schema");
        orch_infra::sqlite::migrations::apply_migrations(
            &data,
            &mut writer,
            &orch_infra::sqlite::migrations::SHIPPED_STEPS[..version],
            orch_infra::sqlite::migrations::DiskSpace {
                available: 100 * 1024 * 1024 * 1024,
                total: 200 * 1024 * 1024 * 1024,
            },
        )
        .expect("apply predecessor migrations");
        writer
            .execute(
                "INSERT INTO projects(project_id,id,name,status,created_at,revision) \
                 VALUES(?1,?1,?1,'active',1,1)",
                [project],
            )
            .expect("insert project identity");
        writer
            .execute(
                "INSERT INTO daemon_config(key,value,revision) VALUES('project-directory',?1,1)",
                [root
                    .canonicalize()
                    .expect("canonical project root")
                    .to_str()
                    .expect("utf8 project root")],
            )
            .expect("insert project directory record");
        writer
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
            .expect("checkpoint predecessor fixture");
        drop(writer);
        data
    }

    #[tokio::test]
    async fn draft_start_refuses_wrong_older_project_before_migration_or_backup() {
        let older = orch_infra::sqlite::migrations::SCHEMA_VERSION - 1;
        let root = fixture_root();
        let data = older_project_database(root.path(), "synthetic-stranger", older);
        let db_before = std::fs::read(data.database_path()).expect("read predecessor db bytes");
        let backups_before = backup_inventory(&data);
        assert!(backups_before.is_empty());

        let refused = Box::pin(start_draft_checked(
            root.path(),
            data.clone(),
            owner(),
            |_, _| async { Err(Error::other("caller check ran")) },
        ))
        .await
        .err()
        .expect("wrong older project must be refused");

        assert_eq!(
            refused.to_string(),
            "this data directory belongs to project synthetic-stranger, but startup selected \
             project synthetic-import-start; point ORCH_DATA_DIR and the .orch-project pointer \
             at the same project"
        );
        assert_eq!(Arc::strong_count(&data), 1, "the refused start holds data");
        let db_after = std::fs::read(data.database_path()).expect("read db bytes after refusal");
        assert_eq!(db_after, db_before);
        assert_eq!(schema_version_header(&db_after), older);
        assert_eq!(backup_inventory(&data), backups_before);
    }

    #[tokio::test]
    async fn draft_start_keeps_absent_database_absent() {
        let root = fixture_root();
        std::fs::create_dir(root.path().join(".orchestry")).expect("create project marker dir");
        let data = Arc::new(
            DataDir::acquire(&root.path().join("data"), &holder()).expect("acquire empty data dir"),
        );
        assert!(!data.database_path().exists());

        let refused = Box::pin(start_draft_checked(
            root.path(),
            data.clone(),
            owner(),
            |_, _| async { Err(Error::other("caller check ran")) },
        ))
        .await
        .err()
        .expect("absent database must be refused");

        assert!(
            refused.to_string().contains("has no database for project"),
            "{refused}"
        );
        assert_eq!(Arc::strong_count(&data), 1, "the refused start holds data");
        assert!(!data.database_path().exists(), "absent DB must stay absent");
        assert!(backup_inventory(&data).is_empty());
    }

    #[tokio::test]
    async fn draft_start_upgrades_correct_older_project() {
        let older = orch_infra::sqlite::migrations::SCHEMA_VERSION - 1;
        let root = fixture_root();
        let data = older_project_database(root.path(), &owner().project, older);

        let runtime = Box::pin(start_draft_checked(
            root.path(),
            data.clone(),
            owner(),
            |_, imported| async move {
                assert!(imported.is_none());
                Ok(())
            },
        ))
        .await
        .expect("owned older project must upgrade and start");

        let shutdown = Box::pin(runtime.shutdown()).await;
        assert_eq!(shutdown.failed, 0);
        runtime
            .inner
            .storage
            .close()
            .await
            .expect("close upgraded storage");
        drop(runtime);
        assert_eq!(
            schema_version_reader(&data),
            orch_infra::sqlite::migrations::SCHEMA_VERSION
        );
        let backups = backup_inventory(&data);
        assert!(
            backups
                .iter()
                .any(|name| name.starts_with(&format!("pre-migration-v{older}-"))),
            "expected pre-migration backup for owned project upgrade, got {backups:?}"
        );
    }

    #[tokio::test]
    async fn checked_start_admits_an_import_with_a_directory_binding() {
        let root = fixture_root();
        let data = imported_database(root.path(), true).await;
        let runtime = Box::pin(start_checked(
            root.path(),
            data.clone(),
            owner(),
            |import| async {
                let (complete, files) = import.expect("the verified completion");
                assert_eq!(complete.project_id, owner().project);
                assert!(files.is_empty());
                Ok(())
            },
        ))
        .await
        .unwrap();

        let shutdown = Box::pin(runtime.shutdown()).await;
        assert_eq!(shutdown.failed, 0);
        runtime.inner.storage.close().await.unwrap();
        drop(runtime);
        assert_eq!(recovery_rows(&data), [1, 1, 0, 0]);
    }

    #[tokio::test]
    async fn checked_start_refuses_an_unbound_import_before_recovery() {
        let root = fixture_root();
        let data = imported_database(root.path(), false).await;
        let before = recovery_rows(&data);
        assert_eq!(before, [0; 4]);

        let refused = Box::pin(start_checked(
            root.path(),
            data.clone(),
            owner(),
            |_| async { Err(Error::other("caller check ran")) },
        ))
        .await
        .err()
        .expect("an unbound completed import was admitted");

        assert_eq!(
            refused.to_string(),
            "completed import has no project directory record; import again into a new data directory"
        );
        assert_eq!(Arc::strong_count(&data), 1, "the refused start holds data");
        assert_eq!(recovery_rows(&data), before);

        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let records = storage.database_records(owner()).await.unwrap();
        let (complete, _) = records
            .import
            .expect("status can still read the completion");
        assert_eq!(complete.project_id, owner().project);
        storage.close().await.unwrap();
    }
}
