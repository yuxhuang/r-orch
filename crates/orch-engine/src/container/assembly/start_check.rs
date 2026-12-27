//! The one check a caller of the joined build may run between the storage open
//! and recovery: it is lent the recorded import and may refuse the start (R121).

use futures::future::BoxFuture;
use orch_core::{
    error::{Error, Result},
    store::Caller,
};
use orch_infra::{
    import::completion::{CompletionError, ImportComplete, LegacyFile},
    sqlite::SqliteStorage,
};

/// The served project's finished import as the database recorded it. `None` is
/// a database no import wrote.
pub(super) type RecordedImport = Option<(ImportComplete, Vec<LegacyFile>)>;

/// A caller's check of one start. An error refuses the start.
pub(super) type StartCheck =
    Box<dyn FnOnce(RecordedImport) -> BoxFuture<'static, Result<()>> + Send>;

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
        start_checked,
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
