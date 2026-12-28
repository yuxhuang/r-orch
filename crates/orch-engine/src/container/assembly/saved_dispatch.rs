//! SQLite binding for the saved dispatch state. T24 owns its first use.

use async_trait::async_trait;
use orch_core::error::{Error, Result};
use orch_core::store::{self, Caller};
use orch_infra::data_dir::DataDir;
use orch_infra::sqlite::{SavedDispatchStore, SqliteStorage, migrations};

use crate::maintenance::dispatch::{self, DataOrigin, SavedDispatch, StartupDispatch};

/// R44 for a start of the inactive runtime. Only the uncalled composer uses it.
impl super::NativeRuntime {
    /// Whether building over `data` upgrades an existing database. Ask before
    /// the build, which applies the upgrade.
    pub fn upgrade_pending(data: &DataDir) -> Result<bool> {
        migrations::upgrade_pending(data)
            .map_err(|error| Error::other(format!("the schema version: {error}")))
    }

    /// Decide this start's dispatch state from the saved one, `requested`
    /// (`--dispatch`) over it, and save it before the caller lets anything be
    /// given out. `upgraded` is [`Self::upgrade_pending`] from before the
    /// build. Import and restore persist off with an origin that survives an
    /// ordinary start. An explicit flag clears it, including when it asks for
    /// the same switch value. An error establishes no state.
    pub async fn start_dispatch(
        &self,
        upgraded: bool,
        requested: Option<bool>,
    ) -> store::Result<StartupDispatch> {
        let saved = self
            .inner
            .storage
            .saved_dispatch(self.inner.caller.clone())?;
        let state = saved.load_with_origin().await?;
        let origin = match state.and_then(|(_, origin)| origin) {
            None => DataOrigin::Existing,
            Some("import") => DataOrigin::Import,
            Some("restore") => DataOrigin::Restore,
            Some(_) => return Err(store::StoreError::Unrepresentable),
        };
        let startup = dispatch::decide(
            state.map(|(enabled, _)| enabled),
            origin,
            upgraded,
            requested,
        );
        if requested.is_some() {
            saved.save(startup.enabled).await?;
        } else {
            saved.save_for_start(startup.enabled).await?;
        }
        Ok(startup)
    }
}

struct SqliteSavedDispatch(SavedDispatchStore);

/// Bind the saved state to the trusted owner supplied by assembly.
pub(super) fn bind(
    storage: &SqliteStorage,
    owner: Caller,
) -> store::Result<impl SavedDispatch + use<>> {
    storage.saved_dispatch(owner).map(SqliteSavedDispatch)
}

#[async_trait]
impl SavedDispatch for SqliteSavedDispatch {
    async fn load(&self) -> store::Result<Option<bool>> {
        self.0.load().await
    }

    async fn save(&self, enabled: bool) -> store::Result<()> {
        self.0.save(enabled).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_core::{store::Principal, test_support::assert_hermetic};
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{ConnectionRole, StorageOptions, Synchronous, open_connection},
    };
    use std::{path::Path, sync::Arc};

    fn owner(project: &str) -> Caller {
        Caller {
            project: project.into(),
            principal: Principal::Owner {
                identity: "synthetic-owner".into(),
            },
        }
    }

    fn open(path: &Path) -> (SqliteStorage, Arc<DataDir>) {
        let data = Arc::new(
            DataDir::acquire(
                path,
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            )
            .unwrap(),
        );
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        (storage, data)
    }

    #[tokio::test]
    async fn absent_state_is_replaced_and_survives_reopen() {
        let temp = tempfile::tempdir().unwrap();
        assert_hermetic(temp.path());
        let path = temp.path().join("data");
        {
            let (storage, _) = open(&path);
            let saved = bind(&storage, owner("project")).unwrap();
            assert_eq!(saved.load().await.unwrap(), None);
            for enabled in [false, true, false] {
                saved.save(enabled).await.unwrap();
                assert_eq!(saved.load().await.unwrap(), Some(enabled));
            }
            drop(saved);
            storage.close().await.unwrap();
        }

        let (storage, _) = open(&path);
        let saved = bind(&storage, owner("project")).unwrap();
        assert_eq!(saved.load().await.unwrap(), Some(false));
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn projects_on_separate_daemons_keep_independent_settings() {
        let temp = tempfile::tempdir().unwrap();
        assert_hermetic(temp.path());
        let (alpha, _) = open(&temp.path().join("alpha"));
        let (beta, _) = open(&temp.path().join("beta"));
        let alpha_saved = bind(&alpha, owner("alpha")).unwrap();
        let beta_saved = bind(&beta, owner("beta")).unwrap();

        alpha_saved.save(true).await.unwrap();
        assert_eq!(beta_saved.load().await.unwrap(), None);
        beta_saved.save(false).await.unwrap();
        assert_eq!(alpha_saved.load().await.unwrap(), Some(true));
        assert_eq!(beta_saved.load().await.unwrap(), Some(false));
        // Caller project labels do not select a different daemon-wide row.
        let same_daemon = bind(&alpha, owner("beta")).unwrap();
        assert_eq!(same_daemon.load().await.unwrap(), Some(true));

        alpha.close().await.unwrap();
        beta.close().await.unwrap();
    }

    #[tokio::test]
    async fn damaged_saved_state_surfaces_load_and_save_errors() {
        let temp = tempfile::tempdir().unwrap();
        assert_hermetic(temp.path());
        let (storage, data) = open(&temp.path().join("data"));
        let saved = bind(&storage, owner("project")).unwrap();
        saved.save(true).await.unwrap();
        let connection =
            open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        assert_eq!(
            connection
                .execute(
                    "UPDATE daemon_config SET value = 'bad' WHERE key = 'dispatch'",
                    [],
                )
                .unwrap(),
            1
        );

        for error in [
            saved.load().await.unwrap_err(),
            saved.save(false).await.unwrap_err(),
        ] {
            assert!(matches!(
                error,
                store::StoreError::Backend(ref error)
                    if error.to_string().contains("damaged saved dispatch state")
            ));
        }
        let value: String = connection
            .query_row(
                "SELECT value FROM daemon_config WHERE key = 'dispatch'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(value, "bad");
        drop(connection);
        storage.close().await.unwrap();
    }
}
