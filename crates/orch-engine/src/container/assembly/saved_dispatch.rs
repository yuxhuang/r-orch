//! SQLite binding for the saved dispatch state. T24 owns its first use.

use crate::joined_controls::{Controls, ErrorClass, SaveEnd, Setting};
use crate::scheduler::stored::{AdmissionPolicy, Provider, Refresh};
use async_trait::async_trait;
use futures::future::BoxFuture;
use orch_core::error::{Error, Result};
use orch_core::store::{self, Caller, StoreError};
use orch_infra::data_dir::DataDir;
use orch_infra::sqlite::{
    DispatchEnd, SavedDispatch as StoredRow, SavedDispatchStore, SqliteStorage, migrations,
};
use std::sync::{Arc, Mutex, PoisonError};

use super::NativeReadError;
use super::launches::LaunchError;
use super::switch_writer::{Activation, Ended, Installed, SettledSwitch, StartChoice, SwitchPort};

use crate::maintenance::dispatch::{self, DataOrigin, SavedDispatch, StartupDispatch};

/// An optional step over the startup ticket's own storage answer, before the
/// switch writer consumes it. It answers the end that the writer gets. The
/// composer uses this in proofs, also to stand for an answer that does not
/// establish the effect.
pub type StartupReceipt = Box<dyn FnOnce(SaveEnd) -> BoxFuture<'static, SaveEnd> + Send>;

/// The build must distinguish a known error from a receipt still in custody
/// and from an effect that is not known.
#[derive(Debug, thiserror::Error)]
pub enum StartupSaveError {
    #[error(transparent)]
    Failed(#[from] StoreError),
    #[error("the start's dispatch save had no answer at the drain deadline")]
    Outstanding,
    /// The entered save ended and does not establish the effect. The build has
    /// not returned.
    #[error("the start's dispatch save ended with its effect unknown: {0}")]
    Undecided(StoreError),
}

/// R44 for a start of the inactive runtime. No production path calls these.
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
        let (saved, startup) = self.decide_dispatch(upgraded, requested).await?;
        if requested.is_some() {
            saved.save(startup.enabled).await?;
        } else {
            saved.save_for_start(startup.enabled).await?;
        }
        Ok(startup)
    }

    /// The composed form of [`Self::start_dispatch`]: the same decision, saved
    /// by the one switch writer under a ticket of the caller's `controls`. A
    /// fresh `on` loses to a Stop admitted before it enters storage and is then
    /// not saved, also with `Ok`: the caller looks at its stop before it lets
    /// anything be given out. An owed `off` is still saved before the cut. A
    /// save with no answer at the cut, or with an answer that does not establish
    /// the effect, stays in the runtime for exit custody. The second is
    /// answered at once: the caller keeps the build outstanding. Once per
    /// runtime.
    pub async fn serve_dispatch(
        &self,
        controls: Arc<Controls>,
        upgraded: bool,
        requested: Option<bool>,
        receipt: Option<StartupReceipt>,
    ) -> std::result::Result<StartupDispatch, StartupSaveError> {
        let (_, startup) = self.decide_dispatch(upgraded, requested).await?;
        let initial = if startup.enabled {
            Setting::On
        } else {
            Setting::Off
        };
        let choice = if requested.is_some() {
            StartChoice::Explicit
        } else {
            StartChoice::Automatic
        };
        let policy = AdmissionPolicy::new();
        match self
            .inner
            .install_switch(
                controls,
                policy,
                initial,
                choice,
                Activation::Composer,
                receipt,
            )
            .await?
        {
            (Installed::Serving(writer), port) => {
                assert!(
                    self.inner.launch_port.set(port).is_ok(),
                    "one served launch planner"
                );
                assert!(
                    self.inner.switch.set(writer).is_ok(),
                    "a runtime is served once"
                );
                Ok(startup)
            }
            (Installed::Failed(error), _) => Err(error.into()),
            (Installed::Outstanding(save), _) => {
                self.inner.keep_outstanding_save(save);
                Err(StartupSaveError::Outstanding)
            }
            (Installed::Undecided(save, error), _) => {
                self.inner.keep_outstanding_save(save);
                Err(StartupSaveError::Undecided(error))
            }
        }
    }

    /// Start the installed automatic launch loop once and wake it once, under
    /// the request gate. Inactive: nothing in production calls it.
    pub fn start_automatic_dispatch(&self) -> std::result::Result<(), LaunchError> {
        self.request_owner().admit(|owner| {
            if owner
                .switch_book
                .get()
                .is_some_and(|controls| controls.step(|_, seen| !seen.fresh()))
            {
                return Err(NativeReadError::Stopping.into());
            }
            owner.start_automatic()?;
            owner.wake_automatic();
            Ok(())
        })?
    }

    async fn decide_dispatch(
        &self,
        upgraded: bool,
        requested: Option<bool>,
    ) -> store::Result<(SavedDispatchStore, StartupDispatch)> {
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
        Ok((saved, startup))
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

/// The SQLite row and provider bound to the same authenticated owner.
pub(super) struct SavedRow {
    saved: SavedDispatchStore,
    owner: Caller,
    pub(super) provider: Arc<Provider<Arc<SqliteStorage>>>,
    policy: AdmissionPolicy,
    unsynced_on: Mutex<Option<StoredRow>>,
    startup_receipt: Mutex<Option<StartupReceipt>>,
}

impl SavedRow {
    pub(super) fn bind(
        storage: Arc<SqliteStorage>,
        owner: Caller,
        policy: AdmissionPolicy,
    ) -> store::Result<Self> {
        let saved = storage.saved_dispatch(owner.clone())?;
        let provider =
            Provider::bind(storage, owner.clone(), policy.clone()).ok_or(StoreError::Backend(
                orch_core::Error::other("switch provider requires its bound owner"),
            ))?;
        Ok(Self {
            saved,
            owner,
            provider: Arc::new(provider),
            policy,
            unsynced_on: Mutex::default(),
            startup_receipt: Mutex::default(),
        })
    }

    pub(super) async fn read_for_launch(&self) -> store::Result<Option<bool>> {
        self.saved.load().await
    }

    #[cfg(test)]
    pub(super) fn provider_revision(&self) -> Option<(bool, u64)> {
        self.provider.dispatch_revision()
    }

    pub(super) fn with_startup_receipt(mut self, receipt: Option<StartupReceipt>) -> Self {
        self.startup_receipt = Mutex::new(receipt);
        self
    }

    fn settle(&self, end: DispatchEnd) -> Ended {
        let mut exact = self
            .unsynced_on
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match end {
            DispatchEnd::Durable(row) => {
                *exact = None;
                (
                    SaveEnd::Durable {
                        revision: row.revision,
                    },
                    None,
                )
            }
            DispatchEnd::Unsynced(row) => {
                *exact = row.enabled.then_some(row);
                (
                    SaveEnd::Unsynced,
                    Some(StoreError::Backend(Error::other(
                        "the dispatch save committed and was not synced",
                    ))),
                )
            }
            DispatchEnd::NotCommitted(error) => {
                let class = if matches!(error, StoreError::Backend(_)) {
                    ErrorClass::Unknown
                } else {
                    ErrorClass::NotExecuted
                };
                (SaveEnd::NotCommitted { class }, Some(error))
            }
            DispatchEnd::NotEntered(error) => (SaveEnd::NotEntered, error),
            DispatchEnd::RefusedForGood(error) => (
                SaveEnd::Refused {
                    class: ErrorClass::NotExecuted,
                },
                Some(error),
            ),
            DispatchEnd::Undecided(error) => (SaveEnd::Undecided, Some(error)),
        }
    }
}

#[async_trait]
impl SwitchPort for SavedRow {
    async fn present(
        &self,
        value: bool,
        keep_origin: bool,
        enter: Box<dyn FnOnce() -> bool + Send>,
    ) -> Ended {
        let end = if keep_origin {
            self.saved.save_entered_for_start(value, enter).await
        } else {
            self.saved.save_entered(value, enter).await
        };
        let receipt = self
            .startup_receipt
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let mut ended = self.settle(end);
        if let Some(observe) = receipt {
            ended.0 = observe(ended.0).await;
        }
        ended
    }

    async fn sync_on(&self, enter: Box<dyn FnOnce() -> bool + Send>) -> Ended {
        let exact = *self
            .unsynced_on
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let Some(exact) = exact else {
            return (
                SaveEnd::NotEntered,
                Some(StoreError::Backend(orch_core::Error::other(
                    "missing unsynced dispatch revision",
                ))),
            );
        };
        self.settle(self.saved.sync_entered(exact, enter).await)
    }

    async fn refresh(&self, saved: SettledSwitch) -> store::Result<()> {
        let current = self.saved.current().await?;
        if current.map(|row: StoredRow| (row.enabled, row.revision))
            != Some((saved.enabled, saved.revision))
        {
            return Err(StoreError::Backend(orch_core::Error::other(
                "settled dispatch revision changed before refresh",
            )));
        }
        let mut policy = self.policy.clone();
        policy.dispatch = saved.enabled;
        match self
            .provider
            .refresh_dispatch(&self.owner, policy, saved.revision)
            .await?
        {
            Refresh::Fenced => Ok(()),
            Refresh::Unauthorized => Err(StoreError::Backend(orch_core::Error::other(
                "switch provider requires its bound owner",
            ))),
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use orch_core::{store::Principal, test_support::assert_hermetic};
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{ConnectionRole, StorageOptions, Synchronous, open_connection},
    };
    use std::path::Path;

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

    /// The real port over an invented database, for a test elsewhere that
    /// must witness the stored row.
    pub(in super::super) struct Invented {
        storage: Arc<SqliteStorage>,
        _temp: tempfile::TempDir,
    }

    impl Invented {
        pub(in super::super) fn open() -> Self {
            let temp = tempfile::tempdir().expect("a private database folder");
            assert_hermetic(temp.path());
            let (storage, _) = open(&temp.path().join("data"));
            Self {
                storage: Arc::new(storage),
                _temp: temp,
            }
        }

        pub(in super::super) fn port(&self, project: &str) -> SavedRow {
            SavedRow::bind(self.storage.clone(), owner(project), AdmissionPolicy::new())
                .expect("bind the port")
        }

        pub(in super::super) async fn saved(&self) -> Option<bool> {
            let row = bind(&self.storage, owner("reader")).expect("bind the row");
            row.load().await.expect("read the row")
        }

        pub(in super::super) async fn close(self) {
            self.storage
                .close()
                .await
                .expect("close the invented database");
        }
    }

    /// A committed save that was not synced answers with its own diagnostic,
    /// and only an `on` keeps the row a later sync has to match.
    #[tokio::test]
    async fn an_unsynced_end_carries_its_own_diagnostic() {
        let invented = Invented::open();
        let port = invented.port("unsynced-proof");
        for enabled in [true, false] {
            port.saved.save(enabled).await.expect("save the switch");
            let row = port.saved.current().await.expect("read the row");
            let (end, failure) = port.settle(DispatchEnd::Unsynced(row.expect("a saved row")));
            assert!(matches!(end, SaveEnd::Unsynced), "{enabled}");
            assert!(
                matches!(
                    failure,
                    Some(StoreError::Backend(ref error))
                        if error.to_string().contains("committed and was not synced")
                ),
                "{enabled}"
            );
            let kept = port.unsynced_on.lock().expect("the kept row").is_some();
            assert_eq!(kept, enabled);
        }
        drop(port);
        invented.close().await;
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
