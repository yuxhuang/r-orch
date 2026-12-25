//! The saved dispatch state (R44), the `dispatch` row of `daemon_config`, whose
//! value is the text `on` or `off`. The daemon's dispatch binding is inactive.
//!
//! The row is daemon-wide, and no diagnostic view shows it (R74). The policy
//! that decides what to save is the engine's `maintenance::dispatch`.
use super::daemon::Evidence;
use super::*;
use rusqlite::{OptionalExtension, Transaction, params};
use std::sync::OnceLock;

const KEY: &str = "dispatch";

/// The bytes of the longest canonical value, `off`.
const VALUE_BYTES: i64 = 3;

fn encode(enabled: bool) -> &'static str {
    if enabled { "on" } else { "off" }
}

/// The stored row: whether dispatch is on, and its revision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Row {
    revision: i64,
    enabled: bool,
}

/// What one save found and what it leaves. They are equal when the state was
/// already stored.
#[derive(Debug, Clone, Copy)]
struct Change {
    before: Option<Row>,
    after: Row,
}

/// The read-back of one save after an unknown COMMIT.
struct DispatchEvidence {
    change: Arc<OnceLock<Change>>,
}

#[async_trait]
impl Evidence for DispatchEvidence {
    async fn committed(&self, snapshot: &Snapshot) -> store::Result<bool> {
        let found = snapshot.call(|view| read(view.tx)).await?;
        // Only a unit that returned reaches COMMIT, and it has staged this.
        let change = self
            .change
            .get()
            .ok_or_else(|| backend("no staged dispatch state"))?;
        // The predecessor first: an equal save wrote nothing, so the row it
        // left unchanged is no proof of a commit.
        if found == change.before {
            Ok(false)
        } else if found == Some(change.after) {
            Ok(true)
        } else {
            Err(backend("undecided dispatch state"))
        }
    }
}

/// The saved dispatch state, bound to one storage and to the local owner that
/// composition supplies. Only [`SqliteStorage::saved_dispatch`] makes one, and
/// neither operation takes a caller.
#[derive(Clone)]
pub struct SavedDispatchStore {
    storage: SqliteStorage,
    caller: Caller,
}

impl SqliteStorage {
    /// `caller` must be an owner. Any other principal is refused here, before
    /// anything is admitted. Its project does not select the row.
    pub fn saved_dispatch(&self, caller: Caller) -> store::Result<SavedDispatchStore> {
        super::outbound::owner(&caller)?;
        Ok(SavedDispatchStore {
            storage: self.clone(),
            caller,
        })
    }
}

impl SavedDispatchStore {
    /// Whether dispatch was saved as on. `None` only when no state was ever
    /// saved: a damaged row is an error.
    pub async fn load(&self) -> store::Result<Option<bool>> {
        self.storage
            .snapshot(self.caller.clone())
            .await?
            .call(|view| Ok(read(view.tx)?.map(|row| row.enabled)))
            .await
    }

    /// Replace the saved state in one settled Maintenance transaction. A first
    /// save stores revision 1 and the other state increments it. The state
    /// already stored changes nothing.
    ///
    /// An error does not prove that nothing was stored: load again, or save the
    /// same state again. The commit is as durable as the storage's
    /// `synchronous` setting makes it.
    pub async fn save(&self, enabled: bool) -> store::Result<()> {
        let change = Arc::new(OnceLock::new());
        let staged = change.clone();
        let (result, _) = self
            .storage
            .daemon_write(
                self.caller.clone(),
                store::Lane::Maintenance,
                Box::new(move |unit| {
                    // The writer runs a unit once, so nothing is staged twice.
                    let _ = staged.set(unit.replace_dispatch(enabled)?);
                    Ok(())
                }),
                Arc::new(DispatchEvidence { change }),
            )
            .await;
        result
    }
}

impl Unit<'_, '_> {
    /// Damage and an exhausted revision refuse the replacement and keep the row.
    fn replace_dispatch(&mut self, enabled: bool) -> store::Result<Change> {
        port(self.ensure_committable())?;
        let result = replace(self.tx, enabled);
        self.observed(result)
    }
}

/// Persist the R44 reset inside the caller's completion transaction.
pub(in crate::sqlite) fn save_dispatch_off(tx: &Transaction<'_>) -> Result<()> {
    let change = replace(tx, false)?;
    if change.before != Some(change.after) && read(tx)? != Some(change.after) {
        return Err(backend("dispatch reset did not persist in the transaction").into());
    }
    Ok(())
}

fn replace(tx: &Transaction<'_>, enabled: bool) -> Result<Change> {
    let before = read(tx)?;
    if let Some(row) = before
        && row.enabled == enabled
    {
        return Ok(Change { before, after: row });
    }
    let revision = match before {
        None => 1,
        Some(row) => row
            .revision
            .checked_add(1)
            .ok_or(SqliteError::Store(StoreError::CounterExhausted))?,
    };
    tx.execute(
        "INSERT INTO daemon_config(key, value, revision) VALUES(?1, ?2, ?3)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value, revision = excluded.revision",
        params![KEY, encode(enabled), revision],
    )?;
    Ok(Change {
        before,
        after: Row { revision, enabled },
    })
}

/// `None` only when the row is absent. Anything but `on` or `off` at a positive
/// revision is damage.
fn read(tx: &Transaction<'_>) -> Result<Option<Row>> {
    let stored = tx
        .query_row(
            "SELECT CASE WHEN octet_length(value) <= ?2 THEN value END, revision
               FROM daemon_config WHERE key = ?1",
            params![KEY, VALUE_BYTES],
            |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, i64>(1)?)),
        )
        .optional()?;
    let Some((value, revision)) = stored else {
        return Ok(None);
    };
    value
        .and_then(|text| [false, true].into_iter().find(|&on| encode(on) == text))
        .filter(|_| revision >= 1)
        .map(|enabled| Some(Row { revision, enabled }))
        .ok_or_else(|| SqliteError::Store(backend("damaged saved dispatch state")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_dir::DataDir;
    use crate::sqlite::test_support::{self, CommitControl, CommitFault};
    use orch_core::store::Principal;
    use rusqlite::Connection;
    use std::sync::atomic::AtomicUsize;

    fn owner() -> Caller {
        Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    struct Fixture {
        storage: SqliteStorage,
        control: CommitControl,
        saved: SavedDispatchStore,
        data: Arc<DataDir>,
        _temp: tempfile::TempDir,
    }

    fn fixture_with(options: StorageOptions) -> Fixture {
        let (temp, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let (storage, control) = test_support::open(data.clone(), options).unwrap();
        let saved = storage.saved_dispatch(owner()).unwrap();
        Fixture {
            storage,
            control,
            saved,
            data,
            _temp: temp,
        }
    }

    fn fixture() -> Fixture {
        fixture_with(StorageOptions::default())
    }

    impl Fixture {
        /// A connection of the test's own, to damage the row and to see it.
        fn raw(&self) -> Connection {
            Connection::open(self.data.database_path()).unwrap()
        }

        fn put(&self, value: &str, revision: i64) {
            self.raw()
                .execute(
                    "INSERT OR REPLACE INTO daemon_config(key, value, revision) VALUES(?1, ?2, ?3)",
                    params![KEY, value, revision],
                )
                .unwrap();
        }

        fn row(&self) -> Option<(String, i64)> {
            self.raw()
                .query_row(
                    "SELECT value, revision FROM daemon_config WHERE key = ?1",
                    [KEY],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()
                .unwrap()
        }

        /// The stored bytes in hex and the revision. It also reads a value
        /// that is not text.
        fn encoded(&self) -> (String, i64) {
            self.raw()
                .query_row(
                    "SELECT hex(value), revision FROM daemon_config WHERE key = ?1",
                    [KEY],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .unwrap()
        }

        async fn close(self) {
            self.storage.close().await.unwrap();
        }
    }

    fn stored(value: &str, revision: i64) -> Option<(String, i64)> {
        Some((value.into(), revision))
    }

    /// The mapped answer to a stored value that cannot be converted. A refused
    /// admission or an expired snapshot answers differently.
    const UNCONVERTED: &str = "SQLite storage operation failed";

    /// The attempts that one storage operation gets while it is refused.
    const ADMISSION_ATTEMPTS: usize = 5;

    /// The storage answers `overloaded` to a call that it did not admit in time,
    /// as it may on a busy host. Ask again, up to [`ADMISSION_ATTEMPTS`] times.
    /// Every other outcome is returned at once, and `overloaded` to the last
    /// attempt fails the test, also where any error would satisfy the caller.
    async fn admitted<T, F>(
        what: impl std::fmt::Debug,
        operation: impl Fn() -> F,
    ) -> store::Result<T>
    where
        F: Future<Output = store::Result<T>>,
    {
        for _ in 0..ADMISSION_ATTEMPTS {
            match operation().await {
                Err(StoreError::Backend(error)) if error.to_string() == "overloaded" => {}
                outcome => return outcome,
            }
        }
        panic!("{what:?}: overloaded in all {ADMISSION_ATTEMPTS} attempts");
    }

    #[tokio::test]
    async fn saves_keep_exact_text_at_a_revision_that_counts_changes() {
        let fixture = fixture();
        assert_eq!(fixture.saved.load().await.unwrap(), None);
        for (enabled, value, revision) in [
            (false, "off", 1),
            (false, "off", 1),
            (true, "on", 2),
            (true, "on", 2),
            (false, "off", 3),
        ] {
            fixture.saved.save(enabled).await.unwrap();
            assert_eq!(fixture.row(), stored(value, revision));
            assert_eq!(fixture.saved.load().await.unwrap(), Some(enabled));
        }
        fixture.close().await;
    }

    #[tokio::test]
    async fn a_damaged_row_is_refused_and_never_overwritten() {
        let fixture = fixture();
        let long = "on".repeat(1 << 19);
        for (value, revision) in [
            ("", 1),
            ("ON", 1),
            ("Off", 1),
            ("on ", 1),
            (" off", 1),
            ("true", 1),
            ("1", 1),
            ("\"off\"", 1),
            (long.as_str(), 1),
            ("on", 0),
            ("off", -1),
        ] {
            fixture.put(value, revision);
            let label = (&value[..value.len().min(8)], revision);
            let loaded = admitted(label, || fixture.saved.load()).await;
            let error = loaded.unwrap_err().to_string();
            assert!(
                error.contains("damaged saved dispatch state"),
                "{label:?}: {error}"
            );
            for enabled in [true, false] {
                let saved = admitted((label, enabled), || fixture.saved.save(enabled)).await;
                let error = saved.unwrap_err().to_string();
                assert!(
                    error.contains("damaged saved dispatch state"),
                    "{label:?}: {error}"
                );
            }
            assert_eq!(fixture.row(), stored(value, revision), "{label:?}");
        }
        // Text that is not UTF-8 cannot be read, which is not absence.
        fixture
            .raw()
            .execute(
                "UPDATE daemon_config SET value = CAST(x'6fff' AS TEXT) WHERE key = ?1",
                [KEY],
            )
            .unwrap();
        // The revision is still that of the last case above.
        let unreadable = ("6FFF".to_owned(), -1);
        assert_eq!(fixture.encoded(), unreadable);
        let loaded = admitted("load", || fixture.saved.load()).await;
        assert!(
            matches!(&loaded, Err(StoreError::Backend(error)) if error.to_string() == UNCONVERTED),
            "{loaded:?}"
        );
        for enabled in [true, false] {
            let saved = admitted(enabled, || fixture.saved.save(enabled)).await;
            assert!(
                matches!(&saved, Err(StoreError::Backend(error)) if error.to_string() == UNCONVERTED),
                "save of {enabled}: {saved:?}"
            );
        }
        assert_eq!(fixture.encoded(), unreadable);
        fixture.close().await;
    }

    #[tokio::test]
    async fn an_exhausted_revision_keeps_its_state_and_refuses_another() {
        let fixture = fixture();
        fixture.put("on", i64::MAX);
        assert_eq!(fixture.saved.load().await.unwrap(), Some(true));
        fixture.saved.save(true).await.unwrap();
        assert!(matches!(
            fixture.saved.save(false).await,
            Err(StoreError::CounterExhausted)
        ));
        assert_eq!(fixture.row(), stored("on", i64::MAX));
        fixture.close().await;
    }

    #[tokio::test]
    async fn only_an_owner_gets_the_saved_dispatch_state() {
        let fixture = fixture();
        for principal in [
            Principal::Worker {
                identity: "synthetic".into(),
            },
            Principal::Task {
                identity: "synthetic".into(),
                task: "t".into(),
                run: "r".into(),
                lineage: "l".into(),
                epoch: 1,
            },
        ] {
            let caller = Caller {
                project: "p".into(),
                principal,
            };
            assert!(matches!(
                fixture.storage.saved_dispatch(caller),
                Err(StoreError::Unrepresentable)
            ));
        }
        assert_eq!(fixture.row(), None);
        fixture.close().await;
    }

    /// Each predecessor, with a hidden COMMIT and a hidden ROLLBACK. An equal
    /// save wrote nothing, so neither is reported as a commit of it.
    #[tokio::test]
    async fn an_unknown_commit_is_settled_from_the_predecessor_and_successor() {
        use CommitFault::{CommittedUnknown, RolledBackUnknown};
        for (before, saved, fault, succeeds, after) in [
            (None, true, CommittedUnknown, true, stored("on", 1)),
            (None, true, RolledBackUnknown, false, None),
            (Some(false), true, CommittedUnknown, true, stored("on", 2)),
            (Some(true), false, CommittedUnknown, true, stored("off", 2)),
            (
                Some(false),
                true,
                RolledBackUnknown,
                false,
                stored("off", 1),
            ),
            (Some(true), true, CommittedUnknown, false, stored("on", 1)),
            (Some(true), true, RolledBackUnknown, false, stored("on", 1)),
        ] {
            let label = (before, saved, fault);
            let fixture = fixture();
            if let Some(before) = before {
                fixture.saved.save(before).await.unwrap();
            }
            fixture.control.arm(fault).unwrap();
            let result = await_test_result(
                &fixture.storage,
                "the reconciled save",
                fixture.saved.save(saved),
            )
            .await;
            match result {
                Ok(()) => assert!(succeeds, "{label:?}"),
                Err(error) => {
                    assert!(!succeeds, "{label:?}: {error}");
                    assert!(
                        error.to_string().contains("daemon write did not commit"),
                        "{label:?}: {error}"
                    );
                }
            }
            // The COMMIT of the save consumed the fault.
            fixture.control.arm(fault).expect("the fault was consumed");
            assert_eq!(fixture.row(), after, "{label:?}");
            fixture.close().await;
        }
    }

    /// After an unknown COMMIT, a row that is neither the predecessor nor the
    /// successor settles nothing: the save waits until the storage stops.
    #[tokio::test]
    async fn another_or_an_unreadable_row_leaves_the_save_undecided() {
        for found in ["off", "damaged"] {
            let mut once = true;
            let asks = Arc::new(AtomicUsize::new(0));
            let asked = asks.clone();
            let fixture = fixture_with(StorageOptions {
                writer_commit_probe: Some(Box::new(move |tx| {
                    if !std::mem::take(&mut once) {
                        return None;
                    }
                    tx.execute_batch("COMMIT").unwrap();
                    tx.execute(
                        "UPDATE daemon_config SET value = ?1 WHERE key = ?2",
                        [found, KEY],
                    )
                    .unwrap();
                    Some(Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR),
                        None,
                    )))
                })),
                daemon_ask_probe: Some(Arc::new(move || {
                    asked.fetch_add(1, Ordering::SeqCst);
                })),
                ..Default::default()
            });
            let saved = fixture.saved.clone();
            let save = tokio::spawn(async move { saved.save(true).await });
            await_test_result(&fixture.storage, "a second ask", async {
                while asks.load(Ordering::SeqCst) < 2 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await;
            assert!(!save.is_finished(), "{found}");
            fixture.storage.close().await.unwrap();
            let result = tokio::time::timeout(TEST_WAIT, save)
                .await
                .expect("the stop ends the wait")
                .unwrap();
            assert!(result.is_err(), "{found}");
            assert_eq!(fixture.row(), stored(found, 1), "{found}");
        }
    }
}
