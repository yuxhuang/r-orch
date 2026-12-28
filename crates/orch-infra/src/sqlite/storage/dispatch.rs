//! The saved dispatch state (R44), the `dispatch` row of `daemon_config`, whose
//! value is the text `on` or `off`. The optional `dispatch-reason` row records
//! why it was turned off. The daemon's dispatch binding is inactive.
//!
//! The row is daemon-wide, and no diagnostic view shows it (R74). The policy
//! that decides what to save is the engine's `maintenance::dispatch`.
use super::daemon::Evidence;
use super::*;
use rusqlite::{OptionalExtension, Transaction, params};
use std::sync::OnceLock;

const KEY: &str = "dispatch";
const REASON_KEY: &str = "dispatch-reason";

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct OriginRow {
    reason: &'static str,
    revision: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct State {
    switch: Row,
    origin: Option<OriginRow>,
}

#[derive(Clone, Copy)]
enum OriginChange {
    Preserve,
    Set(Option<&'static str>),
}

/// What one save found and what it leaves, including the optional origin.
#[derive(Debug, Clone, Copy)]
struct Change {
    before: Option<State>,
    after: State,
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
        // The predecessor first: an equal save leaves the row as it found it,
        // which is no proof of a commit.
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
        Ok(self.load_with_origin().await?.map(|(enabled, _)| enabled))
    }

    /// Load the switch and its optional canonical import or restore origin
    /// from the same snapshot.
    pub async fn load_with_origin(&self) -> store::Result<Option<(bool, Option<&'static str>)>> {
        self.storage
            .snapshot(self.caller.clone())
            .await?
            .call(|view| {
                Ok(read(view.tx)?
                    .map(|state| (state.switch.enabled, state.origin.map(|row| row.reason))))
            })
            .await
    }

    /// Replace the saved state in one settled Maintenance transaction. A first
    /// save stores revision 1 and the other state increments it. The state
    /// already stored is written again at its revision. An explicit save clears
    /// the origin even when the switch value is unchanged.
    ///
    /// The COMMIT syncs the log whatever `synchronous` is configured, and open
    /// readers do not hold it back.
    ///
    /// An error does not prove that nothing was stored: load again, or save the
    /// same state again.
    pub async fn save(&self, enabled: bool) -> store::Result<()> {
        self.save_with_origin(enabled, OriginChange::Set(None))
            .await
    }

    /// Durably settle an automatic startup choice without clearing its origin.
    pub async fn save_for_start(&self, enabled: bool) -> store::Result<()> {
        self.save_with_origin(enabled, OriginChange::Preserve).await
    }

    async fn save_with_origin(&self, enabled: bool, origin: OriginChange) -> store::Result<()> {
        let change = Arc::new(OnceLock::new());
        let staged = change.clone();
        let (result, _) = self
            .storage
            .daemon_write_synced(
                self.caller.clone(),
                store::Lane::Maintenance,
                Box::new(move |unit| {
                    // The writer runs a unit once, so nothing is staged twice.
                    let _ = staged.set(unit.replace_dispatch(enabled, origin)?);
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
    fn replace_dispatch(&mut self, enabled: bool, origin: OriginChange) -> store::Result<Change> {
        port(self.ensure_committable())?;
        let result = replace(self.tx, enabled, origin, true);
        self.observed(result)
    }
}

/// Write the stored row again, so that the COMMIT has a page to sync. An UPDATE
/// that changes no byte writes none (SQLite 3.24.0), so the row is deleted and
/// inserted.
fn rewrite(tx: &Transaction<'_>, row: Row) -> Result<()> {
    tx.execute("DELETE FROM daemon_config WHERE key = ?1", [KEY])?;
    tx.execute(
        "INSERT INTO daemon_config(key, value, revision) VALUES(?1, ?2, ?3)",
        params![KEY, encode(row.enabled), row.revision],
    )?;
    Ok(())
}

/// Persist an R44 reset inside the caller's completion transaction. Import and
/// restore supply their origin. A migration keeps any existing origin.
pub(in crate::sqlite) fn save_dispatch_off(
    tx: &Transaction<'_>,
    reason: Option<&'static str>,
) -> Result<()> {
    let origin = match reason {
        Some(reason) => OriginChange::Set(Some(canonical_origin(reason)?)),
        None => OriginChange::Preserve,
    };
    replace(tx, false, origin, false)?;
    Ok(())
}

fn replace(
    tx: &Transaction<'_>,
    enabled: bool,
    origin: OriginChange,
    sync_equal: bool,
) -> Result<Change> {
    let before = read(tx)?;
    let prior_switch = before.map(|state| state.switch);
    let switch = match prior_switch {
        Some(row) if row.enabled == enabled => {
            if sync_equal {
                rewrite(tx, row)?;
            }
            row
        }
        previous => {
            let revision = next_revision(previous.map(|row| row.revision))?;
            write_row(tx, KEY, encode(enabled), revision)?;
            Row { revision, enabled }
        }
    };

    let prior_origin = before.and_then(|state| state.origin);
    let reason = match origin {
        OriginChange::Preserve => prior_origin.map(|row| row.reason),
        OriginChange::Set(reason) => reason,
    };
    let origin = match (prior_origin, reason) {
        (Some(row), Some(reason)) if row.reason == reason => Some(row),
        (previous, Some(reason)) => {
            let revision = next_revision(previous.map(|row| row.revision))?;
            write_row(tx, REASON_KEY, reason, revision)?;
            Some(OriginRow { reason, revision })
        }
        (Some(_), None) => {
            tx.execute("DELETE FROM daemon_config WHERE key = ?1", [REASON_KEY])?;
            None
        }
        (None, None) => None,
    };
    let after = State { switch, origin };
    if read(tx)? != Some(after) {
        return Err(backend("dispatch state did not persist in the transaction").into());
    }
    Ok(Change { before, after })
}

fn next_revision(previous: Option<i64>) -> Result<i64> {
    previous
        .unwrap_or(0)
        .checked_add(1)
        .ok_or(SqliteError::Store(StoreError::CounterExhausted))
}

fn write_row(tx: &Transaction<'_>, key: &str, value: &str, revision: i64) -> Result<()> {
    tx.execute(
        "INSERT INTO daemon_config(key, value, revision) VALUES(?1, ?2, ?3)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value, revision = excluded.revision",
        params![key, value, revision],
    )?;
    Ok(())
}

fn canonical_origin(value: &str) -> Result<&'static str> {
    match value {
        "import" => Ok("import"),
        "restore" => Ok("restore"),
        _ => Err(backend("damaged saved dispatch origin").into()),
    }
}

fn read_value(
    tx: &Transaction<'_>,
    key: &str,
    max_bytes: i64,
) -> Result<Option<(Option<String>, i64)>> {
    Ok(tx
        .query_row(
            "SELECT CASE WHEN octet_length(value) <= ?2 THEN value END, revision
               FROM daemon_config WHERE key = ?1",
            params![key, max_bytes],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?)
}

/// Both keys are read in one transaction. An origin requires a saved off
/// switch. A legacy switch with no origin remains a valid saved state.
fn read(tx: &Transaction<'_>) -> Result<Option<State>> {
    let switch = match read_value(tx, KEY, VALUE_BYTES)? {
        None => None,
        Some((value, revision)) => {
            let enabled = match (value.as_deref(), revision) {
                (Some("on"), 1..) => true,
                (Some("off"), 1..) => false,
                _ => return Err(backend("damaged saved dispatch state").into()),
            };
            Some(Row { revision, enabled })
        }
    };
    let origin = match read_value(tx, REASON_KEY, 7)? {
        None => None,
        Some((Some(value), revision)) if revision >= 1 => Some(OriginRow {
            reason: canonical_origin(&value)?,
            revision,
        }),
        _ => return Err(backend("damaged saved dispatch origin").into()),
    };
    if origin.is_some() && !matches!(switch, Some(Row { enabled: false, .. })) {
        return Err(backend("saved dispatch origin requires dispatch off").into());
    }
    Ok(switch.map(|switch| State { switch, origin }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_dir::DataDir;
    use crate::sqlite::test_support::{self, CommitControl, CommitFault};
    use crate::sqlite::writer::CommitProbe;
    use crate::sqlite::{RetryCode, WriteOutcome};
    use orch_core::store::CommitEvidence;
    use orch_core::store::Principal;
    use rusqlite::Connection;
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize};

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
    async fn equal_explicit_save_reconciles_origin_removal() {
        use CommitFault::{CommittedUnknown, RolledBackUnknown};
        for (fault, commits) in [(CommittedUnknown, true), (RolledBackUnknown, false)] {
            let fixture = fixture();
            orch_core::test_support::assert_hermetic(fixture._temp.path());
            {
                let mut conn = fixture.raw();
                let tx = conn.transaction().expect("begin synthetic import reset");
                save_dispatch_off(&tx, Some("import")).expect("write the pair");
                tx.commit().expect("commit the import reset");
            }
            fixture
                .saved
                .save_for_start(false)
                .await
                .expect("settle startup");
            assert_eq!(
                fixture
                    .saved
                    .load_with_origin()
                    .await
                    .expect("load imported state"),
                Some((false, Some("import")))
            );
            fixture
                .control
                .arm(fault)
                .expect("inject an uncertain commit");
            let saved = await_test_result(
                &fixture.storage,
                "an equal save with origin removal",
                fixture.saved.save(false),
            )
            .await;
            assert_eq!(saved.is_ok(), commits, "{saved:?}");
            assert_eq!(fixture.row(), stored("off", 1));
            assert_eq!(
                fixture
                    .saved
                    .load_with_origin()
                    .await
                    .expect("load settled pair"),
                Some((false, if commits { None } else { Some("import") }))
            );
            fixture.close().await;
        }
    }

    #[tokio::test]
    async fn damages_in_dispatch_origin_refuse_reads_and_saves() {
        let fixture = fixture();
        orch_core::test_support::assert_hermetic(fixture._temp.path());
        for (switch, reason, revision) in [
            (Some("off"), "unknown", 1),
            (Some("off"), "RESTORE", 1),
            (Some("off"), "restore", 0),
            (Some("off"), "restore ", 1),
            (Some("on"), "import", 1),
            (None, "restore", 1),
        ] {
            let conn = fixture.raw();
            conn.execute("DELETE FROM daemon_config WHERE key = ?1", [KEY])
                .expect("remove the previous synthetic switch");
            if let Some(value) = switch {
                fixture.put(value, 1);
            }
            conn.execute(
                "INSERT OR REPLACE INTO daemon_config(key, value, revision) VALUES(?1, ?2, ?3)",
                params![REASON_KEY, reason, revision],
            )
            .expect("inject a malformed pair");
            for error in [
                fixture
                    .saved
                    .load()
                    .await
                    .expect_err("refuse a damaged load"),
                fixture
                    .saved
                    .save(false)
                    .await
                    .expect_err("refuse a damaged save"),
            ] {
                assert!(error.to_string().contains("dispatch origin"), "{error}");
            }
            let retained: (String, i64) = conn
                .query_row(
                    "SELECT value, revision FROM daemon_config WHERE key = ?1",
                    [REASON_KEY],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .expect("read the unchanged raw origin");
            assert_eq!(retained, (reason.into(), revision));
            assert_eq!(fixture.row(), switch.and_then(|value| stored(value, 1)));
        }
        fixture.close().await;
    }

    /// The `synchronous` level under which each COMMIT of the writer ran.
    type Levels = Arc<Mutex<Vec<i64>>>;

    const NORMAL: i64 = 1;
    const FULL: i64 = 2;

    /// Records the level of each COMMIT. While `fail` is set, one COMMIT also
    /// does what SQLite does when its sync fails: it rolls back and answers the
    /// error, although the frames can already be in the log.
    fn committing(levels: Levels, fail: Arc<AtomicBool>) -> CommitProbe {
        Box::new(move |tx| {
            let level = tx
                .pragma_query_value(None, "synchronous", |row| row.get(0))
                .expect("read the writer synchronous level at COMMIT");
            levels
                .lock()
                .expect("lock the observed COMMIT levels")
                .push(level);
            fail.swap(false, Ordering::SeqCst).then(|| {
                tx.execute_batch("ROLLBACK")
                    .expect("simulate rollback before the COMMIT sync");
                Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR_FSYNC),
                    None,
                ))
            })
        })
    }

    /// A write that is not a save of the dispatch state, with no admission
    /// deadline for a busy host to miss.
    async fn ordinary_write(storage: &SqliteStorage) -> store::Result<()> {
        storage
            .retained_write(owner(), store::Lane::Entities, None)
            .attempt(Box::new(|_| Ok(())))
            .await?
            .result
    }

    /// The levels of the commits that `operation` made.
    async fn levels_of<T>(levels: &Levels, operation: impl Future<Output = T>) -> (T, Vec<i64>) {
        levels
            .lock()
            .expect("lock the COMMIT observations before the operation")
            .clear();
        let answer = operation.await;
        let seen = std::mem::take(
            &mut *levels
                .lock()
                .expect("lock the COMMIT observations after the operation"),
        );
        (answer, seen)
    }

    #[tokio::test]
    async fn only_a_save_commits_at_full_and_the_configured_level_returns() {
        for (synchronous, configured) in [(Synchronous::Normal, NORMAL), (Synchronous::Full, FULL)]
        {
            let levels = Levels::default();
            let fixture = fixture_with(StorageOptions {
                synchronous,
                writer_commit_probe: Some(committing(levels.clone(), Arc::default())),
                ..Default::default()
            });
            // A change, then an equal save.
            for _ in 0..2 {
                let (saved, seen) = levels_of(&levels, fixture.saved.save(false)).await;
                saved.expect("save dispatch off at FULL");
                assert_eq!(seen, [FULL], "{synchronous:?}");
                let (written, seen) = levels_of(&levels, ordinary_write(&fixture.storage)).await;
                written.expect("ordinary write uses the restored synchronous level");
                assert_eq!(seen, [configured], "{synchronous:?}");
            }
            // A save that is refused before its COMMIT.
            fixture.put("damaged", 1);
            fixture
                .saved
                .save(true)
                .await
                .expect_err("refuse the damaged saved switch");
            let (written, seen) = levels_of(&levels, ordinary_write(&fixture.storage)).await;
            written.expect("ordinary write still succeeds after the refused save");
            assert_eq!(seen, [configured], "{synchronous:?}");
            fixture.close().await;
        }
    }

    /// An identical UPDATE writes no page, so its COMMIT would have nothing to
    /// sync. `data_version` moves when another connection wrote to the log.
    #[tokio::test]
    async fn an_equal_save_writes_its_row_again_at_the_same_revision() {
        let fixture = fixture();
        fixture
            .saved
            .save(false)
            .await
            .expect("seed the off value for the equal-save fixture");
        let watcher = fixture.raw();
        let version = || {
            watcher
                .pragma_query_value(None, "data_version", |row| row.get::<_, i64>(0))
                .expect("read the observer's SQLite data version")
        };
        let before = version();
        fixture
            .saved
            .save(false)
            .await
            .expect("save the equal off value again");
        assert_ne!(version(), before);
        assert_eq!(fixture.row(), stored("off", 1));
        fixture.close().await;
    }

    /// A save needs no checkpoint, so a reader that holds an older view does not
    /// fail it.
    #[tokio::test]
    async fn a_pinned_reader_does_not_hold_back_a_save() {
        let fixture = fixture();
        fixture
            .saved
            .save(true)
            .await
            .expect("save the value for the pinned reader");
        let reader = fixture.raw();
        reader
            .execute_batch("BEGIN")
            .expect("begin the pinned reader transaction");
        let read = || {
            reader
                .query_row(
                    "SELECT value FROM daemon_config WHERE key = ?1",
                    [KEY],
                    |row| row.get::<_, String>(0),
                )
                .expect("read the old switch in the pinned snapshot")
        };
        assert_eq!(read(), "on");
        fixture
            .saved
            .save(false)
            .await
            .expect("save off while the reader is pinned");
        fixture
            .saved
            .save(false)
            .await
            .expect("save the equal off value while the reader is pinned");
        assert_eq!(read(), "on");
        assert_eq!(fixture.row(), stored("off", 2));
        fixture.close().await;
    }

    /// The failed save is an unknown COMMIT, settled by the evidence, and it is
    /// no success for a change or for an equal save. The repeat writes again.
    #[tokio::test]
    async fn a_failed_sync_at_commit_is_unknown_and_never_a_success() {
        for enabled in [true, false] {
            let levels = Levels::default();
            let fail = Arc::new(AtomicBool::new(false));
            let asks = Arc::new(AtomicUsize::new(0));
            let asked = asks.clone();
            let fixture = fixture_with(StorageOptions {
                writer_commit_probe: Some(committing(levels.clone(), fail.clone())),
                daemon_ask_probe: Some(Arc::new(move || {
                    asked.fetch_add(1, Ordering::SeqCst);
                })),
                ..Default::default()
            });
            fixture
                .saved
                .save(false)
                .await
                .expect("seed dispatch off before the injected COMMIT failure");

            fail.store(true, Ordering::SeqCst);
            let error = fixture
                .saved
                .save(enabled)
                .await
                .expect_err("the simulated COMMIT failure refuses the save")
                .to_string();
            assert!(!fail.load(Ordering::SeqCst), "the fault was not reached");
            assert!(
                error.contains("daemon write did not commit"),
                "{enabled}: {error}"
            );
            assert!(asks.load(Ordering::SeqCst) >= 1, "{enabled}");
            assert_eq!(fixture.row(), stored("off", 1), "{enabled}");
            let (written, seen) = levels_of(&levels, ordinary_write(&fixture.storage)).await;
            written.expect("ordinary write succeeds after the simulated rollback");
            assert_eq!(seen, [NORMAL], "{enabled}");

            let (saved, seen) = levels_of(&levels, fixture.saved.save(enabled)).await;
            saved.expect("a fresh save succeeds after the simulated rollback");
            assert_eq!(seen, [FULL], "{enabled}");
            let expected = if enabled {
                stored("on", 2)
            } else {
                stored("off", 1)
            };
            assert_eq!(fixture.row(), expected, "{enabled}");
            fixture.close().await;
        }
    }

    /// Evidence that the team of a failed write is stored.
    struct TeamStored;

    #[async_trait::async_trait]
    impl orch_core::store::CommitEvidence for TeamStored {
        async fn committed(
            &self,
            snapshot: &dyn orch_core::store::ReadSnapshot,
        ) -> store::Result<bool> {
            Ok(snapshot
                .get(orch_core::store::EntityKind::Team, "uncertain")
                .await?
                .is_some())
        }
    }

    /// A write that creates one invented team and counts its callback.
    fn creating(calls: &Arc<AtomicUsize>) -> orch_core::store::WriteWork {
        let calls = calls.clone();
        let team = serde_json::from_value(serde_json::json!({
            "id": "uncertain", "name": "uncertain", "status": "active", "members": [],
            "task_pool": [], "lead_agent_id": "a", "created_at": "opaque",
            "updated_at": "opaque", "config": {"auto_claim": false}
        }))
        .expect("the invented team decodes");
        Box::new(move |unit| {
            calls.fetch_add(1, Ordering::SeqCst);
            unit.create(orch_core::store::Entity::Team(Box::new(team)))
                .map(|_| ())
        })
    }

    /// R51, E687: at FULL the retained receipt of a failed sync is unknown, and
    /// nothing is submitted again until it is reconciled. At NORMAL the same
    /// fault is a proven rollback that may be submitted at once.
    #[tokio::test]
    async fn a_failed_sync_of_a_retained_write_at_full_waits_for_reconciliation() {
        for (synchronous, configured, unknown) in [
            (Synchronous::Full, FULL, true),
            (Synchronous::Normal, NORMAL, false),
        ] {
            let levels = Levels::default();
            let fail = Arc::new(AtomicBool::new(false));
            let fixture = fixture_with(StorageOptions {
                synchronous,
                writer_commit_probe: Some(committing(levels.clone(), fail.clone())),
                ..Default::default()
            });
            let calls = Arc::new(AtomicUsize::new(0));
            let mut write = fixture
                .storage
                .retained_write(owner(), store::Lane::Entities, None);

            fail.store(true, Ordering::SeqCst);
            let (attempt, seen) = levels_of(&levels, write.attempt(creating(&calls))).await;
            let attempt = attempt.expect("the writer admits the write");
            assert_eq!(seen, [configured], "{synchronous:?}");
            assert!(attempt.result.is_err(), "{synchronous:?}");
            assert_eq!(attempt.retry_code, Some(RetryCode::Io), "{synchronous:?}");
            let expected = if unknown {
                WriteOutcome::Unknown
            } else {
                WriteOutcome::RolledBack
            };
            assert_eq!(attempt.outcome, expected, "{synchronous:?}");
            assert_eq!(attempt.retryable(), !unknown, "{synchronous:?}");

            if unknown {
                let refused = write
                    .attempt(creating(&calls))
                    .await
                    .err()
                    .expect("an unreconciled write is not submitted again")
                    .to_string();
                assert!(refused.contains("outcome reconciliation"), "{refused}");
                assert_eq!(calls.load(Ordering::SeqCst), 1);
                let committed = write
                    .reconcile(
                        |snapshot| async move { TeamStored.committed(snapshot.as_ref()).await },
                    )
                    .await
                    .expect("reconcile from a fresh snapshot");
                assert!(!committed);
            }
            let again = write
                .attempt(creating(&calls))
                .await
                .expect("a proven noncommit is submitted again");
            assert_eq!(again.outcome, WriteOutcome::Committed, "{synchronous:?}");
            assert_eq!(calls.load(Ordering::SeqCst), 2, "{synchronous:?}");
            drop(write);
            fixture.close().await;
        }
    }

    /// An ordinary daemon-owned write settles the same failure from its evidence
    /// at FULL. At NORMAL the rollback needs no evidence.
    #[tokio::test]
    async fn a_failed_sync_of_a_daemon_write_at_full_asks_its_evidence() {
        for (synchronous, asked) in [(Synchronous::Full, 1), (Synchronous::Normal, 0)] {
            let fail = Arc::new(AtomicBool::new(false));
            let asks = Arc::new(AtomicUsize::new(0));
            let count = asks.clone();
            let fixture = fixture_with(StorageOptions {
                synchronous,
                writer_commit_probe: Some(committing(Levels::default(), fail.clone())),
                daemon_ask_probe: Some(Arc::new(move || {
                    count.fetch_add(1, Ordering::SeqCst);
                })),
                ..Default::default()
            });
            let calls = Arc::new(AtomicUsize::new(0));
            fail.store(true, Ordering::SeqCst);
            orch_core::store::Storage::write_daemon_owned(
                &fixture.storage,
                owner(),
                store::Lane::Entities,
                creating(&calls),
                Arc::new(TeamStored),
            )
            .await
            .expect_err("the failed COMMIT stores nothing");
            assert_eq!(asks.load(Ordering::SeqCst), asked, "{synchronous:?}");
            assert_eq!(calls.load(Ordering::SeqCst), 1, "{synchronous:?}");
            fixture.close().await;
        }
    }

    /// Storage whose writer refuses the statement that sets `synchronous` to
    /// `level`.
    fn refusing_level(level: &'static str) -> Fixture {
        fixture_with(StorageOptions {
            writer_setup: Some(Box::new(move |conn| {
                conn.authorizer(Some(move |ctx: AuthContext<'_>| match ctx.action {
                    AuthAction::Pragma {
                        pragma_name: "synchronous",
                        pragma_value: Some(value),
                    } if value == level => Authorization::Deny,
                    _ => Authorization::Allow,
                }))
                .expect("install the synchronous PRAGMA refusal");
            })),
            ..Default::default()
        })
    }

    #[tokio::test]
    async fn a_level_that_cannot_be_raised_refuses_the_save_and_stores_nothing() {
        let fixture = refusing_level("2");
        fixture
            .saved
            .save(false)
            .await
            .expect_err("refuse the save when FULL cannot be set");
        assert_eq!(fixture.row(), None);
        ordinary_write(&fixture.storage)
            .await
            .expect("ordinary write succeeds after the FULL setup refusal");
        fixture.close().await;
    }

    /// The row did commit, but a writer left at another level takes no further
    /// write.
    #[tokio::test]
    async fn a_level_that_cannot_be_restored_fails_the_storage_closed() {
        let fixture = refusing_level("1");
        let error = fixture
            .saved
            .save(false)
            .await
            .expect_err("refuse the save when the prior level cannot be restored")
            .to_string();
        assert!(error.contains("storage_unavailable"), "{error}");
        assert_eq!(fixture.row(), stored("off", 1));
        let error = ordinary_write(&fixture.storage)
            .await
            .expect_err("the failed writer refuses ordinary writes")
            .to_string();
        assert!(error.contains("storage_unavailable"), "{error}");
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
    /// save leaves the row as it found it, so neither is reported as a commit
    /// of it.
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
