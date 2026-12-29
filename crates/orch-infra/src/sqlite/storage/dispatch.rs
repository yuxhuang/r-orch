//! The saved dispatch state (R44), the `dispatch` row of `daemon_config`, whose
//! value is the text `on` or `off`. The optional `dispatch-reason` row records
//! why it was turned off. The daemon's dispatch binding is inactive.
//!
//! The two rows are one state: they are read, validated, written and proven
//! together. The rows are daemon-wide, and no diagnostic view shows them (R74).
//! The policy that decides what to save is the engine's `maintenance::dispatch`.
use super::daemon::{Evidence, Settlement};
use super::*;
use crate::sqlite::{RetryCode, WriteOutcome};
use rusqlite::{OptionalExtension, Transaction, params};
use std::sync::OnceLock;

mod accept_legacy;

const KEY: &str = "dispatch";
const REASON_KEY: &str = "dispatch-reason";

/// The bytes of the longest canonical value, `off`.
const VALUE_BYTES: i64 = 3;
/// The bytes of the longest canonical origin, `restore`.
const ORIGIN_BYTES: i64 = 7;

fn encode(enabled: bool) -> &'static str {
    if enabled { "on" } else { "off" }
}

/// The stored switch row: whether dispatch is on, and its revision.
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

/// What one save found and what it leaves, including the optional origin. They
/// are equal when the state was already stored.
#[derive(Debug, Clone, Copy)]
struct Change {
    before: Option<State>,
    after: State,
}

/// The saved state as one read or save saw it: the switch, the actual revision
/// of its row, and the origin saved with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SavedDispatch {
    pub enabled: bool,
    pub revision: u64,
    /// The other half of the pair, which a sync must find unchanged.
    origin: Option<OriginRow>,
}

impl From<State> for SavedDispatch {
    fn from(state: State) -> Self {
        Self {
            enabled: state.switch.enabled,
            // A stored revision is positive: see `paired`.
            revision: state.switch.revision.unsigned_abs(),
            origin: state.origin,
        }
    }
}

/// How one entered save ended. Only `Durable` is a success.
#[derive(Debug)]
pub enum DispatchEnd {
    /// Committed and synced: the COMMIT of this save returned at `FULL`. The
    /// storage can have failed closed since, as when the writer's level could
    /// not be restored.
    Durable(SavedDispatch),
    /// The rows hold this state, and no sync of it is proven.
    Unsynced(SavedDispatch),
    /// The rows are as this save found them.
    NotCommitted(StoreError),
    /// No statement ran and none will. `None` when `enter` refused, else why
    /// storage did not ask it.
    NotEntered(Option<StoreError>),
    /// Nothing was written, and no repetition changes that: a revision is
    /// exhausted or a row is damaged.
    RefusedForGood(StoreError),
    /// It may have committed, or a recovery of the log may still commit it.
    Undecided(StoreError),
}

/// What one save asks of the rows.
#[derive(Clone, Copy)]
enum Asked {
    /// This state, at the next revision when it changes the switch, and what
    /// becomes of the origin.
    State(bool, OriginChange),
    /// Another sync of exactly this pair, and no other change.
    Sync(SavedDispatch),
}

/// Whether the unit of an entered save let itself in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Entry {
    Entered,
    Refused,
    /// The unit was dropped before it asked, so it never can.
    Unasked,
}

/// Records `Unasked` for a unit that is dropped with no answer.
struct EntryRecord(Arc<OnceLock<Entry>>);

impl Drop for EntryRecord {
    fn drop(&mut self) {
        // An answer that is already recorded stays.
        let _ = self.0.set(Entry::Unasked);
    }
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
        // The predecessor first: an equal save leaves the rows as it found
        // them, which is no proof of a commit.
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

    /// `load`, with the actual revision and the pair that a sync names.
    pub async fn current(&self) -> store::Result<Option<SavedDispatch>> {
        self.storage
            .snapshot(self.caller.clone())
            .await?
            .call(|view| Ok(read(view.tx)?.map(SavedDispatch::from)))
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
                    let change = unit
                        .replace_dispatch(Asked::State(enabled, origin), &AtomicBool::default())?;
                    // The writer runs a unit once, so nothing is staged twice.
                    let _ = staged.set(change);
                    Ok(())
                }),
                Arc::new(DispatchEvidence { change }),
            )
            .await;
        result
    }

    /// [`Self::save`] for the holder of a ticket, answering what was proven.
    ///
    /// The writer thread calls `enter` once at most, as the first action inside
    /// the transaction and before any statement. It must not block. When it
    /// answers `false` the save ends as `NotEntered`.
    ///
    /// The save runs to its end also when the caller drops this future, and then
    /// only the answer is lost. While a COMMIT stays unknown the future does not
    /// resolve, so a caller that stops waiting keeps it to learn the end.
    pub async fn save_entered(
        &self,
        enabled: bool,
        enter: impl FnOnce() -> bool + Send + 'static,
    ) -> DispatchEnd {
        self.entered(Asked::State(enabled, OriginChange::Set(None)), enter)
            .await
    }

    /// [`Self::save_for_start`] under the rules of [`Self::save_entered`].
    pub async fn save_entered_for_start(
        &self,
        enabled: bool,
        enter: impl FnOnce() -> bool + Send + 'static,
    ) -> DispatchEnd {
        self.entered(Asked::State(enabled, OriginChange::Preserve), enter)
            .await
    }

    /// Sync an `Unsynced` save again, under the rules of [`Self::save_entered`].
    /// The switch row is written again as it is, and only while the pair and
    /// its revisions are still those of `saved`: no value and no revision
    /// changes.
    pub async fn sync_entered(
        &self,
        saved: SavedDispatch,
        enter: impl FnOnce() -> bool + Send + 'static,
    ) -> DispatchEnd {
        self.entered(Asked::Sync(saved), enter).await
    }

    async fn entered(
        &self,
        asked: Asked,
        enter: impl FnOnce() -> bool + Send + 'static,
    ) -> DispatchEnd {
        let entry = Arc::new(OnceLock::new());
        let record = EntryRecord(entry.clone());
        let change = Arc::new(OnceLock::new());
        let staged = change.clone();
        let for_good = Arc::new(AtomicBool::new(false));
        let refused = for_good.clone();
        let (result, settlement) = self
            .storage
            .daemon_write_settled(
                self.caller.clone(),
                store::Lane::Maintenance,
                Box::new(move |unit| {
                    if !enter() {
                        let _ = record.0.set(Entry::Refused);
                        return Err(backend("dispatch save not entered"));
                    }
                    let _ = record.0.set(Entry::Entered);
                    let _ = staged.set(unit.replace_dispatch(asked, &refused)?);
                    Ok(())
                }),
                Arc::new(DispatchEvidence {
                    change: change.clone(),
                }),
            )
            .await;
        dispatch_end(
            entry.get().copied(),
            settlement,
            change.get().copied(),
            for_good.load(Ordering::SeqCst),
            result,
        )
    }
}

/// Name the end of one entered save from what the unit recorded and what the
/// write proved. No text of an error is read.
fn dispatch_end(
    entry: Option<Entry>,
    settlement: Option<Settlement>,
    change: Option<Change>,
    for_good: bool,
    result: store::Result<()>,
) -> DispatchEnd {
    let error = result.err();
    let cause = |error: Option<StoreError>| error.unwrap_or_else(|| backend("no save answer"));
    if entry != Some(Entry::Entered) {
        return match entry {
            Some(Entry::Refused) => DispatchEnd::NotEntered(None),
            // The dropped unit, or the receipt of the attempt, proves that it
            // can no longer ask.
            _ if entry.is_some() || settlement.is_some() => DispatchEnd::NotEntered(error),
            _ => DispatchEnd::Undecided(cause(error)),
        };
    }
    let Some(settlement) = settlement else {
        return DispatchEnd::Undecided(cause(error));
    };
    let rolled_back = matches!(
        settlement.attempted,
        WriteOutcome::NotStarted | WriteOutcome::RolledBack
    );
    if rolled_back || !settlement.commit_attempted {
        return if for_good {
            DispatchEnd::RefusedForGood(cause(error))
        } else {
            DispatchEnd::NotCommitted(cause(error))
        };
    }
    // COMMIT was asked, so the unit returned and staged its change.
    let Some(change) = change else {
        return DispatchEnd::Undecided(cause(error));
    };
    let saved = SavedDispatch::from(change.after);
    let equal = change.before == Some(change.after);
    match (settlement.attempted, settlement.settled) {
        (WriteOutcome::Committed, _) => DispatchEnd::Durable(saved),
        // The successor was read back. That shows the rows, never a sync.
        (_, WriteOutcome::Committed) => DispatchEnd::Unsynced(saved),
        // The rows were read as they were. After a failed sync the log can
        // still hold the transaction: an equal save wants those very rows, and
        // a change stays open.
        (_, WriteOutcome::RolledBack) if settlement.retry_code == Some(RetryCode::Io) => {
            if equal {
                DispatchEnd::Unsynced(saved)
            } else {
                DispatchEnd::Undecided(cause(error))
            }
        }
        (_, WriteOutcome::RolledBack) => DispatchEnd::NotCommitted(cause(error)),
        _ => DispatchEnd::Undecided(cause(error)),
    }
}

impl Unit<'_, '_> {
    /// Damage and an exhausted revision refuse the replacement and keep both
    /// rows. Both set `for_good`: no repetition changes either answer.
    fn replace_dispatch(&mut self, asked: Asked, for_good: &AtomicBool) -> store::Result<Change> {
        port(self.ensure_committable())?;
        let result = examine(self.tx)
            .and_then(|found| found.inspect_err(|_| for_good.store(true, Ordering::SeqCst)))
            .and_then(|before| match asked {
                Asked::State(enabled, origin) => replace(self.tx, before, enabled, origin, true),
                Asked::Sync(saved) => resync(self.tx, before, saved),
            })
            .inspect_err(|error| {
                if matches!(error, SqliteError::Store(StoreError::CounterExhausted)) {
                    for_good.store(true, Ordering::SeqCst);
                }
            });
        self.observed(result)
    }
}

/// The change of a sync: none. Another pair than the one it names is left alone.
fn resync(tx: &Transaction<'_>, before: Option<State>, saved: SavedDispatch) -> Result<Change> {
    match before {
        Some(state) if SavedDispatch::from(state) == saved => {
            rewrite(tx, state.switch)?;
            Ok(Change {
                before,
                after: state,
            })
        }
        _ => Err(SqliteError::Store(backend(
            "the saved dispatch state to sync has changed",
        ))),
    }
}

/// Write the stored switch row again, so that the COMMIT has a page to sync. An
/// UPDATE that changes no byte writes none (SQLite 3.24.0), so the row is
/// deleted and inserted.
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
    replace(tx, read(tx)?, false, origin, false)?;
    Ok(())
}

/// Write the wanted pair over `before`, which the same transaction has read.
fn replace(
    tx: &Transaction<'_>,
    before: Option<State>,
    enabled: bool,
    origin: OriginChange,
    sync_equal: bool,
) -> Result<Change> {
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

/// One stored row: its text, `None` when longer than any canonical one, and its
/// revision.
type Stored = (Option<String>, i64);

/// The outer error is a read that failed, the inner one is in the stored row.
fn read_value(tx: &Transaction<'_>, key: &str, max_bytes: i64) -> Result<Result<Option<Stored>>> {
    let stored = tx
        .query_row(
            "SELECT CASE WHEN octet_length(value) <= ?2 THEN value END, revision
               FROM daemon_config WHERE key = ?1",
            params![key, max_bytes],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional();
    match stored {
        // The stored text is not UTF-8.
        Err(error @ rusqlite::Error::Utf8Error(..)) => Ok(Err(error.into())),
        other => Ok(Ok(other?)),
    }
}

/// [`examine`] for a caller that treats damage as any other error.
fn read(tx: &Transaction<'_>) -> Result<Option<State>> {
    examine(tx)?
}

/// Both keys are read in one transaction, with damage apart: the outer error is
/// a read that failed, the inner one is in the stored pair, which no repetition
/// cures.
fn examine(tx: &Transaction<'_>) -> Result<Result<Option<State>>> {
    let switch = read_value(tx, KEY, VALUE_BYTES)?;
    let origin = read_value(tx, REASON_KEY, ORIGIN_BYTES)?;
    Ok(switch.and_then(|switch| paired(switch, origin?)))
}

/// An origin requires a saved off switch. A legacy switch with no origin
/// remains a valid saved state.
fn paired(switch: Option<Stored>, origin: Option<Stored>) -> Result<Option<State>> {
    let switch = match switch {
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
    let origin = match origin {
        None => None,
        Some((Some(value), revision)) if revision >= 1 => Some(OriginRow {
            reason: canonical_origin(&value)?,
            revision,
        }),
        Some(_) => return Err(backend("damaged saved dispatch origin").into()),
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
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization, TransactionOperation};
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

    /// A saved switch with no origin beside it.
    fn at(enabled: bool, revision: u64) -> SavedDispatch {
        SavedDispatch {
            enabled,
            revision,
            origin: None,
        }
    }

    /// An `enter` that answers `let_in` and counts how often it is asked.
    fn answering(
        asked: &Arc<AtomicUsize>,
        let_in: bool,
    ) -> impl FnOnce() -> bool + Send + 'static + use<> {
        let asked = asked.clone();
        move || {
            asked.fetch_add(1, Ordering::SeqCst);
            let_in
        }
    }

    fn durable(end: DispatchEnd) -> SavedDispatch {
        match end {
            DispatchEnd::Durable(saved) => saved,
            other => panic!("not a durable end: {other:?}"),
        }
    }

    fn unsynced(end: DispatchEnd) -> SavedDispatch {
        match end {
            DispatchEnd::Unsynced(saved) => saved,
            other => panic!("not an unsynced end: {other:?}"),
        }
    }

    /// While `fail` is set, one COMMIT happens and is answered as a failed sync,
    /// so that the row read back is the successor. It then holds `left`, if any.
    fn committing_unsynced(fail: Arc<AtomicBool>, left: Option<&'static str>) -> CommitProbe {
        Box::new(move |tx| {
            fail.swap(false, Ordering::SeqCst).then(|| {
                tx.execute_batch("COMMIT")
                    .expect("commit before the simulated sync failure");
                if let Some(value) = left {
                    tx.execute(
                        "UPDATE daemon_config SET value = ?1 WHERE key = ?2",
                        [value, KEY],
                    )
                    .expect("leave a row that settles nothing");
                }
                Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR_FSYNC),
                    None,
                ))
            })
        })
    }

    #[tokio::test]
    async fn an_entered_save_is_durable_at_the_actual_revision_and_full() {
        let levels = Levels::default();
        let asked = Arc::new(AtomicUsize::new(0));
        let fixture = fixture_with(StorageOptions {
            writer_commit_probe: Some(committing(levels.clone(), Arc::default())),
            ..Default::default()
        });
        for (enabled, revision) in [(false, 1), (false, 1), (true, 2)] {
            let end = fixture.saved.save_entered(enabled, answering(&asked, true));
            let (end, seen) = levels_of(&levels, end).await;
            assert_eq!(durable(end), at(enabled, revision));
            assert_eq!(seen, [FULL]);
            let current = admitted("current", || fixture.saved.current()).await;
            assert_eq!(
                current.expect("read the saved row"),
                Some(at(enabled, revision))
            );
        }
        let end = fixture
            .saved
            .sync_entered(at(true, 2), answering(&asked, true));
        let (end, seen) = levels_of(&levels, end).await;
        assert_eq!(durable(end), at(true, 2));
        assert_eq!(seen, [FULL]);
        assert_eq!(fixture.row(), stored("on", 2));
        assert_eq!(asked.load(Ordering::SeqCst), 4);
        let (written, seen) = levels_of(&levels, ordinary_write(&fixture.storage)).await;
        written.expect("ordinary write uses the restored level");
        assert_eq!(seen, [NORMAL]);
        fixture.close().await;
    }

    /// What the writer connection was asked to do, in order.
    type Log = Arc<Mutex<Vec<&'static str>>>;

    /// Logs each BEGIN and each access of the row. While `deny_insert` is set,
    /// the row cannot be inserted.
    fn logging(log: Log, deny_insert: Arc<AtomicBool>) -> Fixture {
        fixture_with(StorageOptions {
            writer_setup: Some(Box::new(move |conn| {
                conn.authorizer(Some(move |ctx: AuthContext<'_>| {
                    let (entry, answer) = match ctx.action {
                        AuthAction::Transaction {
                            operation: TransactionOperation::Begin,
                        } => ("begin", Authorization::Allow),
                        AuthAction::Read {
                            table_name: "daemon_config",
                            ..
                        }
                        | AuthAction::Delete {
                            table_name: "daemon_config",
                        } => ("row", Authorization::Allow),
                        AuthAction::Insert {
                            table_name: "daemon_config",
                        } if deny_insert.load(Ordering::SeqCst) => ("row", Authorization::Deny),
                        AuthAction::Insert {
                            table_name: "daemon_config",
                        } => ("row", Authorization::Allow),
                        _ => return Authorization::Allow,
                    };
                    log.lock().expect("lock the statement log").push(entry);
                    answer
                }))
                .expect("install the statement log");
            })),
            ..Default::default()
        })
    }

    fn taken(log: &Log) -> Vec<&'static str> {
        std::mem::take(&mut *log.lock().expect("lock the statement log"))
    }

    #[tokio::test]
    async fn entry_is_asked_before_any_statement_and_a_refusal_runs_none() {
        let log = Log::default();
        let asked = Arc::new(AtomicUsize::new(0));
        let fixture = logging(log.clone(), Arc::default());
        let entering = |let_in: bool| {
            let (log, ask) = (log.clone(), answering(&asked, let_in));
            move || {
                log.lock().expect("lock the statement log").push("enter");
                ask()
            }
        };
        taken(&log);
        let end = fixture.saved.save_entered(false, entering(true)).await;
        assert_eq!(durable(end), at(false, 1));
        let seen = taken(&log);
        assert_eq!(seen[..2], ["begin", "enter"], "{seen:?}");
        assert!(seen[2..].contains(&"row"), "{seen:?}");

        for end in [
            fixture.saved.save_entered(true, entering(false)).await,
            fixture
                .saved
                .sync_entered(at(false, 1), entering(false))
                .await,
        ] {
            assert!(matches!(end, DispatchEnd::NotEntered(None)), "{end:?}");
        }
        assert_eq!(taken(&log), ["begin", "enter", "begin", "enter"]);
        assert_eq!(asked.load(Ordering::SeqCst), 3);
        assert_eq!(fixture.row(), stored("off", 1));
        ordinary_write(&fixture.storage)
            .await
            .expect("a refused entry is no writer failure");
        fixture.close().await;
    }

    #[tokio::test]
    async fn a_save_that_storage_cannot_reach_never_asks() {
        // The writer cannot raise its level, and then the storage is closed.
        let fixture = refusing_level("2");
        let asked = Arc::new(AtomicUsize::new(0));
        let end = fixture
            .saved
            .save_entered(false, answering(&asked, true))
            .await;
        assert!(matches!(end, DispatchEnd::NotEntered(Some(_))), "{end:?}");
        assert_eq!(fixture.row(), None);
        fixture
            .storage
            .close()
            .await
            .expect("close before the second save");
        let end = fixture
            .saved
            .save_entered(false, answering(&asked, true))
            .await;
        assert!(matches!(end, DispatchEnd::NotEntered(Some(_))), "{end:?}");
        assert_eq!(asked.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.row(), None);
    }

    #[tokio::test]
    async fn damage_and_an_exhausted_revision_are_refused_for_good() {
        let fixture = fixture();
        let asked = Arc::new(AtomicUsize::new(0));
        for (value, revision) in [("ON", 1), ("on", 0)] {
            fixture.put(value, revision);
            for end in [
                fixture
                    .saved
                    .save_entered(true, answering(&asked, true))
                    .await,
                fixture
                    .saved
                    .sync_entered(at(true, 1), answering(&asked, true))
                    .await,
            ] {
                assert!(matches!(end, DispatchEnd::RefusedForGood(_)), "{end:?}");
            }
            assert_eq!(fixture.row(), stored(value, revision));
        }
        fixture
            .raw()
            .execute(
                "UPDATE daemon_config SET value = CAST(x'6fff' AS TEXT) WHERE key = ?1",
                [KEY],
            )
            .expect("store text that is not UTF-8");
        let damaged = fixture.encoded();
        let end = fixture
            .saved
            .save_entered(true, answering(&asked, true))
            .await;
        assert!(matches!(end, DispatchEnd::RefusedForGood(_)), "{end:?}");
        assert_eq!(fixture.encoded(), damaged);

        // At the last revision an equal save and a sync succeed, a change does not.
        let last = i64::MAX.unsigned_abs();
        fixture.put("on", i64::MAX);
        let end = fixture
            .saved
            .save_entered(true, answering(&asked, true))
            .await;
        assert_eq!(durable(end), at(true, last));
        let end = fixture
            .saved
            .sync_entered(at(true, last), answering(&asked, true))
            .await;
        assert_eq!(durable(end), at(true, last));
        let end = fixture
            .saved
            .save_entered(false, answering(&asked, true))
            .await;
        assert!(
            matches!(
                end,
                DispatchEnd::RefusedForGood(StoreError::CounterExhausted)
            ),
            "{end:?}"
        );
        assert_eq!(fixture.row(), stored("on", i64::MAX));
        fixture.close().await;
    }

    #[tokio::test]
    async fn a_sync_of_another_row_writes_nothing() {
        let fixture = fixture();
        let asked = Arc::new(AtomicUsize::new(0));
        let watcher = fixture.raw();
        let version = || {
            watcher
                .pragma_query_value(None, "data_version", |row| row.get::<_, i64>(0))
                .expect("read the observer's SQLite data version")
        };
        // No row yet, then another revision and another value than the row has.
        for (row, saved) in [
            (None, at(false, 1)),
            (Some(("off", 2)), at(false, 1)),
            (Some(("off", 2)), at(true, 2)),
        ] {
            if let Some((value, revision)) = row {
                fixture.put(value, revision);
            }
            let before = version();
            let end = fixture
                .saved
                .sync_entered(saved, answering(&asked, true))
                .await;
            assert!(matches!(end, DispatchEnd::NotCommitted(_)), "{end:?}");
            assert_eq!(version(), before, "{saved:?}");
            assert_eq!(fixture.row(), row.map(|(value, r)| (value.into(), r)));
        }
        fixture.close().await;
    }

    #[tokio::test]
    async fn a_failed_statement_or_commit_that_rolled_back_is_not_committed() {
        // A statement fails: an equal save has already deleted the row.
        let deny = Arc::new(AtomicBool::new(false));
        let asked = Arc::new(AtomicUsize::new(0));
        let fixture = logging(Log::default(), deny.clone());
        let end = fixture
            .saved
            .save_entered(false, answering(&asked, true))
            .await;
        assert_eq!(durable(end), at(false, 1));
        for enabled in [false, true] {
            deny.store(true, Ordering::SeqCst);
            let end = fixture
                .saved
                .save_entered(enabled, answering(&asked, true))
                .await;
            assert!(matches!(end, DispatchEnd::NotCommitted(_)), "{end:?}");
            assert_eq!(fixture.row(), stored("off", 1), "{enabled}");
        }
        fixture.close().await;

        // COMMIT fails and the writer sees its own rollback.
        let fail = Arc::new(AtomicBool::new(true));
        let failing = fail.clone();
        let fixture = fixture_with(StorageOptions {
            writer_commit_probe: Some(Box::new(move |tx| {
                failing.swap(false, Ordering::SeqCst).then(|| {
                    tx.execute_batch("ROLLBACK")
                        .expect("roll back before the simulated full disk");
                    Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_FULL),
                        None,
                    ))
                })
            })),
            ..Default::default()
        });
        let end = fixture
            .saved
            .save_entered(true, answering(&asked, true))
            .await;
        assert!(!fail.load(Ordering::SeqCst), "the fault was not reached");
        assert!(matches!(end, DispatchEnd::NotCommitted(_)), "{end:?}");
        assert_eq!(fixture.row(), None);
        fixture.close().await;
    }

    #[tokio::test]
    async fn a_failed_sync_is_never_durable_and_never_proof_of_a_rollback() {
        let levels = Levels::default();
        let fail = Arc::new(AtomicBool::new(false));
        let asked = Arc::new(AtomicUsize::new(0));
        let fixture = fixture_with(StorageOptions {
            writer_commit_probe: Some(committing(levels.clone(), fail.clone())),
            ..Default::default()
        });
        let end = fixture
            .saved
            .save_entered(false, answering(&asked, true))
            .await;
        assert_eq!(durable(end), at(false, 1));

        // A change: the old row is read back, and the log may still hold the new.
        fail.store(true, Ordering::SeqCst);
        let end = fixture
            .saved
            .save_entered(true, answering(&asked, true))
            .await;
        assert!(matches!(end, DispatchEnd::Undecided(_)), "{end:?}");
        assert_eq!(fixture.row(), stored("off", 1));
        // A committed write ends the run of I/O errors.
        ordinary_write(&fixture.storage)
            .await
            .expect("ordinary write after the first failed sync");

        // An equal save: the row it wants is there, and is not proven synced.
        fail.store(true, Ordering::SeqCst);
        let end = fixture
            .saved
            .save_entered(false, answering(&asked, true))
            .await;
        assert_eq!(unsynced(end), at(false, 1));
        let end = fixture
            .saved
            .sync_entered(at(false, 1), answering(&asked, true));
        let (end, seen) = levels_of(&levels, end).await;
        assert_eq!(durable(end), at(false, 1));
        assert_eq!(seen, [FULL]);
        assert_eq!(fixture.row(), stored("off", 1));
        fixture.close().await;
    }

    #[tokio::test]
    async fn a_successor_read_back_is_unsynced_until_its_sync() {
        let fail = Arc::new(AtomicBool::new(false));
        let asked = Arc::new(AtomicUsize::new(0));
        let fixture = fixture_with(StorageOptions {
            writer_commit_probe: Some(committing_unsynced(fail.clone(), None)),
            ..Default::default()
        });
        fail.store(true, Ordering::SeqCst);
        let end = fixture
            .saved
            .save_entered(true, answering(&asked, true))
            .await;
        assert_eq!(unsynced(end), at(true, 1));
        assert_eq!(fixture.row(), stored("on", 1));
        let end = fixture
            .saved
            .sync_entered(at(true, 1), answering(&asked, true))
            .await;
        assert_eq!(durable(end), at(true, 1));
        fixture.close().await;
    }

    #[tokio::test]
    async fn an_unclassified_commit_answer_is_settled_by_the_row() {
        use CommitFault::{CommittedUnknown, RolledBackUnknown};
        for (before, wanted, fault, end_is_unsynced, after) in [
            (false, true, CommittedUnknown, true, stored("on", 2)),
            (false, true, RolledBackUnknown, false, stored("off", 1)),
            // An equal save: the row reads the same either way.
            (true, true, CommittedUnknown, false, stored("on", 1)),
            (true, true, RolledBackUnknown, false, stored("on", 1)),
        ] {
            let label = (before, wanted, fault);
            let asked = Arc::new(AtomicUsize::new(0));
            let fixture = fixture();
            fixture
                .saved
                .save(before)
                .await
                .expect("seed the predecessor");
            fixture.control.arm(fault).expect("arm the COMMIT fault");
            let end = await_test_result(
                &fixture.storage,
                "the settled save",
                fixture.saved.save_entered(wanted, answering(&asked, true)),
            )
            .await;
            if end_is_unsynced {
                let revision = after.as_ref().expect("a stored row").1.unsigned_abs();
                assert_eq!(unsynced(end), at(wanted, revision), "{label:?}");
            } else {
                assert!(
                    matches!(end, DispatchEnd::NotCommitted(_)),
                    "{label:?}: {end:?}"
                );
            }
            assert_eq!(fixture.row(), after, "{label:?}");
            fixture.close().await;
        }
    }

    /// Storage whose next save commits, fails its sync and leaves a row that
    /// settles nothing, with the number of read-backs that were asked.
    fn unreadable_after_commit() -> (Fixture, Arc<AtomicUsize>) {
        let asks = Arc::new(AtomicUsize::new(0));
        let asked = asks.clone();
        let fixture = fixture_with(StorageOptions {
            writer_commit_probe: Some(committing_unsynced(
                Arc::new(AtomicBool::new(true)),
                Some("damaged"),
            )),
            daemon_ask_probe: Some(Arc::new(move || {
                asked.fetch_add(1, Ordering::SeqCst);
            })),
            ..Default::default()
        });
        (fixture, asks)
    }

    async fn asked_twice(storage: &SqliteStorage, asks: &AtomicUsize) {
        await_test_result(storage, "a second read-back", async {
            while asks.load(Ordering::SeqCst) < 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
    }

    #[tokio::test]
    async fn a_late_read_back_settles_an_entered_save() {
        let (fixture, asks) = unreadable_after_commit();
        let saved = fixture.saved.clone();
        let save = tokio::spawn(async move { saved.save_entered(true, || true).await });
        asked_twice(&fixture.storage, &asks).await;
        assert!(!save.is_finished());
        fixture.put("on", 1);
        let end = await_test_result(&fixture.storage, "the late end", save)
            .await
            .expect("join the save");
        assert_eq!(unsynced(end), at(true, 1));
        fixture.close().await;
    }

    #[tokio::test]
    async fn a_save_that_stays_unreadable_is_undecided_at_close() {
        let (fixture, asks) = unreadable_after_commit();
        let saved = fixture.saved.clone();
        let save = tokio::spawn(async move { saved.save_entered(true, || true).await });
        asked_twice(&fixture.storage, &asks).await;
        assert!(!save.is_finished());
        fixture
            .storage
            .close()
            .await
            .expect("close while the save is undecided");
        let end = tokio::time::timeout(TEST_WAIT, save)
            .await
            .expect("the stop ends the wait")
            .expect("join the save");
        assert!(matches!(end, DispatchEnd::Undecided(_)), "{end:?}");
        assert_eq!(fixture.row(), stored("damaged", 1));
    }

    #[tokio::test]
    async fn a_caller_that_leaves_does_not_end_an_entered_save() {
        let fixture = fixture();
        let (asked, was_asked) = tokio::sync::oneshot::channel();
        let (release, released) = mpsc::channel();
        let saved = fixture.saved.clone();
        let caller = tokio::spawn(async move {
            saved
                .save_entered(true, move || {
                    let _ = asked.send(());
                    released.recv_timeout(TEST_WAIT).is_ok()
                })
                .await
        });
        await_test_result(&fixture.storage, "the entry", was_asked)
            .await
            .expect("the writer asks");
        caller.abort();
        assert!(
            caller
                .await
                .expect_err("the caller has left")
                .is_cancelled()
        );
        assert_eq!(fixture.row(), None);
        release.send(()).expect("let the save in");
        await_test_result(&fixture.storage, "the retained save", async {
            while fixture.row() != stored("on", 1) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        fixture.close().await;
    }

    /// The level that is not restored fails the storage closed, after a COMMIT
    /// that did sync.
    #[tokio::test]
    async fn a_level_that_cannot_be_restored_keeps_the_durable_end() {
        let fixture = refusing_level("1");
        let asked = Arc::new(AtomicUsize::new(0));
        let end = fixture
            .saved
            .save_entered(false, answering(&asked, true))
            .await;
        assert_eq!(durable(end), at(false, 1));
        assert_eq!(fixture.row(), stored("off", 1));
        let end = fixture
            .saved
            .save_entered(true, answering(&asked, true))
            .await;
        assert!(matches!(end, DispatchEnd::NotEntered(Some(_))), "{end:?}");
        assert_eq!(asked.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.row(), stored("off", 1));
    }

    impl Fixture {
        /// The stored origin row.
        fn origin_row(&self) -> Option<(String, i64)> {
            self.raw()
                .query_row(
                    "SELECT value, revision FROM daemon_config WHERE key = ?1",
                    [REASON_KEY],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()
                .expect("read the origin row")
        }

        /// The R44 reset as import, restore and a migration commit it.
        fn reset(&self, reason: Option<&'static str>) -> Result<()> {
            let mut conn = self.raw();
            let tx = conn.transaction().expect("begin the synthetic reset");
            save_dispatch_off(&tx, reason)?;
            tx.commit().expect("commit the synthetic reset");
            Ok(())
        }

        async fn pair(&self) -> SavedDispatch {
            admitted("current", || self.saved.current())
                .await
                .expect("read the saved pair")
                .expect("a saved pair")
        }
    }

    #[tokio::test]
    async fn a_migration_reset_keeps_the_origin_and_a_damaged_pair_stops_it() {
        let fixture = fixture();
        orch_core::test_support::assert_hermetic(fixture._temp.path());
        fixture.reset(Some("import")).expect("the import reset");
        fixture.reset(None).expect("the migration reset");
        assert_eq!(fixture.row(), stored("off", 1));
        assert_eq!(fixture.origin_row(), stored("import", 1));

        // Over a switch that is on, the reset is one new revision and no origin.
        fixture.saved.save(true).await.expect("an explicit on");
        assert_eq!(fixture.origin_row(), None);
        fixture.reset(None).expect("the migration reset");
        assert_eq!(fixture.row(), stored("off", 3));
        assert_eq!(fixture.origin_row(), None);

        fixture.put("on", 4);
        fixture
            .raw()
            .execute(
                "INSERT INTO daemon_config(key, value, revision) VALUES(?1, 'restore', 1)",
                [REASON_KEY],
            )
            .expect("inject an origin beside an on switch");
        fixture.reset(None).expect_err("a damaged pair");
        assert_eq!(fixture.row(), stored("on", 4));
        assert_eq!(fixture.origin_row(), stored("restore", 1));
        fixture.close().await;
    }

    #[tokio::test]
    async fn an_entered_save_for_start_keeps_the_origin_and_an_explicit_one_clears_it() {
        let fixture = fixture();
        orch_core::test_support::assert_hermetic(fixture._temp.path());
        let asked = Arc::new(AtomicUsize::new(0));
        fixture.reset(Some("restore")).expect("the restore reset");

        let end = fixture
            .saved
            .save_entered_for_start(false, answering(&asked, true))
            .await;
        let kept = durable(end);
        assert_eq!(kept, fixture.pair().await);
        assert_ne!(kept, at(false, 1), "the origin is part of the evidence");
        assert_eq!(fixture.origin_row(), stored("restore", 1));

        // An automatic `on` cannot stand beside an origin.
        let end = fixture
            .saved
            .save_entered_for_start(true, answering(&asked, true))
            .await;
        assert!(matches!(end, DispatchEnd::NotCommitted(_)), "{end:?}");
        assert_eq!(fixture.row(), stored("off", 1));
        assert_eq!(fixture.origin_row(), stored("restore", 1));

        let end = fixture
            .saved
            .save_entered(false, answering(&asked, true))
            .await;
        assert_eq!(durable(end), at(false, 1), "an equal explicit save");
        assert_eq!(fixture.origin_row(), None);
        fixture.close().await;
    }

    #[tokio::test]
    async fn a_refused_origin_removal_rolls_back_the_switch_with_it() {
        let fixture = fixture();
        orch_core::test_support::assert_hermetic(fixture._temp.path());
        let asked = Arc::new(AtomicUsize::new(0));
        fixture.reset(Some("import")).expect("the import reset");
        fixture
            .raw()
            .execute_batch(
                "CREATE TRIGGER keep_origin BEFORE DELETE ON daemon_config
                 WHEN OLD.key = 'dispatch-reason'
                 BEGIN SELECT RAISE(ABORT, 'synthetic refusal'); END",
            )
            .expect("refuse the second half of the pair");
        for enabled in [true, false] {
            let end = fixture
                .saved
                .save_entered(enabled, answering(&asked, true))
                .await;
            assert!(matches!(end, DispatchEnd::NotCommitted(_)), "{end:?}");
            assert_eq!(fixture.row(), stored("off", 1), "{enabled}");
            assert_eq!(fixture.origin_row(), stored("import", 1), "{enabled}");
        }
        fixture.close().await;
    }

    #[tokio::test]
    async fn a_damaged_pair_is_refused_for_good_by_an_entered_save_and_sync() {
        let fixture = fixture();
        orch_core::test_support::assert_hermetic(fixture._temp.path());
        let asked = Arc::new(AtomicUsize::new(0));
        for (switch, reason, revision) in [
            (Some("off"), "unknown", 1),
            (Some("off"), "restore ", 1),
            (Some("off"), "import", 0),
            (Some("on"), "import", 1),
            (None, "restore", 1),
        ] {
            fixture
                .raw()
                .execute("DELETE FROM daemon_config WHERE key = ?1", [KEY])
                .expect("remove the previous synthetic switch");
            if let Some(value) = switch {
                fixture.put(value, 1);
            }
            fixture
                .raw()
                .execute(
                    "INSERT OR REPLACE INTO daemon_config(key, value, revision) VALUES(?1, ?2, ?3)",
                    params![REASON_KEY, reason, revision],
                )
                .expect("inject a damaged pair");
            for end in [
                fixture
                    .saved
                    .save_entered(false, answering(&asked, true))
                    .await,
                fixture
                    .saved
                    .sync_entered(at(false, 1), answering(&asked, true))
                    .await,
            ] {
                assert!(matches!(end, DispatchEnd::RefusedForGood(_)), "{end:?}");
            }
            assert_eq!(fixture.row(), switch.and_then(|value| stored(value, 1)));
            assert_eq!(fixture.origin_row(), Some((reason.into(), revision)));
        }
        fixture.close().await;
    }

    #[tokio::test]
    async fn a_sync_needs_the_exact_pair_it_was_given() {
        let fixture = fixture();
        orch_core::test_support::assert_hermetic(fixture._temp.path());
        let asked = Arc::new(AtomicUsize::new(0));
        fixture.reset(Some("import")).expect("the import reset");
        let saved = fixture.pair().await;
        let watcher = fixture.raw();
        let version = || {
            watcher
                .pragma_query_value(None, "data_version", |row| row.get::<_, i64>(0))
                .expect("read the observer's SQLite data version")
        };
        // The same switch and revision, with another origin beside it each time.
        for other in ["another origin", "another revision", "no origin"] {
            let raw = fixture.raw();
            let changed = match other {
                "another origin" => raw.execute(
                    "UPDATE daemon_config SET value = 'restore' WHERE key = 'dispatch-reason'",
                    [],
                ),
                "another revision" => raw.execute(
                    "UPDATE daemon_config SET value = 'import', revision = 2
                     WHERE key = 'dispatch-reason'",
                    [],
                ),
                _ => raw.execute(
                    "DELETE FROM daemon_config WHERE key = 'dispatch-reason'",
                    [],
                ),
            };
            assert_eq!(changed.expect("change the origin"), 1, "{other}");
            let before = version();
            let end = fixture
                .saved
                .sync_entered(saved, answering(&asked, true))
                .await;
            assert!(matches!(end, DispatchEnd::NotCommitted(_)), "{end:?}");
            assert_eq!(version(), before, "{other}");
        }
        fixture
            .raw()
            .execute(
                "INSERT INTO daemon_config(key, value, revision) VALUES(?1, 'import', 1)",
                [REASON_KEY],
            )
            .expect("restore the exact pair");
        let end = fixture
            .saved
            .sync_entered(saved, answering(&asked, true))
            .await;
        assert_eq!(durable(end), saved);
        assert_eq!(fixture.origin_row(), stored("import", 1));
        fixture.close().await;
    }
}
