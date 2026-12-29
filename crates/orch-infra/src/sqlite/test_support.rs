//! Synthetic SQLite settlement faults. Available only with `test-support`.
//!
//! Finish and R41 closure fixtures should complete setup, then arm immediately
//! before calling the real consumer. Supply that consumer's own finish/closure
//! `CommitEvidence` to `Storage::write_daemon_owned`; the adapter invokes it on a
//! fresh snapshot with the original caller (including U1). This factory supplies
//! no evidence and makes no claim about the consumer's reconciliation policy.
//!
//! Arming selects the next writer COMMIT, not a read or a callback admission.
//! Keep the fixture quiescent between arming and the intended operation. Use a
//! separate instance for concurrent unrelated writers. Failed callback/BEGIN
//! attempts do not consume the fault. A successful settlement consumes it once.
//!
//! `CommitControl::fail_next_sync` is also separate: it selects the next writer
//! COMMIT and answers it as SQLite answers a failed sync.
//!
//! `CommitControl::expire_next_after_begin` is separate: it selects the next
//! request whose BEGIN IMMEDIATE succeeds with its deadline still ahead, and
//! answers it as expired there, before its callback. The rollback is real.
//!
//! ```no_run
//! use orch_infra::sqlite::{StorageOptions, test_support::{open, CommitFault}};
//! use orch_infra::data_dir::DataDir;
//! use orch_core::store::{Caller, CommitEvidence, Lane, Storage, WriteWork};
//! use std::sync::Arc;
//! async fn exercise(data: Arc<DataDir>, caller: Caller, finish: WriteWork,
//!                   evidence: Arc<dyn CommitEvidence>) -> orch_core::store::Result<()> {
//!     let (storage, control) = open(data, StorageOptions::default()).expect("fixture");
//!     // Seed claim/entities before arming. Use closure work/evidence here for C8.
//!     control.arm(CommitFault::CommittedUnknown).expect("not already armed");
//!     let answer = storage.write_daemon_owned(caller, Lane::Entities, finish, evidence).await;
//!     storage.close().await?;
//!     answer
//! }
//! ```
use super::{Result, SqliteError, SqliteStorage, StorageOptions};
use crate::data_dir::DataDir;
use orch_core::store::expiry::RowExpiryFamily;
use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, mpsc};

/// What one page of row expiry did, as the observer of
/// [`SqliteStorage::observe_expiry_pages`] is told it: once for every page
/// whose native scan ran, a failed one included, while its read transaction is
/// still open. A writer's recheck of a row is no page and is not counted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpiryScan {
    pub project: String,
    pub family: RowExpiryFamily,
    /// The page went on from a place in the walk, not from the first row.
    pub resumed: bool,
    /// Rows that the locator statement produced.
    pub locators: usize,
    /// Rows read whole and checked.
    pub hydrations: usize,
    pub failed: bool,
}

/// Observation points for one pending deletion page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlobReplayPoint {
    BeforeFirstRead,
    ReadSubmitted,
    Reading,
    Submitted(u64),
    Settling(u64),
}

pub(super) type BlobReplayObserver = Arc<dyn Fn(BlobReplayPoint) + Send + Sync>;

/// Durable settlement hidden from the writer's receipt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitFault {
    /// Execute a real COMMIT, then report an unclassified COMMIT error.
    CommittedUnknown,
    /// Execute a real ROLLBACK and hide its hook observation, then report the
    /// same error. Fresh evidence must distinguish this from committed state.
    RolledBackUnknown,
}

/// One storage instance's fault arm. No process-global hooks or runtime setting.
#[derive(Clone)]
pub struct CommitControl {
    pending: Arc<Mutex<Option<CommitFault>>>,
    expiry: Arc<AtomicBool>,
    sync: Arc<AtomicBool>,
}
impl CommitControl {
    pub(super) fn new(
        pending: Arc<Mutex<Option<CommitFault>>>,
        expiry: Arc<AtomicBool>,
        sync: Arc<AtomicBool>,
    ) -> Self {
        Self {
            pending,
            expiry,
            sync,
        }
    }
    /// Arm one failed sync at COMMIT: a real ROLLBACK, seen as SQLite's own
    /// rollback is, then `SQLITE_IOERR_FSYNC`.
    pub fn fail_next_sync(&self) {
        self.sync.store(true, Ordering::SeqCst);
    }
    /// Arm one admission expiry between BEGIN IMMEDIATE and the callback.
    pub fn expire_next_after_begin(&self) {
        self.expiry.store(true, Ordering::SeqCst);
    }
    /// Whether an armed expiry still waits for a request.
    pub fn expiry_pending(&self) -> bool {
        self.expiry.load(Ordering::SeqCst)
    }
    /// Arm the next COMMIT. Refuse to overwrite an unconsumed fault.
    pub fn arm(&self, fault: CommitFault) -> std::result::Result<(), AlreadyArmed> {
        let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        if pending.is_some() {
            return Err(AlreadyArmed);
        }
        *pending = Some(fault);
        Ok(())
    }
}
/// An earlier arm has not reached a COMMIT yet.
#[derive(Debug, thiserror::Error)]
#[error("synthetic COMMIT fault is already armed")]
pub struct AlreadyArmed;

/// Open real migrated SQLite storage, initially with no fault armed.
/// The caller owns a synthetic, isolated data directory and its lifetime.
pub fn open(data: Arc<DataDir>, options: StorageOptions) -> Result<(SqliteStorage, CommitControl)> {
    let (sender, receiver) = mpsc::sync_channel(1);
    let storage = SqliteStorage::open_inner(data, options, Some(sender))?;
    let control = receiver.recv().map_err(|_| SqliteError::WriterClosed)?;
    Ok((storage, control))
}

/// Seed both copies of a generation in a never-restored synthetic database.
/// The lock must cover the fixture's direct `data` child, and schema setup
/// must have completed before this is called.
pub fn seed_backup_generation(
    fixture: &tempfile::TempDir,
    data: &DataDir,
    generation: &str,
) -> Result<()> {
    use crate::data_dir::confined::ConfinedDir;

    ConfinedDir::open(fixture.path())?.check_child_dir("data", data.root())?;
    if !super::restore::is_generation(generation) {
        return Err(std::io::Error::other("invalid synthetic generation").into());
    }
    let db = super::open_connection(
        data,
        super::ConnectionRole::Writer,
        super::Synchronous::Normal,
    )?;
    let tx = db.unchecked_transaction()?;
    tx.execute(
        "INSERT INTO daemon_config (key, value, revision) VALUES ('generation', ?1, 1)",
        [generation],
    )?;
    let mut file = data.root().create_file("generation")?;
    file.write_all(generation.as_bytes())?;
    file.sync_all()?;
    tx.commit()?;
    Ok(())
}

/// One point of an admitted export or backup, as its hook sees it.
pub struct ExportPoint<'a> {
    /// The step asked for, or one of the four points between steps that no stop
    /// refuses: `admitted`, `taking the directory`, `setting up the keeper` and
    /// `keeper ready`.
    pub at: &'static str,
    pub(super) state: &'a super::FailureState,
    pub(super) memory: &'a super::SqliteMemory,
    pub(super) closing: &'a dyn Fn() -> bool,
}

impl ExportPoint<'_> {
    /// Whether the storage's close has begun.
    pub fn closing(&self) -> bool {
        (self.closing)()
    }

    /// Latch the storage as lost, as a fatal observation does.
    pub fn lose_storage(&self) {
        self.state
            .latch(super::FailureSource::Tool, super::FatalCause::SqliteCorrupt);
    }

    /// Record a refusal on the storage's memory ledger, as an admission that it
    /// cannot pay does. Nothing is latched.
    pub fn exhaust_memory(&self) {
        self.memory.budget().opaque_heap_failure();
    }
}

/// Runs on the call's own thread, so it may block to hold the call. An error
/// fails the step or point it was given.
pub type ExportHook = Box<dyn FnMut(&ExportPoint<'_>) -> std::io::Result<()> + Send>;

/// Each hook waits for one call over its own data directory, so tests that run
/// together do not meet.
static EXPORT_HOOKS: Mutex<Vec<(std::path::PathBuf, ExportHook)>> = Mutex::new(Vec::new());

/// Hook the next export or backup admitted over the data directory at `data`,
/// also one of a storage that the test does not hold.
pub fn hook_next_export(
    data: &std::path::Path,
    hook: impl FnMut(&ExportPoint<'_>) -> std::io::Result<()> + Send + 'static,
) -> std::io::Result<()> {
    let data = data.canonicalize()?;
    EXPORT_HOOKS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push((data, Box::new(hook)));
    Ok(())
}

pub(super) fn take_export_hook(data: &DataDir) -> Option<ExportHook> {
    let database = data.database_path();
    let data = database.parent()?.canonicalize().ok()?;
    let mut hooks = EXPORT_HOOKS.lock().unwrap_or_else(PoisonError::into_inner);
    let index = hooks.iter().position(|(hooked, _)| *hooked == data)?;
    Some(hooks.swap_remove(index).1)
}

/// One observation of the actual close, on its caller or worker thread.
#[doc(hidden)]
pub enum StorageCloseEvent<'a> {
    Entered,
    WorkerFault,
    Returned(&'a orch_core::store::Result<()>),
}

pub(super) struct StorageCloseHook {
    pub(super) fail_worker: bool,
    pub(super) entered: std::sync::atomic::AtomicBool,
    pub(super) observe: Box<dyn Fn(StorageCloseEvent<'_>) + Send + Sync>,
}

static CLOSE_HOOKS: Mutex<Vec<(std::path::PathBuf, std::sync::Arc<StorageCloseHook>)>> =
    Mutex::new(Vec::new());

/// Attach one close observation to the next storage owner for this directory.
#[doc(hidden)]
pub fn hook_next_storage_close(
    data: &std::path::Path,
    fail_worker: bool,
    observe: impl Fn(StorageCloseEvent<'_>) + Send + Sync + 'static,
) -> std::io::Result<()> {
    let data = data.canonicalize()?;
    CLOSE_HOOKS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push((
            data,
            std::sync::Arc::new(StorageCloseHook {
                fail_worker,
                entered: false.into(),
                observe: Box::new(observe),
            }),
        ));
    Ok(())
}

pub(super) fn take_storage_close_hook(data: &DataDir) -> Option<std::sync::Arc<StorageCloseHook>> {
    let database = data.database_path();
    let data = database.parent()?.canonicalize().ok()?;
    let mut hooks = CLOSE_HOOKS.lock().unwrap_or_else(PoisonError::into_inner);
    let index = hooks.iter().position(|(hooked, _)| *hooked == data)?;
    Some(hooks.swap_remove(index).1)
}

#[cfg(test)]
mod tests;

mod lineage;
pub use lineage::{DatabaseImage, DatabaseRows, OfflineDatabase};
