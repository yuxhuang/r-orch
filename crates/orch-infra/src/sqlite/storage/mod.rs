//! Owned SQLite storage composition. The daemon continues using files until T24.
#[cfg(test)]
mod close_slot_tests;
#[cfg(test)]
mod containment_tests;
mod daemon;
mod dispatch;
pub(super) use dispatch::save_dispatch_off;
pub use dispatch::{DispatchEnd, SavedDispatch, SavedDispatchStore};
mod due;
pub use due::{DueJob, DueTimeStore};
#[cfg(test)]
mod exclusion_tests;
mod export;
#[cfg(test)]
#[cfg(target_os = "linux")]
mod export_tests;
mod file_facts;
#[cfg(target_os = "linux")]
pub use file_facts::{
    Sizes as StatusSizes, Stopped as StatusFilesStopped, Unavailable as StatusFileUnavailable,
};
mod finish;
mod generation;
mod import_batch;
pub use import_batch::{ImportTaskSession, import_working_bytes};
#[cfg(test)]
mod memory_tests;
mod optimize;
mod outbound;
#[cfg(test)]
mod outbound_tests;
mod page;
#[cfg(test)]
mod page_tests;
mod pending_blobs;
pub use pending_blobs::{BlobReplayFence, PendingBlobPage};
mod ports;
pub use ports::SqliteTickSnapshot;
#[cfg(test)]
mod prior_latch_tests;
mod project_source;
mod prune;
pub use prune::{EventPruneAdmission, EventPrunePass, FAILED_RETENTION_KEY, SUCCESS_RETENTION_KEY};
#[cfg(test)]
mod prune_tests;
mod query;
#[cfg(test)]
mod queue_expiry_tests;
mod receipts;
mod reservation;
mod restart;
mod retirement;
pub use retirement::{BootstrapSnapshot, SnapshotRetirement};
#[cfg(test)]
pub(in crate::sqlite) mod restart_tests;
mod retained;
mod sampled;
pub use sampled::{ActiveClaim, PeerRoute};
mod status;
pub use status::{DamagedStatusRecord, DatabaseRecords, DatabaseStatus, LeaseExpiry};
pub use status::{VerifiedFacts, VerifiedStatus, VerifyOptions};
mod sweep;
pub use sweep::BlobRetirement;
#[cfg(test)]
mod tests;
pub(in crate::sqlite) mod view;
pub use view::{AttachmentDamage, AttachmentRead};
mod wal;
pub use wal::WalFigures;
#[cfg(test)]
mod wal_tests;
pub(in crate::sqlite) use retained::UnitWork;
pub use retained::{
    AttachedWork, MAX_ATTACHED_FILE_BYTES, MAX_ATTACHED_WRITE_BYTES, PublishedAttachments,
    RetainedWrite, StagedRunPrompt, WriteAttempt,
};

#[cfg(test)]
use super::open_connection;
use super::{
    ConnectionHandle, ConnectionRole, CustodyOwner, EventProducerOptions, FailureSource,
    FailureState, ProducerHeld, ReadPool, Result, SqliteError, SqliteMemory, Synchronous, Writer,
    WriterHandle, migrations, open_connection_with_memory,
    writer::WriterEnded,
    writer::wal::{Counted, WalLog},
};
use super::{non_task_cursor::NonTaskCursors, task_adapter::TaskCursors};
use crate::{blob::DiskBlobStore, data_dir::DataDir};
use async_trait::async_trait;
use orch_core::{
    clock::Clock,
    store::{
        self, Caller, Entity, EntityKind, Filter, Page, PageRequest, ReadSnapshot, Record,
        Revision, Storage, StoreError, WriteWork,
    },
};
use std::{
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};
use view::{ReadView, Unit};

/// Import-only physical whole-get capacity. The capacity is charged only while a
/// live exclusive lease holds it: the buffers it covers exist only inside a lease,
/// so the ledger counts them there and nowhere else. A lease credits it against a
/// reader's own envelope. Ordinary storage never creates this owner.
pub struct ImportReadWindow {
    busy: Mutex<()>,
    budget: crate::import::memory::Budget,
    /// Zero marks the inline-only witness: it never covers a physical read.
    bytes: u64,
}
impl ImportReadWindow {
    pub fn bytes() -> Option<u64> {
        crate::blob::MAX_BLOB_BYTES.checked_add(1)?.checked_mul(4)
    }
    /// Names the capacity without charging it. Charge it with [`Self::hold`] to
    /// predict a peak, or by borrowing a lease to read.
    pub fn new(
        budget: &crate::import::memory::Budget,
    ) -> std::result::Result<Self, crate::import::memory::MemoryFailure> {
        use crate::import::memory::Mechanism;
        Ok(Self {
            busy: Mutex::new(()),
            budget: budget.clone(),
            bytes: Self::bytes().ok_or_else(|| budget.overflow(Mechanism::Orch))?,
        })
    }
    /// A same-ledger, exclusive no-read witness. Only preflight may construct
    /// it after proving a fresh invocation has only small inline flat rows.
    pub(crate) fn inline_only(budget: &crate::import::memory::Budget) -> Self {
        Self {
            busy: Mutex::new(()),
            budget: budget.clone(),
            bytes: 0,
        }
    }
    /// Charge the capacity for as long as the caller holds the guard: a probe of
    /// the peaks a lease will see. Nothing is allocated, so the caller drops the
    /// guard when its prediction ends.
    pub fn hold(
        &self,
    ) -> std::result::Result<crate::import::memory::Reservation, crate::import::memory::MemoryFailure>
    {
        self.budget
            .reserve(crate::import::memory::Mechanism::Orch, self.bytes)
    }
    fn physical(&self) -> bool {
        self.bytes != 0
    }
    pub fn belongs_to(&self, budget: &crate::import::memory::Budget) -> bool {
        self.budget.shares_ledger(budget)
    }
    /// Never wait behind a reader that might itself need the writer queue.
    /// A nested or competing operation refuses before its first physical read.
    /// A physical window charges its capacity here; the lease releases it.
    pub(crate) fn borrow(
        &self,
        budget: &crate::import::memory::Budget,
    ) -> store::Result<ImportReadLease<'_>> {
        if !self.belongs_to(budget) {
            return Err(backend("foreign import reader ledger"));
        }
        let held = match self.busy.try_lock() {
            Ok(held) => held,
            // The mutex contains no data. Unwinding destroys physical buffers
            // before this lease; poisoning does not invalidate the capacity.
            Err(std::sync::TryLockError::Poisoned(error)) => error.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => {
                return Err(backend("import reader window busy"));
            }
        };
        let lease = ImportReadLease {
            charge: Mutex::new(None),
            window: self,
            _held: held,
        };
        lease.charge_capacity()?;
        Ok(lease)
    }
}
/// The charge is the first field: it leaves the ledger before the exclusion ends,
/// and after every buffer the lease covered has been destroyed.
pub(crate) struct ImportReadLease<'a> {
    charge: Mutex<Option<crate::import::memory::Reservation>>,
    window: &'a ImportReadWindow,
    _held: std::sync::MutexGuard<'a, ()>,
}
impl ImportReadLease<'_> {
    fn charge_capacity(&self) -> store::Result<()> {
        if self.window.physical() {
            // The reservation latches a refusal on the ledger, which the invocation
            // reports; the storage port carries no typed memory error.
            let held = self
                .window
                .hold()
                .map_err(|_| backend("import read window exceeds the memory budget"))?;
            *self
                .charge
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(held);
        }
        Ok(())
    }
    /// Run `load`, which allocates no physical read buffer, with the capacity off
    /// the ledger, then charge it again. The caller holds no reader across the call.
    pub(crate) fn without_capacity<R>(&self, load: impl FnOnce() -> R) -> store::Result<R> {
        drop(
            self.charge
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take(),
        );
        let loaded = load();
        self.charge_capacity()?;
        Ok(loaded)
    }
    /// Check in the reader's selecting transaction, before content or native
    /// readers can touch an object. Zero-byte and dangling references also
    /// invalidate a no-read witness; absence never grants whole-get credit.
    pub(crate) fn check_objects(
        &self,
        tx: &rusqlite::Transaction<'_>,
        project: &str,
    ) -> store::Result<()> {
        if self.window.physical() {
            return Ok(());
        }
        for table in [
            "blobs",
            "task_blob_refs",
            "entity_blob_refs",
            "retry_blob_refs",
            "task_attachments",
            "run_events",
        ] {
            let exists: bool = tx
                .query_row(
                    &format!("SELECT EXISTS(SELECT 1 FROM {table} WHERE project_id=?1)"),
                    [project],
                    |r| r.get(0),
                )
                .map_err(|_| backend("inline import object census failed"))?;
            if exists {
                return Err(backend("inline import cannot read physical objects"));
            }
        }
        Ok(())
    }
    pub(crate) fn credit(&self, budget: &crate::import::memory::Budget) -> store::Result<u64> {
        if !self.window.belongs_to(budget) {
            return Err(backend("foreign import reader ledger"));
        }
        Ok(self
            .charge
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .map_or(0, |held| held.bytes()))
    }
}

/// Construction inputs, supplied by the daemon after acquiring its data lock.
/// Generation must change after restore and on each daemon start.
pub struct StorageOptions {
    /// Existing invocation codec charge; absent for ordinary storage.
    pub import_custody: Option<Arc<crate::import::memory::Reservation>>,
    /// Same-ledger exclusive physical reader capacity for offline imports.
    pub import_read_window: Option<Arc<ImportReadWindow>>,
    #[cfg(test)]
    pub(crate) construction_probe: Option<Arc<ConstructionProbe>>,
    pub generation: String,
    pub synchronous: Synchronous,
    pub read_connections: usize,
    pub writer_capacity: usize,
    pub snapshot_idle: Duration,
    pub clock: Arc<dyn Clock>,
    #[cfg(test)]
    pub(crate) reader_setup: Option<ReaderSetup>,
    #[cfg(test)]
    pub(crate) reader_progress: Option<Box<dyn FnMut() -> bool + Send>>,
    #[cfg(test)]
    pub(crate) writer_setup: Option<WriterSetup>,
    #[cfg(test)]
    pub(crate) writer_commit_probe: Option<super::writer::CommitProbe>,
    #[cfg(test)]
    pub(crate) writer_clock_wait: Option<WriterClockWait>,
    #[cfg(test)]
    pub(crate) completion_probe: Option<Arc<dyn Fn() + Send + Sync>>,
    #[cfg(test)]
    pub(crate) pin_now: Option<Arc<dyn Fn() -> Instant + Send + Sync>>,
    // Fixtures testing corruption/cleanup opt out of incidental admission expiry.
    #[cfg(test)]
    pub(crate) unbounded_read_admission: bool,
    #[cfg(test)]
    pub(crate) write_admission: Option<WriteAdmission>,
    #[cfg(test)]
    pub(crate) write_observation_probe: Option<Arc<dyn Fn() -> Option<SqliteError> + Send + Sync>>,
    #[cfg(test)]
    pub(crate) write_submitted_probe: Option<Arc<dyn Fn() + Send + Sync>>,
    #[cfg(test)]
    pub(crate) write_completion_probe: Option<WriteCompletionProbe>,
    #[cfg(test)]
    pub(crate) daemon_operation_probe: Option<Arc<dyn Fn(tokio::task::AbortHandle) + Send + Sync>>,
    #[cfg(test)]
    pub(crate) daemon_ask_probe: Option<Arc<dyn Fn() + Send + Sync>>,
    #[cfg(test)]
    pub(crate) close_control: Option<Arc<CloseControl>>,
    /// The least a write in any lane, or a snapshot open, waits for admission in a
    /// fixture built on this adapter from outside its unit tests, so that a loaded
    /// host does not refuse it. The unit tests here, a build without
    /// `test-support` or debug assertions, and every release build (`build.rs`) have
    /// only the production limits.
    /// A fixture that proves those limits takes [`Self::with_production_admission`].
    #[cfg(all(fixture_admission, debug_assertions, not(test)))]
    pub fixture_admission: Option<Duration>,
}
#[cfg(any(test, feature = "test-support"))]
impl StorageOptions {
    /// Whether this adapter was compiled with the fixture admission option.
    pub const HAS_FIXTURE_ADMISSION: bool =
        cfg!(all(fixture_admission, debug_assertions, not(test)));

    /// Keep the production admission limits.
    #[cfg_attr(
        any(test, not(all(fixture_admission, debug_assertions))),
        allow(unused_mut, reason = "there is no longer wait to remove")
    )]
    pub fn with_production_admission(mut self) -> Self {
        #[cfg(all(fixture_admission, debug_assertions, not(test)))]
        {
            self.fixture_admission = None;
        }
        self
    }
}
#[cfg(test)]
type WriterClockWait = (
    Arc<dyn Fn() -> Instant + Send + Sync>,
    Arc<dyn Fn(Duration) + Send + Sync>,
);
#[cfg(test)]
type WriteCompletionProbe = Arc<dyn Fn(&rusqlite::Transaction<'_>) + Send + Sync>;
#[cfg(test)]
type WriteAdmission = Arc<dyn Fn(Instant, Option<Instant>) -> Option<Instant> + Send + Sync>;
#[cfg(test)]
type ReaderSetup = Box<dyn Fn(&mut rusqlite::Connection) + Send>;
/// Test control of one snapshot's idle bound. The read worker reads the idle time
/// from here instead of its clock, so a test decides when the zero-remaining
/// branch runs with no sleep and no shorter bound. A control belongs to exactly
/// one snapshot: [`SqliteStorage::arm_idle_control`] hands it to the next one that
/// is requested, and the worker finds it by that snapshot's `expired` flag.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct IdleControl {
    elapsed_nanos: std::sync::atomic::AtomicU64,
    reached: std::sync::atomic::AtomicUsize,
    expired_at_branch: AtomicBool,
}
#[cfg(test)]
impl IdleControl {
    /// Sets the idle time the worker sees; the bound itself is unchanged.
    pub(crate) fn set_elapsed(&self, elapsed: Duration) {
        let nanos = u64::try_from(elapsed.as_nanos()).expect("idle time fits u64 nanoseconds");
        self.elapsed_nanos.store(nanos, Ordering::SeqCst);
    }
    /// How many times the worker found no idle time remaining and ended the view.
    pub(crate) fn reached(&self) -> usize {
        self.reached.load(Ordering::SeqCst)
    }
    /// Whether the snapshot's `expired` flag was already set when the branch ran.
    pub(crate) fn expired_at_branch(&self) -> bool {
        self.expired_at_branch.load(Ordering::SeqCst)
    }
    fn elapsed(&self) -> Duration {
        Duration::from_nanos(self.elapsed_nanos.load(Ordering::SeqCst))
    }
    fn record_branch(&self, expired: &AtomicBool) {
        self.expired_at_branch
            .store(expired.load(Ordering::SeqCst), Ordering::SeqCst);
        self.reached.fetch_add(1, Ordering::SeqCst);
    }
}
#[cfg(test)]
#[derive(Default)]
struct IdleControls {
    armed: Option<Arc<IdleControl>>,
    bound: Vec<(Arc<AtomicBool>, Arc<IdleControl>)>,
}
#[cfg(test)]
type WriterSetup = Box<dyn FnOnce(&mut rusqlite::Connection) + Send>;
impl Default for StorageOptions {
    fn default() -> Self {
        Self {
            #[cfg(test)]
            construction_probe: None,
            import_custody: None,
            import_read_window: None,
            generation: nanoid::nanoid!(),
            synchronous: Synchronous::Normal,
            read_connections: 4,
            writer_capacity: 64,
            snapshot_idle: Duration::from_secs(5),
            clock: Arc::new(crate::clock::SystemClock),
            #[cfg(test)]
            reader_setup: None,
            #[cfg(test)]
            reader_progress: None,
            #[cfg(test)]
            writer_setup: None,
            #[cfg(test)]
            writer_commit_probe: None,
            #[cfg(test)]
            writer_clock_wait: None,
            #[cfg(test)]
            completion_probe: None,
            #[cfg(test)]
            pin_now: None,
            #[cfg(test)]
            unbounded_read_admission: false,
            #[cfg(test)]
            write_admission: None,
            #[cfg(test)]
            write_observation_probe: None,
            #[cfg(test)]
            write_submitted_probe: None,
            #[cfg(test)]
            write_completion_probe: None,
            #[cfg(test)]
            daemon_operation_probe: None,
            #[cfg(test)]
            daemon_ask_probe: None,
            #[cfg(test)]
            close_control: None,
            #[cfg(all(fixture_admission, debug_assertions, not(test)))]
            fixture_admission: Some(Duration::from_secs(10)),
        }
    }
}
struct Shared {
    memory: SqliteMemory,
    state: FailureState,
    disk: Arc<DiskBlobStore>,
    prune_passes: prune::PrunePasses,
    retry_admission: orch_core::store::retries::stream::RetryStreamAdmission,
    restart_owner: std::sync::Weak<DataDir>,
    restart_session: Mutex<Option<orch_core::store::leases::restart::RestartSession>>,
    peer_authority: Mutex<Option<Arc<Mutex<restart::PeerState>>>>,
    task_cursors: TaskCursors,
    cursors: NonTaskCursors,
    /// The one Task whose attachment declaration the locked import has hydrated.
    import_declaration: Mutex<import_batch::DeclarationSlot>,
    clock: Arc<dyn Clock>,
    stopping: AtomicBool,
    /// Cancelled with `stopping`, for work that no worker of this storage runs.
    closing: tokio_util::sync::CancellationToken,
    interrupts: Mutex<Vec<Option<rusqlite::InterruptHandle>>>,
    idle: Duration,
    active_reads: Arc<super::read_pool::ActiveReads>,
    /// The log's counts, from the writer's commits and the checkpoint calls.
    wal: Arc<WalLog>,
    #[cfg(test)]
    idle_controls: Mutex<IdleControls>,
    #[cfg(test)]
    completion_probe: Option<Arc<dyn Fn() + Send + Sync>>,
    #[cfg(test)]
    pin_now: Option<Arc<dyn Fn() -> Instant + Send + Sync>>,
    #[cfg(test)]
    unbounded_read_admission: bool,
    #[cfg(test)]
    write_admission: Option<WriteAdmission>,
    #[cfg(all(fixture_admission, debug_assertions, not(test)))]
    fixture_admission: Option<Duration>,
    #[cfg(test)]
    write_observation_probe: Option<Arc<dyn Fn() -> Option<SqliteError> + Send + Sync>>,
    // Every worker and queued retained operation owns Shared.
    // Release the invocation charge only after their allocations are destroyed.
    _import_custody: Option<Arc<crate::import::memory::Reservation>>,
    import_read_window: Option<Arc<ImportReadWindow>>,
    _working: crate::import::memory::Reservation,
    #[cfg(test)]
    write_submitted_probe: Option<Arc<dyn Fn() + Send + Sync>>,
    #[cfg(test)]
    write_completion_probe: Option<WriteCompletionProbe>,
    #[cfg(test)]
    daemon_operation_probe: Option<Arc<dyn Fn(tokio::task::AbortHandle) + Send + Sync>>,
    #[cfg(test)]
    daemon_ask_probe: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Every read this storage was asked for, counted where its request is
    /// made: the oracle for "no further read was attempted".
    #[cfg(test)]
    read_attempts: std::sync::atomic::AtomicUsize,
    /// Every read request admitted into the reader request queue.
    #[cfg(test)]
    queued_reads: std::sync::atomic::AtomicUsize,
    /// Every read snapshot whose open acknowledgement succeeded.
    #[cfg(test)]
    opened_reads: std::sync::atomic::AtomicUsize,
    /// The readers' one armed pause at the end of a transaction.
    #[cfg(test)]
    transaction_end_pause: Option<super::read_pool::TransactionEndPause>,
    /// Per-read ordering record of actual slot returns and retirement receipt
    /// sends.
    #[cfg(test)]
    retirement_trace: super::read_pool::RetirementTrace,
}
impl Shared {
    fn require_import_physical(&self) -> store::Result<()> {
        if self
            .import_read_window
            .as_ref()
            .is_some_and(|w| !w.physical())
        {
            return Err(backend("inline import cannot admit physical work"));
        }
        Ok(())
    }
    fn check_import_entity(&self, entity: &Entity) -> store::Result<()> {
        if self
            .import_read_window
            .as_ref()
            .is_some_and(|w| !w.physical())
        {
            // These flat families have no mandatory object. The root's member
            // names are included by serializing the actual Entity. At <=32KiB
            // every scalar and the complete detail remain inline (<64KiB).
            if !matches!(entity, Entity::Template(_) | Entity::Config(_))
                || !super::import_integrity::EncodingSize::of(entity)
                    .is_some_and(|s| s.inline_flat())
            {
                return Err(backend("inline import row requires physical capacity"));
            }
        }
        Ok(())
    }
    fn stop(&self) {
        self.stopping.store(true, Ordering::SeqCst);
        self.closing.cancel();
        for handle in self
            .interrupts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .flatten()
        {
            handle.interrupt();
        }
    }
    /// Admission of a write: refused once the state is latched (R128) or closing.
    fn available(&self) -> Result<()> {
        self.state.ensure_available()?;
        if let Some(error) = self.memory.budget().failure() {
            return Err(error.into());
        }
        self.readable()
    }
    /// Admission of a snapshot or of a call on one. A latch set before it does not
    /// refuse a read (R128 lists mutations, claims and checkpoints; issue 389).
    fn readable(&self) -> Result<()> {
        if self.stopping.load(Ordering::SeqCst) {
            Err(SqliteError::WriterClosed)
        } else {
            Ok(())
        }
    }
    /// A fatal observation since `since`, on any connection, may mean that what the
    /// snapshot reads is damaged, as for `ReadPool::read`: refuse its value.
    fn refuse_fresh_fatal(&self, since: u64) -> Result<()> {
        if self.state.fatal_observations() == since {
            Ok(())
        } else {
            self.state.ensure_available()
        }
    }
}
struct Owner {
    shared: Arc<Shared>,
    data: Mutex<Option<Arc<DataDir>>>,
    sync: Synchronous,
    writer: WriterHandle,
    reads: mpsc::SyncSender<OpenRead>,
    stop: mpsc::SyncSender<()>,
    thread: Mutex<Option<JoinHandle<()>>>,
    /// The one owned close started by ordered stop, retained across dropped or
    /// expired waits and repeated stops so its settled outcome is never lost.
    ordered_close: OnceLock<tokio::sync::watch::Receiver<Option<std::result::Result<(), String>>>>,
    /// See `SqliteStorage::stop_record_turn`.
    publication: Arc<tokio::sync::Mutex<()>>,
    /// The one export at a time and its stop (see `export::Exports`).
    exports: export::Exports,
    retirement: tokio::sync::Mutex<Option<sweep::RetireWindow>>,
    #[cfg(test)]
    refuse_blob_naming_index: AtomicBool,
    blob_adoption: tokio::sync::Mutex<Option<sweep::AdoptWindow>>,
    blob_deletion: tokio::sync::Mutex<Option<pending_blobs::DeletionWindow>>,
    /// Set by the first retained event producer and never cleared.
    producer: AtomicBool,
    /// Set by `fail_next_read`; the next snapshot takes it and is refused.
    #[cfg(any(test, feature = "test-support"))]
    read_fault: AtomicBool,
    /// Set by `before_next_verified_facts`; the next `verified_status` that
    /// reaches its facts runs it first.
    #[cfg(any(test, feature = "test-support"))]
    before_facts: Mutex<Option<status::FactsHook>>,
    /// Set by `observe_expiry_pages`.
    #[cfg(any(test, feature = "test-support"))]
    expiry_observer: Mutex<Option<ExpiryObserver>>,
    #[cfg(any(test, feature = "test-support"))]
    blob_replay_observer: Mutex<Option<super::test_support::BlobReplayObserver>>,
    #[cfg(any(test, feature = "test-support"))]
    close_hook: Option<Arc<super::test_support::StorageCloseHook>>,
    #[cfg(test)]
    close_control: Option<Arc<CloseControl>>,
}
#[cfg(any(test, feature = "test-support"))]
type ExpiryObserver = Arc<dyn Fn(super::test_support::ExpiryScan) + Send + Sync>;
impl Owner {
    fn stop(&self) {
        self.exports.seal();
        self.shared.stop();
        self.data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        self.writer.close();
        let _ = self.stop.try_send(());
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Owned entry point. Neither connection nor transaction crosses its worker
/// boundary. The last storage client stops the workers even if snapshots remain.
/// External `Arc<DataDir>` clones retain their own directory lock ownership.
#[derive(Clone)]
pub struct SqliteStorage {
    owner: Arc<Owner>,
    /// `None` only in the handle that the custody producer holds: the storage's
    /// own parts must not keep its workers running.
    life: Option<Arc<ClientLife>>,
}
// Snapshot handles retain the reply state, not write admission. The last
// Storage handle stops workers even when a client leaks a snapshot handle.
struct ClientLife {
    owner: Arc<Owner>,
    /// The one custody owner, made on first use. It goes with the last client.
    custody: OnceLock<CustodyOwner>,
    /// Held while the owner is made, so that simultaneous callers get one.
    making: Mutex<()>,
}

/// Why a storage gave no custody owner.
#[derive(Debug, thiserror::Error)]
pub enum CustodyRefused {
    /// The writer's one producer place was taken, and not by the owner: see
    /// [`ProducerHeld`].
    #[error(transparent)]
    ProducerHeld(#[from] ProducerHeld),
    #[error(transparent)]
    Storage(#[from] StoreError),
}
impl Drop for ClientLife {
    fn drop(&mut self) {
        self.owner.stop();
    }
}
impl SqliteStorage {
    #[cfg(any(test, feature = "test-support"))]
    pub(in crate::sqlite) fn synthetic_data(&self) -> Result<Arc<DataDir>> {
        self.owner
            .data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .ok_or(SqliteError::WriterClosed)
    }

    /// Refuse the next snapshot of this storage, asked through any handle, with
    /// a backend error. For a test of the reread after a lost commit reply.
    #[cfg(any(test, feature = "test-support"))]
    pub fn fail_next_read(&self) {
        self.owner.read_fault.store(true, Ordering::SeqCst);
    }
    /// Whether the fault of `fail_next_read` still waits for a snapshot.
    #[cfg(any(test, feature = "test-support"))]
    pub fn read_fault_pending(&self) -> bool {
        self.owner.read_fault.load(Ordering::SeqCst)
    }
    /// Tell `observer` of every page of row expiry asked of this storage from
    /// now on, through any handle. It is called on the reader's thread with the
    /// page's transaction open, so a blocking observer holds that page.
    #[cfg(any(test, feature = "test-support"))]
    pub fn observe_expiry_pages(
        &self,
        observer: impl Fn(super::test_support::ExpiryScan) + Send + Sync + 'static,
    ) {
        *self
            .owner
            .expiry_observer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Arc::new(observer));
    }
    /// The observer, taken out of its lock so that it may block.
    #[cfg(any(test, feature = "test-support"))]
    fn expiry_observer(&self) -> Option<ExpiryObserver> {
        self.owner
            .expiry_observer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub fn open(data: Arc<DataDir>, options: StorageOptions) -> Result<Self> {
        let memory = SqliteMemory::compatibility()?;
        Self::open_with_memory(data, options, memory)
    }
    /// Caller retains the same context through locked reads, startup and drain.
    pub fn open_with_memory(
        data: Arc<DataDir>,
        options: StorageOptions,
        memory: SqliteMemory,
    ) -> Result<Self> {
        Self::check_capacity(&options)?;
        let workers = Self::reserve_workers(&options, &memory)?;
        Self::open_with_workers(data, options, memory, workers)
    }
    /// Open with a synthetic COMMIT fault control delivered through `synthetic_control`.
    #[cfg(any(test, feature = "test-support"))]
    pub(in crate::sqlite) fn open_inner(
        data: Arc<DataDir>,
        options: StorageOptions,
        synthetic_control: Option<mpsc::SyncSender<super::test_support::CommitControl>>,
    ) -> Result<Self> {
        let memory = SqliteMemory::compatibility()?;
        Self::check_capacity(&options)?;
        let workers = Self::reserve_workers(&options, &memory)?;
        Self::open_with_workers_inner(data, options, memory, workers, synthetic_control)
    }
    fn check_capacity(options: &StorageOptions) -> Result<()> {
        if options.read_connections == 0
            || options.writer_capacity == 0
            || options.snapshot_idle.is_zero()
        {
            return Err(SqliteError::InvalidCapacity);
        }
        Ok(())
    }
    /// Channels, slots, worker ownership and the explicit executor stacks of the
    /// owner, the writer and every reader; `None` on overflow.
    fn worker_bytes(options: &StorageOptions) -> Option<u64> {
        let workers = options.read_connections.checked_add(2)?;
        let bytes = workers.checked_mul(STORAGE_THREAD_STACK_BYTES + 65536)?;
        u64::try_from(bytes).ok()
    }
    /// Admit the construction envelope of one storage owner before anything is
    /// created. A caller that must refuse before it creates a destination reserves
    /// this first and hands the guard to `open_with_workers`, which keeps it until
    /// the last worker has stopped. Queued import payloads stay charged by their
    /// producer until the receipt drains.
    pub fn reserve_workers(
        options: &StorageOptions,
        memory: &SqliteMemory,
    ) -> Result<crate::import::memory::Reservation> {
        use crate::import::memory::Mechanism;
        let bytes = Self::worker_bytes(options)
            .ok_or_else(|| memory.budget().overflow(Mechanism::Fixed))?;
        Ok(memory.budget().reserve(Mechanism::Fixed, bytes)?)
    }
    /// Open with an envelope already admitted by `reserve_workers` on this
    /// context's ledger. A guard from another ledger or of another size is refused
    /// before any thread or connection exists.
    pub fn open_with_workers(
        data: Arc<DataDir>,
        options: StorageOptions,
        memory: SqliteMemory,
        working: crate::import::memory::Reservation,
    ) -> Result<Self> {
        Self::open_with_workers_inner(
            data,
            options,
            memory,
            working,
            #[cfg(any(test, feature = "test-support"))]
            None,
        )
    }
    fn open_with_workers_inner(
        data: Arc<DataDir>,
        options: StorageOptions,
        memory: SqliteMemory,
        working: crate::import::memory::Reservation,
        #[cfg(any(test, feature = "test-support"))] synthetic_control: Option<
            mpsc::SyncSender<super::test_support::CommitControl>,
        >,
    ) -> Result<Self> {
        Self::check_capacity(&options)?;
        if options
            .import_custody
            .as_ref()
            .is_some_and(|guard| !guard.belongs_to(memory.budget()))
            || options
                .import_read_window
                .as_ref()
                .is_some_and(|window| !window.belongs_to(memory.budget()))
            || !working.belongs_to(memory.budget())
            || Self::worker_bytes(&options) != Some(working.bytes())
        {
            return Err(SqliteError::InvalidCapacity);
        }
        let owner_data = data.clone();
        let owner_sync = options.synchronous;
        let (started, ready) = mpsc::sync_channel(1);
        let (stop, stopped) = mpsc::sync_channel(1);
        #[cfg(test)]
        let construction_probe = options.construction_probe.clone();
        #[cfg(test)]
        let close_control = options.close_control.clone();
        #[cfg(any(test, feature = "test-support"))]
        let close_hook = super::test_support::take_storage_close_hook(&data);
        #[cfg(any(test, feature = "test-support"))]
        let worker_close_hook = close_hook.clone();
        let thread = storage_thread_builder(
            "sqlite-owner",
            #[cfg(test)]
            &construction_probe,
        )?
        .spawn(move || {
            #[cfg(test)]
            let _worker = ConstructionProbe::enter(&construction_probe);
            let setup = (|| {
                let mut conn = open_connection_with_memory(
                    &data,
                    ConnectionRole::Writer,
                    options.synchronous,
                    &memory,
                )?;
                // The migration notes the first destination write itself, after its
                // admission and read-only checks, so a refusal before that is pre-write.
                migrations::migrate(&data, &mut conn)?;
                drop(conn);
                let state = FailureState::new();
                let shared = Arc::new(Shared {
                    memory: memory.clone(),
                    _working: working,
                    _import_custody: options.import_custody,
                    import_read_window: options.import_read_window,
                    disk: Arc::new(
                        DiskBlobStore::open(data.root()).map_err(SqliteError::EntityPublication)?,
                    ),
                    prune_passes: Default::default(),
                    retry_admission: Default::default(),
                    restart_owner: Arc::downgrade(&data),
                    restart_session: Mutex::new(None),
                    peer_authority: Mutex::new(None),
                    state: state.clone(),
                    task_cursors: TaskCursors::new(&options.generation),
                    cursors: NonTaskCursors::new(options.generation),
                    import_declaration: Mutex::default(),
                    clock: options.clock,
                    stopping: AtomicBool::new(false),
                    closing: Default::default(),
                    interrupts: Mutex::new((0..options.read_connections).map(|_| None).collect()),
                    idle: options.snapshot_idle,
                    active_reads: Arc::new(super::read_pool::ActiveReads::default()),
                    wal: Arc::default(),
                    #[cfg(test)]
                    idle_controls: Mutex::default(),
                    #[cfg(test)]
                    completion_probe: options.completion_probe,
                    #[cfg(test)]
                    pin_now: options.pin_now,
                    #[cfg(test)]
                    unbounded_read_admission: options.unbounded_read_admission,
                    #[cfg(test)]
                    write_admission: options.write_admission,
                    #[cfg(all(fixture_admission, debug_assertions, not(test)))]
                    fixture_admission: options.fixture_admission,
                    #[cfg(test)]
                    write_observation_probe: options.write_observation_probe,
                    #[cfg(test)]
                    write_submitted_probe: options.write_submitted_probe,
                    #[cfg(test)]
                    write_completion_probe: options.write_completion_probe,
                    #[cfg(test)]
                    daemon_operation_probe: options.daemon_operation_probe,
                    #[cfg(test)]
                    daemon_ask_probe: options.daemon_ask_probe,
                    #[cfg(test)]
                    read_attempts: std::sync::atomic::AtomicUsize::new(0),
                    #[cfg(test)]
                    queued_reads: std::sync::atomic::AtomicUsize::new(0),
                    #[cfg(test)]
                    opened_reads: std::sync::atomic::AtomicUsize::new(0),
                    #[cfg(test)]
                    transaction_end_pause: Some(Default::default()),
                    #[cfg(test)]
                    retirement_trace: Default::default(),
                });
                let mut pool = ReadPool::open_with_state_and_memory(
                    &data,
                    options.synchronous,
                    options.read_connections,
                    state.clone(),
                    &memory,
                )?;
                pool.active = shared.active_reads.clone();
                #[cfg(test)]
                pool.pause_transaction_ends(
                    shared
                        .transaction_end_pause
                        .clone()
                        .expect("the readers' pause is installed"),
                );
                #[cfg(test)]
                pool.record_retirement_trace(shared.retirement_trace.clone());
                #[cfg(test)]
                if let Some(setup) = options.reader_setup {
                    pool.configure_test_readers(setup);
                }
                #[cfg(test)]
                if let Some(probe) = options.reader_progress {
                    pool.configure_progress_for_test(probe);
                }
                let (writer, handle) = Writer::open_bound(
                    &data,
                    options.synchronous,
                    options.writer_capacity,
                    state,
                    &memory,
                    Some(&shared.disk),
                )?;
                let mut writer = writer;
                writer.track_wal(&shared.wal)?;
                #[cfg(any(test, feature = "test-support"))]
                if let Some(sender) = synthetic_control {
                    let _ = sender.send(writer.synthetic_control());
                }
                #[cfg(test)]
                let writer = {
                    let mut writer = writer;
                    if let Some((now, wait)) = options.writer_clock_wait {
                        writer.set_clock_and_wait(move || now(), move |d| wait(d));
                    }
                    if let Some(probe) = options.writer_commit_probe {
                        writer.set_commit_probe(probe);
                    }
                    if let Some(setup) = options.writer_setup {
                        setup(writer.connection_for_test());
                    }
                    writer
                };
                let (reads, requests) = mpsc::sync_channel(options.read_connections);
                let requests = Mutex::new(requests);
                std::thread::scope(|scope| -> Result<()> {
                    // A construction unwind must stop already spawned workers
                    // before the scope waits to join them.
                    struct StopWorkers<'a>(&'a Shared, &'a WriterHandle);
                    impl Drop for StopWorkers<'_> {
                        fn drop(&mut self) {
                            self.0.stop();
                            self.1.close();
                        }
                    }
                    let _stop = StopWorkers(&shared, &handle);
                    #[cfg(test)]
                    let writer_probe = options.construction_probe.clone();
                    storage_thread_builder(
                        "sqlite-writer",
                        #[cfg(test)]
                        &options.construction_probe,
                    )?
                    .spawn_scoped(scope, move || {
                        #[cfg(test)]
                        let _worker = ConstructionProbe::enter(&writer_probe);
                        writer.run();
                    })?;
                    for index in 0..options.read_connections {
                        let shared = shared.clone();
                        let requests = &requests;
                        let pool = &pool;
                        #[cfg(test)]
                        let reader_probe = options.construction_probe.clone();
                        storage_thread_builder(
                            "sqlite-reader",
                            #[cfg(test)]
                            &options.construction_probe,
                        )?
                        .spawn_scoped(scope, move || {
                            #[cfg(test)]
                            let _worker = ConstructionProbe::enter(&reader_probe);
                            read_worker(pool, requests, &shared, index);
                        })?;
                    }
                    // A cancelled constructor must close admission so the scoped
                    // workers can exit; no thread or directory lock is leaked.
                    if started
                        .send(Ok((shared.clone(), handle.clone(), reads)))
                        .is_ok()
                    {
                        let _ = stopped.recv();
                    }
                    shared.stop();
                    handle.close();
                    Ok(())
                })?;
                #[cfg(any(test, feature = "test-support"))]
                if let Some(hook) = worker_close_hook
                    && hook.fail_worker
                    && hook.entered.load(Ordering::Acquire)
                {
                    (hook.observe)(super::test_support::StorageCloseEvent::WorkerFault);
                    panic!("injected SQLite close worker fault");
                }
                Ok::<_, SqliteError>(())
            })();
            if let Err(error) = setup {
                // Whatever stopped startup, a raw SQLite heap refusal is on the ledger.
                memory.observe(&error);
                let _ = started.send(Err(error));
            }
        })?;
        match ready.recv().unwrap_or(Err(SqliteError::WriterClosed)) {
            Ok((shared, writer, reads)) => {
                let owner = Arc::new(Owner {
                    data: Mutex::new(Some(owner_data)),
                    sync: owner_sync,
                    shared,
                    writer,
                    reads,
                    stop,
                    thread: Mutex::new(Some(thread)),
                    ordered_close: OnceLock::new(),
                    publication: Arc::default(),
                    exports: Default::default(),
                    retirement: Default::default(),
                    #[cfg(test)]
                    refuse_blob_naming_index: Default::default(),
                    blob_adoption: Default::default(),
                    blob_deletion: Default::default(),
                    producer: AtomicBool::new(false),
                    #[cfg(any(test, feature = "test-support"))]
                    read_fault: AtomicBool::new(false),
                    #[cfg(any(test, feature = "test-support"))]
                    before_facts: Mutex::new(None),
                    #[cfg(any(test, feature = "test-support"))]
                    expiry_observer: Mutex::new(None),
                    #[cfg(any(test, feature = "test-support"))]
                    blob_replay_observer: Mutex::new(None),
                    #[cfg(any(test, feature = "test-support"))]
                    close_hook,
                    #[cfg(test)]
                    close_control,
                });
                Ok(Self {
                    owner: owner.clone(),
                    life: Some(Arc::new(ClientLife {
                        owner,
                        custody: OnceLock::new(),
                        making: Mutex::new(()),
                    })),
                })
            }
            Err(error) => {
                let _ = thread.join();
                Err(error)
            }
        }
    }
    /// One passive checkpoint on its own connection, followed by R127 reader
    /// interruption from the actual backlog, except where the log's counts are uncertain
    /// (R137). T15 owns when this is scheduled.
    pub async fn checkpoint(&self) -> Result<super::CheckpointObservation> {
        Ok(self.checkpoint_counted().await?.0)
    }
    async fn checkpoint_counted(&self) -> Result<(super::CheckpointObservation, Option<Counted>)> {
        self.owner.shared.available()?;
        let owner = self.owner.clone();
        tokio::task::spawn_blocking(move || {
            owner.shared.available()?;
            let data = owner
                .data
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
                .ok_or(SqliteError::WriterClosed)?;
            owner.shared.active_reads.checkpoint_with_memory(
                &data,
                owner.sync,
                &owner.shared.state,
                &owner.shared.memory,
                Some((&owner.shared.wal, &|| owner.shared.available())),
            )
        })
        .await
        .map_err(|_| SqliteError::WriterClosed)?
    }
    pub fn failure_state(&self) -> FailureState {
        self.owner.shared.state.clone()
    }
    /// Take the writer's one producer place, shared by every handle. `true` for
    /// the first caller only: nothing gives the place back.
    pub(in crate::sqlite) fn take_producer_place(&self) -> bool {
        !self.owner.producer.swap(true, Ordering::SeqCst)
    }
    /// The one custody owner of this storage (T16), made on the first call with
    /// the storage's own writer and the producer's default limits. Every handle
    /// answers with the same one. Disabled: nothing in production calls it.
    /// Needs a Tokio runtime. Refused once the storage is closing, and when
    /// another producer has taken the writer's one place (`ProducerHeld`).
    pub fn custody_owner(&self) -> std::result::Result<&CustodyOwner, CustodyRefused> {
        port(self.owner.shared.readable())?;
        let life = self
            .life
            .as_ref()
            .ok_or_else(|| backend("custody needs a client handle of the storage"))?;
        if let Some(owner) = life.custody.get() {
            return Ok(owner);
        }
        let _making = life
            .making
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(owner) = life.custody.get() {
            return Ok(owner);
        }
        let producer_storage = Self {
            owner: self.owner.clone(),
            life: None,
        };
        let owner = CustodyOwner::new(
            producer_storage,
            self.owner.writer.clone(),
            EventProducerOptions::default(),
        )?;
        Ok(life.custody.get_or_init(|| owner))
    }
    /// The first act of the ordered stop (R139), ahead of every drain: no export
    /// is admitted from here on, and a running one starts no further step unless
    /// its link is already admitted. Waits for nothing.
    pub(in crate::sqlite) fn seal_exports(&self) {
        self.owner.exports.seal();
    }
    /// Publish the writer cutoff before the async owner drain can be polled.
    /// Pre-admitted work can still reach the writer during the drain window.
    pub fn set_write_drain_deadline(&self, drain: Instant) {
        self.owner.writer.set_drain_deadline(drain);
    }

    /// Passively observe whether the storage writer has ended by `bound`.
    /// Closes nothing, seals nothing, and sets no drain deadline.
    pub async fn writer_ended_by(&self, bound: Instant) -> bool {
        self.owner.writer.ended_by(bound).await.is_some()
    }

    /// The writer's part of the ordered stop (R139). Admission is closed before
    /// the first wait and no blocking slot is waited for, so a busy executor
    /// delays neither past `bound`. `None`: the writer may still commit.
    pub(in crate::sqlite) async fn end_writer_by(
        &self,
        drain: Instant,
        bound: Instant,
    ) -> Option<WriterEnded> {
        self.owner.exports.seal();
        self.owner.writer.begin_end(drain);
        self.owner.writer.ended_by(bound).await
    }
    /// One publication of the stop record at a time, from its reads to its
    /// directory sync. The publication keeps the turn when its stop gives up, so
    /// a repeated stop cannot write beside it. `None`: still held at `bound`.
    pub(in crate::sqlite) async fn stop_record_turn(
        &self,
        bound: Instant,
    ) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        let turn = self.owner.publication.clone().lock_owned();
        tokio::time::timeout_at(bound.into(), turn).await.ok()
    }
    /// Start or join the one owned storage close used by ordered stop. Dropping
    /// or timing out a wait never cancels or loses the close. If the owned task
    /// exits without recording an outcome (for example on panic or abort),
    /// every waiter observes `CloseState::Failed("SQLite close task did not finish")`.
    pub(in crate::sqlite) fn owned_close(&self) -> OwnedClose {
        let rx = self
            .owner
            .ordered_close
            .get_or_init(|| {
                let (tx, rx) = tokio::sync::watch::channel(None);
                let storage = Self {
                    owner: self.owner.clone(),
                    life: None,
                };
                // Enter stop synchronously so close admission/reader interruption
                // takes effect before an already-reached bound can return Pending.
                #[cfg(any(test, feature = "test-support"))]
                let hook = storage.enter_close();
                #[cfg(not(any(test, feature = "test-support")))]
                storage.enter_close();
                tokio::spawn(async move {
                    let result = storage
                        .finish_close(
                            #[cfg(any(test, feature = "test-support"))]
                            hook,
                        )
                        .await
                        .map_err(|error| error.to_string());
                    let _ = tx.send(Some(result));
                });
                rx
            })
            .clone();
        OwnedClose { rx }
    }

    /// `close`, bounded. `false`: a worker or an export was still running at
    /// `bound`, or a worker failed; it keeps its own hold on the directory
    /// until it ends. When an ordered stop has already started the owned close,
    /// joins that same close so a settled failure is never masked as success.
    pub(in crate::sqlite) async fn close_by(&self, bound: Instant) -> bool {
        let closed = if let Some(rx) = self.owner.ordered_close.get() {
            let mut handle = OwnedClose { rx: rx.clone() };
            handle.wait_by(bound).await == CloseState::Done
        } else {
            matches!(
                tokio::time::timeout_at(bound.into(), self.close()).await,
                Ok(Ok(()))
            )
        };
        if !closed && let Some((operation, step)) = self.owner.exports.pending() {
            tracing::warn!(
                operation,
                step,
                "the stop still waits for an export or a backup, which keeps the data directory locked"
            );
        }
        closed
    }
    /// A read connection of the stop itself, which closing does not interrupt.
    pub(in crate::sqlite) fn stop_reader<'a>(
        &self,
        data: &'a DataDir,
    ) -> Result<ConnectionHandle<'a>> {
        open_connection_with_memory(
            data,
            ConnectionRole::Reader,
            self.owner.sync,
            &self.owner.shared.memory,
        )
    }
    /// Stop admission, interrupt readers, drain admitted writes and join every
    /// worker off the runtime. Safe even when other handles still exist. External
    /// `Arc<DataDir>` clones must also be dropped to release the directory lock.
    /// An export that runs is waited for first: it holds the directory and its
    /// WAL until it has settled.
    pub async fn close(&self) -> store::Result<()> {
        #[cfg(any(test, feature = "test-support"))]
        let hook = self.enter_close();
        #[cfg(not(any(test, feature = "test-support")))]
        self.enter_close();
        self.finish_close(
            #[cfg(any(test, feature = "test-support"))]
            hook,
        )
        .await
    }

    #[cfg(any(test, feature = "test-support"))]
    fn enter_close(&self) -> Option<Arc<super::test_support::StorageCloseHook>> {
        let hook = self
            .owner
            .close_hook
            .as_ref()
            .filter(|hook| {
                if hook.entered.load(Ordering::Acquire) {
                    return false;
                }
                let first = !hook.entered.swap(true, Ordering::AcqRel);
                if first {
                    (hook.observe)(super::test_support::StorageCloseEvent::Entered);
                }
                first
            })
            .cloned();
        self.owner.stop();
        hook
    }

    #[cfg(not(any(test, feature = "test-support")))]
    fn enter_close(&self) {
        self.owner.stop();
    }

    async fn finish_close(
        &self,
        #[cfg(any(test, feature = "test-support"))] hook: Option<
            Arc<super::test_support::StorageCloseHook>,
        >,
    ) -> store::Result<()> {
        // Before the job that takes the worker handle: a cancelled wait leaves
        // the handle for the next close.
        self.owner.exports.settled().await;
        let owner = self.owner.clone();
        // Test observation only: one attempt identity per call, assigned here.
        #[cfg(test)]
        let attempt = owner.close_control.as_ref().map(|c| c.begin());
        let result = tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            let probe = owner.close_control.clone().zip(attempt);
            #[cfg(test)]
            if let Some((control, attempt)) = &probe {
                control.before_slot(*attempt);
            }
            // Serialize concurrent close callers until the join completes.
            let mut slot = owner
                .thread
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let thread = slot.take();
            #[cfg(test)]
            if let Some((control, attempt)) = &probe {
                control.slot(*attempt, thread.is_some(), &slot);
            }
            let joined = (|| {
                if let Some(thread) = thread {
                    thread
                        .join()
                        .map_err(|_| backend("SQLite worker panicked"))?;
                }
                Ok::<(), StoreError>(())
            })();
            #[cfg(test)]
            if let Some((control, attempt)) = &probe {
                control.result(*attempt, &joined);
            }
            joined
        })
        .await
        .map_err(|_| backend("SQLite close worker failed"))
        .and_then(|joined| joined);
        #[cfg(any(test, feature = "test-support"))]
        if let Some(hook) = hook {
            (hook.observe)(super::test_support::StorageCloseEvent::Returned(&result));
        }
        result
    }
}

/// Reported whenever the owned close task disappears without sending a settled
/// outcome (e.g., task panic or cancellation).
const LOST_CLOSE_TASK: &str = "SQLite close task did not finish";

/// Settlement state of the single owned storage close started by ordered stop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CloseState {
    /// Every worker and export settled cleanly.
    Done,
    /// The owned close is still in progress at the bound; callers may keep
    /// waiting on the same close handle.
    Pending,
    /// The close itself returned an error, or the owned close task was lost
    /// without delivering an outcome (`"SQLite close task did not finish"`).
    /// Once failed, repeated stops and waits never turn it into `Done`.
    Failed(String),
}

impl CloseState {
    fn from_outcome(outcome: std::result::Result<(), String>) -> Self {
        match outcome {
            Ok(()) => Self::Done,
            Err(error) => Self::Failed(error),
        }
    }

    fn lost() -> Self {
        Self::Failed(LOST_CLOSE_TASK.to_owned())
    }
}

/// Waiter handle on the single owned storage close started by ordered stop.
#[derive(Clone)]
pub(in crate::sqlite) struct OwnedClose {
    rx: tokio::sync::watch::Receiver<Option<std::result::Result<(), String>>>,
}

impl std::fmt::Debug for OwnedClose {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OwnedClose").finish_non_exhaustive()
    }
}

impl OwnedClose {
    #[cfg(test)]
    pub(in crate::sqlite) fn from_receiver_for_test(
        rx: tokio::sync::watch::Receiver<Option<std::result::Result<(), String>>>,
    ) -> Self {
        Self { rx }
    }

    /// Observe the owned close up to `bound`. Always returns `Done` or
    /// `Failed` if the close has already settled (even at or past `bound`),
    /// `Failed` if the owned task was lost, and `Pending` only while the owned
    /// task is still running.
    pub(in crate::sqlite) async fn wait_by(&mut self, bound: Instant) -> CloseState {
        if let Some(outcome) = self.rx.borrow().clone() {
            return CloseState::from_outcome(outcome);
        }
        match tokio::time::timeout_at(bound.into(), self.rx.wait_for(Option::is_some)).await {
            Ok(Ok(guard)) => {
                return CloseState::from_outcome(
                    guard
                        .clone()
                        .expect("wait_for guarantees an outcome is present"),
                );
            }
            Ok(Err(_)) => return CloseState::lost(),
            Err(_) => {}
        }
        match self.rx.borrow().clone() {
            Some(outcome) => CloseState::from_outcome(outcome),
            None if self.rx.has_changed().is_err() => CloseState::lost(),
            None => CloseState::Pending,
        }
    }

    /// Wait until the owned close finishes, returning `Ok(())` or the settled
    /// error (including [`LOST_CLOSE_TASK`] if the owned task was lost).
    pub(in crate::sqlite) async fn wait(&mut self) -> std::result::Result<(), String> {
        if let Some(outcome) = self.rx.borrow().clone() {
            return outcome;
        }
        match self.rx.wait_for(Option::is_some).await {
            Ok(guard) => guard
                .clone()
                .expect("wait_for guarantees an outcome is present"),
            Err(_) => Err(LOST_CLOSE_TASK.to_owned()),
        }
    }
}
/// Test observation of `close`: which attempt took the sole worker handle, and
/// what each attempt's blocking job returned. Records and gates only; it adds no
/// join, no receipt and no error translation to `close`.
#[cfg(test)]
pub(crate) struct CloseControl {
    next: std::sync::atomic::AtomicUsize,
    gates: Mutex<std::collections::HashMap<usize, mpsc::Receiver<()>>>,
    events: tokio::sync::mpsc::UnboundedSender<CloseEvent>,
}
/// One observation of a close attempt's blocking job, tagged by attempt.
#[cfg(test)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CloseEvent {
    /// The job runs and has not yet locked the slot (any gate follows this).
    BeforeSlot(usize),
    /// The job holds the slot mutex and has extracted the worker handle.
    Took(usize),
    /// The job holds the slot mutex and found it empty.
    Empty(usize),
    /// The job's returned outcome, sent under the slot mutex before it returns.
    Result(usize, std::result::Result<(), String>),
}
#[cfg(test)]
impl CloseControl {
    pub(crate) fn new() -> (Arc<Self>, tokio::sync::mpsc::UnboundedReceiver<CloseEvent>) {
        let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
        let control = Arc::new(Self {
            next: Default::default(),
            gates: Mutex::default(),
            events,
        });
        (control, receiver)
    }
    /// Hold close attempt `attempt` after its `BeforeSlot` event and before it
    /// locks the slot, until the returned sender is used or dropped.
    pub(crate) fn gate(&self, attempt: usize) -> mpsc::Sender<()> {
        let (release, gate) = mpsc::channel();
        let previous = self.gates.lock().unwrap().insert(attempt, gate);
        assert!(previous.is_none(), "attempt {attempt} is already gated");
        release
    }
    /// Close calls begun so far, whether or not their job has run.
    pub(crate) fn attempts(&self) -> usize {
        self.next.load(Ordering::SeqCst)
    }
    fn begin(&self) -> usize {
        self.next.fetch_add(1, Ordering::SeqCst)
    }
    fn before_slot(&self, attempt: usize) {
        let _ = self.events.send(CloseEvent::BeforeSlot(attempt));
        let gate = self.gates.lock().unwrap().remove(&attempt);
        if let Some(gate) = gate {
            // A dropped release also ends the wait: failure teardown only.
            let _ = gate.recv_timeout(Duration::from_secs(60));
        }
    }
    fn slot(&self, attempt: usize, extracted: bool, slot: &Option<JoinHandle<()>>) {
        assert!(
            slot.is_none(),
            "close attempt {attempt} acknowledged before slot.take()"
        );
        let _ = self.events.send(if extracted {
            CloseEvent::Took(attempt)
        } else {
            CloseEvent::Empty(attempt)
        });
    }
    fn result(&self, attempt: usize, result: &store::Result<()>) {
        let _ = self.events.send(CloseEvent::Result(
            attempt,
            result.as_ref().map(|_| ()).map_err(ToString::to_string),
        ));
    }
}

/// Stops the fixture on assertion failures even if a spawned waiter still owns
/// a storage clone. Declare it before the fixture's temporary directory.
#[cfg(test)]
struct StopTestWorkers(Arc<Owner>);

#[cfg(test)]
impl Drop for StopTestWorkers {
    fn drop(&mut self) {
        self.0.stop();
    }
}

/// Both fixture families use a deadline only to fail a stalled test. On failure,
/// signal the workers before unwinding drops the fixture's gate and latch senders.
#[cfg(test)]
const TEST_WAIT: Duration = Duration::from_secs(20);

#[cfg(test)]
async fn await_test_result<T>(
    storage: &SqliteStorage,
    operation: &str,
    result: impl std::future::Future<Output = T>,
) -> T {
    match tokio::time::timeout(TEST_WAIT, result).await {
        Ok(value) => value,
        Err(_) => {
            storage.owner.stop();
            panic!("timed out waiting for {operation} after {TEST_WAIT:?}");
        }
    }
}

fn backend(message: &str) -> StoreError {
    StoreError::Backend(orch_core::Error::other(message))
}
fn port<T>(result: Result<T>) -> store::Result<T> {
    result.map_err(|e| match e {
        SqliteError::Store(e) => e,
        SqliteError::Unrepresentable(_) => StoreError::Unrepresentable,
        SqliteError::StorageUnavailable(_) => backend("storage_unavailable"),
        SqliteError::Overloaded => backend("overloaded"),
        SqliteError::SnapshotExpired => backend("snapshot_expired"),
        SqliteError::WriterClosed => backend("SQLite writer is closed"),
        _ => backend("SQLite storage operation failed"),
    })
}
/// The same classification as `port`, from a borrowed error: the retirement
/// receipt answers a refusal without consuming the opener's own answer.
fn port_error(error: &SqliteError) -> StoreError {
    match error {
        SqliteError::Unrepresentable(_) => StoreError::Unrepresentable,
        SqliteError::StorageUnavailable(_) => backend("storage_unavailable"),
        SqliteError::Overloaded => backend("overloaded"),
        SqliteError::SnapshotExpired => backend("snapshot_expired"),
        SqliteError::WriterClosed => backend("SQLite writer is closed"),
        SqliteError::Store(error) => backend(&error.to_string()),
        _ => backend("SQLite storage operation failed"),
    }
}
// A fatal observation must be visible in the first public reply too. Keep the
// original SQLite error on the worker/pool path for classification and retirement.
fn public_result<T>(state: &FailureState, result: store::Result<T>) -> store::Result<T> {
    port(state.ensure_available())?;
    result
}
const SNAPSHOT_CALL_CAPACITY: usize = 16;
/// An answer held until the read transaction has ended, and told how it did.
type RetiredReply = Box<dyn FnOnce(&Result<()>) + Send>;
type ReadJob = Box<dyn FnOnce(&ReadView<'_, '_>, &mut Option<RetiredReply>) -> Result<()> + Send>;
/// When the job of a reader call gives its caller what it read.
#[derive(Clone, Copy)]
enum Answer {
    /// From inside the job, with the snapshot still open.
    AtOnce,
    /// Once the transaction has ended, and as an error if that was not clean.
    AfterTheEnd,
}
/// What a caller is told of a reader call that failed as a whole.
fn reader_failure(
    state: &FailureState,
    observed: u64,
    snapshot_expired: bool,
    panicked: bool,
) -> StoreError {
    backend(if state.fatal_observations() != observed {
        "storage_unavailable"
    } else if snapshot_expired {
        "snapshot_expired"
    } else if panicked {
        "SQLite reader operation panicked"
    } else {
        "SQLite storage operation failed"
    })
}
/// The job of one reader call, on a snapshot or as a read of its own, so that
/// its errors are classified in one place. Only `f` may panic here: unwinding
/// past the job would drop the reply while the transaction is still open.
fn read_job<T: Send + 'static>(
    answer: Answer,
    capacity: Option<OwnedSemaphorePermit>,
    observed: u64,
    expired: Arc<AtomicBool>,
    reply: oneshot::Sender<store::Result<T>>,
    f: impl FnOnce(&ReadView<'_, '_>) -> Result<T> + Send + 'static,
) -> ReadJob {
    Box::new(move |view, retired_reply| {
        let _capacity = capacity;
        // Only the reader operation is contained. An adapter panic retires
        // this view, but is not evidence of database corruption (R140).
        let (result, panicked) =
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(view))) {
                Ok(result) => (view.observed(result), false),
                Err(_) => (
                    Err(SqliteError::Store(backend(
                        "SQLite reader operation panicked",
                    ))),
                    true,
                ),
            };
        let result = if expired.load(Ordering::SeqCst) {
            Err(SqliteError::SnapshotExpired)
        } else {
            result
        };
        let result = result.and_then(|value| {
            view.shared.refuse_fresh_fatal(observed)?;
            Ok(value)
        });
        let told = match result {
            Ok(value) => Ok(value),
            Err(SqliteError::Store(error))
                if !panicked && view.shared.refuse_fresh_fatal(observed).is_ok() =>
            {
                Err(error)
            }
            Err(error) => {
                let snapshot_expired = matches!(error, SqliteError::SnapshotExpired);
                let state = view.shared.state.clone();
                // Answer only after ReadPool has classified the original
                // error, retired the connection and updated its one streak.
                *retired_reply = Some(Box::new(move |_| {
                    let failure = reader_failure(&state, observed, snapshot_expired, panicked);
                    let _ = reply.send(Err(failure));
                }));
                return Err(error);
            }
        };
        match answer {
            Answer::AtOnce => {
                let _ = reply.send(told);
            }
            Answer::AfterTheEnd => {
                let state = view.shared.state.clone();
                *retired_reply = Some(Box::new(move |ended| {
                    let _ = reply.send(match ended {
                        Ok(()) => told,
                        // Nothing that was read is given out when the end of
                        // its transaction cannot be shown.
                        Err(error) => Err(reader_failure(
                            &state,
                            observed,
                            matches!(error, SqliteError::SnapshotExpired),
                            false,
                        )),
                    });
                }));
            }
        }
        Ok(())
    })
}
/// The answer of an admitted reader job that was dropped unrun, which happens
/// only after its worker has left the transaction, or without one.
fn unanswered(shared: &Shared, observed: u64) -> StoreError {
    port(shared.refuse_fresh_fatal(observed))
        .err()
        .unwrap_or_else(|| backend("snapshot_expired"))
}
struct OpenRead {
    expired: Arc<AtomicBool>,
    caller: Caller,
    deadline: Instant,
    commands: mpsc::Receiver<ReadJob>,
    ready: oneshot::Sender<Result<()>>,
    /// Answers the snapshot's retirement receipt once `read_tracked` returned.
    retired: oneshot::Sender<store::Result<()>>,
}
/// A queued read request, the opener's answer, the snapshot's retirement
/// receipt, and the fatal-observation baseline it was opened at.
type OpenedRead = (
    OpenRead,
    oneshot::Receiver<Result<()>>,
    oneshot::Receiver<store::Result<()>>,
    u64,
);
struct Snapshot {
    expired: Arc<AtomicBool>,
    owner: Arc<Owner>,
    caller: Caller,
    commands: mpsc::SyncSender<ReadJob>,
    capacity: Arc<Semaphore>,
    /// `FailureState::fatal_observations` before the snapshot was requested.
    observed: u64,
}
impl Snapshot {
    async fn call<T: Send + 'static>(
        &self,
        f: impl FnOnce(&ReadView<'_, '_>) -> Result<T> + Send + 'static,
    ) -> store::Result<T> {
        port(self.owner.shared.readable())?;
        if self.expired.load(Ordering::SeqCst) {
            return port(Err(SqliteError::SnapshotExpired));
        }
        // Bound queued/running jobs without blocking an async caller. Recheck
        // stop/fatal state after waiting: admission may have closed meanwhile.
        let capacity = self
            .capacity
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| backend("snapshot_expired"))?;
        port(self.owner.shared.readable())?;
        let (reply, answer) = oneshot::channel();
        let job = read_job(
            Answer::AtOnce,
            Some(capacity),
            self.observed,
            self.expired.clone(),
            reply,
            f,
        );
        self.commands.try_send(job).map_err(|e| match e {
            mpsc::TrySendError::Full(_) => backend("overloaded"),
            mpsc::TrySendError::Disconnected(_) => backend("snapshot_expired"),
        })?;
        match answer.await {
            Ok(result) => result,
            Err(_) => Err(self.dropped()),
        }
    }
    /// The answer of an admitted call whose job was dropped unanswered because
    /// the worker left the snapshot with it still queued. A fatal result is
    /// classified and its connection retired before the worker drops the
    /// channel, so a fatal observation since the snapshot was requested is
    /// visible here (spec, "A pooled read after a writer latch"). This returns
    /// `storage_unavailable` for a fresh fatal observation and `snapshot_expired`
    /// otherwise. The worker can send the failing call's `retired_reply` before
    /// dropping the command receiver, so a follow-up call can still be admitted
    /// and reach this path. Once the receiver disconnects, a failed `try_send`
    /// is mapped to `snapshot_expired`.
    fn dropped(&self) -> StoreError {
        unanswered(&self.owner.shared, self.observed)
    }
}
fn read_worker(
    pool: &ReadPool<'_>,
    requests: &Mutex<mpsc::Receiver<OpenRead>>,
    shared: &Arc<Shared>,
    index: usize,
) {
    while !shared.stopping.load(Ordering::SeqCst) {
        let request = requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .recv_timeout(Duration::from_millis(20));
        let request = match request {
            Ok(r) => r,
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
            Err(_) => break,
        };
        let OpenRead {
            expired: snapshot_expired,
            caller,
            deadline,
            commands,
            ready,
            retired,
        } = request;
        #[cfg(test)]
        let idle_control = shared.take_idle_control(&snapshot_expired);
        // Cancellation and stale admission must not enter the pool, pin a
        // snapshot, or retire a healthy connection at an overloaded boundary.
        // Neither is a retirement: the receipt answers with an error.
        if ready.is_closed() {
            #[cfg(test)]
            shared.record_retirement_send(&snapshot_expired, false);
            let _ = retired.send(Err(backend("SQLite reader closed")));
            continue;
        }
        let expired = Instant::now() >= deadline;
        #[cfg(test)]
        let expired = expired && !shared.unbounded_read_admission;
        if expired {
            let _ = ready.send(Err(SqliteError::Overloaded));
            #[cfg(test)]
            shared.record_retirement_send(&snapshot_expired, false);
            let _ = retired.send(Err(backend("overloaded")));
            continue;
        }
        let mut ready = Some(ready);
        let mut retired_reply: Option<RetiredReply> = None;
        let result = pool.read_tracked(deadline, snapshot_expired.clone(), |tx| {
            shared.readable()?;
            let now = Instant::now();
            #[cfg(test)]
            let now = shared.pin_now.as_ref().map_or(now, |clock| clock());
            let expired = now >= deadline;
            #[cfg(test)]
            let expired = expired && !shared.unbounded_read_admission;
            if expired {
                return Err(SqliteError::Overloaded);
            }
            shared
                .interrupts
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)[index] =
                Some(tx.get_interrupt_handle());
            // BEGIN is deferred: this real read pins the committed view before
            // acknowledging open, even when no entity is ever requested.
            tx.query_row("SELECT count(*) FROM sqlite_schema", [], |r| {
                r.get::<_, i64>(0)
            })?;
            #[cfg(test)]
            if ready.as_ref().is_some_and(|tx| !tx.is_closed()) {
                shared.opened_reads.fetch_add(1, Ordering::SeqCst);
            }
            if ready
                .take()
                .expect("open acknowledgement once")
                .send(Ok(()))
                .is_err()
            {
                return Ok(());
            }
            let view = ReadView::new(tx, &caller, shared);
            let mut idle = Instant::now();
            loop {
                if snapshot_expired.load(Ordering::SeqCst) {
                    return Err(SqliteError::SnapshotExpired);
                }
                if shared.stopping.load(Ordering::SeqCst) {
                    break;
                }
                let remaining = shared.idle.saturating_sub(idle.elapsed());
                #[cfg(test)]
                let remaining = idle_control.as_ref().map_or(remaining, |control| {
                    shared.idle.saturating_sub(control.elapsed())
                });
                if remaining.is_zero() {
                    #[cfg(test)]
                    if let Some(control) = &idle_control {
                        control.record_branch(&snapshot_expired);
                    }
                    break;
                }
                match commands.recv_timeout(remaining.min(Duration::from_millis(50))) {
                    Ok(job) => {
                        job(&view, &mut retired_reply)?;
                        idle = Instant::now();
                    }
                    Err(mpsc::RecvTimeoutError::Timeout) => continue,
                    Err(_) => break,
                }
            }
            Ok(())
        });
        shared
            .interrupts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)[index] = None;
        if let Some(reply) = retired_reply {
            reply(&result);
        }
        // The snapshot's retirement receipt answers only here, after
        // `read_tracked` returned: the transaction has ended (committed,
        // rolled back or never pinned) and its connection lease is back in
        // the pool. An opener that never got the transaction answers with the
        // same refusal.
        match ready {
            Some(ready) => {
                #[cfg(test)]
                shared.record_retirement_send(&snapshot_expired, result.is_ok());
                let _ = retired.send(result.as_ref().map(|_| ()).map_err(port_error));
                let _ = ready.send(result);
            }
            None => {
                #[cfg(test)]
                shared.record_retirement_send(&snapshot_expired, result.is_ok());
                let _ = retired.send(port(result));
            }
        }
    }
}
impl SqliteStorage {
    /// The request for one reader's transaction, with its admission clock and
    /// the fault of `fail_next_read`: what a snapshot and a read of its own
    /// share. It queues nothing. The last value is the baseline of fatal
    /// observations.
    fn open_request(
        &self,
        caller: Caller,
        commands: mpsc::Receiver<ReadJob>,
    ) -> store::Result<OpenedRead> {
        #[cfg(test)]
        self.owner
            .shared
            .read_attempts
            .fetch_add(1, Ordering::SeqCst);
        #[cfg(any(test, feature = "test-support"))]
        if self.owner.read_fault.swap(false, Ordering::SeqCst) {
            return Err(backend("synthetic read fault"));
        }
        port(self.owner.shared.readable())?;
        let observed = self.owner.shared.state.fatal_observations();
        let (ready, answer) = oneshot::channel();
        let (retired, retirement) = oneshot::channel();
        let deadline = Instant::now() + Duration::from_millis(200);
        #[cfg(all(fixture_admission, debug_assertions, not(test)))]
        let deadline = self.owner.shared.fixture_deadline(deadline);
        let expired = Arc::new(AtomicBool::new(false));
        #[cfg(test)]
        self.owner.shared.bind_armed_idle_control(&expired);
        let request = OpenRead {
            expired,
            caller,
            deadline,
            commands,
            ready,
            retired,
        };
        Ok((request, answer, retirement, observed))
    }
    /// Hand a request to the readers: its one queue transfer.
    fn queue_read(&self, request: OpenRead) -> store::Result<()> {
        self.owner
            .reads
            .try_send(request)
            .map_err(|_| backend("overloaded"))
    }
    /// `f` over a snapshot made for it, as one job handed over once: the open,
    /// the call and the end of the transaction. The first poll makes that
    /// transfer or refuses. An answer comes only when the transaction has ended
    /// or can no longer begin, so it may be acted on. No clock of the caller's
    /// cuts the wait short: a reader that takes the request late refuses it
    /// unread. Dropping the waiter ends nothing that a reader has taken.
    async fn read_settled<T: Send + 'static>(
        &self,
        caller: Caller,
        f: impl FnOnce(&ReadView<'_, '_>) -> Result<T> + Send + 'static,
    ) -> store::Result<T> {
        self.read_settled_with(caller, f, |request| self.queue_read(request))
            .await
    }

    async fn read_settled_with<T: Send + 'static>(
        &self,
        caller: Caller,
        f: impl FnOnce(&ReadView<'_, '_>) -> Result<T> + Send + 'static,
        submit: impl FnOnce(OpenRead) -> store::Result<()>,
    ) -> store::Result<T> {
        let (commands, receiver) = mpsc::sync_channel(1);
        let (request, ready, retirement, observed) = self.open_request(caller, receiver)?;
        // `read_settled` answers at the end of the transaction by itself.
        drop(retirement);
        let (reply, answer) = oneshot::channel();
        let job = read_job(
            Answer::AfterTheEnd,
            None,
            observed,
            request.expired.clone(),
            reply,
            f,
        );
        // The one job and then no sender: the reader runs it and ends its
        // transaction.
        commands
            .try_send(job)
            .map_err(|_| backend("snapshot_expired"))?;
        drop(commands);
        submit(request)?;
        match ready.await {
            // The transaction began, and only its end answers.
            Ok(Ok(())) => answer
                .await
                .unwrap_or_else(|_| Err(unanswered(&self.owner.shared, observed))),
            // Nothing is open: it never began, or it ended before the job.
            Ok(Err(error)) => {
                port(self.owner.shared.refuse_fresh_fatal(observed))?;
                port(Err(error))
            }
            Err(_) => {
                port(self.owner.shared.refuse_fresh_fatal(observed))?;
                Err(backend("SQLite reader closed"))
            }
        }
    }
    async fn snapshot(&self, caller: Caller) -> store::Result<Snapshot> {
        let (snapshot, retirement) = self.snapshot_with_retirement(caller).await?;
        // The ordinary read never asks for a retirement receipt.
        drop(retirement);
        Ok(snapshot)
    }
    /// Give the caller a chance to hand off its write boundary after the
    /// reader acknowledges the pin, before submitting any work to that view.
    async fn snapshot_then(
        &self,
        caller: Caller,
        after_pin: impl std::future::Future<Output = store::Result<()>>,
    ) -> store::Result<Snapshot> {
        let snapshot = self.snapshot(caller).await?;
        after_pin.await?;
        Ok(snapshot)
    }

    /// The snapshot and the receiver of the one answer that its reader has
    /// returned from `ReadPool::read_tracked`: the transaction has ended and
    /// its connection lease is back in the pool. The worker answers on every
    /// exit path; a receiver whose sender is dropped is an error.
    async fn snapshot_with_retirement(
        &self,
        caller: Caller,
    ) -> store::Result<(Snapshot, oneshot::Receiver<store::Result<()>>)> {
        let (commands, receiver) = mpsc::sync_channel(SNAPSHOT_CALL_CAPACITY);
        let (request, answer, retirement, observed) =
            self.open_request(caller.clone(), receiver)?;
        let (deadline, expired) = (request.deadline, request.expired.clone());
        self.queue_read(request)?;
        #[cfg(test)]
        self.owner
            .shared
            .queued_reads
            .fetch_add(1, Ordering::SeqCst);
        #[cfg(not(test))]
        let answer =
            tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), answer).await;
        #[cfg(test)]
        let answer = if self.owner.shared.unbounded_read_admission {
            Ok(answer.await)
        } else {
            tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), answer).await
        };
        // Include queued admission and pinning in the request's original
        // baseline. ReadPool has classified any pin failure before this reply.
        port(self.owner.shared.refuse_fresh_fatal(observed))?;
        let answer = answer.map_err(|_| backend("overloaded"))?;
        port(answer.map_err(|_| backend("SQLite reader closed"))?)?;
        Ok((
            Snapshot {
                expired,
                owner: self.owner.clone(),
                caller,
                commands,
                capacity: Arc::new(Semaphore::new(SNAPSHOT_CALL_CAPACITY)),
                observed,
            },
            retirement,
        ))
    }
}
#[cfg(test)]
impl Snapshot {
    /// Per-read identity token matching the `expired` flag passed into
    /// `ReadPool::read_tracked` and retained by `read_worker`.
    pub(in crate::sqlite) fn read_id(&self) -> Arc<AtomicBool> {
        self.expired.clone()
    }
}
#[cfg(test)]
impl SqliteStorage {
    /// How many reads this storage was asked for, counted where each request
    /// is made.
    pub(crate) fn read_attempts(&self) -> usize {
        self.owner.shared.read_attempts.load(Ordering::SeqCst)
    }
    /// How many read requests were accepted into the reader request queue.
    pub(in crate::sqlite) fn queued_reads(&self) -> usize {
        self.owner.shared.queued_reads.load(Ordering::SeqCst)
    }
    /// How many snapshots received an open acknowledgement from a reader.
    pub(in crate::sqlite) fn opened_reads(&self) -> usize {
        self.owner.shared.opened_reads.load(Ordering::SeqCst)
    }
    /// Begin recording per-read slot-return and receipt-send milestones on
    /// this storage.
    pub(in crate::sqlite) fn trace_retirements(&self) {
        self.owner.shared.retirement_trace.arm();
    }
    /// Recorded slot-return and receipt-send milestones for one read, in
    /// actual execution order.
    pub(in crate::sqlite) fn retirement_events(
        &self,
        read_id: &Arc<AtomicBool>,
    ) -> Vec<super::read_pool::RetirementEvent> {
        self.owner.shared.retirement_trace.events_for(read_id)
    }
    /// The next transaction that ends on this pool pauses after its last job
    /// and before the commit, and once more after the commit and before its
    /// lease is returned. The receiver is told at each pause; the sender
    /// resumes it. One pause, for the next ending only.
    pub(crate) fn pause_next_transaction_end(&self) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (entered, at_pause) = mpsc::channel();
        let (release, released) = mpsc::channel();
        *self
            .owner
            .shared
            .transaction_end_pause
            .as_ref()
            .expect("the readers' pause is installed")
            .lock()
            .expect("pause lock") = Some((entered, released, 2));
        (at_pause, release)
    }
}
#[cfg(test)]
impl Shared {
    fn record_retirement_send(&self, read_id: &Arc<AtomicBool>, ok: bool) {
        let event = if ok {
            super::read_pool::RetirementEvent::SuccessReceiptSent
        } else {
            super::read_pool::RetirementEvent::ErrorReceiptSent
        };
        self.retirement_trace.record(read_id.clone(), event);
    }
    fn bind_armed_idle_control(&self, expired: &Arc<AtomicBool>) {
        let mut controls = self
            .idle_controls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(control) = controls.armed.take() {
            controls.bound.push((expired.clone(), control));
        }
    }
    fn take_idle_control(&self, expired: &Arc<AtomicBool>) -> Option<Arc<IdleControl>> {
        let mut controls = self
            .idle_controls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let at = controls
            .bound
            .iter()
            .position(|(flag, _)| Arc::ptr_eq(flag, expired))?;
        Some(controls.bound.swap_remove(at).1)
    }
}
#[cfg(test)]
impl SqliteStorage {
    /// Controls the idle bound of the next snapshot this storage opens, and only
    /// that one.
    pub(crate) fn arm_idle_control(&self) -> Arc<IdleControl> {
        let control = Arc::new(IdleControl::default());
        let previous = self
            .owner
            .shared
            .idle_controls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .armed
            .replace(control.clone());
        assert!(previous.is_none(), "an idle control is already armed");
        control
    }
}
#[async_trait]
impl Storage for SqliteStorage {
    async fn read(&self, caller: Caller) -> store::Result<Box<dyn ReadSnapshot>> {
        Ok(Box::new(self.snapshot(caller).await?))
    }
    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: store::Lane,
        work: WriteWork,
        evidence: Arc<dyn store::CommitEvidence>,
    ) -> store::Result<()> {
        let work = Box::new(move |unit: &mut Unit<'_, '_>| work(unit));
        self.daemon_write(caller, lane, work, Arc::new(evidence))
            .await
            .0
    }
    async fn write(&self, caller: Caller, lane: store::Lane, work: WriteWork) -> store::Result<()> {
        self.write_unit(caller, lane, Box::new(move |unit| work(unit)))
            .await
    }
}

impl SqliteStorage {
    async fn write_unit(
        &self,
        caller: Caller,
        lane: store::Lane,
        work: UnitWork,
    ) -> store::Result<()> {
        let now = Instant::now();
        let deadline = Some(
            now + match lane {
                store::Lane::Claims => Duration::from_millis(50),
                store::Lane::Entities => Duration::from_millis(200),
                store::Lane::Events => Duration::from_secs(1),
                store::Lane::Maintenance => Duration::from_secs(5),
            },
        );
        #[cfg(test)]
        let deadline = self
            .owner
            .shared
            .write_admission
            .as_ref()
            .map_or(deadline, |admit| admit(now, deadline));
        #[cfg(all(fixture_admission, debug_assertions, not(test)))]
        let deadline = deadline.map(|deadline| self.owner.shared.fixture_deadline(deadline));
        let mut write = self.retained_write(caller, lane, deadline);
        write.attempt_unit(work).await?.result
    }
}

#[cfg(all(fixture_admission, debug_assertions, not(test)))]
impl Shared {
    /// `production`, or later when a fixture waits longer than that from now.
    fn fixture_deadline(&self, production: Instant) -> Instant {
        self.fixture_admission
            .map_or(production, |wait| production.max(Instant::now() + wait))
    }
}

// An explicit experimental request, not a native-memory or RSS ceiling. Guard
// rounding, TLS, metadata and allocator retention need separate budget charges.
const STORAGE_THREAD_STACK_BYTES: usize = 8 * 1024 * 1024;
fn storage_thread_builder(
    name: &str,
    #[cfg(test)] probe: &Option<Arc<ConstructionProbe>>,
) -> std::io::Result<std::thread::Builder> {
    #[cfg(test)]
    if let Some(probe) = probe {
        let attempt = probe.attempts.fetch_add(1, Ordering::SeqCst);
        if probe.fail_at == Some(attempt) {
            return Err(std::io::Error::from(std::io::ErrorKind::WouldBlock));
        }
    }
    Ok(std::thread::Builder::new()
        .name(name.into())
        .stack_size(STORAGE_THREAD_STACK_BYTES))
}

#[cfg(test)]
#[derive(Default)]
pub(crate) struct ConstructionProbe {
    fail_at: Option<usize>,
    attempts: std::sync::atomic::AtomicUsize,
    entered: std::sync::atomic::AtomicUsize,
    exited: std::sync::atomic::AtomicUsize,
    #[cfg(target_os = "linux")]
    mappings: Mutex<Vec<usize>>,
}
#[cfg(test)]
struct ConstructionExit(Arc<ConstructionProbe>);
#[cfg(test)]
impl Drop for ConstructionExit {
    fn drop(&mut self) {
        self.0.exited.fetch_add(1, Ordering::SeqCst);
    }
}
#[cfg(test)]
impl ConstructionProbe {
    fn enter(probe: &Option<Arc<Self>>) -> Option<ConstructionExit> {
        let probe = probe.as_ref()?;
        probe.entered.fetch_add(1, Ordering::SeqCst);
        #[cfg(target_os = "linux")]
        {
            let marker = 0_u8;
            let address = &marker as *const u8 as usize;
            let maps = std::fs::read_to_string("/proc/self/maps").unwrap();
            let size = maps
                .lines()
                .find_map(|line| {
                    let (start, end) = line.split_whitespace().next()?.split_once('-')?;
                    let start = usize::from_str_radix(start, 16).ok()?;
                    let end = usize::from_str_radix(end, 16).ok()?;
                    (start <= address && address < end).then_some(end - start)
                })
                .unwrap();
            probe.mappings.lock().unwrap().push(size);
        }
        Some(ConstructionExit(probe.clone()))
    }
}

#[cfg(test)]
mod construction_tests {
    use super::*;

    #[test]
    fn failed_spawn_joins_every_started_worker_and_releases_data() {
        for fail_at in 0..6 {
            let (_temp, data) = crate::sqlite::test_data();
            let data = Arc::new(data);
            let weak = Arc::downgrade(&data);
            let probe = Arc::new(ConstructionProbe {
                fail_at: Some(fail_at),
                ..Default::default()
            });
            let result = SqliteStorage::open(
                data,
                StorageOptions {
                    construction_probe: Some(probe.clone()),
                    ..Default::default()
                },
            );
            // Ensure a regression that succeeds also stops/joins before assertions.
            let error = match result {
                Ok(storage) => {
                    storage.owner.stop();
                    let thread = storage.owner.thread.lock().unwrap().take().unwrap();
                    thread.join().unwrap();
                    drop(storage);
                    None
                }
                Err(error) => Some(error),
            };
            assert!(
                matches!(error, Some(SqliteError::Io(ref e)) if e.kind() == std::io::ErrorKind::WouldBlock),
                "spawn {fail_at}: {error:?}"
            );
            assert_eq!(probe.attempts.load(Ordering::SeqCst), fail_at + 1);
            assert_eq!(probe.entered.load(Ordering::SeqCst), fail_at);
            assert_eq!(probe.exited.load(Ordering::SeqCst), fail_at);
            assert!(
                weak.upgrade().is_none(),
                "spawn {fail_at} retained data lock owner"
            );
            let reopened = DataDir::acquire(
                &_temp.path().join("data"),
                &crate::data_dir::Holder {
                    kind: crate::data_dir::LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            )
            .unwrap();
            let recovered =
                SqliteStorage::open(Arc::new(reopened), StorageOptions::default()).unwrap();
            recovered.owner.stop();
            let thread = recovered.owner.thread.lock().unwrap().take().unwrap();
            thread.join().unwrap();
        }
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn every_storage_worker_requests_eight_mib_and_joins() {
        let (_temp, data) = crate::sqlite::test_data();
        let probe = Arc::new(ConstructionProbe::default());
        let storage = SqliteStorage::open(
            Arc::new(data),
            StorageOptions {
                construction_probe: Some(probe.clone()),
                ..Default::default()
            },
        )
        .unwrap();
        storage.owner.stop();
        let thread = storage.owner.thread.lock().unwrap().take().unwrap();
        thread.join().unwrap();
        assert_eq!(probe.entered.load(Ordering::SeqCst), 6);
        assert_eq!(probe.exited.load(Ordering::SeqCst), 6);
        let mappings = probe.mappings.lock().unwrap();
        eprintln!("storage virtual stack mappings (not RSS): {mappings:?}");
        assert_eq!(mappings.len(), 6);
        for &size in mappings.iter() {
            assert!(
                (8 * 1024 * 1024..10 * 1024 * 1024).contains(&size),
                "mapping: {size}"
            );
        }
    }
}
