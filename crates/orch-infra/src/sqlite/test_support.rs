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
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, mpsc};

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
}
impl CommitControl {
    pub(super) fn new(pending: Arc<Mutex<Option<CommitFault>>>, expiry: Arc<AtomicBool>) -> Self {
        Self { pending, expiry }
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

#[cfg(test)]
mod tests;

mod lineage;
pub use lineage::{DatabaseImage, DatabaseRows, OfflineDatabase};
