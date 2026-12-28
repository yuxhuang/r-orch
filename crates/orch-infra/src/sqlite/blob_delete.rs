//! Inactive T15 blob maintenance: age registrations and guard the later `blob.delete` intent.
//!
//! The registration check, the unlink and the intent's completion are one writer unit. A publisher
//! writes its bytes and its `blobs` row while it holds that same write reservation, so it comes
//! wholly before the check, which then keeps the file, or wholly after the unlink, and then writes
//! the file again. A publisher that must write bytes outside the writer holds a [`DeletionHold`]
//! from before its `put` until its row is committed (issue 134).
//!
//! The unit removes no row, so a rollback or a stop after the unlink restores nothing that named
//! the file: the intent stays pending and its replay finds the file absent. Any row keeps the file,
//! whatever its `unreferenced_since`, so the seven days of R60 are for the sweep to apply before it
//! removes the last one. The check reads rows, not the columns that name a hash: the sweep owns
//! reachability. Its retirement step in [`sweep`] is what removes a registration and adds the
//! intent.

#[allow(
    dead_code,
    reason = "the storage sweep step calls `retire`; only tests submit it on its own"
)]
pub(super) mod sweep;

#[allow(
    dead_code,
    reason = "final-object reconciliation is inactive until issue 135 integration"
)]
mod orphans;

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use orch_core::store::blob::BlobStore;
use orch_core::store::intents::IntentPayload;
use orch_core::store::{Caller, StoreError};
use rusqlite::Transaction;

use super::intents::Intents;
use super::{Lane, Result, SqliteError, WriteReceipt, WriterHandle};
use crate::blob::{BlobError, BlobHash};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlobDeleteOutcome {
    /// The file was unlinked and the intent finished.
    Deleted,
    /// No file and no registration; the intent is finished.
    Absent,
    /// A project registers the hash: the file is kept and the obsolete intent finished.
    Retained,
    /// A [`DeletionHold`] is out: nothing changed and the intent stays pending.
    Deferred,
    /// Finished before, or since deleted by retention: nothing is looked at or changed.
    AlreadyDone,
}

/// Counts what forbids unlinking, a running backup above all (R60). Its clones share the count;
/// the daemon hands one to the performer and to every holder.
#[derive(Debug, Clone, Default)]
pub struct DeletionExclusion(Arc<Mutex<usize>>);

/// One holder. Dropping it releases it.
#[derive(Debug)]
#[must_use = "the hold ends when this is dropped"]
pub struct DeletionHold(DeletionExclusion);

impl DeletionExclusion {
    /// Waits for an unlink or a retirement step in progress. A backup takes this before it reads
    /// the database and keeps it until it has copied the last object.
    pub fn hold(&self) -> DeletionHold {
        *self.count() += 1;
        DeletionHold(self.clone())
    }

    /// Runs `unlinks` while no hold is out, keeping a new holder waiting until it returns.
    /// `None`: a hold is out and nothing ran.
    pub(crate) fn unless_held<T>(&self, unlinks: impl FnOnce() -> T) -> Option<T> {
        let holders = self.count();
        (*holders == 0).then(unlinks)
    }

    // A count is valid whatever unwound while the lock was held.
    fn count(&self) -> MutexGuard<'_, usize> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for DeletionHold {
    fn drop(&mut self) {
        *self.0.count() -= 1;
    }
}

/// Performs one pending `blob.delete` intent of the caller's project on the maintenance lane.
/// The caller is the daemon: this does not authorize. An intent that was never issued in the
/// project, or of another kind, is refused. A removal that fails leaves the intent pending.
pub fn submit_blob_delete<S>(
    writer: &WriterHandle,
    blobs: Arc<S>,
    exclusion: DeletionExclusion,
    caller: Caller,
    intent: u64,
    now_ms: i64,
) -> Result<WriteReceipt<BlobDeleteOutcome>>
where
    S: BlobStore<Hash = BlobHash, Error = BlobError> + 'static,
{
    writer.submit(Lane::Maintenance, None, move |tx| {
        perform(tx, &*blobs, &exclusion, &caller, intent, now_ms)
    })
}

fn perform(
    tx: &Transaction<'_>,
    blobs: &impl BlobStore<Hash = BlobHash, Error = BlobError>,
    exclusion: &DeletionExclusion,
    caller: &Caller,
    intent: u64,
    now_ms: i64,
) -> Result<BlobDeleteOutcome> {
    let mut intents = Intents::new(tx, caller);
    let Some(row) = intents.get_intent(intent)? else {
        // Deleted by retention, or else never issued, which this refuses.
        intents.finish_intent(intent, now_ms)?;
        return Ok(BlobDeleteOutcome::AlreadyDone);
    };
    let IntentPayload::BlobDelete { hash } = row.payload else {
        return Err(StoreError::InvalidIntent("not a blob.delete intent".into()).into());
    };
    if row.done_at.is_some() {
        return Ok(BlobDeleteOutcome::AlreadyDone);
    }
    let registered: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM blobs WHERE sha256=?1)",
        [&hash],
        |r| r.get(0),
    )?;
    let outcome = if registered {
        BlobDeleteOutcome::Retained
    } else {
        let hash: BlobHash = hash
            .parse()
            .map_err(|e| SqliteError::EntityPublication(BlobError::InvalidHash(e)))?;
        // Held over the unlink, so a new holder cannot slip in after the look.
        let holders = exclusion.count();
        if *holders > 0 {
            return Ok(BlobDeleteOutcome::Deferred);
        }
        if blobs
            .remove(&hash)
            .map_err(SqliteError::EntityPublication)?
        {
            BlobDeleteOutcome::Deleted
        } else {
            BlobDeleteOutcome::Absent
        }
    };
    intents.finish_intent(intent, now_ms)?;
    Ok(outcome)
}

#[cfg(test)]
mod tests;
