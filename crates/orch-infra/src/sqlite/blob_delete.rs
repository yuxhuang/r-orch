//! Inactive T15 blob maintenance: age registrations and guard the later `blob.delete` intent.
//!
//! Each locked data directory has one exclusion, independent of its object tree (issue 135).
//! A pinned database snapshot retains no file bytes, and rows exist only once their unit has
//! settled, so every path to an object is covered until then:
//!
//! - A `put` inside a writer unit (Task, entity, retry, message and event texts, rendered
//!   prompts and imported attachments) is covered by that unit's write reservation through
//!   COMMIT or rollback. The performer is a writer unit too: it runs wholly before the `put`,
//!   which then writes the file again, or after the settlement, where it sees the rows.
//! - A `put` outside the writer (`publish_attachments`) holds from before the first one, and the
//!   hold travels into the unit that registers the objects. It ends inside that unit, under the
//!   reservation, or with a publication that is never registered. A dropped waiter changes
//!   neither.
//! - A pooled snapshot, live verify and a backup or export copy hold from before they pin, on
//!   the thread that reads, through the last live read. A dropped waiter ends none of them. An
//!   export then packs its own staged bytes.
//!
//! The performer never waits: where anything is held it defers, and while it unlinks no new
//! publisher or reader enters. It removes no row, so a rollback or a stop after the unlink
//! restores nothing that named the file: the intent stays pending, and its replay judges the
//! live state again and finds the file absent. The writer uses the same FULL commit
//! path as saved dispatch. It resettles a pending intent before replay, and an unknown
//! retirement or replay settlement bars removals on that writer until reopen.
//! Visibility alone cannot authorize unlink. Any row keeps the file, whatever its
//! `unreferenced_since`, so the seven days of R60 are for the sweep to apply before it removes
//! the last one. Its retirement step in [`sweep`] is what removes a registration and adds the
//! intent; it and the removal of temporaries unlink no published object.
//!
//! The performer keeps the file wherever it cannot be sure. Its naming check has a budget of
//! rows and bytes, and [`DiskBlobStore::remove`](crate::blob::DiskBlobStore::remove) takes
//! only a file whose bytes are still those of its name.
//!
//! A file that no project registers (issue 391) has no second way out. [`orphans`] registers
//! it, after the same naming check, as the publisher that was lost would have, and from there
//! the sweep's seven days, its retirement and this performer apply to it as to any other.

#[allow(
    dead_code,
    reason = "the storage sweep step calls `retire`; only tests submit it on its own"
)]
pub(super) mod sweep;

pub(super) mod orphans;

use std::io;
use std::os::fd::OwnedFd;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, TryLockError};

use nix::fcntl::{Flock, FlockArg};
use orch_core::store::intents::{FinishOutcome, Intent, IntentPayload};
use orch_core::store::{Caller, StoreError};
use rusqlite::{OptionalExtension, Transaction, params};

#[cfg(test)]
use super::WriterHandle;
use super::intents::Intents;
use super::retry_message::RetryReader;
use super::{Result, SqliteError, SqliteStorage, WriteReceipt};
use crate::blob::{BlobError, BlobHash, DiskBlobStore};
use crate::data_dir::DataDir;
use crate::data_dir::confined::{ConfinedDir, ConfinedError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlobDeleteOutcome {
    /// The file was unlinked and the intent finished.
    Deleted,
    /// No file, registration or name; the intent is finished.
    Absent,
    /// A project registers or names the hash: the file is kept and the obsolete intent finished.
    Retained,
    /// Custody or durability could not be established, or the naming check is over budget.
    /// Nothing changed and the intent stays pending.
    Deferred,
    /// Finished before, or since deleted by retention: nothing is looked at or changed.
    AlreadyDone,
}

/// The rows that one final naming check reads at most, over every table that registers or names
/// an object.
pub(in crate::sqlite) const NAMING_ROWS: i64 = 100_000;
/// The bytes of event payloads and retry documents that one final naming check parses at most.
const NAMING_BYTES: i64 = 64 * 1024 * 1024;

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

    /// [`Self::unless_held`] for a writer unit, which waits for nobody: `None` also while
    /// another step has the count.
    fn if_idle<T>(&self, unlinks: impl FnOnce() -> T) -> Option<T> {
        let holders = match self.0.try_lock() {
            Ok(holders) => holders,
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(TryLockError::WouldBlock) => return None,
        };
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

/// Hold the same root inode for readers, publishers and removal even if an object
/// directory disappears. Use a different inode from the daemon's lifetime lock file.
#[derive(Debug)]
pub(in crate::sqlite) struct ObjectLock {
    root: ConfinedDir,
    initial: Option<(ConfinedDir, ConfinedDir)>,
}

/// Shared custody of the objects. Dropping it releases it.
pub(in crate::sqlite) type ObjectHold = Flock<OwnedFd>;

impl ObjectLock {
    pub(in crate::sqlite) fn of(data: &DataDir, disk: Option<&DiskBlobStore>) -> Result<Self> {
        let root = data.root().try_clone()?;
        let initial = match object_tree(&root) {
            Ok((blobs, tree)) if disk.is_none_or(|disk| disk.owns_object_tree(&tree)) => {
                Some((blobs, tree))
            }
            // A writer opened without a validated tree cannot delete for its lifetime.
            _ => None,
        };
        Ok(Self { root, initial })
    }

    /// Custody for a publisher, a reader or a copy. Waits only for an unlink.
    pub(in crate::sqlite) fn hold(&self) -> Result<ObjectHold> {
        Ok(self.root.lock(FlockArg::LockShared)?)
    }

    /// Take custody on the worker before any snapshot is pinned.
    pub(in crate::sqlite) fn hold_of(data: &DataDir) -> Result<ObjectHold> {
        Ok(data.root().lock(FlockArg::LockShared)?)
    }

    /// Verify the store against both names from the original locked directory.
    /// Call with exclusive custody held, immediately before touching the object.
    fn matches(&self, disk: &DiskBlobStore) -> bool {
        let Some((original_blobs, original_tree)) = &self.initial else {
            return false;
        };
        object_tree(&self.root).is_ok_and(|(blobs, tree)| {
            blobs.check_same_dir(original_blobs).is_ok()
                && tree.check_same_dir(original_tree).is_ok()
                && disk.owns_object_tree(&tree)
        })
    }

    /// Runs `unlink` while nobody holds the objects. Never waits for a holder.
    fn unless_held<T>(&self, unlink: impl FnOnce() -> T) -> Result<Option<T>> {
        let _alone = match self.root.lock(FlockArg::LockExclusiveNonblock) {
            Ok(alone) => alone,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        Ok(Some(unlink()))
    }
}

fn object_tree(
    root: &ConfinedDir,
) -> std::result::Result<(ConfinedDir, ConfinedDir), ConfinedError> {
    let blobs = root.open_dir_no_mount("blobs")?;
    let tree = blobs.open_dir_no_mount("sha256")?;
    Ok((blobs, tree))
}

/// Performs one pending `blob.delete` intent on its storage owner's maintenance
/// lane. The caller is the daemon. An unissued intent or another kind is refused.
pub fn submit_blob_delete(
    storage: &SqliteStorage,
    caller: Caller,
    intent: u64,
    now_ms: i64,
) -> Result<WriteReceipt<BlobDeleteOutcome>> {
    let writer = storage.blob_maintenance_writer();
    let objects = writer.object_lock();
    let disk = storage.blob_maintenance_disk();
    let settle_caller = caller.clone();
    writer.submit_blob_replay(
        BlobDeleteOutcome::Deferred,
        move |tx| settle_pending(tx, &settle_caller, intent),
        move |tx, settled| {
            perform(
                tx,
                &disk,
                &objects,
                &caller,
                (intent, now_ms),
                settled,
                #[cfg(test)]
                None,
            )
        },
    )
}

#[cfg(test)]
pub(super) fn submit_blob_delete_for_test(
    writer: &WriterHandle,
    disk: Arc<DiskBlobStore>,
    exclusion: DeletionExclusion,
    caller: Caller,
    intent: u64,
    now_ms: i64,
) -> Result<WriteReceipt<BlobDeleteOutcome>> {
    let objects = writer.object_lock();
    let settle_caller = caller.clone();
    writer.submit_blob_replay(
        BlobDeleteOutcome::Deferred,
        move |tx| settle_pending(tx, &settle_caller, intent),
        move |tx, settled| {
            perform(
                tx,
                &disk,
                &objects,
                &caller,
                (intent, now_ms),
                settled,
                Some(&exclusion),
            )
        },
    )
}

/// A replay may find an intent from recovery or an earlier NORMAL writer. As
/// with dispatch's equal save, make a real write under FULL. The pending-index
/// entry is removed and put back in the same transaction. No visible intent
/// fields change. A confirmed COMMIT syncs the WAL before the writer proceeds.
fn settle_pending(tx: &Transaction<'_>, caller: &Caller, intent: u64) -> Result<Option<Intent>> {
    let mut intents = Intents::new(tx, caller);
    let Some(row) = intents.get_intent(intent)? else {
        return Ok(None);
    };
    if row.done_at.is_some() || !matches!(row.payload, IntentPayload::BlobDelete { .. }) {
        return Ok(None);
    }
    if intents.finish_intent(row.id, row.created_at)? != FinishOutcome::Finished
        || tx.execute(
            "UPDATE intents SET done_at=NULL WHERE project_id=?1 AND id=?2",
            params![caller.project, row.id as i64],
        )? != 1
        || intents.get_intent(intent)?.as_ref() != Some(&row)
    {
        return Err(SqliteError::IntentCorrupt(
            "pending deletion could not be resettled",
        ));
    }
    Ok(Some(row))
}

fn perform(
    tx: &Transaction<'_>,
    disk: &DiskBlobStore,
    objects: &ObjectLock,
    caller: &Caller,
    (intent, now_ms): (u64, i64),
    settled: Option<Intent>,
    #[cfg(test)] exclusion: Option<&DeletionExclusion>,
) -> Result<BlobDeleteOutcome> {
    let mut intents = Intents::new(tx, caller);
    let Some(row) = intents.get_intent(intent)? else {
        // Deleted by retention, or else never issued, which this refuses.
        intents.finish_intent(intent, now_ms)?;
        return Ok(BlobDeleteOutcome::AlreadyDone);
    };
    let IntentPayload::BlobDelete { hash } = &row.payload else {
        return Err(StoreError::InvalidIntent("not a blob.delete intent".into()).into());
    };
    if row.done_at.is_some() {
        return Ok(BlobDeleteOutcome::AlreadyDone);
    }
    if settled.as_ref() != Some(&row) {
        return Ok(BlobDeleteOutcome::Deferred);
    }
    let attempt = objects.unless_held(|| {
        let mut remove = || -> Result<BlobDeleteOutcome> {
            if !objects.matches(disk) || !naming_is_bounded(tx)? {
                return Ok(BlobDeleteOutcome::Deferred);
            }
            // The writer reservation and both exclusion guards span naming and unlink.
            let outcome = if live(tx, hash)? {
                BlobDeleteOutcome::Retained
            } else {
                let hash = hash
                    .parse()
                    .map_err(|e| SqliteError::EntityPublication(BlobError::InvalidHash(e)))?;
                if !objects.matches(disk) {
                    return Ok(BlobDeleteOutcome::Deferred);
                }
                if disk.remove(&hash).map_err(SqliteError::EntityPublication)? {
                    BlobDeleteOutcome::Deleted
                } else {
                    BlobDeleteOutcome::Absent
                }
            };
            intents.finish_intent(intent, now_ms)?;
            Ok(outcome)
        };
        #[cfg(test)]
        if let Some(exclusion) = exclusion {
            return exclusion
                .if_idle(remove)
                .unwrap_or(Ok(BlobDeleteOutcome::Deferred));
        }
        remove()
    })?;
    attempt.unwrap_or(Ok(BlobDeleteOutcome::Deferred))
}

/// Whether what [`live`] reads fits the budget of one writer unit. It steps at most one row past
/// [`NAMING_ROWS`] in each table.
fn naming_is_bounded(tx: &Transaction<'_>) -> Result<bool> {
    let rows: i64 = tx.query_row(
        "SELECT (SELECT count(*) FROM (SELECT 1 FROM blobs LIMIT ?1))
              + (SELECT count(*) FROM (SELECT 1 FROM task_blob_refs LIMIT ?1))
              + (SELECT count(*) FROM (SELECT 1 FROM entity_blob_refs LIMIT ?1))
              + (SELECT count(*) FROM (SELECT 1 FROM retry_blob_refs LIMIT ?1))
              + (SELECT count(*) FROM (SELECT 1 FROM task_attachments LIMIT ?1))
              + (SELECT count(*) FROM (SELECT 1 FROM runs LIMIT ?1))
              + (SELECT count(*) FROM (SELECT 1 FROM retry_queue LIMIT ?1))
              + (SELECT count(*) FROM (SELECT 1 FROM run_events LIMIT ?1))",
        [NAMING_ROWS + 1],
        |r| r.get(0),
    )?;
    if rows > NAMING_ROWS {
        return Ok(false);
    }
    // The row bound holds, so these sums step over no more rows than it admits.
    let bytes: i64 = tx.query_row(
        "SELECT (SELECT coalesce(sum(octet_length(payload)),0) FROM run_events)
              + (SELECT coalesce(sum(octet_length(error)),0) FROM retry_queue)",
        [],
        |r| r.get(0),
    )?;
    Ok(bytes <= NAMING_BYTES)
}

/// Whether any project registers or names the hash now. Either keeps the file. An event
/// reference that cannot be read, or a retry row whose names are incomplete, is an error, which
/// keeps the file and the intent.
///
/// The event payloads have no index by hash, so that part reads every one, and the retry check
/// reads every retry row. [`naming_is_bounded`] limits both before this runs.
fn live(tx: &Transaction<'_>, hash: &str) -> Result<bool> {
    let row: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM blobs WHERE sha256=?1)
             OR EXISTS(SELECT 1 FROM task_blob_refs WHERE sha256=?1)
             OR EXISTS(SELECT 1 FROM entity_blob_refs WHERE sha256=?1)
             OR EXISTS(SELECT 1 FROM retry_blob_refs WHERE sha256=?1)
             OR EXISTS(SELECT 1 FROM task_attachments WHERE sha256=?1)
             OR EXISTS(SELECT 1 FROM runs WHERE prompt_sha256=?1)",
        [hash],
        |r| r.get(0),
    )?;
    if row {
        return Ok(true);
    }
    // A retry row that has lost its chunk rows names objects that nothing else shows. The
    // sweep's completeness rule therefore holds here too, for every project.
    let mut projects = tx.prepare("SELECT DISTINCT project_id FROM retry_queue")?;
    let mut projects = projects.query([])?;
    while let Some(project) = projects.next()? {
        let project: String = project.get(0)?;
        RetryReader::check_copy_complete(tx, &project).map_err(|error| match error {
            // The check is the backup's; this refusal is not one.
            SqliteError::BackupRetryNaming { check, .. } => SqliteError::RetryMessageCorrupt(check),
            other => other,
        })?;
    }
    // Events are read as the sweep reads them: NULL is a payload that is no valid reference.
    let event: Option<Option<String>> = tx
        .query_row(
            "SELECT CASE WHEN json_array_length(payload)=2
                          AND json_extract(payload,'$[0]') IS 'orch.event.blob.v1'
                          AND json_type(payload,'$[1]') IS 'text'
                          AND length(json_extract(payload,'$[1]'))=64
                          AND json_extract(payload,'$[1]') NOT GLOB '*[^0-9a-f]*'
                         THEN json_extract(payload,'$[1]') END AS name
             FROM run_events
             WHERE substr(ltrim(payload,char(9,10,13,32)),1,1)='['
               AND (name IS NULL OR name=?1)
             LIMIT 1",
            [hash],
            |r| r.get(0),
        )
        .optional()?;
    match event {
        None => Ok(false),
        Some(Some(_)) => Ok(true),
        Some(None) => Err(SqliteError::EventCorrupt(
            "invalid event blob reference".into(),
        )),
    }
}

#[cfg(test)]
mod tests;
