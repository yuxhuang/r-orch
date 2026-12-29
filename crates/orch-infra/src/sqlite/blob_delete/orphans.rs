//! Adopt objects that no project registers (issue 391). A page of the listing is compared
//! against a consistent, cross-project registration snapshot; that answer is advisory. Each
//! candidate is then verified under shared custody and checked again in the writer unit that
//! registers it. Nothing here unlinks a file or counts its seven unnamed days.
use super::{BlobHash, ObjectLock, Result, SqliteError, names};
use crate::blob::{BlobAdoptionOutcome, BlobError, BlobReferences, DiskBlobStore, ReferenceError};
use crate::sqlite::WriterHandle;
use orch_core::store::{Caller, StoreError};
use rusqlite::{Transaction, params};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

const PROJECT_STEPS: usize = 8;
/// Pending intents of every kind that one adoption unit looks through for a `blob.delete`.
const PENDING_ROWS: i64 = 1024;
/// How long one adoption unit waits for the writer.
const ADMISSION: Duration = Duration::from_secs(5);

#[derive(Debug, PartialEq, Eq)]
pub(in crate::sqlite) enum AdoptionTurn {
    Object(BlobAdoptionOutcome),
    Invalidated,
    Ceiling,
}

/// Keep the same read transaction for the entire comparison. Enumerate project
/// keys from the registrations themselves, including any project without a
/// separate live record. Each seek and hash probe uses the existing primary key.
/// Finish or drop this check promptly to release the WAL snapshot.
pub(in crate::sqlite) struct RegistrationCheck<'tx, 'db> {
    snapshot: &'tx Transaction<'db>,
    remaining: BTreeMap<String, BlobHash>,
    last_project: Option<String>,
}

impl<'tx, 'db> RegistrationCheck<'tx, 'db> {
    pub(in crate::sqlite) fn new(
        snapshot: &'tx Transaction<'db>,
        aged: Vec<BlobHash>,
        last_project: Option<String>,
    ) -> Self {
        Self {
            snapshot,
            remaining: aged
                .into_iter()
                .map(|hash| (hash.to_string(), hash))
                .collect(),
            last_project,
        }
    }

    pub(in crate::sqlite) fn resume(self) -> (Option<String>, Vec<BlobHash>) {
        (self.last_project, self.remaining.into_values().collect())
    }

    /// Compare up to eight projects per call, with one exact-key lookup per
    /// remaining hash from the bounded disk page. Return candidates only when
    /// all relevant projects have been checked in this snapshot.
    pub(in crate::sqlite) fn step(&mut self) -> Result<Option<Vec<BlobHash>>> {
        for _ in 0..PROJECT_STEPS {
            if self.remaining.is_empty() {
                return Ok(Some(Vec::new()));
            }
            let project: Option<String> = match &self.last_project {
                Some(previous) => self.snapshot.query_row(
                    "SELECT min(project_id) FROM blobs WHERE project_id > ?1",
                    [previous],
                    |row| row.get(0),
                )?,
                None => {
                    self.snapshot
                        .query_row("SELECT min(project_id) FROM blobs", [], |row| row.get(0))?
                }
            };
            let Some(project) = project else {
                return Ok(Some(
                    std::mem::take(&mut self.remaining).into_values().collect(),
                ));
            };
            let mut lookup = self.snapshot.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM blobs WHERE project_id = ?1 AND sha256 = ?2)",
            )?;
            let mut registered = Vec::new();
            for hash in self.remaining.keys() {
                if lookup.query_row([&project, hash], |row| row.get::<_, bool>(0))? {
                    registered.push(hash.clone());
                }
            }
            for hash in registered {
                self.remaining.remove(&hash);
            }
            self.last_project = Some(project);
        }
        Ok(None)
    }
}

/// Verify one candidate and register it in the caller's project, with no mark, as
/// [`BlobReferences::register_published`] does for a publisher. This blocks: it hashes the
/// whole file and syncs its name off the writer, then waits for one unit on the maintenance
/// lane. The caller is the daemon: this does not authorize.
///
/// Shared custody is taken before the file is read and ends inside the unit, so no unlink runs
/// between the two, also where nobody waits for the answer. The commit is an ordinary one:
/// nothing is unlinked on its strength, and a registration that is lost is made again.
pub(in crate::sqlite) fn adopt(
    writer: &WriterHandle,
    disk: Arc<DiskBlobStore>,
    caller: Caller,
    hash: BlobHash,
    now_ms: i64,
    check: Arc<names::Check>,
) -> Result<AdoptionTurn> {
    use AdoptionTurn::Object;

    let objects = writer.object_lock();
    let hold = objects.hold()?;
    // An object that is not what its name says would make every backup refuse.
    let size = match disk.matches(&hash, &[]) {
        Ok((_, size)) => size as i64,
        Err(BlobError::NotFound(_)) => return Ok(Object(BlobAdoptionOutcome::Missing)),
        Err(BlobError::Corrupt(_)) => return Ok(Object(BlobAdoptionOutcome::Corrupt)),
        Err(BlobError::TooLarge { .. }) => return Ok(Object(BlobAdoptionOutcome::Oversized)),
        Err(error) => {
            tracing::warn!(%hash, %error, "an unregistered object could not be read");
            return Ok(Object(BlobAdoptionOutcome::Unreadable));
        }
    };
    // Whoever published it may have stopped before the directory sync, and a row may only
    // name an object that is durable (R58).
    if let Err(error) = disk.sync_published(&hash) {
        tracing::warn!(%hash, %error, "an unregistered object could not be made durable");
        return Ok(Object(BlobAdoptionOutcome::Unsynced));
    }
    writer
        .submit_blob_adoption(
            Instant::now() + ADMISSION,
            hold,
            Object(BlobAdoptionOutcome::Deferred),
            move |tx| register_orphan(tx, &disk, &objects, &caller, &hash, (size, now_ms), &check),
        )?
        .wait()
}

/// The writer's recheck: the first of these that applies keeps the file as it is.
fn register_orphan(
    tx: &Transaction<'_>,
    disk: &DiskBlobStore,
    objects: &ObjectLock,
    caller: &Caller,
    hash: &BlobHash,
    (size, now_ms): (i64, i64),
    check: &names::Check,
) -> Result<AdoptionTurn> {
    use AdoptionTurn::Object;

    if names::blobs_ceiling(tx)? {
        return Ok(AdoptionTurn::Ceiling);
    }
    if !check.still_valid(tx)? {
        return Ok(AdoptionTurn::Invalidated);
    }
    if !objects.matches(disk) {
        return Ok(Object(BlobAdoptionOutcome::Deferred));
    }
    let text = hash.to_string();
    let Some(named) = check.named(hash) else {
        return Ok(Object(BlobAdoptionOutcome::Deferred));
    };
    let indexed = names::indexed(tx, std::slice::from_ref(&text), i64::MIN)?;
    if indexed[0].registered {
        return Ok(Object(BlobAdoptionOutcome::Registered));
    }
    // No project registers it, so a hit is a name. A registration here would hide it from
    // verify and backup.
    if named || indexed[0].named {
        tracing::warn!(%hash, "rows name an object that no project registers");
        return Ok(Object(BlobAdoptionOutcome::Named));
    }
    // Registering under a pending deletion would only finish it as retained and start the
    // seven days again.
    let (pending, deleting): (i64, bool) = tx.query_row(
        "SELECT count(*), coalesce(max(CASE WHEN kind='blob.delete' AND json_valid(payload)
                                            THEN json_extract(payload,'$.hash')=?1 END), 0)
           FROM (SELECT kind, payload FROM intents INDEXED BY intents_pending
                  WHERE done_at IS NULL ORDER BY id LIMIT ?2)",
        params![text, PENDING_ROWS + 1],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    if deleting {
        return Ok(Object(BlobAdoptionOutcome::Pending));
    }
    if pending > PENDING_ROWS {
        return Ok(Object(BlobAdoptionOutcome::Deferred));
    }
    BlobReferences::register_published(tx, &caller.project, hash, size, now_ms).map_err(
        |error| match error {
            ReferenceError::Sql(error) => SqliteError::Sql(error),
            _ => SqliteError::Store(StoreError::Backend(orch_core::Error::other(
                "orphan blob registration failed",
            ))),
        },
    )?;
    Ok(Object(BlobAdoptionOutcome::Adopted))
}

#[cfg(test)]
mod tests;
