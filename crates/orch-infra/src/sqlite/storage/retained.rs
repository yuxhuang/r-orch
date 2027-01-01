//! SQLite-only producer extension. Core callbacks remain FnOnce and Send.
use super::*;
use crate::blob::{BlobError, BlobHash, BlobReferences, ReferenceError};
use crate::sqlite::writer::Withdrawal;
use crate::sqlite::writer::policy::Episode;
use crate::sqlite::{DeletionExclusion, DeletionHold, blob_delete::ObjectHold};
use crate::sqlite::{RetryCode, WriteAccounting, WriteOutcome};
use orch_core::store::{
    UnitOfWork,
    leases::{Lease, LeaseWrite},
};
use std::{collections::HashMap, future::Future, io::Read};

tokio::task_local! {
    static NOT_STARTED_REFUSAL: std::cell::Cell<bool>;
}

impl SqliteStorage {
    /// Observe the receipt of one ordinary SQLite port write: whether it was
    /// refused as overloaded without its callback running, leaving nothing
    /// behind. The scope is local to the polling task, and must contain at most
    /// one write.
    pub async fn observe_not_started<T>(write: impl Future<Output = T>) -> (T, bool) {
        NOT_STARTED_REFUSAL
            .scope(std::cell::Cell::new(false), async {
                let result = write.await;
                (result, NOT_STARTED_REFUSAL.with(std::cell::Cell::get))
            })
            .await
    }
}

pub(in crate::sqlite) type UnitWork =
    Box<dyn FnOnce(&mut Unit<'_, '_>) -> store::Result<()> + Send>;

/// A transaction's public answer together with authoritative durability and work.
/// A failed result is not permission to rebuild: check `retryable()` first.
pub struct WriteAttempt {
    pub result: store::Result<()>,
    pub outcome: WriteOutcome,
    pub retry_code: Option<RetryCode>,
    pub accounting: WriteAccounting,
    rebuild: bool,
}
impl WriteAttempt {
    /// Only a confirmed noncommit with a structured retryable SQL cause permits
    /// reconstruction. An unknown outcome must first be reconciled.
    pub fn retryable(&self) -> bool {
        self.rebuild
    }
}

type PublicationHold = (DeletionHold, ObjectHold);

/// Durable native Run prompt objects, held against deletion until registration
/// takes over under the writer reservation, or the start is abandoned.
pub struct StagedRunPrompt {
    sha256: String,
    _hold: PublicationHold,
}

impl StagedRunPrompt {
    pub fn matches(&self, prompt: &str) -> bool {
        self.sha256 == BlobHash::of(prompt.as_bytes()).to_string()
    }
}

/// Only a successful publication in this storage can construct this batch.
pub struct PublishedAttachments {
    owner: std::sync::Weak<Owner>,
    caller: Caller,
    files: Vec<(String, BlobHash, i64)>,
    hold: PublicationHold,
}

/// The existing keyed executor returns the owning task only for a new change.
pub type AttachedWork =
    Box<dyn FnOnce(&mut dyn UnitOfWork) -> store::Result<Option<String>> + Send>;

/// Interactive publication can leave at most this many bytes without a row
/// after losing admission or a transactional recheck (#391).
pub const MAX_ATTACHED_WRITE_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_ATTACHED_FILE_BYTES: usize = 16 * 1024 * 1024;

impl SqliteStorage {
    pub fn stage_run_prompt(
        &self,
        prompt: &str,
        exclusion: &DeletionExclusion,
    ) -> store::Result<StagedRunPrompt> {
        port(self.owner.shared.available())?;
        let hold = self.publication_hold(exclusion)?;
        let (reference, _) = super::super::agent_team_run::publish_run_prompt(
            &self.owner.shared.disk,
            prompt.as_bytes(),
        )
        .map_err(|_| backend("run prompt publication failed"))?;
        Ok(StagedRunPrompt {
            sha256: reference.sha256,
            _hold: hold,
        })
    }

    pub fn publish_attachments(
        &self,
        caller: Caller,
        files: Vec<(String, Vec<u8>)>,
        exclusion: &DeletionExclusion,
    ) -> store::Result<PublishedAttachments> {
        port(self.owner.shared.available())?;
        let mut total = 0usize;
        for (_, bytes) in &files {
            total = total.saturating_add(bytes.len());
            if bytes.is_empty()
                || bytes.len() > MAX_ATTACHED_FILE_BYTES
                || total > MAX_ATTACHED_WRITE_BYTES
            {
                return Err(StoreError::Unrepresentable);
            }
        }
        let hold = self.publication_hold(exclusion)?;
        let mut published = Vec::with_capacity(files.len());
        for (name, bytes) in files {
            let hash = self
                .owner
                .shared
                .disk
                .put(&bytes)
                .map_err(|_| backend("attachment publication failed"))?;
            published.push((name, hash, bytes.len() as i64));
        }
        Ok(PublishedAttachments {
            owner: Arc::downgrade(&self.owner),
            caller,
            files: published,
            hold,
        })
    }

    /// Publish one ordinary attachment at a time, retaining only naming metadata.
    /// The producer supplies admitted names and readers over the checked objects.
    /// It may open each reader lazily; a reader or iterator error refuses the batch.
    /// Earlier objects then remain unnamed for the existing sweep.
    pub fn publish_ordinary_attachments<R: Read>(
        &self,
        caller: Caller,
        files: impl IntoIterator<Item = store::Result<(String, R)>>,
        exclusion: &DeletionExclusion,
    ) -> store::Result<PublishedAttachments> {
        port(self.owner.shared.available())?;
        let hold = self.publication_hold(exclusion)?;
        let mut published = Vec::new();
        for input in files {
            let (name, reader) = input?;
            let (hash, size) =
                self.owner
                    .shared
                    .disk
                    .put_reader(reader)
                    .map_err(|error| match error {
                        BlobError::TooLarge { .. } => {
                            backend("ordinary attachment exceeds the 64 MiB per-file limit")
                        }
                        _ => backend("attachment publication failed"),
                    })?;
            published.push((name, hash, size as i64));
        }
        Ok(PublishedAttachments {
            owner: Arc::downgrade(&self.owner),
            caller,
            files: published,
            hold,
        })
    }

    fn publication_hold(&self, exclusion: &DeletionExclusion) -> store::Result<PublicationHold> {
        // The caller's handle and the lock of the directory's objects (issue 135).
        Ok((
            exclusion.hold(),
            port(self.owner.writer.object_lock().hold())?,
        ))
    }
}

/// One owned logical operation, permanently bound to its storage, caller, lane
/// and original deadline. It cannot be cloned or submitted concurrently. Keep
/// immutable producer input until commit is known. Dropping it ends its episode;
/// dropping the future of an admitted attempt does not cancel that attempt.
pub struct RetainedWrite {
    storage: SqliteStorage,
    caller: Caller,
    lane: store::Lane,
    pub(super) episode: Episode,
    pending: Option<tokio::task::JoinHandle<Result<()>>>,
    withdrawal: Option<Withdrawal>,
    unknown_attachment_hold: Option<Arc<Mutex<Option<PublicationHold>>>>,
    may_submit: bool,
    unknown: bool,
}
impl SqliteStorage {
    /// Start a producer-owned logical operation. `None` is daemon-owned work
    /// without withdrawal. A supplied deadline is never renewed on resubmission.
    pub fn retained_write(
        &self,
        caller: Caller,
        lane: store::Lane,
        deadline: Option<Instant>,
    ) -> RetainedWrite {
        RetainedWrite {
            storage: self.clone(),
            caller,
            lane,
            episode: Episode::new(self.owner.shared.state.clone(), deadline),
            pending: None,
            withdrawal: None,
            unknown_attachment_hold: None,
            may_submit: true,
            unknown: false,
        }
    }
}
fn attachment_name_conflict(unit: &Unit<'_, '_>, message: String) -> StoreError {
    // Clear any retry classification from an earlier caught SQL error; a name
    // conflict is a logical refusal, never a retryable storage failure.
    unit.shared.state.observe(
        FailureSource::Writer,
        &SqliteError::Store(StoreError::Unrepresentable),
    );
    StoreError::Backend(orch_core::Error::invalid_arguments(message))
}

/// Reject case-folded collisions within `incoming` or against durable rows for
/// `(unit.caller.project, task)` using Rust `to_lowercase`, keeping only lowered
/// incoming names in memory while streaming stored names.
fn check_attachment_name_collisions<'a>(
    unit: &Unit<'_, '_>,
    task: &str,
    incoming: impl IntoIterator<Item = &'a str>,
) -> store::Result<()> {
    let mut lowered = HashMap::new();
    for name in incoming {
        if lowered.insert(name.to_lowercase(), name).is_some() {
            return Err(attachment_name_conflict(
                unit,
                format!("Duplicate attachment name: {name}"),
            ));
        }
    }
    if lowered.is_empty() {
        return Ok(());
    }
    let conflict = unit.observed((|| -> Result<Option<&'a str>> {
        let mut statement = unit.tx.prepare(
            "SELECT name FROM task_attachments WHERE project_id=?1 AND task_id=?2 ORDER BY name",
        )?;
        let mut rows = statement.query(rusqlite::params![unit.caller.project, task])?;
        while let Some(row) = rows.next()? {
            let existing: String = row.get(0)?;
            if let Some(&name) = lowered.get(&existing.to_lowercase()) {
                return Ok(Some(name));
            }
        }
        Ok(None)
    })())?;
    if let Some(name) = conflict {
        return Err(attachment_name_conflict(
            unit,
            format!("Attachment already exists: {name}"),
        ));
    }
    Ok(())
}

impl RetainedWrite {
    pub(super) fn receipt_pending(&self) -> bool {
        self.pending.is_some()
    }

    /// Submit a fresh FnOnce. The producer may rebuild only after a confirmed
    /// noncommit; the writer never replays a callback it has already consumed.
    pub async fn attempt(&mut self, work: WriteWork) -> store::Result<WriteAttempt> {
        self.attempt_retained(Box::new(move |unit| work(unit)), None)
            .await
    }

    /// Check naming rows that are not projected into Task detail. The callback
    /// yields an update target only when a new request passed its preflight.
    pub async fn check_attachment_names(
        &mut self,
        names: Vec<String>,
        work: AttachedWork,
    ) -> store::Result<WriteAttempt> {
        self.attempt_retained(
            Box::new(move |unit| {
                if let Some(task) = work(unit)? {
                    check_attachment_name_collisions(
                        unit,
                        &task,
                        names.iter().map(String::as_str),
                    )?;
                }
                Ok(())
            }),
            None,
        )
        .await
    }

    /// Apply a task change and register its already durable objects together.
    pub async fn attempt_attached(
        &mut self,
        files: PublishedAttachments,
        work: AttachedWork,
    ) -> store::Result<WriteAttempt> {
        if files.caller != self.caller || !files.owner.ptr_eq(&Arc::downgrade(&self.storage.owner))
        {
            return Err(StoreError::Unrepresentable);
        }
        let PublishedAttachments { files, hold, .. } = files;
        let work = Box::new(move |unit: &mut Unit<'_, '_>| {
            if let Some(task) = work(unit)? {
                check_attachment_name_collisions(
                    unit,
                    &task,
                    files.iter().map(|(name, _, _)| name.as_str()),
                )?;
                for (name, hash, size) in files {
                    let result = (|| {
                        BlobReferences::register_published(
                            unit.tx,
                            &unit.caller.project,
                            &hash,
                            size,
                            unit.now,
                        )
                        .map_err(|error| match error {
                            ReferenceError::Sql(error) => SqliteError::Sql(error),
                            _ => SqliteError::Store(backend("attachment blob registration failed")),
                        })?;
                        let changed = unit.tx.execute(
                            "INSERT INTO task_attachments (project_id,task_id,name,sha256)
                             SELECT ?1,?2,?3,?4 WHERE EXISTS (
                               SELECT 1 FROM tasks WHERE project_id=?1 AND id=?2
                             )",
                            rusqlite::params![unit.caller.project, task, name, hash.to_string()],
                        )?;
                        if changed != 1 {
                            return Err(SqliteError::Store(backend("attachment task is absent")));
                        }
                        Ok(())
                    })();
                    unit.observed(result)?;
                }
            }
            Ok(())
        });
        self.attempt_retained(work, Some(hold)).await
    }

    /// Extend the final stop unit with the same indexed absence check used
    /// during preparation, before handing the exact lease to the handler.
    pub async fn attempt_agent_stop(
        &mut self,
        agent: String,
        except_run: Option<String>,
        work: impl FnOnce(&mut dyn UnitOfWork, Option<Lease>, bool) -> store::Result<()>
        + Send
        + 'static,
    ) -> store::Result<WriteAttempt> {
        self.attempt_retained(
            Box::new(move |unit| {
                let lease = unit.get_agent_lease(&agent)?;
                let conflict = unit.observed(
                    unit.router
                        .has_other_unfinished_run(&agent, except_run.as_deref()),
                )?;
                work(unit, lease, conflict)
            }),
            None,
        )
        .await
    }

    async fn attempt_retained(
        &mut self,
        work: UnitWork,
        attachment_hold: Option<PublicationHold>,
    ) -> store::Result<WriteAttempt> {
        #[cfg(not(test))]
        let withdraw_while_queued = true;
        // The admission fixture supplies synthetic deadlines for the injected
        // writer clock. They cannot be compared with the caller's Tokio clock.
        #[cfg(test)]
        let withdraw_while_queued = self.storage.owner.shared.write_admission.is_none();
        self.attempt_with_custody(work, None, attachment_hold, withdraw_while_queued)
            .await
    }

    pub(in crate::sqlite) async fn attempt_unit(
        &mut self,
        work: UnitWork,
    ) -> store::Result<WriteAttempt> {
        self.attempt_with_prune_lease(work, None).await
    }

    pub(super) async fn attempt_with_prune_lease(
        &mut self,
        work: UnitWork,
        prune: Option<&super::prune::PruneLease>,
    ) -> store::Result<WriteAttempt> {
        // The ordinary port and daemon-owned units keep their writer receipt.
        self.attempt_with_custody(work, prune, None, false).await
    }

    async fn attempt_with_custody(
        &mut self,
        work: UnitWork,
        prune: Option<&super::prune::PruneLease>,
        attachment_hold: Option<PublicationHold>,
        withdraw_while_queued: bool,
    ) -> store::Result<WriteAttempt> {
        if !self.may_submit || self.pending.is_some() {
            return Err(backend(
                "write requires its prior receipt or outcome reconciliation",
            ));
        }
        self.may_submit = false;
        port(self.storage.owner.shared.available())?;
        let shared = self.storage.owner.shared.clone();
        let caller = self.caller.clone();
        let lane = match self.lane {
            store::Lane::Claims => super::super::Lane::Claims,
            store::Lane::Entities => super::super::Lane::Entities,
            store::Lane::Events => super::super::Lane::Events,
            store::Lane::Maintenance => super::super::Lane::Maintenance,
        };
        let startup = Arc::new(Mutex::new(None));
        let staged_startup = startup.clone();
        let settled_shared = shared.clone();
        let unknown_hold = attachment_hold.as_ref().map(|_| Arc::new(Mutex::new(None)));
        let writer_hold = unknown_hold.clone();
        let submit = || {
            let work = move |tx: &rusqlite::Transaction<'_>| {
                let changes = tx.total_changes();
                let mut unit = Unit::new(tx, &caller, &shared);
                // A3 contains only arbitrary caller work, never adapter setup or completion.
                let result = super::super::writer::contain::contain(&shared.state, || {
                    work(&mut unit).map_err(SqliteError::Store)
                });
                // A row changed in this transaction, whatever becomes of it: the
                // invocation may have crossed its first destination write (E26).
                if tx.total_changes() != changes {
                    shared.memory.note_destination_write();
                }
                *staged_startup
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) =
                    unit.restart_issued.borrow_mut().take();
                #[cfg(test)]
                if let Some(probe) = &shared.write_completion_probe {
                    probe(tx);
                }
                result?;
                unit.ensure_committable()
            };
            let writer = &self.storage.owner.writer;
            let episode = self.episode.clone();
            writer.submit_retained_episode(
                lane,
                episode,
                work,
                withdraw_while_queued,
                attachment_hold.zip(writer_hold).map(|(hold, slot)| {
                    Box::new(move |outcome| {
                        if outcome == WriteOutcome::Unknown {
                            *slot
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(hold);
                        }
                    }) as Box<dyn FnOnce(WriteOutcome) + Send>
                }),
            )
        };
        let submitted = match prune {
            Some(prune) => prune.hand_over(submit),
            None => submit(),
        };
        let mut receipt = match submitted {
            Ok(receipt) => receipt,
            Err(error) => {
                // Admission refused before invoking the new callback. Retain
                // daemon-owned input and its original episode on queue pressure.
                if matches!(error, SqliteError::Overloaded) {
                    let _ = NOT_STARTED_REFUSAL.try_with(|receipt| receipt.set(true));
                }
                self.may_submit = matches!(error, SqliteError::Overloaded)
                    && self.episode.deadline.is_none_or(|d| Instant::now() < d);
                if !self.may_submit {
                    self.episode.finish();
                }
                return port::<WriteAttempt>(Err(error));
            }
        };
        // The writer fills the slot only for an unknown outcome. Keep that
        // custody through receipt collection, even if the producer disappears.
        self.unknown_attachment_hold = unknown_hold.clone();
        self.withdrawal = receipt.take_withdrawal();
        self.pending = Some(tokio::task::spawn_blocking(move || {
            let _hold = unknown_hold;
            let result = receipt.wait();
            // Activation follows a known successful COMMIT, even if the caller
            // abandoned its future. Unknown outcomes never activate startup.
            if result.is_ok()
                && let Some(session) = startup
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take()
            {
                *settled_shared
                    .restart_session
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(session);
            }
            result
        }));
        #[cfg(test)]
        if let Some(probe) = &self.storage.owner.shared.write_submitted_probe {
            probe();
        }
        #[cfg(any(test, feature = "test-support"))]
        if let Some(prune) = prune {
            prune.hold_receipt().await;
        }
        self.receive().await
    }
    pub(in crate::sqlite) async fn reconcile_encoded(
        &mut self,
        expected: Arc<Vec<super::super::events::producer::EncodedExpected>>,
    ) -> store::Result<bool> {
        // Only the executor can commit: its hook forbids callback-side commits.
        // If it never attempted COMMIT, an empty expected set or pre-existing
        // duplicates cannot establish a successful commit of this attempt.
        if !self.episode.commit_attempted() {
            self.record_reconciled(false)?;
            return Ok(false);
        }
        self.reconcile_snapshot(move |snapshot| async move {
            snapshot.call(move |view| {
                let (mut wanted, mut found) = (0, 0);
                for step in expected.iter() {
                    let rows: std::collections::BTreeMap<_, _> = step.events[step.from..step.to]
                        .iter().rev().map(|event| (event.seq, event)).collect();
                    for event in rows.values() {
                        wanted += 1;
                        match view.router.matches_encoded_event(&step.run, event)? {
                            Some(true) => found += 1,
                            None => {},
                            Some(false) => return Err(SqliteError::Store(backend(
                                "reconciliation found a stored event that differs from the expected one"))),
                        }
                    }
                }
                match found {
                    _ if wanted == 0 => Ok(true),
                    0 => Ok(false),
                    n if n == wanted => Ok(true),
                    _ => Err(SqliteError::Store(backend("reconciliation found only some rows of an atomic transaction"))),
                }
            }).await
        }).await
    }

    /// Recover the single original receipt after cancellation of `attempt`'s
    /// future. A new submission cannot race an admitted or running callback.
    pub async fn receive(&mut self) -> store::Result<WriteAttempt> {
        let pending = self
            .pending
            .as_mut()
            .ok_or_else(|| backend("no pending write receipt"))?;
        let result = if let (Some(deadline), Some(withdrawal)) =
            (self.episode.deadline, &self.withdrawal)
        {
            match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), &mut *pending)
                .await
            {
                Ok(result) => result,
                Err(_) if withdrawal.withdraw() => Ok(Err(SqliteError::Overloaded)),
                // The writer took the job, including a possible wait in BEGIN.
                // Only its receipt can establish the outcome now.
                Err(_) => pending.await,
            }
        } else {
            pending.await
        }
        .map_err(|_| backend("SQLite receipt worker failed"))?;
        self.pending.take();
        self.withdrawal.take();
        if let Err(error) = &result {
            self.storage.owner.shared.memory.observe(error);
        }
        let (outcome, retry_code, accounting) = self.episode.snapshot();
        if let Some(payload) = result
            .as_ref()
            .err()
            .and_then(SqliteError::callback_panic)
            .and_then(|p| p.take())
        {
            if outcome == WriteOutcome::Unknown && self.unknown_attachment_hold.is_some() {
                self.unknown = true;
            } else {
                self.unknown_attachment_hold.take();
                self.episode.finish();
            }
            std::panic::resume_unwind(payload);
        }
        let terminal = matches!(
            &result,
            Err(SqliteError::Overloaded
                | SqliteError::WriterClosed
                | SqliteError::Memory(_)
                | SqliteError::StorageUnavailable(_))
        );
        let rebuild = !terminal
            && result.is_err()
            && retry_code.is_some()
            && matches!(outcome, WriteOutcome::RolledBack | WriteOutcome::NotStarted);
        let unentered = outcome == WriteOutcome::NotStarted || self.episode.refused_unentered();
        let refused = unentered
            && matches!(result, Err(SqliteError::Overloaded))
            && self.storage.owner.shared.state.ensure_available().is_ok();
        let result = match result {
            Ok(()) => Ok(()),
            Err(error) if refused => port(Err(error)),
            Err(error) => public_result(&self.storage.owner.shared.state, port(Err(error))),
        };
        if refused {
            let _ = NOT_STARTED_REFUSAL.try_with(|receipt| receipt.set(true));
        }
        let attempt = WriteAttempt {
            result,
            outcome,
            retry_code,
            accounting,
            rebuild,
        };
        self.may_submit = attempt.retryable();
        self.unknown = outcome == WriteOutcome::Unknown;
        if !self.unknown {
            self.unknown_attachment_hold.take();
        }
        if !self.may_submit && !self.unknown {
            self.episode.finish();
        }
        Ok(attempt)
    }
    /// Resolve an uncertain COMMIT using a new snapshot with the same bound
    /// authority. The producer must check its durable operation identity (for
    /// events, the complete expected sequence), never just connection state.
    /// `true` means committed; `false` is authoritative absence and permits a
    /// rebuild only if the original failure was retryable. A failed or cancelled
    /// reconciliation leaves the operation blocked.
    pub async fn reconcile<F, Fut>(&mut self, check: F) -> store::Result<bool>
    where
        F: FnOnce(Box<dyn ReadSnapshot>) -> Fut,
        Fut: Future<Output = store::Result<bool>>,
    {
        self.reconcile_snapshot(move |snapshot| check(Box::new(snapshot)))
            .await
    }

    pub(super) async fn reconcile_snapshot<F, Fut>(&mut self, check: F) -> store::Result<bool>
    where
        F: FnOnce(Snapshot) -> Fut,
        Fut: Future<Output = store::Result<bool>>,
    {
        if self.pending.is_some() || !self.unknown {
            return Err(backend("write has no settled unknown outcome"));
        }
        let snapshot = self.storage.snapshot(self.caller.clone()).await?;
        let committed = check(snapshot).await?;
        self.record_reconciled(committed)?;
        Ok(committed)
    }

    pub(super) fn record_reconciled(&mut self, committed: bool) -> store::Result<()> {
        if self.pending.is_some() || !self.unknown {
            return Err(backend("write has no settled unknown outcome"));
        }
        self.unknown = false;
        self.unknown_attachment_hold.take();
        if committed {
            self.storage.owner.shared.state.writer_committed();
        }
        self.episode.outcome(
            if committed {
                WriteOutcome::Committed
            } else {
                WriteOutcome::RolledBack
            },
            self.episode.snapshot().1,
        );
        self.may_submit = !committed
            && self.episode.snapshot().1.is_some()
            && self.storage.owner.shared.state.failure().is_none();
        if !self.may_submit {
            self.episode.finish();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sqlite::{FatalCause, Role};
    use orch_core::store::{Principal, StorageExt};
    use std::sync::atomic::AtomicUsize;

    fn owner() -> Caller {
        Caller {
            project: "synthetic".into(),
            principal: Principal::Owner {
                identity: "test".into(),
            },
        }
    }
    fn attached_task(id: &str, names: &[&str]) -> Entity {
        Entity::Task(Box::new(
            serde_json::from_value(serde_json::json!({
                "id": id, "title": "Invented", "description": "", "status": "todo",
                "priority": 2, "labels": [], "created_at": "2026-01-01T00:00:00.000Z",
                "updated_at": "2026-01-01T00:00:00.000Z", "attempts": 0,
                "max_attempts": 3, "attachments": names
            }))
            .expect("invented task encodes"),
        ))
    }

    fn object_lock_is_held(data: &DataDir) -> bool {
        match data
            .root()
            .lock(nix::fcntl::FlockArg::LockExclusiveNonblock)
        {
            Ok(_) => false,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => true,
            Err(error) => panic!("probe the directory object lock: {error}"),
        }
    }

    fn abandoned_ordinary_wait_releases_known_custody(commit: bool) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .expect("invented test runtime");
        runtime.block_on(async {
            let (_root, data) = crate::sqlite::test_data();
            let data = Arc::new(data);
            let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
                .expect("invented storage");
            let exclusion = DeletionExclusion::default();
            let files = storage
                .publish_ordinary_attachments(
                    owner(),
                    [Ok(("sample.bin".into(), b"invented bytes".as_slice()))],
                    &exclusion,
                )
                .expect("publish an invented attachment");

            // Keep the only blocking worker occupied until after the SQLite
            // writer has processed the job queued behind the attachment.
            let (occupied, blocking_running) = oneshot::channel();
            let (unblock, blocked) = mpsc::channel::<()>();
            let blocker = tokio::task::spawn_blocking(move || {
                occupied.send(()).expect("signal occupied worker");
                let _ = blocked.recv();
            });
            blocking_running.await.expect("blocking worker started");

            let mut write = storage.retained_write(owner(), store::Lane::Entities, None);
            let (entered, running) = oneshot::channel();
            let (release, paused) = mpsc::channel::<()>();
            let mut attempt = Box::pin(write.attempt_attached(
                files,
                Box::new(move |unit| {
                    unit.create(attached_task("tsk_abandoned", &["sample.bin"]))?;
                    entered.send(()).expect("signal open transaction");
                    paused.recv().expect("resume the attachment write");
                    if commit {
                        Ok(Some("tsk_abandoned".into()))
                    } else {
                        Err(StoreError::Unrepresentable)
                    }
                }),
            ));
            assert!(futures::poll!(&mut attempt).is_pending());
            tokio::time::timeout(Duration::from_secs(5), running)
                .await
                .expect("writer reaches its callback")
                .expect("attachment transaction entered");
            drop(attempt);
            assert!(
                object_lock_is_held(&data),
                "pending SQL holds the object lock"
            );

            let next_data = data.clone();
            let next = storage
                .owner
                .writer
                .submit(super::super::super::Lane::Maintenance, None, move |_| {
                    Ok(object_lock_is_held(&next_data))
                })
                .expect("queue the following writer operation");
            release.send(()).expect("settle the attachment write");
            let held_after_settlement = next.wait().expect("following writer operation");
            unblock.send(()).expect("let the receipt worker run");
            blocker.await.expect("blocking worker released");
            let result = write.receive().await.expect("recover the original receipt");
            if commit {
                assert_eq!(result.outcome, WriteOutcome::Committed);
                result.result.expect("attachment committed");
            } else {
                assert_eq!(result.outcome, WriteOutcome::RolledBack);
                assert!(result.result.is_err());
            }
            assert!(
                !held_after_settlement,
                "known settlement releases the object lock before the next writer operation"
            );
            assert_eq!(exclusion.unless_held(|| ()), Some(()));
            drop(write);
            storage.close().await.expect("close invented storage");
        });
    }

    #[test]
    fn cancelled_ordinary_wait_releases_object_lock_after_commit() {
        abandoned_ordinary_wait_releases_known_custody(true);
    }

    #[test]
    fn cancelled_ordinary_wait_releases_object_lock_after_rollback() {
        abandoned_ordinary_wait_releases_known_custody(false);
    }

    #[tokio::test]
    async fn ordinary_publication_streams_empty_and_max_files_across_concurrent_batches() {
        use crate::blob::MAX_BLOB_BYTES;
        use std::os::unix::fs::MetadataExt;

        let (root, data) = crate::sqlite::test_data();
        let exclusion = DeletionExclusion::default();
        let at_settlement = exclusion.clone();
        let storage = SqliteStorage::open(
            Arc::new(data),
            StorageOptions {
                write_completion_probe: Some(Arc::new(move |_| {
                    assert!(
                        at_settlement.unless_held(|| ()).is_none(),
                        "the final unit still excludes deletion after inserting references"
                    );
                })),
                ..StorageOptions::default()
            },
        )
        .expect("invented storage");

        let start_together = std::sync::Barrier::new(2);
        let publish = |names, first_byte, second_byte| {
            start_together.wait();
            let start = Instant::now();
            let files = storage
                .publish_ordinary_attachments(
                    owner(),
                    [
                        (names, 0, 0),
                        ("first.bin", first_byte, MAX_BLOB_BYTES),
                        ("second.bin", second_byte, MAX_BLOB_BYTES),
                    ]
                    .into_iter()
                    .map(|(name, byte, size)| Ok((name.into(), std::io::repeat(byte).take(size)))),
                    &exclusion,
                )
                .expect("publish generated ordinary files");
            (files, start.elapsed())
        };
        let [(first, first_time), (second, second_time)] = std::thread::scope(|scope| {
            let first = scope.spawn(|| publish("first-empty.bin", b'a', b'b'));
            let second = scope.spawn(|| publish("second-empty.bin", b'a', b'c'));
            [
                first.join().expect("first publisher finishes"),
                second.join().expect("second publisher finishes"),
            ]
        });
        assert_eq!(first.files[0].1, BlobHash::of(b""));
        assert_eq!(first.files[0].2, 0);
        assert_eq!(
            first.files[1].1, second.files[1].1,
            "identical maximum files deduplicate"
        );
        assert_ne!(first.files[2].1, second.files[2].1);
        assert_eq!(first.files[1].2 as u64, MAX_BLOB_BYTES);
        let mut allocated = 0;
        for (_, hash, size) in [
            &first.files[0],
            &first.files[1],
            &first.files[2],
            &second.files[2],
        ] {
            let hex = hash.to_string();
            let metadata = root
                .path()
                .join("data/blobs/sha256")
                .join(&hex[..2])
                .join(&hex[2..4])
                .join(hex)
                .metadata()
                .expect("published object is on disk");
            assert_eq!(metadata.len(), *size as u64);
            allocated += metadata.blocks() * 512;
        }

        let mut settlement = Duration::ZERO;
        for (files, task, empty) in [
            (first, "tsk_first", "first-empty.bin"),
            (second, "tsk_second", "second-empty.bin"),
        ] {
            let mut write = storage.retained_write(owner(), store::Lane::Entities, None);
            let start = Instant::now();
            let result = write
                .attempt_attached(
                    files,
                    Box::new(move |unit| {
                        unit.create(attached_task(task, &[empty, "first.bin", "second.bin"]))?;
                        Ok(Some(task.into()))
                    }),
                )
                .await
                .expect("settle ordinary write");
            settlement += start.elapsed();
            assert_eq!(result.outcome, WriteOutcome::Committed);
            result.result.expect("register whole batch");
            assert_eq!(
                storage
                    .read_attachment(owner(), task, empty)
                    .await
                    .expect("read registered empty attachment")
                    .0,
                AttachmentRead::Found(Vec::new())
            );
        }
        assert_eq!(exclusion.unless_held(|| ()), Some(()));
        eprintln!(
            "ordinary resource sample: bytes presented={} unique unregistered bytes={} allocated object bytes={allocated} publish={first_time:?},{second_time:?} settlement total={settlement:?}",
            4 * MAX_BLOB_BYTES,
            3 * MAX_BLOB_BYTES
        );
        storage.close().await.expect("close invented storage");
    }

    #[tokio::test]
    async fn ordinary_publication_probes_growth_without_naming_the_batch() {
        use crate::blob::MAX_BLOB_BYTES;

        let (root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let exclusion = DeletionExclusion::default();
        let storage =
            SqliteStorage::open(data.clone(), StorageOptions::default()).expect("invented storage");

        struct Generated {
            bytes: std::io::Take<std::io::Repeat>,
            observed: u64,
        }

        impl Read for Generated {
            fn read(&mut self, window: &mut [u8]) -> std::io::Result<usize> {
                assert!(window.len() <= 64 * 1024);
                if self.observed == MAX_BLOB_BYTES {
                    assert_eq!(window.len(), 1, "probe only the first byte above the limit");
                }
                let count = self.bytes.read(window)?;
                self.observed += count as u64;
                Ok(count)
            }
        }

        let result = storage.publish_ordinary_attachments(
            owner(),
            [("before.bin", 3), ("growing.bin", MAX_BLOB_BYTES + 1)]
                .into_iter()
                .map(|(name, size)| {
                    Ok((
                        name.into(),
                        Generated {
                            bytes: std::io::repeat(b'x').take(size),
                            observed: 0,
                        },
                    ))
                }),
            &exclusion,
        );
        let Err(error) = result else {
            panic!("one excess byte must refuse the whole batch");
        };
        assert!(error.to_string().contains("64 MiB per-file limit"));
        assert_eq!(exclusion.unless_held(|| ()), Some(()));
        assert_eq!(
            storage
                .owner
                .shared
                .disk
                .get(&BlobHash::of(b"xxx"))
                .expect("earlier object is unnamed"),
            b"xxx"
        );
        assert_eq!(
            root.path()
                .join("data/blobs/tmp")
                .read_dir()
                .expect("open scratch directory")
                .count(),
            0
        );
        let conn =
            crate::sqlite::open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
                .expect("read synthetic registration");
        let counts: (i64, i64) = conn
            .query_row(
                "SELECT (SELECT COUNT(*) FROM blobs), (SELECT COUNT(*) FROM task_attachments)",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("count unpublished files and names");
        assert_eq!(counts, (0, 0));
        drop(conn);
        storage.close().await.expect("close invented storage");
    }

    #[tokio::test]
    async fn attached_write_rolls_back_names_and_key_and_preserves_shared_objects() {
        use orch_core::store::request_keys::{KeyCheck, RequestScope};
        let (_root, data) = crate::sqlite::test_data();
        let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default())
            .expect("invented storage");
        let exclusion = DeletionExclusion::default();
        let shared = b"same invented image";
        for task in ["tsk_first", "tsk_second"] {
            let files = storage
                .publish_attachments(
                    owner(),
                    vec![("old.png".into(), shared.to_vec())],
                    &exclusion,
                )
                .expect("durable shared object");
            let mut write = storage.retained_write(owner(), store::Lane::Entities, None);
            let result = write
                .attempt_attached(
                    files,
                    Box::new(move |unit| {
                        unit.create(attached_task(task, &["old.png"]))?;
                        Ok(Some(task.into()))
                    }),
                )
                .await
                .expect("writer admits creation");
            assert_eq!(result.outcome, WriteOutcome::Committed);
            result.result.expect("creation and references commit");
        }
        let first = storage
            .read_attachment(owner(), "tsk_first", "old.png")
            .await
            .expect("read first attachment")
            .0;
        assert_eq!(first, AttachmentRead::Found(shared.to_vec()));
        let second = storage
            .read_attachment(owner(), "tsk_second", "old.png")
            .await
            .expect("read second attachment")
            .0;
        assert_eq!(first, second);

        for (name, accepted) in [("old.png", false), ("new.png", true)] {
            let mut preflight = storage.retained_write(owner(), store::Lane::Entities, None);
            let result = preflight
                .check_attachment_names(
                    vec![name.into()],
                    Box::new(|_| Ok(Some("tsk_first".into()))),
                )
                .await
                .expect("settle the read-only preflight");
            assert_eq!(result.result.is_ok(), accepted, "preflight for {name}");
        }

        let body = "b".repeat(64);
        let scope =
            RequestScope::of(&owner(), "synthetic-attachment-rollback").expect("valid key scope");
        let key = scope.clone();
        let hash = body.clone();
        let new = b"invented rollback object";
        let files = storage
            .publish_ordinary_attachments(
                owner(),
                [
                    Ok(("new.png".into(), new.as_slice())),
                    Ok(("old.png".into(), b"no replacement".as_slice())),
                ],
                &exclusion,
            )
            .expect("publish before attempting update");
        let mut write = storage.retained_write(owner(), store::Lane::Entities, None);
        let result = write
            .attempt_attached(
                files,
                Box::new(move |unit| {
                    let row = unit
                        .get(EntityKind::Task, "tsk_first")?
                        .expect("known task");
                    unit.update(
                        attached_task("tsk_first", &["old.png", "new.png"]),
                        row.revision,
                    )?;
                    unit.store_request_key(&key, "task.update_fields", &hash, "null", 0)?;
                    Ok(Some("tsk_first".into()))
                }),
            )
            .await
            .expect("writer returns rollback receipt");
        assert_eq!(result.outcome, WriteOutcome::RolledBack);
        assert!(result.result.is_err());
        let row = storage
            .read(owner())
            .await
            .expect("task snapshot")
            .get(EntityKind::Task, "tsk_first")
            .await
            .expect("hydrate rolled-back task")
            .expect("old task survived");
        assert_eq!(row.entity, attached_task("tsk_first", &["old.png"]));
        for (task, name, expected) in [
            ("tsk_first", "new.png", AttachmentRead::Missing),
            (
                "tsk_first",
                "old.png",
                AttachmentRead::Found(shared.to_vec()),
            ),
            (
                "tsk_second",
                "old.png",
                AttachmentRead::Found(shared.to_vec()),
            ),
        ] {
            assert_eq!(
                storage
                    .read_attachment(owner(), task, name)
                    .await
                    .expect("read attachment after rollback")
                    .0,
                expected
            );
        }
        storage
            .transaction(owner(), store::Lane::Entities, move |unit| {
                assert_eq!(
                    unit.check_request_key(&scope, "task.update_fields", &body, 0)?,
                    KeyCheck::New
                );
                Ok(())
            })
            .await
            .expect("rolled-back key is absent");
        assert_eq!(
            storage
                .owner
                .shared
                .disk
                .get(&BlobHash::of(new))
                .expect("unregistered bytes stay"),
            new
        );
        drop(write);
        storage.close().await.expect("close invented storage");
    }

    fn owner_for(project: &str) -> Caller {
        Caller {
            project: project.into(),
            principal: Principal::Owner {
                identity: "test".into(),
            },
        }
    }

    fn assert_attachment_conflict(attempt: &WriteAttempt, expected: &str) {
        assert_eq!(attempt.outcome, WriteOutcome::RolledBack);
        assert!(!attempt.retryable());
        assert_eq!(attempt.retry_code, None);
        let error = attempt
            .result
            .as_ref()
            .expect_err("attachment name collision must be refused");
        match error {
            StoreError::Backend(orch_core::Error::Domain(
                orch_domain::DomainError::InvalidArguments(message),
            )) => assert_eq!(message, expected),
            other => panic!("expected InvalidArguments({expected:?}), got {other:?}"),
        }
    }

    fn attachment_rows(data: &DataDir) -> Vec<(String, String, String, String)> {
        let conn =
            crate::sqlite::open_connection(data, ConnectionRole::Reader, Synchronous::Normal)
                .expect("open reader for attachment rows");
        let mut statement = conn
            .prepare(
                "SELECT project_id, task_id, name, sha256 FROM task_attachments \
                 ORDER BY project_id, task_id, name",
            )
            .expect("prepare attachment row inventory");
        statement
            .query_map([], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })
            .expect("query attachment rows")
            .collect::<std::result::Result<Vec<_>, _>>()
            .expect("collect attachment rows")
    }

    fn blob_rows(data: &DataDir) -> Vec<(String, String, i64)> {
        let conn =
            crate::sqlite::open_connection(data, ConnectionRole::Reader, Synchronous::Normal)
                .expect("open reader for blob rows");
        let mut statement = conn
            .prepare("SELECT project_id, sha256, size FROM blobs ORDER BY project_id, sha256")
            .expect("prepare blob row inventory");
        statement
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .expect("query blob rows")
            .collect::<std::result::Result<Vec<_>, _>>()
            .expect("collect blob rows")
    }

    fn request_key_count(data: &DataDir) -> i64 {
        let conn =
            crate::sqlite::open_connection(data, ConnectionRole::Reader, Synchronous::Normal)
                .expect("open reader for request_keys count");
        conn.query_row("SELECT COUNT(*) FROM request_keys", [], |row| row.get(0))
            .expect("count request_keys rows")
    }

    async fn seed_durable_only_attachment(
        storage: &SqliteStorage,
        caller: Caller,
        exclusion: &DeletionExclusion,
        task_id: &str,
        name: &str,
        bytes: &[u8],
    ) {
        let files = storage
            .publish_ordinary_attachments(caller.clone(), [Ok((name.to_owned(), bytes))], exclusion)
            .expect("publish durable-only attachment");
        let task_name = task_id.to_owned();
        let projected_name = name.to_owned();
        let mut write = storage.retained_write(caller.clone(), store::Lane::Entities, None);
        let created = write
            .attempt_attached(
                files,
                Box::new(move |unit| {
                    if let Some(existing) = unit.get(EntityKind::Task, &task_name)? {
                        unit.update(
                            attached_task(&task_name, &[projected_name.as_str()]),
                            existing.revision,
                        )?;
                    } else {
                        unit.create(attached_task(&task_name, &[projected_name.as_str()]))?;
                    }
                    Ok(Some(task_name))
                }),
            )
            .await
            .expect("settle durable-only seed write");
        assert_eq!(created.outcome, WriteOutcome::Committed);
        created.result.expect("seed attachment commits");
        drop(write);

        // Update the task projection to drop the name while preserving the
        // durable `task_attachments` row (format v1 leaves `task_attachments` intact).
        let task_name = task_id.to_owned();
        storage
            .transaction(caller, store::Lane::Entities, move |unit| {
                let row = unit
                    .get(EntityKind::Task, &task_name)?
                    .expect("seeded task exists");
                unit.update(attached_task(&task_name, &[]), row.revision)?;
                Ok(())
            })
            .await
            .expect("strip projected attachment name");
    }

    #[tokio::test]
    async fn durable_only_case_collision_refuses_preflight_and_rolls_back_final_write() {
        use orch_core::store::request_keys::{KeyCheck, RequestScope};

        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage =
            SqliteStorage::open(data.clone(), StorageOptions::default()).expect("invented storage");
        let exclusion = DeletionExclusion::default();

        let original = b"durable-only original photo";
        seed_durable_only_attachment(
            &storage,
            owner(),
            &exclusion,
            "tsk_first",
            "Photo.png",
            original,
        )
        .await;

        let before_task = storage
            .read(owner())
            .await
            .expect("read snapshot before collision")
            .get(EntityKind::Task, "tsk_first")
            .await
            .expect("load tsk_first")
            .expect("tsk_first exists");
        assert_eq!(before_task.entity, attached_task("tsk_first", &[]));
        let before_attachments = attachment_rows(&data);
        let before_blobs = blob_rows(&data);
        assert_eq!(before_attachments.len(), 1);
        assert_eq!(before_blobs.len(), 1);

        // Preflight rejects durable-only case collision with preflight text.
        let mut preflight = storage.retained_write(owner(), store::Lane::Entities, None);
        let preflight_result = preflight
            .check_attachment_names(
                vec!["photo.PNG".into()],
                Box::new(|_| Ok(Some("tsk_first".into()))),
            )
            .await
            .expect("settle preflight case collision");
        assert_attachment_conflict(&preflight_result, "Attachment already exists: photo.PNG");
        drop(preflight);

        // Final transaction rejects durable-only case collision before the first
        // registration and rolls back task update, request key, references, and blobs.
        let scope =
            RequestScope::of(&owner(), "synthetic-durable-case-conflict").expect("valid key scope");
        let key = scope.clone();
        let body = "c".repeat(64);
        let hash = body.clone();
        let files = storage
            .publish_ordinary_attachments(
                owner(),
                [
                    Ok(("fresh.bin".into(), b"before colliding item".as_slice())),
                    Ok(("photo.PNG".into(), b"colliding bytes".as_slice())),
                ],
                &exclusion,
            )
            .expect("publish colliding batch");
        let mut write = storage.retained_write(owner(), store::Lane::Entities, None);
        let final_result = write
            .attempt_attached(
                files,
                Box::new(move |unit| {
                    let row = unit
                        .get(EntityKind::Task, "tsk_first")?
                        .expect("tsk_first exists");
                    unit.update(
                        attached_task("tsk_first", &["fresh.bin", "photo.PNG"]),
                        row.revision,
                    )?;
                    unit.store_request_key(&key, "task.update_fields", &hash, "null", 0)?;
                    Ok(Some("tsk_first".into()))
                }),
            )
            .await
            .expect("settle final case collision");
        assert_attachment_conflict(&final_result, "Attachment already exists: photo.PNG");
        drop(write);

        let after_task = storage
            .read(owner())
            .await
            .expect("read snapshot after collision")
            .get(EntityKind::Task, "tsk_first")
            .await
            .expect("load tsk_first after rollback")
            .expect("tsk_first survived");
        assert_eq!(after_task.entity, before_task.entity);
        assert_eq!(after_task.revision, before_task.revision);
        assert_eq!(attachment_rows(&data), before_attachments);
        assert_eq!(blob_rows(&data), before_blobs);
        assert_eq!(request_key_count(&data), 0);
        storage
            .transaction(owner(), store::Lane::Entities, move |unit| {
                assert_eq!(
                    unit.check_request_key(&scope, "task.update_fields", &body, 0)?,
                    KeyCheck::New
                );
                Ok(())
            })
            .await
            .expect("verify rolled-back request key is absent");
        assert_eq!(
            storage
                .read_attachment(owner(), "tsk_first", "Photo.png")
                .await
                .expect("read original durable-only attachment")
                .0,
            AttachmentRead::Found(original.to_vec())
        );

        // Final conflict after a successful preflight (concurrent durable insert
        // between preflight and final registration).
        storage
            .transaction(owner(), store::Lane::Entities, |unit| {
                unit.create(attached_task("tsk_race", &[]))?;
                Ok(())
            })
            .await
            .expect("seed tsk_race");
        let mut race_preflight = storage.retained_write(owner(), store::Lane::Entities, None);
        let ok_preflight = race_preflight
            .check_attachment_names(
                vec!["before.bin".into(), "photo.PNG".into()],
                Box::new(|_| Ok(Some("tsk_race".into()))),
            )
            .await
            .expect("settle passing preflight");
        assert_eq!(ok_preflight.outcome, WriteOutcome::Committed);
        ok_preflight.result.expect("preflight succeeds before race");
        drop(race_preflight);

        let winner_bytes = b"concurrent durable winner";
        seed_durable_only_attachment(
            &storage,
            owner(),
            &exclusion,
            "tsk_race",
            "Photo.png",
            winner_bytes,
        )
        .await;
        let race_task_before = storage
            .read(owner())
            .await
            .expect("snapshot before raced final write")
            .get(EntityKind::Task, "tsk_race")
            .await
            .expect("load tsk_race")
            .expect("tsk_race exists");
        let race_attachments_before = attachment_rows(&data);
        let race_blobs_before = blob_rows(&data);

        let race_scope =
            RequestScope::of(&owner(), "synthetic-raced-final-conflict").expect("valid race scope");
        let race_key = race_scope.clone();
        let race_body = "d".repeat(64);
        let race_hash = race_body.clone();
        let files = storage
            .publish_ordinary_attachments(
                owner(),
                [
                    Ok(("before.bin".into(), b"raced first file".as_slice())),
                    Ok(("photo.PNG".into(), b"raced second file".as_slice())),
                ],
                &exclusion,
            )
            .expect("publish raced batch");
        let mut race_write = storage.retained_write(owner(), store::Lane::Entities, None);
        let raced_result = race_write
            .attempt_attached(
                files,
                Box::new(move |unit| {
                    let row = unit
                        .get(EntityKind::Task, "tsk_race")?
                        .expect("tsk_race exists");
                    unit.update(
                        attached_task("tsk_race", &["before.bin", "photo.PNG"]),
                        row.revision,
                    )?;
                    unit.store_request_key(&race_key, "task.update_fields", &race_hash, "null", 0)?;
                    Ok(Some("tsk_race".into()))
                }),
            )
            .await
            .expect("settle raced final write");
        assert_attachment_conflict(&raced_result, "Attachment already exists: photo.PNG");
        drop(race_write);

        let race_task_after = storage
            .read(owner())
            .await
            .expect("snapshot after raced final rollback")
            .get(EntityKind::Task, "tsk_race")
            .await
            .expect("load tsk_race after rollback")
            .expect("tsk_race survived");
        assert_eq!(race_task_after.entity, race_task_before.entity);
        assert_eq!(race_task_after.revision, race_task_before.revision);
        assert_eq!(attachment_rows(&data), race_attachments_before);
        assert_eq!(blob_rows(&data), race_blobs_before);
        assert_eq!(request_key_count(&data), 0);
        assert_eq!(
            storage
                .read_attachment(owner(), "tsk_race", "Photo.png")
                .await
                .expect("read concurrent durable winner")
                .0,
            AttachmentRead::Found(winner_bytes.to_vec())
        );
        assert_eq!(exclusion.unless_held(|| ()), Some(()));
        storage.close().await.expect("close invented storage");
    }

    #[tokio::test]
    async fn incoming_case_duplicates_are_refused_by_preflight_and_final_write() {
        use orch_core::store::request_keys::{KeyCheck, RequestScope};

        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage =
            SqliteStorage::open(data.clone(), StorageOptions::default()).expect("invented storage");
        let exclusion = DeletionExclusion::default();

        let existing_bytes = b"existing unaffected attachment";
        seed_durable_only_attachment(
            &storage,
            owner(),
            &exclusion,
            "tsk_existing",
            "keep.png",
            existing_bytes,
        )
        .await;
        let before_task = storage
            .read(owner())
            .await
            .expect("snapshot before incoming duplicate")
            .get(EntityKind::Task, "tsk_existing")
            .await
            .expect("load tsk_existing")
            .expect("tsk_existing exists");
        let before_attachments = attachment_rows(&data);
        let before_blobs = blob_rows(&data);

        // Preflight rejects incoming case duplicates.
        let mut preflight = storage.retained_write(owner(), store::Lane::Entities, None);
        let preflight_result = preflight
            .check_attachment_names(
                vec!["Photo.png".into(), "photo.PNG".into()],
                Box::new(|_| Ok(Some("tsk_existing".into()))),
            )
            .await
            .expect("settle preflight incoming duplicate");
        assert_attachment_conflict(&preflight_result, "Duplicate attachment name: photo.PNG");
        drop(preflight);

        // Final write rejects incoming case duplicates on a task update.
        let update_scope =
            RequestScope::of(&owner(), "synthetic-dup-update").expect("valid update scope");
        let update_key = update_scope.clone();
        let update_body = "e".repeat(64);
        let update_hash = update_body.clone();
        let files = storage
            .publish_ordinary_attachments(
                owner(),
                [
                    Ok(("before.bin".into(), b"distinct first".as_slice())),
                    Ok(("Photo.png".into(), b"first case".as_slice())),
                    Ok(("photo.PNG".into(), b"second case".as_slice())),
                ],
                &exclusion,
            )
            .expect("publish duplicate update batch");
        let mut write = storage.retained_write(owner(), store::Lane::Entities, None);
        let update_result = write
            .attempt_attached(
                files,
                Box::new(move |unit| {
                    let row = unit
                        .get(EntityKind::Task, "tsk_existing")?
                        .expect("tsk_existing exists");
                    unit.update(
                        attached_task("tsk_existing", &["before.bin", "Photo.png", "photo.PNG"]),
                        row.revision,
                    )?;
                    unit.store_request_key(
                        &update_key,
                        "task.update_fields",
                        &update_hash,
                        "null",
                        0,
                    )?;
                    Ok(Some("tsk_existing".into()))
                }),
            )
            .await
            .expect("settle duplicate update write");
        assert_attachment_conflict(&update_result, "Duplicate attachment name: photo.PNG");
        drop(write);

        // Final write also rejects incoming case duplicates on a brand-new task create.
        let create_scope =
            RequestScope::of(&owner(), "synthetic-dup-create").expect("valid create scope");
        let create_key = create_scope.clone();
        let create_body = "f".repeat(64);
        let create_hash = create_body.clone();
        let files = storage
            .publish_ordinary_attachments(
                owner(),
                [
                    Ok(("Photo.png".into(), b"create first".as_slice())),
                    Ok(("photo.PNG".into(), b"create second".as_slice())),
                ],
                &exclusion,
            )
            .expect("publish duplicate create batch");
        let mut create_write = storage.retained_write(owner(), store::Lane::Entities, None);
        let create_result = create_write
            .attempt_attached(
                files,
                Box::new(move |unit| {
                    unit.create(attached_task("tsk_new_dup", &["Photo.png", "photo.PNG"]))?;
                    unit.store_request_key(&create_key, "task.create", &create_hash, "null", 0)?;
                    Ok(Some("tsk_new_dup".into()))
                }),
            )
            .await
            .expect("settle duplicate create write");
        assert_attachment_conflict(&create_result, "Duplicate attachment name: photo.PNG");
        drop(create_write);

        let snapshot = storage
            .read(owner())
            .await
            .expect("snapshot after duplicate rollbacks");
        let after_task = snapshot
            .get(EntityKind::Task, "tsk_existing")
            .await
            .expect("load tsk_existing after rollback")
            .expect("tsk_existing survived");
        assert_eq!(after_task.entity, before_task.entity);
        assert_eq!(after_task.revision, before_task.revision);
        assert!(
            snapshot
                .get(EntityKind::Task, "tsk_new_dup")
                .await
                .expect("check rolled-back new task")
                .is_none()
        );
        drop(snapshot);
        assert_eq!(attachment_rows(&data), before_attachments);
        assert_eq!(blob_rows(&data), before_blobs);
        assert_eq!(request_key_count(&data), 0);
        storage
            .transaction(owner(), store::Lane::Entities, move |unit| {
                assert_eq!(
                    unit.check_request_key(&update_scope, "task.update_fields", &update_body, 0)?,
                    KeyCheck::New
                );
                assert_eq!(
                    unit.check_request_key(&create_scope, "task.create", &create_body, 0)?,
                    KeyCheck::New
                );
                Ok(())
            })
            .await
            .expect("verify duplicate request keys rolled back");
        assert_eq!(
            storage
                .read_attachment(owner(), "tsk_existing", "keep.png")
                .await
                .expect("read untouched prior attachment")
                .0,
            AttachmentRead::Found(existing_bytes.to_vec())
        );
        storage.close().await.expect("close invented storage");
    }

    #[tokio::test]
    async fn attachment_name_collisions_are_scoped_to_project_and_task() {
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage =
            SqliteStorage::open(data.clone(), StorageOptions::default()).expect("invented storage");
        let exclusion = DeletionExclusion::default();

        let first_bytes = b"first task photo";
        seed_durable_only_attachment(
            &storage,
            owner(),
            &exclusion,
            "tsk_first",
            "Photo.png",
            first_bytes,
        )
        .await;

        // Same case-folded name on another task in the same project is accepted.
        let other_task_bytes = b"other task photo";
        storage
            .transaction(owner(), store::Lane::Entities, |unit| {
                unit.create(attached_task("tsk_other", &[]))?;
                Ok(())
            })
            .await
            .expect("seed tsk_other");
        let mut preflight = storage.retained_write(owner(), store::Lane::Entities, None);
        let check = preflight
            .check_attachment_names(
                vec!["photo.PNG".into()],
                Box::new(|_| Ok(Some("tsk_other".into()))),
            )
            .await
            .expect("settle cross-task preflight");
        assert_eq!(check.outcome, WriteOutcome::Committed);
        check.result.expect("other task preflight succeeds");
        drop(preflight);

        let files = storage
            .publish_ordinary_attachments(
                owner(),
                [Ok(("photo.PNG".into(), other_task_bytes.as_slice()))],
                &exclusion,
            )
            .expect("publish other task attachment");
        let mut write = storage.retained_write(owner(), store::Lane::Entities, None);
        let applied = write
            .attempt_attached(
                files,
                Box::new(|unit| {
                    let row = unit
                        .get(EntityKind::Task, "tsk_other")?
                        .expect("tsk_other exists");
                    unit.update(attached_task("tsk_other", &["photo.PNG"]), row.revision)?;
                    Ok(Some("tsk_other".into()))
                }),
            )
            .await
            .expect("settle other task write");
        assert_eq!(applied.outcome, WriteOutcome::Committed);
        applied.result.expect("other task write commits");
        drop(write);

        // Same task id in another project is also isolated and accepted.
        let other_project = owner_for("other-synthetic");
        let other_project_bytes = b"other project photo";
        storage
            .transaction(other_project.clone(), store::Lane::Entities, |unit| {
                unit.create(attached_task("tsk_first", &[]))?;
                Ok(())
            })
            .await
            .expect("seed other project task");
        let mut preflight =
            storage.retained_write(other_project.clone(), store::Lane::Entities, None);
        let check = preflight
            .check_attachment_names(
                vec!["photo.PNG".into()],
                Box::new(|_| Ok(Some("tsk_first".into()))),
            )
            .await
            .expect("settle cross-project preflight");
        assert_eq!(check.outcome, WriteOutcome::Committed);
        check.result.expect("other project preflight succeeds");
        drop(preflight);

        let files = storage
            .publish_ordinary_attachments(
                other_project.clone(),
                [Ok(("photo.PNG".into(), other_project_bytes.as_slice()))],
                &exclusion,
            )
            .expect("publish other project attachment");
        let mut write = storage.retained_write(other_project.clone(), store::Lane::Entities, None);
        let applied = write
            .attempt_attached(
                files,
                Box::new(|unit| {
                    let row = unit
                        .get(EntityKind::Task, "tsk_first")?
                        .expect("other project tsk_first exists");
                    unit.update(attached_task("tsk_first", &["photo.PNG"]), row.revision)?;
                    Ok(Some("tsk_first".into()))
                }),
            )
            .await
            .expect("settle other project write");
        assert_eq!(applied.outcome, WriteOutcome::Committed);
        applied.result.expect("other project write commits");
        drop(write);

        assert_eq!(
            storage
                .read_attachment(owner(), "tsk_first", "Photo.png")
                .await
                .expect("read original task attachment")
                .0,
            AttachmentRead::Found(first_bytes.to_vec())
        );
        assert_eq!(
            storage
                .read_attachment(owner(), "tsk_other", "photo.PNG")
                .await
                .expect("read other task attachment")
                .0,
            AttachmentRead::Found(other_task_bytes.to_vec())
        );
        assert_eq!(
            storage
                .read_attachment(other_project, "tsk_first", "photo.PNG")
                .await
                .expect("read other project attachment")
                .0,
            AttachmentRead::Found(other_project_bytes.to_vec())
        );
        storage.close().await.expect("close invented storage");
    }

    #[tokio::test]
    async fn stored_request_key_replay_precedes_attachment_name_conflicts() {
        use orch_core::store::request_keys::{KeyCheck, RequestScope};

        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage =
            SqliteStorage::open(data.clone(), StorageOptions::default()).expect("invented storage");
        let exclusion = DeletionExclusion::default();

        let original = b"durable photo before replay";
        seed_durable_only_attachment(
            &storage,
            owner(),
            &exclusion,
            "tsk_first",
            "Photo.png",
            original,
        )
        .await;

        let scope =
            RequestScope::of(&owner(), "synthetic-attachment-replay").expect("valid replay scope");
        let body = "a".repeat(64);
        let stored_reply = "{\"replayed\":true}";
        {
            let scope = scope.clone();
            let body = body.clone();
            storage
                .transaction(owner(), store::Lane::Entities, move |unit| {
                    unit.store_request_key(
                        &scope,
                        "task.update_fields",
                        &body,
                        stored_reply,
                        1_000,
                    )?;
                    Ok(())
                })
                .await
                .expect("seed stored request key");
        }
        let before_task = storage
            .read(owner())
            .await
            .expect("snapshot before replay")
            .get(EntityKind::Task, "tsk_first")
            .await
            .expect("load tsk_first")
            .expect("tsk_first exists");
        let before_attachments = attachment_rows(&data);
        let before_blobs = blob_rows(&data);

        // Preflight sees stored key replay and returns Ok(None) before collision check.
        let (tx, rx) = oneshot::channel();
        let replay_scope = scope.clone();
        let replay_body = body.clone();
        let mut preflight = storage.retained_write(owner(), store::Lane::Entities, None);
        let preflight_result = preflight
            .check_attachment_names(
                vec!["photo.PNG".into(), "PHOTO.png".into()],
                Box::new(move |unit| {
                    let check = unit.check_request_key(
                        &replay_scope,
                        "task.update_fields",
                        &replay_body,
                        1_000,
                    )?;
                    tx.send(check).expect("send preflight key check");
                    Ok(None)
                }),
            )
            .await
            .expect("settle replayed preflight");
        assert_eq!(preflight_result.outcome, WriteOutcome::Committed);
        preflight_result
            .result
            .expect("replayed preflight succeeds without conflict");
        assert_eq!(
            rx.await.expect("receive preflight key check"),
            KeyCheck::Replay(stored_reply.into())
        );
        drop(preflight);

        // Final write sees stored key replay and returns Ok(None) before collision
        // check or blob registration.
        let (tx, rx) = oneshot::channel();
        let replay_scope = scope.clone();
        let replay_body = body.clone();
        let files = storage
            .publish_ordinary_attachments(
                owner(),
                [
                    Ok(("photo.PNG".into(), b"replayed bytes 1".as_slice())),
                    Ok(("PHOTO.png".into(), b"replayed bytes 2".as_slice())),
                ],
                &exclusion,
            )
            .expect("publish replay batch");
        let mut write = storage.retained_write(owner(), store::Lane::Entities, None);
        let final_result = write
            .attempt_attached(
                files,
                Box::new(move |unit| {
                    let check = unit.check_request_key(
                        &replay_scope,
                        "task.update_fields",
                        &replay_body,
                        1_000,
                    )?;
                    tx.send(check).expect("send final key check");
                    Ok(None)
                }),
            )
            .await
            .expect("settle replayed final write");
        assert_eq!(final_result.outcome, WriteOutcome::Committed);
        final_result
            .result
            .expect("replayed final write succeeds without conflict");
        assert_eq!(
            rx.await.expect("receive final key check"),
            KeyCheck::Replay(stored_reply.into())
        );
        drop(write);

        let after_task = storage
            .read(owner())
            .await
            .expect("snapshot after replay")
            .get(EntityKind::Task, "tsk_first")
            .await
            .expect("load tsk_first after replay")
            .expect("tsk_first exists");
        assert_eq!(after_task.entity, before_task.entity);
        assert_eq!(after_task.revision, before_task.revision);
        assert_eq!(attachment_rows(&data), before_attachments);
        assert_eq!(blob_rows(&data), before_blobs);
        assert_eq!(request_key_count(&data), 1);
        assert_eq!(
            storage
                .read_attachment(owner(), "tsk_first", "Photo.png")
                .await
                .expect("read preserved original attachment")
                .0,
            AttachmentRead::Found(original.to_vec())
        );
        storage.close().await.expect("close invented storage");
    }

    #[tokio::test]
    async fn non_ascii_case_pairs_collide_in_preflight_and_final_write_and_accept_on_other_task() {
        use orch_core::store::request_keys::{KeyCheck, RequestScope};

        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage =
            SqliteStorage::open(data.clone(), StorageOptions::default()).expect("invented storage");
        let exclusion = DeletionExclusion::default();

        let original = b"capital umlaut durable attachment";
        seed_durable_only_attachment(
            &storage,
            owner(),
            &exclusion,
            "tsk_umlaut",
            "Äpfel.png",
            original,
        )
        .await;

        let before_task = storage
            .read(owner())
            .await
            .expect("snapshot before non-ASCII conflict")
            .get(EntityKind::Task, "tsk_umlaut")
            .await
            .expect("load tsk_umlaut")
            .expect("tsk_umlaut exists");
        let before_attachments = attachment_rows(&data);
        let before_blobs = blob_rows(&data);

        // Preflight rejects non-ASCII Unicode case collision (not ASCII NOCASE).
        let mut preflight = storage.retained_write(owner(), store::Lane::Entities, None);
        let preflight_result = preflight
            .check_attachment_names(
                vec!["äpfel.png".into()],
                Box::new(|_| Ok(Some("tsk_umlaut".into()))),
            )
            .await
            .expect("settle non-ASCII preflight conflict");
        assert_attachment_conflict(&preflight_result, "Attachment already exists: äpfel.png");
        drop(preflight);

        // Final write rejects non-ASCII Unicode case collision and rolls back.
        let scope =
            RequestScope::of(&owner(), "synthetic-non-ascii-conflict").expect("valid key scope");
        let key = scope.clone();
        let body = "9".repeat(64);
        let hash = body.clone();
        let files = storage
            .publish_ordinary_attachments(
                owner(),
                [
                    Ok(("before.bin".into(), b"before umlaut collision".as_slice())),
                    Ok(("äpfel.png".into(), b"lowercase umlaut collision".as_slice())),
                ],
                &exclusion,
            )
            .expect("publish non-ASCII colliding batch");
        let mut write = storage.retained_write(owner(), store::Lane::Entities, None);
        let final_result = write
            .attempt_attached(
                files,
                Box::new(move |unit| {
                    let row = unit
                        .get(EntityKind::Task, "tsk_umlaut")?
                        .expect("tsk_umlaut exists");
                    unit.update(
                        attached_task("tsk_umlaut", &["before.bin", "äpfel.png"]),
                        row.revision,
                    )?;
                    unit.store_request_key(&key, "task.update_fields", &hash, "null", 0)?;
                    Ok(Some("tsk_umlaut".into()))
                }),
            )
            .await
            .expect("settle non-ASCII final conflict");
        assert_attachment_conflict(&final_result, "Attachment already exists: äpfel.png");
        drop(write);

        // Incoming non-ASCII case duplicate is rejected on both callers.
        let mut dup_preflight = storage.retained_write(owner(), store::Lane::Entities, None);
        let dup_pre = dup_preflight
            .check_attachment_names(
                vec!["Übung.png".into(), "übung.png".into()],
                Box::new(|_| Ok(Some("tsk_umlaut".into()))),
            )
            .await
            .expect("settle incoming non-ASCII preflight duplicate");
        assert_attachment_conflict(&dup_pre, "Duplicate attachment name: übung.png");
        drop(dup_preflight);

        let dup_files = storage
            .publish_ordinary_attachments(
                owner(),
                [
                    Ok(("Übung.png".into(), b"upper u".as_slice())),
                    Ok(("übung.png".into(), b"lower u".as_slice())),
                ],
                &exclusion,
            )
            .expect("publish incoming non-ASCII duplicate batch");
        let mut dup_write = storage.retained_write(owner(), store::Lane::Entities, None);
        let dup_final = dup_write
            .attempt_attached(
                dup_files,
                Box::new(|unit| {
                    let row = unit
                        .get(EntityKind::Task, "tsk_umlaut")?
                        .expect("tsk_umlaut exists");
                    unit.update(
                        attached_task("tsk_umlaut", &["Übung.png", "übung.png"]),
                        row.revision,
                    )?;
                    Ok(Some("tsk_umlaut".into()))
                }),
            )
            .await
            .expect("settle incoming non-ASCII final duplicate");
        assert_attachment_conflict(&dup_final, "Duplicate attachment name: übung.png");
        drop(dup_write);

        let after_task = storage
            .read(owner())
            .await
            .expect("snapshot after non-ASCII rollbacks")
            .get(EntityKind::Task, "tsk_umlaut")
            .await
            .expect("load tsk_umlaut after rollback")
            .expect("tsk_umlaut survived");
        assert_eq!(after_task.entity, before_task.entity);
        assert_eq!(after_task.revision, before_task.revision);
        assert_eq!(attachment_rows(&data), before_attachments);
        assert_eq!(blob_rows(&data), before_blobs);
        assert_eq!(request_key_count(&data), 0);
        storage
            .transaction(owner(), store::Lane::Entities, move |unit| {
                assert_eq!(
                    unit.check_request_key(&scope, "task.update_fields", &body, 0)?,
                    KeyCheck::New
                );
                Ok(())
            })
            .await
            .expect("verify non-ASCII rolled-back key is absent");

        // Same lowercase umlaut name on another task is accepted.
        let other_bytes = b"other task umlaut attachment";
        storage
            .transaction(owner(), store::Lane::Entities, |unit| {
                unit.create(attached_task("tsk_other_umlaut", &[]))?;
                Ok(())
            })
            .await
            .expect("seed tsk_other_umlaut");
        let mut other_preflight = storage.retained_write(owner(), store::Lane::Entities, None);
        let other_pre = other_preflight
            .check_attachment_names(
                vec!["äpfel.png".into()],
                Box::new(|_| Ok(Some("tsk_other_umlaut".into()))),
            )
            .await
            .expect("settle other task non-ASCII preflight");
        assert_eq!(other_pre.outcome, WriteOutcome::Committed);
        other_pre
            .result
            .expect("other task non-ASCII preflight succeeds");
        drop(other_preflight);

        let other_files = storage
            .publish_ordinary_attachments(
                owner(),
                [Ok(("äpfel.png".into(), other_bytes.as_slice()))],
                &exclusion,
            )
            .expect("publish other task non-ASCII attachment");
        let mut other_write = storage.retained_write(owner(), store::Lane::Entities, None);
        let other_final = other_write
            .attempt_attached(
                other_files,
                Box::new(|unit| {
                    let row = unit
                        .get(EntityKind::Task, "tsk_other_umlaut")?
                        .expect("tsk_other_umlaut exists");
                    unit.update(
                        attached_task("tsk_other_umlaut", &["äpfel.png"]),
                        row.revision,
                    )?;
                    Ok(Some("tsk_other_umlaut".into()))
                }),
            )
            .await
            .expect("settle other task non-ASCII write");
        assert_eq!(other_final.outcome, WriteOutcome::Committed);
        other_final
            .result
            .expect("other task non-ASCII write commits");
        drop(other_write);

        assert_eq!(
            storage
                .read_attachment(owner(), "tsk_umlaut", "Äpfel.png")
                .await
                .expect("read preserved capital umlaut attachment")
                .0,
            AttachmentRead::Found(original.to_vec())
        );
        assert_eq!(
            storage
                .read_attachment(owner(), "tsk_other_umlaut", "äpfel.png")
                .await
                .expect("read other task lowercase umlaut attachment")
                .0,
            AttachmentRead::Found(other_bytes.to_vec())
        );
        storage.close().await.expect("close invented storage");
    }

    #[tokio::test]
    async fn attached_write_expiry_and_interruption_leave_only_unregistered_bytes() {
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage =
            SqliteStorage::open(data.clone(), StorageOptions::default()).expect("invented storage");
        let exclusion = DeletionExclusion::default();
        let expired = b"invented attachment of expired request";
        let interrupted = b"invented attachment of abandoned request";
        let files = storage
            .publish_attachments(
                owner(),
                vec![("expired.png".into(), expired.to_vec())],
                &exclusion,
            )
            .expect("publish before admission");
        let deadline = Instant::now() - Duration::from_secs(1);
        let mut write = storage.retained_write(owner(), store::Lane::Entities, Some(deadline));
        let result = write
            .attempt_attached(
                files,
                Box::new(|_| panic!("expired request entered writer")),
            )
            .await
            .expect("read pre-entry refusal");
        assert_eq!(result.outcome, WriteOutcome::NotStarted);
        assert!(result.result.is_err());
        drop(write);

        let files = storage
            .publish_attachments(
                owner(),
                vec![("lost.png".into(), interrupted.to_vec())],
                &exclusion,
            )
            .expect("publish before interruption");
        drop(files);
        storage.close().await.expect("close interrupted publisher");
        drop(storage);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
            .expect("open after interruption");
        for bytes in [expired.as_slice(), interrupted.as_slice()] {
            assert_eq!(
                storage
                    .owner
                    .shared
                    .disk
                    .get(&BlobHash::of(bytes))
                    .expect("orphan stays"),
                bytes
            );
        }
        let connection =
            crate::sqlite::open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
                .expect("read-only row inventory");
        for sql in [
            "SELECT COUNT(*) FROM blobs",
            "SELECT COUNT(*) FROM task_attachments",
            "SELECT COUNT(*) FROM tasks",
            "SELECT COUNT(*) FROM request_keys",
        ] {
            let count: i64 = connection
                .query_row(sql, [], |row| row.get(0))
                .expect("count affected rows");
            assert_eq!(count, 0, "{sql}");
        }
        drop(connection);
        storage.close().await.expect("close reopened storage");
    }

    fn team(id: &str) -> Entity {
        Entity::Team(Box::new(serde_json::from_value(serde_json::json!({
            "id": id, "name": id, "status": "active", "members": [],
            "task_pool": [], "lead_agent_id": "a", "created_at": "opaque", "updated_at": "opaque",
            "config": {"auto_claim": false}
        })).unwrap()))
    }
    fn sql(code: i32) -> SqliteError {
        SqliteError::Sql(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(code),
            None,
        ))
    }
    async fn incomplete_unknown_receipt(
        write: &mut RetainedWrite,
        calls: Arc<AtomicUsize>,
        caught: bool,
    ) -> WriteAttempt {
        let state = write.storage.owner.shared.state.clone();
        let receipt = write
            .storage
            .owner
            .writer
            .submit_episode(
                super::super::super::Lane::Events,
                write.episode.clone(),
                move |tx| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    // Real rollback, deliberately absent hook evidence. The IOERR
                    // is synthetic; this is not evidence of a disk failure.
                    tx.execute_batch("ROLLBACK")?;
                    let error = sql(rusqlite::ffi::SQLITE_IOERR);
                    if caught {
                        state.observe(FailureSource::Writer, &error);
                        state.abort_transaction();
                        Ok(())
                    } else {
                        Err(error)
                    }
                },
                || {},
            )
            .unwrap();
        write.may_submit = false;
        write.pending = Some(tokio::task::spawn_blocking(move || receipt.wait()));
        write.receive().await.unwrap()
    }

    /// A writer whose clock stays at its base, with one Entities attempt whose
    /// admission expires between BEGIN and the callback.
    async fn expired_after_begin(
        options: StorageOptions,
    ) -> (WriteAttempt, bool, SqliteStorage, tempfile::TempDir) {
        let (root, data) = crate::sqlite::test_data();
        let (storage, control) =
            crate::sqlite::test_support::open(Arc::new(data), options).unwrap();
        control.expire_next_after_begin();
        let mut write = storage.retained_write(owner(), store::Lane::Entities, None);
        let (answer, receipt) = SqliteStorage::observe_not_started(
            write.attempt(Box::new(|_| panic!("expired request entered its callback"))),
        )
        .await;
        assert!(!control.expiry_pending());
        drop(write);
        (answer.unwrap(), receipt, storage, root)
    }

    #[tokio::test]
    async fn only_a_clean_rollback_proves_a_post_begin_refusal() {
        let (answer, receipt, storage, _root) =
            expired_after_begin(StorageOptions::default()).await;
        assert_eq!(answer.outcome, WriteOutcome::RolledBack);
        assert!(!answer.retryable());
        assert!(receipt);
        storage.close().await.unwrap();

        let (answer, receipt, _latched, _root) = expired_after_begin(StorageOptions {
            writer_setup: Some(Box::new(|conn| {
                use rusqlite::hooks::{
                    AuthAction, AuthContext, Authorization, TransactionOperation,
                };
                conn.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
                    AuthAction::Transaction {
                        operation: TransactionOperation::Rollback,
                    } => Authorization::Deny,
                    _ => Authorization::Allow,
                }))
                .unwrap();
            })),
            ..Default::default()
        })
        .await;
        assert_eq!(answer.outcome, WriteOutcome::Unknown);
        assert!(answer.result.is_err());
        assert!(!receipt, "an unproven rollback and a failed writer");
    }

    #[tokio::test]
    async fn an_overload_answered_from_inside_the_callback_carries_no_receipt() {
        let (_root, data) = crate::sqlite::test_data();
        let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
        let mut write = storage.retained_write(owner(), store::Lane::Entities, None);
        // Only an internal caller can answer the typed variant: a port callback
        // can answer no more than its text.
        let receipt = storage
            .owner
            .writer
            .submit_episode(
                super::super::super::Lane::Entities,
                write.episode.clone(),
                |_| Err::<(), _>(SqliteError::Overloaded),
                || {},
            )
            .unwrap();
        write.may_submit = false;
        write.pending = Some(tokio::task::spawn_blocking(move || receipt.wait()));
        let (answer, receipt) = SqliteStorage::observe_not_started(write.receive()).await;
        let answer = answer.unwrap();
        assert_eq!(answer.outcome, WriteOutcome::RolledBack);
        assert!(
            answer
                .result
                .unwrap_err()
                .to_string()
                .contains("overloaded")
        );
        assert!(!receipt);
        drop(write);
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn the_first_destination_write_is_noted_by_a_migration_or_a_changed_row_not_by_opening() {
        use crate::import::memory::Budget;
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let fresh = SqliteMemory::new(Budget::new(Default::default())).unwrap();
        assert!(!fresh.destination_written());
        let storage =
            SqliteStorage::open_with_memory(data.clone(), StorageOptions::default(), fresh.clone())
                .unwrap();
        assert!(fresh.destination_written(), "the migration creates tables");
        storage.close().await.unwrap();
        drop(storage);
        // The schema is current now: opening writes no table or row.
        let reopened = SqliteMemory::new(Budget::new(Default::default())).unwrap();
        let storage = SqliteStorage::open_with_memory(
            data.clone(),
            StorageOptions::default(),
            reopened.clone(),
        )
        .unwrap();
        assert!(!reopened.destination_written());
        let mut check = storage.retained_write(owner(), store::Lane::Entities, None);
        check.attempt(Box::new(|_| Ok(()))).await.unwrap();
        assert!(
            !reopened.destination_written(),
            "a unit that changes no row"
        );
        // A row changed in a unit that then fails still counts: it may have committed.
        let mut write = storage.retained_write(owner(), store::Lane::Entities, None);
        let attempt = write
            .attempt(Box::new(|unit| {
                unit.create(team("noted"))?;
                Err(backend("synthetic"))
            }))
            .await
            .unwrap();
        assert!(attempt.result.is_err());
        assert!(reopened.destination_written());
        storage.close().await.unwrap();
    }

    #[test]
    fn a_refused_migration_working_set_is_not_a_destination_write_and_creates_no_table() {
        use crate::import::memory::{Budget, Mechanism};
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let budget = Budget::new(Default::default());
        let memory = SqliteMemory::new(budget.clone()).unwrap();
        let workers = SqliteStorage::reserve_workers(&StorageOptions::default(), &memory).unwrap();
        // Room for the writer's connection handle and one byte more: the migration
        // refuses its own working set (at least 160 KiB) before any SQL runs.
        let room = std::mem::size_of::<crate::sqlite::ConnectionHandle<'_>>() as u64 + 1;
        let rest = budget.remaining().unwrap() - room;
        let _held = budget.reserve(Mechanism::Fixed, rest).unwrap();
        let error = SqliteStorage::open_with_workers(
            data.clone(),
            StorageOptions::default(),
            memory.clone(),
            workers,
        )
        .err()
        .expect("the migration working set is refused");
        match error {
            SqliteError::Memory(failure) => {
                assert!(matches!(failure.mechanism, Mechanism::Orch), "{failure:?}");
            }
            other => panic!("expected a memory refusal, got {other:?}"),
        }
        assert!(!memory.destination_written());
        let conn = rusqlite::Connection::open(data.database_path()).unwrap();
        let tables: i64 = conn
            .query_row("SELECT count(*) FROM sqlite_master", [], |r| r.get(0))
            .unwrap();
        assert_eq!(tables, 0, "no table was created");
    }

    #[tokio::test]
    async fn the_worker_envelope_is_admitted_once_from_its_own_ledger_and_moves_into_storage() {
        use crate::import::memory::Budget;
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let budget = Budget::new(Default::default());
        let memory = SqliteMemory::new(budget.clone()).unwrap();
        let options = StorageOptions::default;
        let before = budget.remaining().unwrap();
        let workers = SqliteStorage::reserve_workers(&options(), &memory).unwrap();
        let envelope = workers.bytes();
        assert_eq!(
            envelope,
            (options().read_connections as u64 + 2) * (STORAGE_THREAD_STACK_BYTES as u64 + 65536)
        );
        assert_eq!(before - budget.remaining().unwrap(), envelope);
        // A guard from another ledger, or one that is not the envelope, is refused
        // before a thread, a connection or the database file exists.
        let other = SqliteMemory::new(Budget::new(Default::default())).unwrap();
        let foreign = SqliteStorage::reserve_workers(&options(), &other).unwrap();
        let wrong = budget
            .reserve(crate::import::memory::Mechanism::Fixed, 1)
            .unwrap();
        for held in [foreign, wrong] {
            assert!(matches!(
                SqliteStorage::open_with_workers(data.clone(), options(), memory.clone(), held),
                Err(SqliteError::InvalidCapacity)
            ));
        }
        assert!(!data.database_path().exists());
        // Opening with the admitted guard takes no second envelope, and the guard
        // lives until the storage has stopped.
        let admitted = budget.remaining().unwrap();
        let storage =
            SqliteStorage::open_with_workers(data.clone(), options(), memory.clone(), workers)
                .unwrap();
        assert!(admitted - budget.remaining().unwrap() < envelope);
        storage.close().await.unwrap();
        drop(storage);
        assert_eq!(budget.remaining().unwrap(), admitted + envelope);
        // A budget that cannot hold the envelope refuses the reservation itself.
        let tight = Budget::new((memory_floor() + 1).to_string().parse().unwrap());
        let small = SqliteMemory::new(tight.clone()).unwrap();
        assert!(matches!(
            SqliteStorage::reserve_workers(&options(), &small),
            Err(SqliteError::Memory(_))
        ));
    }
    /// The least a ledger holds for one context: its fixed record, log allowance and heap.
    fn memory_floor() -> u64 {
        use crate::import::memory::Budget;
        let budget = Budget::new(Default::default());
        let before = budget.remaining().unwrap();
        let _memory = SqliteMemory::new(budget.clone()).unwrap();
        before - budget.remaining().unwrap()
    }

    #[tokio::test]
    async fn refused_commit_does_not_mark_the_next_callback_only_failure_as_committed() {
        let (_root, data) = crate::sqlite::test_data();
        let mut first = true;
        let storage = SqliteStorage::open(
            Arc::new(data),
            StorageOptions {
                // Hide rollback evidence to exercise the defensive Unknown path.
                // ROLLBACK below is real SQLite; FULL and IOERR are injected.
                writer_setup: Some(Box::new(|connection| {
                    connection.rollback_hook(None::<fn()>).unwrap();
                })),
                writer_commit_probe: Some(Box::new(move |_| {
                    if first {
                        first = false;
                        // Executor reached COMMIT, but this probe refuses it
                        // while the transaction remains open for real rollback.
                        return Some(Err(rusqlite::Error::SqliteFailure(
                            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_FULL),
                            None,
                        )));
                    }
                    None
                })),
                ..Default::default()
            },
        )
        .unwrap();
        let mut write = storage.retained_write(owner(), store::Lane::Events, None);
        let first = write.attempt(Box::new(|_| Ok(()))).await.unwrap();
        assert_eq!(first.outcome, WriteOutcome::RolledBack);
        assert_eq!(first.retry_code, Some(RetryCode::Full));
        assert!(first.retryable());
        let calls = Arc::new(AtomicUsize::new(0));
        let second = incomplete_unknown_receipt(&mut write, calls.clone(), false).await;
        assert_eq!(second.outcome, WriteOutcome::Unknown);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(
            !write.reconcile_encoded(Arc::new(Vec::new())).await.unwrap(),
            "the second attempt never reached COMMIT; the first attempt's flag must not leak"
        );
        drop(write);
        storage.close().await.unwrap();
    }

    async fn incomplete_unknown_ioerr_streak(separate_episodes: bool, caught: bool) {
        let (_root, data) = crate::sqlite::test_data();
        let storage = SqliteStorage::open(
            Arc::new(data),
            StorageOptions {
                writer_setup: Some(Box::new(|connection| {
                    connection.rollback_hook(None::<fn()>).unwrap();
                })),
                ..Default::default()
            },
        )
        .unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let mut write = storage.retained_write(owner(), store::Lane::Events, None);
        let first = incomplete_unknown_receipt(&mut write, calls.clone(), caught).await;
        assert_eq!(first.outcome, WriteOutcome::Unknown);
        assert_eq!(first.retry_code, Some(RetryCode::Io));
        assert!(
            first
                .result
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("SQLite storage operation failed")
        );
        assert!(!first.retryable());
        assert_eq!(first.accounting.rows, 0);
        assert!(
            storage.failure_state().failure().is_none(),
            "one IOERR counted once"
        );
        assert!(storage.failure_state().claims_suppressed());
        assert!(write.receive().await.is_err(), "one original receipt");
        assert!(
            write
                .attempt(Box::new(|_| panic!("unknown replayed")))
                .await
                .is_err()
        );
        assert!(!write.reconcile_encoded(Arc::new(Vec::new())).await.unwrap());
        assert_eq!(write.episode.snapshot().0, WriteOutcome::RolledBack);
        assert!(
            write.may_submit,
            "confirmed noncommit permits producer rebuild"
        );
        if separate_episodes {
            drop(write);
            write = storage.retained_write(owner(), store::Lane::Events, None);
        }
        let second = incomplete_unknown_receipt(&mut write, calls.clone(), caught).await;
        assert_eq!(second.outcome, WriteOutcome::Unknown);
        assert_eq!(second.retry_code, Some(RetryCode::Io));
        assert!(!second.retryable());
        assert!(
            second
                .result
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("storage_unavailable")
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "each admitted callback ran once"
        );
        assert_eq!(
            storage.failure_state().failure().unwrap().causes,
            vec![(Role::Operation, FatalCause::ConsecutiveIoErrors)]
        );
        assert!(!write.reconcile_encoded(Arc::new(Vec::new())).await.unwrap());
        assert_eq!(write.episode.snapshot().0, WriteOutcome::RolledBack);
        assert!(!write.may_submit, "a fatal receipt never permits a rebuild");
        assert!(
            write
                .attempt(Box::new(|_| panic!("fatal callback replayed")))
                .await
                .is_err()
        );
        drop(write);
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_known_empty_commit_breaks_the_incomplete_callback_ioerr_streak() {
        let (_root, data) = crate::sqlite::test_data();
        let storage = SqliteStorage::open(
            Arc::new(data),
            StorageOptions {
                writer_setup: Some(Box::new(|connection| {
                    connection.rollback_hook(None::<fn()>).unwrap();
                })),
                ..Default::default()
            },
        )
        .unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        for round in 0..2 {
            let mut write = storage.retained_write(owner(), store::Lane::Events, None);
            let failed = incomplete_unknown_receipt(&mut write, calls.clone(), false).await;
            assert_eq!(failed.outcome, WriteOutcome::Unknown);
            assert_eq!(failed.retry_code, Some(RetryCode::Io));
            assert!(storage.failure_state().failure().is_none(), "round {round}");
            assert!(!write.reconcile_encoded(Arc::new(Vec::new())).await.unwrap());
            drop(write);
            let mut empty = storage.retained_write(owner(), store::Lane::Events, None);
            let committed = empty.attempt(Box::new(|_| Ok(()))).await.unwrap();
            assert!(committed.result.is_ok());
            assert_eq!(committed.outcome, WriteOutcome::Committed);
            assert_eq!(committed.accounting.rows, 0);
        }
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn incomplete_unknown_ioerr_counts_once_and_the_next_attempt_latches() {
        for caught in [false, true] {
            incomplete_unknown_ioerr_streak(false, caught).await;
        }
    }

    #[tokio::test]
    async fn incomplete_unknown_ioerr_streak_survives_episode_turnover() {
        for caught in [false, true] {
            incomplete_unknown_ioerr_streak(true, caught).await;
        }
    }

    #[tokio::test]
    async fn native_observation_survives_port_conversion_and_spans_reconstructed_callbacks() {
        let (_root, data) = crate::sqlite::test_data();
        let storage = SqliteStorage::open(
            Arc::new(data),
            StorageOptions {
                write_observation_probe: Some(Arc::new(|| Some(sql(10)))),
                ..Default::default()
            },
        )
        .unwrap();
        let mut write = storage.retained_write(owner(), store::Lane::Events, None);
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let first = write
            .attempt(Box::new(move |unit| {
                count.fetch_add(1, Ordering::SeqCst);
                unit.create(team("partial")).map(|_| ())
            }))
            .await
            .unwrap();
        assert_eq!(first.outcome, WriteOutcome::RolledBack);
        assert_eq!(first.retry_code, Some(RetryCode::Io));
        assert!(first.retryable());
        assert!(storage.failure_state().claims_suppressed());
        let snapshot = storage.read(owner()).await.unwrap();
        assert!(
            snapshot
                .get(EntityKind::Team, "partial")
                .await
                .unwrap()
                .is_none()
        );
        drop(snapshot);
        let count = calls.clone();
        let second = write
            .attempt(Box::new(move |unit| {
                count.fetch_add(1, Ordering::SeqCst);
                unit.create(team("partial")).map(|_| ())
            }))
            .await
            .unwrap();
        assert!(!second.retryable());
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "each newly built FnOnce runs exactly once"
        );
        assert_eq!(
            storage.failure_state().failure().unwrap().causes,
            vec![(Role::Operation, FatalCause::ConsecutiveIoErrors)]
        );
        drop(write);
        storage.close().await.unwrap();
    }
    #[tokio::test]
    async fn unknown_real_commit_requires_same_caller_snapshot_reconciliation() {
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let mut once = true;
        let exclusion = DeletionExclusion::default();
        let storage = SqliteStorage::open(
            data.clone(),
            StorageOptions {
                writer_commit_probe: Some(Box::new(move |tx| {
                    if !once {
                        return None;
                    }
                    once = false;
                    tx.execute_batch("COMMIT")
                        .expect("commit before losing the receipt");
                    Some(Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(10),
                        None,
                    )))
                })),
                ..Default::default()
            },
        )
        .expect("invented storage");
        let files = storage
            .publish_ordinary_attachments(
                owner(),
                [Ok(("sample.bin".into(), b"durable bytes".as_slice()))],
                &exclusion,
            )
            .expect("durable unnamed object");
        let mut write = storage.retained_write(owner(), store::Lane::Entities, None);
        let first = write
            .attempt_attached(
                files,
                Box::new(|unit| {
                    unit.create(attached_task("tsk_durable", &["sample.bin"]))?;
                    Ok(Some("tsk_durable".into()))
                }),
            )
            .await
            .expect("receive unknown outcome");
        assert_eq!(first.outcome, WriteOutcome::Unknown);
        assert!(!first.retryable());
        assert!(exclusion.unless_held(|| ()).is_none());
        assert!(object_lock_is_held(&data));
        assert!(
            write
                .attempt(Box::new(|_| panic!("unknown may not replay")))
                .await
                .is_err()
        );
        let (entered, checking) = oneshot::channel();
        let mut abandoned = Box::pin(write.reconcile(|snapshot| async move {
            assert_eq!(snapshot.caller(), &owner());
            entered.send(()).expect("reconciliation snapshot opened");
            std::future::pending::<store::Result<bool>>().await
        }));
        tokio::select! {
            result = &mut abandoned => panic!("reconciliation settled early: {result:?}"),
            started = tokio::time::timeout(Duration::from_secs(5), checking) => {
                started.expect("reconciliation starts").expect("snapshot opened");
            }
        }
        drop(abandoned);
        assert!(exclusion.unless_held(|| ()).is_none());
        assert!(object_lock_is_held(&data));
        assert!(
            write
                .reconcile(|snapshot| async move {
                    assert_eq!(snapshot.caller(), &owner());
                    Ok(snapshot
                        .get(EntityKind::Task, "tsk_durable")
                        .await?
                        .is_some())
                })
                .await
                .expect("reconcile through the original caller snapshot")
        );
        assert_eq!(exclusion.unless_held(|| ()), Some(()));
        // The reconciliation snapshot independently holds the same directory
        // lock until its reader stops. Wait for that reader to release it too.
        tokio::time::timeout(Duration::from_secs(5), async {
            while object_lock_is_held(&data) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("reconciliation releases the directory object lock");
        assert_eq!(
            storage
                .read_attachment(owner(), "tsk_durable", "sample.bin")
                .await
                .expect("read the committed attachment")
                .0,
            AttachmentRead::Found(b"durable bytes".to_vec())
        );
        assert!(!storage.failure_state().claims_suppressed());
        assert!(
            write
                .attempt(Box::new(|_| panic!("known commit may not replay")))
                .await
                .is_err()
        );
        drop(write);
        storage.close().await.expect("close invented storage");
    }
    #[tokio::test]
    async fn cancelled_await_recovers_one_receipt_without_replaying_the_callback() {
        let (_root, data) = crate::sqlite::test_data();
        let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
        let mut write = storage.retained_write(owner(), store::Lane::Events, None);
        let (entered, running) = oneshot::channel();
        let (release, blocked) = mpsc::sync_channel(1);
        let mut attempt = Box::pin(write.attempt(Box::new(move |unit| {
            let _ = entered.send(());
            blocked.recv().unwrap();
            unit.create(team("once")).map(|_| ())
        })));
        assert!(futures::poll!(&mut attempt).is_pending());
        running.await.unwrap();
        drop(attempt);
        assert!(
            write
                .attempt(Box::new(|_| panic!("pending may not replay")))
                .await
                .is_err()
        );
        release.send(()).unwrap();
        let answer = write.receive().await.unwrap();
        assert!(answer.result.is_ok());
        assert_eq!(answer.outcome, WriteOutcome::Committed);
        assert!(write.receive().await.is_err());
        assert!(
            storage
                .read(owner())
                .await
                .unwrap()
                .get(EntityKind::Team, "once")
                .await
                .unwrap()
                .is_some()
        );
        drop(write);
        storage.close().await.unwrap();
    }
    #[tokio::test]
    async fn no_new_deadline_or_callback_after_one_terminal_withdrawal() {
        let (_root, data) = crate::sqlite::test_data();
        let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
        let mut write = storage.retained_write(owner(), store::Lane::Events, Some(Instant::now()));
        let first = write
            .attempt(Box::new(|_| panic!("expired callback")))
            .await
            .unwrap();
        assert!(
            first
                .result
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("overloaded")
        );
        assert!(!first.retryable());
        assert!(
            write
                .attempt(Box::new(|_| panic!("withdrawn callback")))
                .await
                .is_err()
        );
        drop(write);
        storage
            .transaction(owner(), store::Lane::Claims, |_| Ok(()))
            .await
            .unwrap();
        storage.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn maintenance_first_withdraws_both_waiting_clients_before_unlock() {
        retained_deadlines_under_lock(false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn client_first_waits_for_its_begin_then_maintenance_cannot_delay_the_next_client() {
        retained_deadlines_under_lock(true).await;
    }

    async fn retained_deadlines_under_lock(client_first: bool) {
        use std::sync::mpsc;
        use std::task::Poll;
        use tokio::time::{Instant as TestInstant, advance, timeout, timeout_at};

        let (_root, data) = crate::sqlite::test_data();
        let path = data.database_path();
        let now = Arc::new(Mutex::new(TestInstant::now().into_std()));
        let clock = now.clone();
        let (retrying, retry) = mpsc::channel();
        let storage = SqliteStorage::open(
            Arc::new(data),
            StorageOptions {
                writer_setup: Some(Box::new(|connection| {
                    connection
                        .busy_timeout(Duration::ZERO)
                        .expect("surface BUSY to the writer");
                })),
                writer_clock_wait: Some((
                    Arc::new(move || *clock.lock().expect("read writer clock")),
                    Arc::new(move |_| {
                        let (release, wait) = mpsc::channel();
                        retrying.send(release).expect("announce BEGIN retry");
                        wait.recv_timeout(Duration::from_secs(5))
                            .expect("test releases the retry");
                    }),
                )),
                ..Default::default()
            },
        )
        .expect("open invented storage");
        let holder = rusqlite::Connection::open(path).expect("open an external lock holder");
        holder
            .execute_batch("BEGIN IMMEDIATE")
            .expect("hold the writer lock");
        let rows = || {
            holder
                .query_row("SELECT count(*) FROM teams", [], |row| row.get::<_, i64>(0))
                .expect("count physical team rows")
        };
        let retry_turn = || {
            retry
                .recv_timeout(Duration::from_secs(5))
                .expect("writer reached BUSY retry")
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let marker = |id| -> store::WriteWork {
            let calls = calls.clone();
            Box::new(move |unit| {
                calls.fetch_add(1, Ordering::SeqCst);
                unit.create(team(id)).map(|_| ())
            })
        };
        let limit = TestInstant::now() + Duration::from_secs(1);
        let mut first =
            storage.retained_write(owner(), store::Lane::Entities, Some(limit.into_std()));
        let mut first = Box::pin(first.attempt(marker("first")));
        let mut maintenance = storage.retained_write(owner(), store::Lane::Maintenance, None);
        let mut maintenance = Box::pin(maintenance.attempt(marker("maintenance")));

        let mut active_client = None;
        if client_first {
            assert!(futures::poll!(&mut first).is_pending());
            active_client = Some(retry_turn());
        }
        assert!(futures::poll!(&mut maintenance).is_pending());
        let mut maintenance_retry = if client_first {
            None
        } else {
            Some(retry_turn())
        };
        assert!(futures::poll!(&mut first).is_pending());
        // Tokio's timer wheel rounds the deadline to a millisecond tick.
        advance((limit + Duration::from_millis(2)).saturating_duration_since(TestInstant::now()))
            .await;
        if let Some(release) = active_client {
            {
                let mut check = Box::pin(timeout_at(limit + Duration::from_millis(4), &mut first));
                assert!(futures::poll!(&mut check).is_pending());
                advance(Duration::from_millis(4)).await;
                assert!(
                    matches!(futures::poll!(&mut check), Poll::Ready(Err(_))),
                    "the writer took this request before the deadline and still owns it"
                );
            }
            *now.lock().expect("advance writer clock") = limit.into_std();
            release.send(()).expect("allow the taken request to settle");
        }
        let first_answer = timeout(Duration::from_secs(1), &mut first)
            .await
            .expect("first answer while the database is locked")
            .expect("first write receipt");
        assert_eq!(
            first_answer.retry_code,
            client_first.then_some(RetryCode::Busy)
        );
        assert_retained_deadline_refusal("first", first_answer);

        if client_first {
            maintenance_retry = Some(retry_turn());
        }
        let limit = TestInstant::now() + Duration::from_secs(1);
        let mut second =
            storage.retained_write(owner(), store::Lane::Entities, Some(limit.into_std()));
        let mut second = Box::pin(second.attempt(marker("second")));
        assert!(futures::poll!(&mut second).is_pending());
        advance((limit + Duration::from_millis(2)).saturating_duration_since(TestInstant::now()))
            .await;
        assert_retained_deadline_refusal(
            "second",
            timeout(Duration::from_secs(1), &mut second)
                .await
                .expect("second answer while maintenance is retrying")
                .expect("second write receipt"),
        );
        assert!(
            futures::poll!(&mut maintenance).is_pending(),
            "maintenance still owns its write"
        );
        assert_eq!(rows(), 0, "no row changed while the lock was held");
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        holder
            .execute_batch("ROLLBACK")
            .expect("release the external lock");
        maintenance_retry
            .expect("maintenance reached BUSY retry")
            .send(())
            .expect("allow maintenance to proceed");
        tokio::time::resume();
        let result = timeout(Duration::from_secs(5), &mut maintenance)
            .await
            .expect("maintenance makes progress")
            .expect("maintenance receipt");
        assert_eq!(result.outcome, WriteOutcome::Committed);
        result.result.expect("maintenance commits");
        assert_eq!(rows(), 1, "only maintenance committed before resends");
        for id in ["first", "second"] {
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut resend = storage.retained_write(owner(), store::Lane::Entities, Some(deadline));
            let result = resend
                .attempt(marker(id))
                .await
                .expect("one resend receipt");
            assert_eq!(result.outcome, WriteOutcome::Committed);
            result.result.expect("the one resend commits");
        }
        assert_eq!(rows(), 3);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            3,
            "only maintenance and one resend per client ran"
        );
        storage.close().await.expect("close invented storage");
    }

    fn assert_retained_deadline_refusal(client: &str, attempt: WriteAttempt) {
        assert_eq!(attempt.outcome, WriteOutcome::NotStarted);
        assert!(!attempt.retryable());
        let error = attempt.result.expect_err("deadline refuses the write");
        assert!(
            error.to_string().contains("overloaded"),
            "{client}: {error}"
        );
    }
    #[tokio::test]
    async fn retained_rebuild_uses_the_running_slot_before_a_full_queue_of_claims() {
        let (_root, data) = crate::sqlite::test_data();
        let mut first_commit = true;
        let storage = SqliteStorage::open(
            Arc::new(data),
            StorageOptions {
                writer_capacity: 1,
                writer_commit_probe: Some(Box::new(move |_| {
                    if !first_commit {
                        return None;
                    }
                    first_commit = false;
                    Some(Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(13),
                        None,
                    )))
                })),
                ..Default::default()
            },
        )
        .unwrap();
        let mut retained = storage.retained_write(owner(), store::Lane::Events, None);
        let (entered, running) = oneshot::channel();
        let (release, blocked) = mpsc::sync_channel(1);
        let mut first = Box::pin(retained.attempt(Box::new(move |unit| {
            let _ = entered.send(());
            blocked.recv().unwrap();
            unit.create(team("batch")).map(|_| ())
        })));
        assert!(futures::poll!(&mut first).is_pending());
        running.await.unwrap();
        let claimed = Arc::new(AtomicBool::new(false));
        let seen = claimed.clone();
        let mut claim = storage.retained_write(owner(), store::Lane::Claims, None);
        let mut claim_answer = Box::pin(claim.attempt(Box::new(move |unit| {
            seen.store(true, Ordering::SeqCst);
            assert!(
                unit.get(EntityKind::Team, "batch")?.is_some(),
                "claim must wait for known event commit"
            );
            unit.create(team("claim")).map(|_| ())
        })));
        assert!(futures::poll!(&mut claim_answer).is_pending());
        release.send(()).unwrap();
        let answer = first.await.unwrap();
        assert!(answer.retryable());
        assert!(!claimed.load(Ordering::SeqCst));
        let resumed = retained
            .attempt(Box::new(|unit| unit.create(team("batch")).map(|_| ())))
            .await
            .unwrap();
        assert_eq!(resumed.outcome, WriteOutcome::Committed);
        assert!(resumed.result.is_ok());
        assert!(claim_answer.await.unwrap().result.is_ok());
        assert!(claimed.load(Ordering::SeqCst));
        drop(claim);
        drop(retained);
        storage.close().await.unwrap();
    }
    #[tokio::test]
    async fn every_nonclaim_lane_waits_for_retirement_and_keeps_its_original_deadline() {
        for lane in [
            store::Lane::Entities,
            store::Lane::Events,
            store::Lane::Maintenance,
        ] {
            for deadline_kind in ["absent", "future", "expired"] {
                let expired = deadline_kind == "expired";
                let (_root, data) = crate::sqlite::test_data();
                let mut first = true;
                let storage = SqliteStorage::open(
                    Arc::new(data),
                    StorageOptions {
                        writer_commit_probe: Some(Box::new(move |_| {
                            let fail = first;
                            first = false;
                            fail.then(|| {
                                Err(rusqlite::Error::SqliteFailure(
                                    rusqlite::ffi::Error::new(13),
                                    None,
                                ))
                            })
                        })),
                        ..Default::default()
                    },
                )
                .unwrap();
                let mut retained = storage.retained_write(owner(), store::Lane::Events, None);
                let answer = retained
                    .attempt(Box::new(|unit| {
                        unit.create(team("rolled-back")).map(|_| ())
                    }))
                    .await
                    .unwrap();
                assert!(answer.retryable());
                assert_eq!(answer.outcome, WriteOutcome::RolledBack);
                let state = storage.failure_state();
                assert!(state.claims_suppressed());

                // Even an expired request is admitted into the real queue.
                let deadline = match deadline_kind {
                    "expired" => Some(Instant::now() - Duration::from_secs(1)),
                    "future" => Some(Instant::now() + Duration::from_secs(3600)),
                    _ => None,
                };
                let mut queued = storage.retained_write(owner(), lane, deadline);
                let calls = Arc::new(AtomicUsize::new(0));
                let seen = calls.clone();
                let observed = state.clone();
                let mut waiting = Box::pin(queued.attempt(Box::new(move |unit| {
                    seen.fetch_add(1, Ordering::SeqCst);
                    assert!(
                        !observed.claims_suppressed(),
                        "{lane:?} overtook a retained retry"
                    );
                    unit.create(team("queued")).map(|_| ())
                })));
                let expired_answer = if expired {
                    Some(
                        tokio::time::timeout(Duration::from_secs(5), &mut waiting)
                            .await
                            .expect("expire without waiting for retirement")
                            .unwrap(),
                    )
                } else {
                    assert!(futures::poll!(&mut waiting).is_pending());
                    None
                };
                let writer = storage.owner.writer.clone();
                tokio::task::spawn_blocking(move || writer.wait_for_park_test())
                    .await
                    .unwrap();
                if !expired {
                    assert!(
                        futures::poll!(&mut waiting).is_pending(),
                        "{lane:?} answered before retirement"
                    );
                }
                assert_eq!(calls.load(Ordering::SeqCst), 0);
                assert!(state.claims_suppressed());

                // Dropping the known-noncommit producer retires its episode.
                // No retry or new deadline is granted to the queued operation.
                drop(retained);
                let answer = match expired_answer {
                    Some(answer) => answer,
                    None => tokio::time::timeout(Duration::from_secs(5), &mut waiting)
                        .await
                        .expect("retirement did not release queued work")
                        .unwrap(),
                };
                drop(waiting);
                if expired {
                    assert_eq!(answer.outcome, WriteOutcome::NotStarted);
                    assert!(!answer.retryable());
                    assert!(
                        answer
                            .result
                            .unwrap_err()
                            .to_string()
                            .contains("overloaded")
                    );
                    assert_eq!(calls.load(Ordering::SeqCst), 0);
                    assert!(queued.receive().await.is_err(), "only one terminal receipt");
                    assert!(
                        queued
                            .attempt(Box::new(|_| panic!("expired callback replayed")))
                            .await
                            .is_err()
                    );
                } else {
                    assert_eq!(
                        answer.outcome,
                        WriteOutcome::Committed,
                        "{lane:?} {deadline_kind} request must commit after retirement"
                    );
                    assert!(answer.result.is_ok());
                    assert_eq!(calls.load(Ordering::SeqCst), 1);
                }
                assert!(!state.claims_suppressed());
                assert!(state.failure().is_none());
                let snapshot = storage.read(owner()).await.unwrap();
                assert_eq!(
                    snapshot
                        .get(EntityKind::Team, "queued")
                        .await
                        .unwrap()
                        .is_some(),
                    !expired,
                    "{lane:?} {deadline_kind} durability before trailing transaction"
                );
                drop(snapshot);
                storage
                    .transaction(owner(), store::Lane::Maintenance, |unit| {
                        unit.create(team("after"))
                    })
                    .await
                    .unwrap();
                let snapshot = storage.read(owner()).await.unwrap();
                assert!(
                    snapshot
                        .get(EntityKind::Team, "rolled-back")
                        .await
                        .unwrap()
                        .is_none()
                );
                assert_eq!(
                    snapshot
                        .get(EntityKind::Team, "queued")
                        .await
                        .unwrap()
                        .is_some(),
                    !expired
                );
                assert!(
                    snapshot
                        .get(EntityKind::Team, "after")
                        .await
                        .unwrap()
                        .is_some()
                );
                drop(snapshot);
                assert_eq!(calls.load(Ordering::SeqCst), usize::from(!expired));
                drop(queued);
                storage.close().await.unwrap();
            }
        }
    }
    #[tokio::test]
    async fn caught_clean_leaf_refusal_may_commit_unrelated_work_despite_retry_class() {
        let (_root, data) = crate::sqlite::test_data();
        let inject = Arc::new(AtomicBool::new(false));
        let injected = inject.clone();
        let storage = SqliteStorage::open(
            Arc::new(data),
            StorageOptions {
                write_observation_probe: Some(Arc::new(move || {
                    injected.swap(false, Ordering::SeqCst).then(|| sql(13))
                })),
                ..Default::default()
            },
        )
        .unwrap();
        storage
            .transaction(owner(), store::Lane::Events, |unit| {
                unit.create(team("existing"))
            })
            .await
            .unwrap();
        inject.store(true, Ordering::SeqCst);
        let mut write = storage.retained_write(owner(), store::Lane::Events, None);
        let answer = write
            .attempt(Box::new(|unit| {
                // The real duplicate operation is cleanly refused/rolled back by
                // its leaf; inject FULL only at Unit's source-observation seam.
                assert!(unit.create(team("existing")).is_err());
                unit.create(team("unrelated")).map(|_| ())
            }))
            .await
            .unwrap();
        assert!(
            answer.result.is_ok(),
            "a caught nonfatal clean leaf refusal is not callback-wide abort"
        );
        assert_eq!(answer.outcome, WriteOutcome::Committed);
        assert!(!storage.failure_state().claims_suppressed());
        assert!(
            storage
                .read(owner())
                .await
                .unwrap()
                .get(EntityKind::Team, "unrelated")
                .await
                .unwrap()
                .is_some()
        );
        drop(write);
        storage.close().await.unwrap();
    }
    #[tokio::test]
    async fn a_callback_logical_error_is_not_retried_for_an_earlier_caught_storage_error() {
        let (_root, data) = crate::sqlite::test_data();
        let inject = Arc::new(AtomicBool::new(false));
        let injected = inject.clone();
        let storage = SqliteStorage::open(
            Arc::new(data),
            StorageOptions {
                write_observation_probe: Some(Arc::new(move || {
                    injected.swap(false, Ordering::SeqCst).then(|| sql(13))
                })),
                ..Default::default()
            },
        )
        .unwrap();
        storage
            .transaction(owner(), store::Lane::Events, |unit| {
                unit.create(team("existing"))
            })
            .await
            .unwrap();
        inject.store(true, Ordering::SeqCst);
        let mut write = storage.retained_write(owner(), store::Lane::Events, None);
        let answer = write
            .attempt(Box::new(|unit| {
                assert!(unit.create(team("existing")).is_err());
                Err(StoreError::InvalidEvents(
                    "synthetic logical refusal".into(),
                ))
            }))
            .await
            .unwrap();
        assert!(matches!(&answer.result, Err(StoreError::InvalidEvents(_))));
        assert!(
            !answer.retryable(),
            "a caught earlier backend result cannot reclassify a logical callback refusal"
        );
        assert!(!storage.failure_state().claims_suppressed());
        drop(write);
        storage.close().await.unwrap();
    }
    #[tokio::test]
    async fn reconciled_commit_clears_shared_ioerr_streak_before_the_next_request() {
        let (_root, data) = crate::sqlite::test_data();
        let mut commits = 0;
        let storage = SqliteStorage::open(
            Arc::new(data),
            StorageOptions {
                writer_commit_probe: Some(Box::new(move |tx| {
                    commits += 1;
                    if commits == 1 {
                        tx.execute_batch("COMMIT").unwrap();
                    }
                    Some(Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(10),
                        None,
                    )))
                })),
                ..Default::default()
            },
        )
        .unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let mut first = storage.retained_write(owner(), store::Lane::Events, None);
        let answer = first
            .attempt(Box::new(move |unit| {
                count.fetch_add(1, Ordering::SeqCst);
                unit.create(team("reconciled")).map(|_| ())
            }))
            .await
            .unwrap();
        assert_eq!(answer.outcome, WriteOutcome::Unknown);
        assert!(!answer.retryable());
        assert!(first.receive().await.is_err(), "one terminal receipt");
        assert!(
            first
                .reconcile(|snapshot| async move {
                    Ok(snapshot
                        .get(EntityKind::Team, "reconciled")
                        .await?
                        .is_some())
                })
                .await
                .unwrap()
        );
        assert_eq!(first.episode.snapshot().0, WriteOutcome::Committed);
        assert!(!storage.failure_state().claims_suppressed());
        assert!(
            first
                .attempt(Box::new(|_| panic!("known commit replayed")))
                .await
                .is_err()
        );
        let mut second = storage.retained_write(owner(), store::Lane::Entities, None);
        let count = calls.clone();
        let answer = second
            .attempt(Box::new(move |unit| {
                count.fetch_add(1, Ordering::SeqCst);
                unit.create(team("rolled-back")).map(|_| ())
            }))
            .await
            .unwrap();
        assert_eq!(answer.outcome, WriteOutcome::RolledBack);
        assert_eq!(answer.retry_code, Some(RetryCode::Io));
        assert!(
            answer.retryable(),
            "reconciliation must end the prior IOERR streak"
        );
        assert!(storage.failure_state().failure().is_none());
        assert!(second.receive().await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(
            storage
                .read(owner())
                .await
                .unwrap()
                .get(EntityKind::Team, "rolled-back")
                .await
                .unwrap()
                .is_none()
        );
        drop(second);
        drop(first);
        storage.close().await.unwrap();
    }
    #[tokio::test]
    async fn authoritative_absence_releases_an_unknown_token_after_its_original_deadline() {
        let (_root, data) = crate::sqlite::test_data();
        let mut once = true;
        let storage = SqliteStorage::open(
            Arc::new(data),
            StorageOptions {
                writer_commit_probe: Some(Box::new(move |tx| {
                    if !once {
                        return None;
                    }
                    once = false;
                    // The empty transaction really commits, but its acknowledgement
                    // is lost. The durable operation identity is authoritatively absent.
                    tx.execute_batch("COMMIT").unwrap();
                    Some(Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(10),
                        None,
                    )))
                })),
                ..Default::default()
            },
        )
        .unwrap();
        let deadline = Instant::now() - Duration::from_secs(1);
        let mut write = storage.retained_write(owner(), store::Lane::Events, Some(deadline));
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let receipt = storage.owner.writer.submit_at_test_time(
            write.episode.clone(),
            deadline - Duration::from_secs(1),
            move |tx| {
                count.fetch_add(1, Ordering::SeqCst);
                assert!(!tx.is_autocommit());
                Ok(())
            },
        );
        // Seed only admission with a synthetic clock; consume the actual worker
        // receipt through the retained Storage boundary, exactly as attempt does.
        write.may_submit = false;
        write.pending = Some(tokio::task::spawn_blocking(move || receipt.wait()));
        let answer = write.receive().await.unwrap();
        assert_eq!(answer.outcome, WriteOutcome::Unknown);
        assert!(!answer.retryable());
        assert!(write.receive().await.is_err(), "one terminal receipt");
        assert!(
            write
                .attempt(Box::new(|_| panic!("unknown replayed")))
                .await
                .is_err()
        );

        // Queue a sentinel, then use a second fixture continuation as a worker
        // barrier. run() has necessarily checked expiry after the unknown answer
        // and before this barrier; it must keep the ordinary queue fenced.
        let ran = Arc::new(AtomicBool::new(false));
        let seen = ran.clone();
        let mut queued = storage.retained_write(owner(), store::Lane::Maintenance, None);
        let mut waiting = Box::pin(queued.attempt(Box::new(move |unit| {
            seen.store(true, Ordering::SeqCst);
            unit.create(team("after-absence")).map(|_| ())
        })));
        assert!(futures::poll!(&mut waiting).is_pending());
        let barrier = storage.owner.writer.submit_at_test_time(
            Episode::new(storage.owner.shared.state.clone(), None),
            Instant::now(),
            |_| {
                Err::<(), _>(SqliteError::Store(StoreError::InvalidEvents(
                    "barrier".into(),
                )))
            },
        );
        assert!(
            tokio::task::spawn_blocking(move || barrier.wait())
                .await
                .unwrap()
                .is_err()
        );
        assert!(
            storage.failure_state().claims_suppressed(),
            "unknown remains fenced past deadline"
        );
        assert!(!ran.load(Ordering::SeqCst));
        assert!(
            !write
                .reconcile(|snapshot| async move {
                    Ok(snapshot
                        .get(EntityKind::Team, "absent-operation")
                        .await?
                        .is_some())
                })
                .await
                .unwrap()
        );
        assert_eq!(write.episode.snapshot().0, WriteOutcome::RolledBack);
        // No producer resubmission or Drop: the idle worker must now observe
        // reconcile(false)'s phase and retire this live expired registration.
        assert!(
            tokio::time::timeout(Duration::from_secs(5), &mut waiting)
                .await
                .expect("worker did not retire reconciled token")
                .unwrap()
                .result
                .is_ok()
        );
        drop(waiting);
        assert!(!storage.failure_state().claims_suppressed());
        let answer = write
            .attempt(Box::new(|_| panic!("original deadline renewed")))
            .await
            .unwrap();
        assert_eq!(answer.outcome, WriteOutcome::NotStarted);
        assert!(!answer.retryable());
        assert!(answer.result.is_err());
        assert!(write.receive().await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        drop(write);
        drop(queued);
        assert!(
            !storage.failure_state().claims_suppressed(),
            "Drop after retirement is idempotent"
        );
        storage.close().await.unwrap();
    }
    #[tokio::test]
    async fn dropping_a_live_unknown_token_releases_queued_work_without_replay() {
        let (_root, data) = crate::sqlite::test_data();
        let mut once = true;
        let storage = SqliteStorage::open(
            Arc::new(data),
            StorageOptions {
                writer_commit_probe: Some(Box::new(move |tx| {
                    if !once {
                        return None;
                    }
                    once = false;
                    tx.execute_batch("COMMIT").unwrap();
                    Some(Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(10),
                        None,
                    )))
                })),
                ..Default::default()
            },
        )
        .unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let mut write = storage.retained_write(owner(), store::Lane::Events, None);
        let answer = write
            .attempt(Box::new(move |unit| {
                count.fetch_add(1, Ordering::SeqCst);
                unit.create(team("drop-control")).map(|_| ())
            }))
            .await
            .unwrap();
        assert_eq!(answer.outcome, WriteOutcome::Unknown);
        assert!(write.receive().await.is_err());
        assert!(storage.failure_state().claims_suppressed());
        let mut queued = storage.retained_write(owner(), store::Lane::Maintenance, None);
        let mut waiting =
            Box::pin(queued.attempt(Box::new(|unit| unit.create(team("after-drop")).map(|_| ()))));
        assert!(futures::poll!(&mut waiting).is_pending());
        drop(write);
        assert!(
            tokio::time::timeout(Duration::from_secs(5), &mut waiting)
                .await
                .expect("Drop did not release worker")
                .unwrap()
                .result
                .is_ok()
        );
        drop(waiting);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(!storage.failure_state().claims_suppressed());
        drop(queued);
        storage.close().await.unwrap();
    }
}
