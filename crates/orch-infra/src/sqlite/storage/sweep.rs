//! The storage steps of the inactive `blobs.sweep` job (R60): adopting the
//! objects that no project registers, a page of retirements and the removal of
//! temporaries. Nothing here performs a `blob.delete` intent or unlinks a
//! published object.

use std::time::{Duration, SystemTime};

use super::{
    pending_blobs::{hand_in, replay_stopping},
    *,
};
use crate::blob::{BlobAdoption, BlobAdoptionOutcome, BlobAdoptionPass, BlobError, TemporarySweep};
use crate::sqlite::DeletionExclusion;
use crate::sqlite::blob_delete::names::{
    self, Candidate, Candidates, Check, Note, Pick, Prepared, Round, WINDOW,
};
use crate::sqlite::blob_delete::orphans::{AdoptionTurn, RegistrationCheck, adopt};
use crate::sqlite::blob_delete::sweep::{CheckedPage, GRACE_MS, retire_checked};

pub(super) enum NamingOutcome {
    Complete(Arc<Check>),
    Deferred,
    Ceiling,
}

pub(super) struct NamingTask(tokio::task::JoinHandle<store::Result<NamingOutcome>>);

impl NamingTask {
    pub(super) fn start(
        storage: &SqliteStorage,
        caller: Caller,
        candidates: Candidates,
        retirement: Option<(Arc<Note>, i64)>,
        fence: impl BlobReplayFence,
    ) -> Self {
        let storage = SqliteStorage {
            owner: Arc::clone(&storage.owner),
            life: None,
        };
        Self(tokio::spawn(async move {
            #[cfg(test)]
            let prepared = if storage
                .owner
                .refuse_blob_naming_index
                .swap(false, Ordering::Relaxed)
            {
                Prepared::refuse_allocation(candidates)
            } else {
                Prepared::new(candidates)
            };
            #[cfg(not(test))]
            let prepared = Prepared::new(candidates);
            let Some(prepared) = prepared else {
                return Ok(NamingOutcome::Deferred);
            };
            let cutoff = retirement.as_ref().map(|(_, cutoff)| *cutoff);
            let note = retirement.map(|(note, _)| note);
            let receipt = hand_in(&fence, || port(storage.owner.writer.begin_blob_names(note)))
                .ok_or_else(replay_stopping)??;
            let ends = tokio::task::spawn_blocking(move || receipt.wait())
                .await
                .map_err(|_| backend("the naming start waiter failed"))?;
            let Some(ends) = port(ends)? else {
                return Ok(NamingOutcome::Ceiling);
            };
            let check = prepared.start(ends);
            // The reader retains the observation even when R127 refuses the
            // reply. A fresh transaction resumes after the last validated key.
            let check = Arc::new(Mutex::new(check));
            loop {
                let retained = Arc::clone(&check);
                let project = caller.project.clone();
                let result = storage
                    .read_blob_page(&fence, caller.clone(), move |view| {
                        let mut check = retained
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        check.read(view.tx)?;
                        if let Some(cutoff) = cutoff {
                            check.select_actions(view.tx, &project, cutoff)?;
                        }
                        Ok(())
                    })
                    .await;
                match result {
                    Ok(()) => {
                        let check = Arc::try_unwrap(check)
                            .map_err(|_| backend("the naming reader retained a settled check"))?
                            .into_inner()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        return Ok(NamingOutcome::Complete(Arc::new(check)));
                    }
                    Err(StoreError::Backend(orch_core::Error::Domain(
                        orch_domain::DomainError::Other(reason),
                    ))) if reason == "snapshot_expired" => {
                        tokio::task::yield_now().await;
                    }
                    Err(error) => return Err(error),
                }
            }
        }))
    }

    #[cfg(test)]
    async fn completed_for_test(&mut self) -> Arc<Check> {
        let outcome = (&mut self.0)
            .await
            .expect("the observation worker returned")
            .expect("the observation succeeded");
        let NamingOutcome::Complete(check) = outcome else {
            panic!("the synthetic naming observation must complete");
        };
        check
    }

    pub(super) async fn ready(&mut self) -> store::Result<Option<NamingOutcome>> {
        if !self.0.is_finished() {
            return Ok(None);
        }
        (&mut self.0)
            .await
            .map_err(|_| backend("the naming walk worker failed"))?
            .map(Some)
    }
}

impl Drop for NamingTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub(super) struct AdoptWindow {
    pass: Arc<()>,
    project: String,
    walk: Option<NamingTask>,
    check: Option<Arc<Check>>,
}

impl BlobAdoptionPass {
    fn end_at_ceiling(&mut self) -> BlobAdoption {
        // The next step reports the end. A new pass starts at the root.
        *self = Self {
            partial: self.partial,
            ended: true,
            ..Self::default()
        };
        BlobAdoption::Object(BlobAdoptionOutcome::Deferred)
    }
}

pub(super) struct RetireWindow {
    project: String,
    through: i64,
    previous: Option<Round>,
    committed: usize,
    candidates: Arc<Vec<Candidate>>,
    note: Arc<Note>,
    walk: Option<NamingTask>,
    check: Option<Arc<Check>>,
}

fn round_cursor(cursor: &str) -> store::Result<Round> {
    if let Some((through, after)) = cursor.split_once('.')
        && let (Ok(through), Ok(after)) = (through.parse(), after.parse())
        && after <= through
    {
        return Ok(Round { through, after });
    }
    Err(StoreError::InvalidPage("not a blob sweep cursor".into()))
}

/// What one retirement page did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BlobRetirement {
    /// A naming walk is in progress. Ask again with the same cursor.
    Checking,
    /// A deletion hold or incomplete observation left the cursor in place.
    Deferred,
    /// The round ended at the rowid ceiling. Retry from the beginning.
    Restart,
    /// The page committed.
    Page {
        /// Registrations removed, each with its pending `blob.delete` intent.
        retired: usize,
        /// Where the next page starts. `None` ends the listing.
        next: Option<String>,
    },
}

impl SqliteStorage {
    /// Ages one page of the caller's registrations after the cursor `after`,
    /// and retires those unnamed for seven days at `now_ms`, in one transaction
    /// on the maintenance lane. Only an owner may submit it.
    ///
    /// An answered page is committed at FULL. An uncertain COMMIT leaves
    /// retirement and removal deferred until the storage is reopened.
    pub async fn retire_blob_page(
        &self,
        caller: Caller,
        exclusion: DeletionExclusion,
        after: Option<String>,
        now_ms: i64,
    ) -> store::Result<BlobRetirement> {
        super::outbound::owner(&caller)?;
        let after = after.as_deref().map(round_cursor).transpose()?;
        if now_ms < 0 {
            return Err(StoreError::Unrepresentable);
        }
        port(self.owner.shared.available())?;
        if self.owner.writer.blob_settlement_unknown() {
            return Ok(BlobRetirement::Deferred);
        }
        let Ok(mut state) = self.owner.retirement.try_lock() else {
            return Ok(BlobRetirement::Checking);
        };
        if state
            .as_ref()
            .is_some_and(|window| window.project != caller.project)
        {
            return Ok(BlobRetirement::Deferred);
        }
        if state
            .as_ref()
            .is_some_and(|window| window.previous != after)
        {
            *state = None;
        }
        if state.is_none() {
            let project = caller.project.clone();
            let pick = self
                .read_settled(caller.clone(), move |view| {
                    names::pick(view.tx, &project, after, WINDOW)
                })
                .await?;
            let (through, candidates) = match pick {
                Pick::Ceiling => return Ok(BlobRetirement::Restart),
                Pick::Deferred => return Ok(BlobRetirement::Deferred),
                Pick::End => {
                    return Ok(BlobRetirement::Page {
                        retired: 0,
                        next: None,
                    });
                }
                Pick::Window {
                    through,
                    candidates,
                } => (through, Arc::new(candidates)),
            };
            let note = Arc::new(Note::new(Arc::clone(&candidates)));
            *state = Some(RetireWindow {
                project: caller.project.clone(),
                through,
                previous: after,
                committed: 0,
                walk: Some(NamingTask::start(
                    self,
                    caller,
                    Candidates::Rows(Arc::clone(&candidates)),
                    Some((Arc::clone(&note), now_ms - GRACE_MS)),
                    (),
                )),
                candidates,
                note,
                check: None,
            });
            return Ok(BlobRetirement::Checking);
        }
        let window = state.as_mut().expect("existing retirement window");
        if let Some(walk) = &mut window.walk {
            match walk.ready().await {
                Ok(None) => return Ok(BlobRetirement::Checking),
                Ok(Some(NamingOutcome::Complete(check))) => {
                    window.check = Some(check);
                    window.walk = None;
                }
                Ok(Some(NamingOutcome::Deferred)) => {
                    *state = None;
                    return Ok(BlobRetirement::Deferred);
                }
                Ok(Some(NamingOutcome::Ceiling)) => {
                    *state = None;
                    return Ok(BlobRetirement::Restart);
                }
                Err(error) => {
                    *state = None;
                    return Err(error);
                }
            }
        }
        let check = Arc::clone(
            window
                .check
                .as_ref()
                .expect("completed retirement observation"),
        );
        let candidates = Arc::clone(&window.candidates);
        if !(window.committed..candidates.len()).any(|index| check.acts(index)) {
            let through = window.through;
            let after = candidates.last().expect("a selected window is nonempty").id;
            *state = None;
            if self
                .read_settled(caller, |view| names::blobs_ceiling(view.tx))
                .await?
            {
                return Ok(BlobRetirement::Restart);
            }
            return Ok(BlobRetirement::Page {
                retired: 0,
                next: (after < through).then(|| format!("{through}.{after}")),
            });
        }
        let note = Arc::clone(&window.note);
        let start = window.committed;
        let receipt = port(self.owner.writer.submit_blob_retirement(
            CheckedPage::Deferred,
            move |tx| {
                retire_checked(
                    tx,
                    &exclusion,
                    &caller,
                    (&candidates, start),
                    &check,
                    &note,
                    now_ms,
                )
            },
        ))?;
        let page = tokio::task::spawn_blocking(move || receipt.wait())
            .await
            .map_err(|_| backend("the blob retirement waiter failed"))?;
        match port(page)? {
            CheckedPage::Deferred => Ok(BlobRetirement::Deferred),
            CheckedPage::Ceiling => {
                *state = None;
                Ok(BlobRetirement::Restart)
            }
            CheckedPage::Invalidated => {
                *state = None;
                Ok(BlobRetirement::Deferred)
            }
            CheckedPage::Page { retired, end } => {
                let cursor = Round {
                    through: window.through,
                    after: window.candidates[end - 1].id,
                };
                let next = (cursor.after < cursor.through)
                    .then(|| format!("{}.{}", cursor.through, cursor.after));
                window.previous = Some(cursor);
                window.committed = end;
                if end == window.candidates.len() {
                    *state = None;
                }
                Ok(BlobRetirement::Page { retired, next })
            }
        }
    }

    /// Measure single-writer turns in a standalone generated fixture.
    #[cfg(feature = "test-support")]
    pub fn observe_blob_turns_for_test(
        &self,
    ) -> std::sync::mpsc::Receiver<(&'static str, Duration)> {
        self.owner.writer.observe_blob_turns_for_test()
    }

    #[cfg(test)]
    pub(in crate::sqlite) fn refuse_next_blob_naming_index_for_test(&self) {
        self.owner
            .refuse_blob_naming_index
            .store(true, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(in crate::sqlite) async fn finish_retirement_observation_for_test(&self) {
        let mut state = self.owner.retirement.lock().await;
        let window = state.as_mut().expect("the retirement walk was started");
        let walk = window
            .walk
            .as_mut()
            .expect("the retirement walk is pending");
        window.check = Some(walk.completed_for_test().await);
        window.walk = None;
    }

    #[cfg(test)]
    pub(in crate::sqlite) async fn finish_adoption_observation_for_test(&self) {
        let mut state = self.owner.blob_adoption.lock().await;
        let window = state.as_mut().expect("the adoption walk was started");
        let walk = window.walk.as_mut().expect("the walk is pending");
        window.check = Some(walk.completed_for_test().await);
        window.walk = None;
    }

    /// One step of adopting the objects that no project registers (issue 391): one listing
    /// page of at most 128 entries, or one candidate. Only an owner may submit it. Call it
    /// with the same `pass` until it answers [`BlobAdoption::Complete`]; an error leaves the
    /// pass where it can go on.
    ///
    /// An adopted object gets a registration in the caller's project and nothing else.
    /// [`Self::retire_blob_page`] ages it from there, so its seven unnamed days survive
    /// other writes and a restart. A caller that stops waiting leaves a step that has
    /// started to run to its end.
    pub async fn adopt_blob_step(
        &self,
        caller: Caller,
        pass: &mut BlobAdoptionPass,
        now_ms: i64,
    ) -> store::Result<BlobAdoption> {
        super::outbound::owner(&caller)?;
        let now = wall_clock(now_ms)?;
        port(self.owner.shared.available())?;
        let disk = self.owner.shared.disk.clone();
        let Ok(mut state) = self.owner.blob_adoption.try_lock() else {
            return Ok(BlobAdoption::Checking);
        };
        if state.as_ref().is_some_and(|window| {
            !Arc::ptr_eq(&window.pass, &pass.identity) || window.project != caller.project
        }) {
            *state = None;
        }
        if let Some(window) = state.as_mut() {
            if let Some(walk) = &mut window.walk {
                match walk.ready().await {
                    Ok(None) => return Ok(BlobAdoption::Checking),
                    Ok(Some(NamingOutcome::Complete(check))) => {
                        window.check = Some(check);
                        window.walk = None;
                    }
                    Ok(Some(NamingOutcome::Deferred)) => {
                        *state = None;
                        return Ok(BlobAdoption::Object(BlobAdoptionOutcome::Deferred));
                    }
                    Ok(Some(NamingOutcome::Ceiling)) => {
                        *state = None;
                        return Ok(pass.end_at_ceiling());
                    }
                    Err(error) => {
                        *state = None;
                        return Err(error);
                    }
                }
            }
            let check = Arc::clone(
                window
                    .check
                    .as_ref()
                    .expect("completed adoption observation"),
            );
            let (candidates, acted) = pass
                .window
                .as_mut()
                .expect("the adoption pass has a window");
            let hash = candidates[*acted];
            let writer = self.owner.writer.clone();
            let adopted = tokio::task::spawn_blocking(move || {
                adopt(&writer, disk, caller, hash, now_ms, check)
            })
            .await
            .map_err(|_| backend("the blob adoption worker failed"))?;
            let outcome = match port(adopted)? {
                AdoptionTurn::Object(outcome) => outcome,
                AdoptionTurn::Invalidated => {
                    *state = None;
                    return Ok(BlobAdoption::Checking);
                }
                AdoptionTurn::Ceiling => {
                    *state = None;
                    return Ok(pass.end_at_ceiling());
                }
            };
            *acted += 1;
            if *acted == candidates.len() {
                pass.window = None;
                *state = None;
            }
            return Ok(BlobAdoption::Object(outcome));
        }
        if pass.window.is_none()
            && (pass.candidates.len() >= WINDOW || (pass.ended && !pass.candidates.is_empty()))
        {
            let remaining = pass.candidates.len().min(WINDOW);
            let mut candidates = Vec::new();
            if candidates.try_reserve_exact(WINDOW).is_err() {
                return Ok(BlobAdoption::Object(BlobAdoptionOutcome::Deferred));
            }
            let mut pending = std::mem::take(&mut pass.candidates);
            candidates.extend(pending.drain(..remaining));
            pass.candidates.extend(pending);
            pass.window = Some((Arc::new(candidates), 0));
        }
        if let Some((candidates, acted)) = &pass.window {
            let walk = NamingTask::start(
                self,
                caller.clone(),
                Candidates::Adoption {
                    hashes: Arc::clone(candidates),
                    start: *acted,
                },
                None,
                (),
            );
            *state = Some(AdoptWindow {
                pass: Arc::clone(&pass.identity),
                project: caller.project,
                walk: Some(walk),
                check: None,
            });
            return Ok(BlobAdoption::Checking);
        }
        if pass.ended {
            pass.ended = false;
            return Ok(BlobAdoption::Complete {
                partial: std::mem::take(&mut pass.partial),
            });
        }
        // The page stays in the pass until its registrations are read, so that a refused
        // read does not lose it.
        let page = match &pass.listed {
            Some(page) => page.clone(),
            None => {
                let scan = pass.scan.take();
                let (scan, page) = tokio::task::spawn_blocking(move || {
                    let mut scan = match scan {
                        Some(scan) => scan,
                        None => disk.scan_orphan_objects(now)?,
                    };
                    let page = scan.page();
                    Ok::<_, BlobError>((scan, page))
                })
                .await
                .map_err(|_| backend("the blob listing worker failed"))?
                .map_err(|_| backend("listing the blob objects failed"))?;
                let Some(page) = page else {
                    pass.ended = true;
                    return Ok(BlobAdoption::Checking);
                };
                pass.scan = Some(scan);
                pass.partial |= page.coverage_gap;
                pass.listed.insert(page).clone()
            }
        };
        let aged = pass
            .registration_remaining
            .clone()
            .unwrap_or_else(|| page.aged.clone());
        let last_project = pass.registration_after.clone();
        let (done, after, remaining) = self
            .read_settled(caller, move |view| {
                let mut check = RegistrationCheck::new(view.tx, aged, last_project);
                Ok(match check.step()? {
                    Some(unregistered) => (true, None, unregistered),
                    None => {
                        let (after, remaining) = check.resume();
                        (false, after, remaining)
                    }
                })
            })
            .await?;
        if !done {
            pass.registration_after = after;
            pass.registration_remaining = Some(remaining);
            return Ok(BlobAdoption::Checking);
        }
        let unregistered = remaining;
        pass.registration_after = None;
        pass.registration_remaining = None;
        pass.listed = None;
        let answer = BlobAdoption::Page {
            candidates: unregistered.len(),
            registered: page.aged.len() - unregistered.len(),
            recent: page.recent,
            unknown: page.unknown,
            missing: page.missing,
            errors: page.errors,
        };
        pass.candidates.extend(unregistered);
        Ok(answer)
    }

    pub(in crate::sqlite) fn blob_maintenance_writer(&self) -> &WriterHandle {
        &self.owner.writer
    }

    pub(in crate::sqlite) fn blob_maintenance_disk(&self) -> Arc<DiskBlobStore> {
        self.owner.shared.disk.clone()
    }

    /// Removes the temporaries of the whole data directory that are more than
    /// 24 hours old at `now_ms`. It uses no writer time. It is deferred while
    /// `exclusion` is held or a publisher holds `blobs/tmp/`, and new holders
    /// and publishers wait for it.
    ///
    /// An error can follow removals, and only the first one of a pass is
    /// reported. Asking again is safe. A caller that stops waiting leaves the
    /// pass running to its end, with the data directory still locked.
    pub async fn clear_blob_temporaries(
        &self,
        exclusion: DeletionExclusion,
        now_ms: i64,
    ) -> store::Result<TemporarySweep> {
        port(self.owner.shared.available())?;
        let now = wall_clock(now_ms)?;
        let owner = self.owner.clone();
        tokio::task::spawn_blocking(move || {
            port(owner.shared.available())?;
            // The directory stays locked for as long as the pass removes from it.
            let _data = owner
                .data
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
                .ok_or_else(|| backend("SQLite writer is closed"))?;
            owner
                .shared
                .disk
                .remove_expired_temporaries(now, &exclusion)
                .map_err(|_| backend("removing expired blob temporaries failed"))
        })
        .await
        .map_err(|_| backend("the blob temporaries worker failed"))?
    }
}

fn wall_clock(now_ms: i64) -> store::Result<SystemTime> {
    u64::try_from(now_ms)
        .ok()
        .and_then(|ms| SystemTime::UNIX_EPOCH.checked_add(Duration::from_millis(ms)))
        .ok_or(StoreError::Unrepresentable)
}

#[cfg(test)]
#[cfg(target_os = "linux")]
mod tests {
    use super::*;
    use crate::sqlite::FatalCause;
    use nix::fcntl::{Flock, FlockArg};
    use orch_core::store::Principal;
    use std::{fs, path::PathBuf};

    const DAY: i64 = 86_400_000;
    /// Later than any file this test writes by more than a day.
    const LATER: i64 = 4_000_000_000_000;

    fn owner() -> Caller {
        Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    /// A storage, an expired temporary in it, and one registration that every
    /// admitted page would mark.
    fn seeded() -> (tempfile::TempDir, Arc<DataDir>, SqliteStorage, PathBuf) {
        let (root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let left = root.path().join("data/blobs/tmp").join("a".repeat(32));
        fs::write(&left, b"synthetic").unwrap();
        open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .unwrap()
            .execute(
                "INSERT INTO blobs VALUES('p',?1,4,'disk',0,NULL)",
                ["0".repeat(64)],
            )
            .unwrap();
        (root, data, storage, left)
    }

    fn mark(data: &DataDir) -> Option<i64> {
        open_connection(data, ConnectionRole::Reader, Synchronous::Normal)
            .unwrap()
            .query_row("SELECT unreferenced_since FROM blobs", [], |row| row.get(0))
            .unwrap()
    }

    async fn page(storage: &SqliteStorage) -> store::Result<BlobRetirement> {
        loop {
            let page = storage
                .retire_blob_page(owner(), DeletionExclusion::default(), None, DAY)
                .await?;
            if page != BlobRetirement::Checking {
                return Ok(page);
            }
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn only_an_owner_retires_and_only_after_a_hash() {
        let (_root, data, storage, _left) = seeded();
        for principal in [
            Principal::Worker {
                identity: "worker".into(),
            },
            Principal::Task {
                identity: "worker".into(),
                task: "task".into(),
                run: "run".into(),
                lineage: "synthetic".into(),
                epoch: 1,
            },
        ] {
            let caller = Caller {
                principal,
                ..owner()
            };
            let refused = storage
                .retire_blob_page(caller, DeletionExclusion::default(), None, DAY)
                .await;
            assert!(
                matches!(refused, Err(StoreError::Unrepresentable)),
                "{refused:?}"
            );
        }
        let refused = storage
            .retire_blob_page(
                owner(),
                DeletionExclusion::default(),
                Some("../elsewhere".into()),
                DAY,
            )
            .await;
        assert!(
            matches!(refused, Err(StoreError::InvalidPage(_))),
            "{refused:?}"
        );
        for (principal, now_ms) in [
            (
                Principal::Worker {
                    identity: "worker".into(),
                },
                DAY,
            ),
            (owner().principal, -1),
        ] {
            let caller = Caller {
                principal,
                ..owner()
            };
            let refused = storage
                .adopt_blob_step(caller, &mut BlobAdoptionPass::default(), now_ms)
                .await;
            assert!(
                matches!(refused, Err(StoreError::Unrepresentable)),
                "{refused:?}"
            );
        }
        assert_eq!(mark(&data), None);
        assert_eq!(
            page(&storage).await.unwrap(),
            BlobRetirement::Page {
                retired: 0,
                next: None
            }
        );
        assert_eq!(mark(&data), Some(DAY));
        storage.close().await.unwrap();
    }

    /// A publisher holds `blobs/tmp/` shared for as long as it writes.
    #[tokio::test]
    async fn a_publisher_at_work_defers_the_temporaries() {
        let (root, _data, storage, left) = seeded();
        let free = DeletionExclusion::default();
        let tmp = fs::File::open(root.path().join("data/blobs/tmp")).unwrap();
        let publisher = Flock::lock(tmp, FlockArg::LockSharedNonblock).unwrap();
        assert_eq!(
            storage
                .clear_blob_temporaries(free.clone(), LATER)
                .await
                .unwrap(),
            TemporarySweep::Deferred
        );
        assert!(left.exists());
        drop(publisher);
        assert_eq!(
            storage
                .clear_blob_temporaries(free.clone(), LATER)
                .await
                .unwrap(),
            TemporarySweep::Cleared(1)
        );
        assert!(!left.exists());
        let negative = storage.clear_blob_temporaries(free, -1).await;
        assert!(
            matches!(negative, Err(StoreError::Unrepresentable)),
            "{negative:?}"
        );
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_latched_or_closed_storage_runs_neither_step() {
        for closed in [false, true] {
            let (_root, data, storage, left) = seeded();
            let expected = if closed {
                storage.close().await.unwrap();
                "SQLite writer is closed"
            } else {
                storage
                    .failure_state()
                    .latch(FailureSource::Checkpoint, FatalCause::SqliteCorrupt);
                "storage_unavailable"
            };
            assert_eq!(page(&storage).await.unwrap_err().to_string(), expected);
            let adoption = storage
                .adopt_blob_step(owner(), &mut BlobAdoptionPass::default(), DAY)
                .await;
            assert_eq!(adoption.unwrap_err().to_string(), expected);
            let temporaries = storage
                .clear_blob_temporaries(DeletionExclusion::default(), LATER)
                .await;
            assert_eq!(temporaries.unwrap_err().to_string(), expected);
            assert!(left.exists(), "{closed}");
            assert_eq!(mark(&data), None, "{closed}");
        }
    }
}

#[cfg(test)]
mod naming_wal_measurement {
    use super::*;
    use crate::sqlite::{ConnectionRole, Synchronous, migrations, open_connection, test_data};
    use orch_core::store::Principal;
    use std::{sync::atomic::AtomicUsize, time::Instant};

    fn seed_b() -> (tempfile::TempDir, Arc<crate::data_dir::DataDir>) {
        let (root, data) = test_data();
        let mut db = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open an invented database");
        migrations::migrate(&data, &mut db).expect("migrate the invented database");
        let tx = db
            .unchecked_transaction()
            .expect("begin invented population");
        tx.execute_batch(
            "INSERT INTO projects VALUES('p','p','owner','active',0,1);
             CREATE TABLE generated_wal_load(number INTEGER PRIMARY KEY, payload BLOB) STRICT;
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<100000)
             INSERT INTO blobs SELECT 'p',printf('%064x',i),8,'disk',0,NULL FROM n;
             WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<19999)
             INSERT INTO task_attachments
                 SELECT 'p',printf('task-%05d',i),'named',printf('%064x',5*i+4) FROM n;
             WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<32999)
             INSERT INTO runs(project_id,id,task_id,agent_id,status,revision)
                 SELECT 'p',printf('run-%08x',(i*2654435761)%4294967296),'task','agent','done',1 FROM n;
             WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<32999),
                 steps(j) AS (SELECT 0 UNION ALL SELECT j+1 FROM steps WHERE j<9)
             INSERT INTO run_events
                 SELECT 'p',printf('run-%08x',(i*2654435761)%4294967296),j,0,'output',
                     CASE WHEN i*10+j<60000 THEN
                         json_array('orch.event.blob.v1', printf('%064x',((i*10+j)/3)*5+(i*10+j)%3+1))
                     ELSE '{}' END FROM n CROSS JOIN steps;
             WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<32999),
                 steps(j) AS (SELECT 0 UNION ALL SELECT j+1 FROM steps WHERE j<9)
             INSERT INTO run_events
                 SELECT 'p',printf('run-%08x',(i*2654435761)%4294967296),10+j,0,'output',
                    '{\"inline\":\"' || hex(zeroblob(1000)) || '\"}'
                 FROM n CROSS JOIN steps WHERE j<9 OR i<3000;"
        ).expect("generate M-B naming rows and a WAL load table");
        tx.commit().expect("commit invented data");
        db.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
            r.get::<_, i64>(0)
        })
        .expect("start with no pinned WAL");
        drop(db);
        (root, Arc::new(data))
    }

    // The private release launcher samples host I/O pressure before each of
    // these exact tests. Each fixture owns its own SQLite files and writer.
    #[tokio::test]
    #[ignore = "release measurement of a held naming snapshot without writes"]
    async fn generated_wal_at_zero_mib() {
        measure_wal(0).await;
    }

    #[tokio::test]
    #[ignore = "release measurement of R127 at one MiB/s"]
    async fn generated_wal_at_one_mib_per_second() {
        measure_wal(1).await;
    }

    #[tokio::test]
    #[ignore = "release measurement of R127 at eight MiB/s"]
    async fn generated_wal_at_eight_mib_per_second() {
        measure_wal(8).await;
    }

    async fn measure_wal(rate: i64) {
        let owner = Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        };
        let (_root, data) = seed_b();
        let (entered, running) = tokio::sync::oneshot::channel();
        let mut entered = Some(entered);
        let (release, gate) = std::sync::mpsc::channel::<()>();
        let armed = Arc::new(AtomicUsize::new(0));
        let probe = Arc::clone(&armed);
        let storage = SqliteStorage::open(
            data,
            StorageOptions {
                reader_progress: Some(Box::new(move || {
                    if probe.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                        == Ok(1)
                    {
                        entered
                            .take()
                            .expect("the naming gate fires once")
                            .send(())
                            .expect("the read entered the gate");
                        for _ in 0..70 {
                            match gate.recv_timeout(Duration::from_secs(5)) {
                                Ok(()) | Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                                    break;
                                }
                                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                            }
                        }
                    }
                    false
                })),
                ..StorageOptions::default()
            },
        )
        .expect("open invented storage with the mid-read gate");
        let exclusion = DeletionExclusion::default();
        let held = exclusion.hold();
        assert_eq!(
            storage
                .retire_blob_page(owner.clone(), exclusion.clone(), None, 1)
                .await
                .expect("start the generated naming walk"),
            BlobRetirement::Checking
        );
        armed.store(12, Ordering::SeqCst);
        tokio::time::timeout(Duration::from_secs(20), running)
            .await
            .expect("the naming read entered")
            .expect("the naming read signalled the gate");

        let start = Instant::now();
        let bursts = if rate == 0 { 0 } else { 260 / rate + 1 };
        let mut interval = tokio::time::interval_at(
            tokio::time::Instant::now() + Duration::from_secs(1),
            Duration::from_secs(1),
        );
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        for seq in 0..bursts {
            interval.tick().await;
            storage
                .blob_maintenance_writer()
                .submit(crate::sqlite::Lane::Maintenance, None, move |tx| {
                    tx.execute(
                        "INSERT INTO generated_wal_load(payload) VALUES(zeroblob(?1))",
                        [rate * 1_048_576],
                    )?;
                    let run = format!("zz-generated-{seq:04}");
                    tx.execute(
                        "INSERT INTO runs(project_id,id,task_id,agent_id,status,revision)
                            VALUES('p',?1,'task','agent','done',1)",
                        [&run],
                    )?;
                    tx.execute(
                        "INSERT INTO run_events VALUES('p',?1,0,0,'output','{}')",
                        [&run],
                    )?;
                    Ok(())
                })
                .expect("admit generated WAL traffic")
                .wait()
                .expect("commit generated WAL traffic");
        }
        if rate == 0 {
            storage
                .owner
                .shared
                .active_reads
                .age_for_test(Duration::from_secs(31));
        }
        let wall = start.elapsed().as_secs_f64();
        let checkpoint = storage
            .checkpoint()
            .await
            .expect("observe the real pinned WAL");
        assert_eq!(checkpoint.interrupted, usize::from(rate > 0));
        if rate > 0 {
            assert!(checkpoint.backlog_bytes > 256 * 1_048_576);
        }
        release.send(()).expect("resume the naming read");
        storage.finish_retirement_observation_for_test().await;
        let state = storage.owner.retirement.lock().await;
        let check = state
            .as_ref()
            .expect("the same window")
            .check
            .as_ref()
            .expect("completed the naming observation");
        let (old, late) = check.event_steps_for_test();
        assert_eq!(old, 663_000);
        assert_eq!(late, (2 * bursts) as u64);
        drop(state);
        assert_eq!(
            storage
                .retire_blob_page(owner.clone(), exclusion, None, 1)
                .await
                .expect("the held exclusion delays acting"),
            BlobRetirement::Deferred
        );
        drop(held);
        eprintln!(
            "nominal_mib_per_s={rate} input_mib={} write_wall_seconds={wall:.6} backlog_bytes={} log_frames={} checkpointed_frames={} interrupted={} old_event_steps={old} late_event_steps={late}",
            rate * bursts,
            checkpoint.backlog_bytes,
            checkpoint.log_frames,
            checkpoint.checkpointed_frames,
            checkpoint.interrupted,
        );
        storage.close().await.expect("close invented storage");
    }
}
