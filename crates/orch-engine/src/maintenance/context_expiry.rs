//! Bounded expiry batches for maintenance and the inactive context sweep.

use std::borrow::Cow;
use std::sync::atomic::{AtomicBool, Ordering};

use orch_core::store::expiry::{RowExpiryCursor, RowExpiryFamily, RowExpiryStore};
use orch_core::store::{
    Caller, Entity, EntityKind, Filter, Lane, PageRequest, Record, Result, Revision, Sort, Storage,
    StorageExt,
};
use sha2::{Digest, Sha256};

use crate::NativeReadError;

pub(super) const BATCH_SIZE: usize = 100;

/// The longest id that the storage's physical scan orders by its own bytes. A
/// longer one is ordered behind all of those, by its SHA-256 in hex.
const PLAIN_ID_MAX_BYTES: usize = 64 * 1024;

/// One walk of a family's rows, from the first one to the row that was last
/// when the walk began.
pub(super) struct Round {
    /// Where the walk ends, inclusive, whether or not that row is still there.
    anchor: RowExpiryCursor,
    /// Where the next page starts; `None` is the first row.
    after: Option<RowExpiryCursor>,
}

/// Where the row with `id` stands in the physical scan.
fn place(id: &str) -> (i64, Cow<'_, str>) {
    if id.len() <= PLAIN_ID_MAX_BYTES {
        (0, id.into())
    } else {
        (1, format!("{:x}", Sha256::digest(id.as_bytes())).into())
    }
}

/// Delete at most one batch in the caller's project. Expiry is compared as
/// text, as in 1.0. A missing expiry or one equal to `now` is kept.
pub(crate) async fn expire(storage: &dyn Storage, caller: Caller, now: &str) -> Result<usize> {
    delete_expired(
        storage,
        caller,
        Filter::Context { live_at: None },
        |entity| context_expired(entity, now),
    )
    .await
}

/// [`expire`] over the next page of `round`, or of a new one.
pub(super) async fn expire_scanned(
    storage: &dyn Storage,
    pages: &dyn RowExpiryStore,
    caller: Caller,
    now: &str,
    round: &mut Option<Round>,
) -> Result<usize> {
    delete_expired_scanned(
        storage,
        pages,
        caller,
        RowExpiryFamily::Context,
        round,
        |entity| context_expired(entity, now),
    )
    .await
}

fn context_expired(entity: &Entity, now: &str) -> bool {
    matches!(entity, Entity::Context(entry)
        if entry.expires_at.as_deref().is_some_and(|expiry| expiry < now))
}

/// Sweep the admitted project using a fixed cutoff. Each completed batch
/// keeps its commit even when a later batch fails or Stop seals the owner.
pub(crate) async fn sweep(
    storage: &dyn Storage,
    caller: Caller,
    now: &str,
    is_sealed: impl Fn() -> bool + Send + Sync,
    submitted: &AtomicBool,
) -> std::result::Result<(usize, Option<NativeReadError>), NativeReadError> {
    let mut removed = 0;
    let error = loop {
        if is_sealed() {
            break NativeReadError::Stopping;
        }
        let batch = delete_expired_batch(
            storage,
            caller.clone(),
            Filter::Context { live_at: None },
            |entity| context_expired(entity, now),
            || {
                if is_sealed() {
                    return false;
                }
                submitted.store(true, Ordering::Relaxed);
                true
            },
        )
        .await;
        let (found, deleted) = match batch {
            Ok(Some(counts)) => counts,
            Ok(None) => break NativeReadError::Stopping,
            Err(error) => break NativeReadError::Store(error),
        };
        removed += deleted;
        if is_sealed() {
            break NativeReadError::Stopping;
        }
        // A renewed or recreated row makes the delete count smaller than the
        // scan count, even when there are more expired rows past this batch.
        if found < BATCH_SIZE {
            return Ok((removed, None));
        }
    };
    if submitted.load(Ordering::Relaxed) {
        Ok((removed, Some(error)))
    } else {
        Err(error)
    }
}

/// Shared scan and write for context and message expiry. Keep the opaque cursor
/// on the original snapshot, where its anchor cannot be removed by a writer.
/// Only the bounded set of candidate keys crosses into the write transaction.
pub(super) async fn delete_expired(
    storage: &dyn Storage,
    caller: Caller,
    filter: Filter,
    is_expired: impl Fn(&Entity) -> bool + Send,
) -> Result<usize> {
    delete_expired_batch(storage, caller, filter, is_expired, || true)
        .await
        .map(|batch| batch.map_or(0, |(_, deleted)| deleted))
}

/// Returns the found and deleted counts, or `None` if submission was stopped.
async fn delete_expired_batch(
    storage: &dyn Storage,
    caller: Caller,
    filter: Filter,
    is_expired: impl Fn(&Entity) -> bool + Send,
    before_write: impl FnOnce() -> bool + Send,
) -> Result<Option<(usize, usize)>> {
    let kind = filter.kind();
    let snapshot = storage.read(caller.clone()).await?;
    let mut request = PageRequest {
        limit: BATCH_SIZE,
        sort: Sort::Id,
        ..PageRequest::default()
    };
    let mut candidates = Vec::new();
    while candidates.len() < BATCH_SIZE {
        let page = snapshot.list(&filter, &request).await?;
        let remaining = BATCH_SIZE - candidates.len();
        candidates.extend(
            page.items
                .into_iter()
                .filter(|row| is_expired(&row.entity))
                .take(remaining)
                .map(candidate),
        );
        let Some(next) = page.next_cursor else {
            break;
        };
        request.cursor = Some(next);
    }
    drop(snapshot);
    let found = candidates.len();
    if found == 0 {
        return Ok(Some((0, 0)));
    }
    if !before_write() {
        return Ok(None);
    }

    delete_unchanged(storage, caller, kind, candidates)
        .await
        .map(|deleted| Some((found, deleted)))
}

/// One step of a round. It reads at most [`BATCH_SIZE`] stored rows, expired or
/// not, and deletes the expired ones among them that the round covers. The page
/// is answered once its read has ended, so the delete follows it.
///
/// Without a `round`, the step first reads where the new one ends. `round` is
/// `None` again once the step has finished it, or found no row at all.
///
/// The round moves on only when the step has settled, so a failed read or write
/// is tried again from the same place, with the same end.
pub(super) async fn delete_expired_scanned(
    storage: &dyn Storage,
    pages: &dyn RowExpiryStore,
    caller: Caller,
    family: RowExpiryFamily,
    round: &mut Option<Round>,
    is_expired: impl Fn(&Entity) -> bool + Send,
) -> Result<usize> {
    let kind = match family {
        RowExpiryFamily::Context => EntityKind::Context,
        RowExpiryFamily::Message => EntityKind::Message,
    };
    let current = match round {
        Some(current) => current,
        None => {
            let Some(anchor) = pages.read_expiry_anchor(caller.clone(), family).await? else {
                return Ok(0);
            };
            round.insert(Round {
                anchor,
                after: None,
            })
        }
    };
    let page = pages
        .read_expiry_page(caller.clone(), family, current.after.as_ref(), BATCH_SIZE)
        .await?;
    let end = (current.anchor.form, current.anchor.key.as_str());
    let candidates: Vec<_> = page
        .rows
        .into_iter()
        .filter(|row| {
            let (form, key) = place(row.entity.id());
            (form, key.as_ref()) <= end && is_expired(&row.entity)
        })
        .map(candidate)
        .collect();
    let deleted = if candidates.is_empty() {
        0
    } else {
        delete_unchanged(storage, caller, kind, candidates).await?
    };
    // A short page has no continuation; a full one may already be at the end.
    match page
        .next
        .filter(|next| (next.form, next.key.as_str()) < end)
    {
        Some(next) => current.after = Some(next),
        None => *round = None,
    }
    Ok(deleted)
}

/// A row chosen for removal, as it was read: its id, revision and position.
type Candidate = (String, Revision, u64);

fn candidate(row: Record) -> Candidate {
    (row.entity.id().to_owned(), row.revision, row.position)
}

/// In one transaction, delete each candidate that is still as it was read.
async fn delete_unchanged(
    storage: &dyn Storage,
    caller: Caller,
    kind: EntityKind,
    candidates: Vec<Candidate>,
) -> Result<usize> {
    storage
        .transaction(caller, Lane::Maintenance, move |unit| {
            let mut deleted = 0;
            for (id, revision, position) in candidates {
                // A recreate can reuse revision one, but cannot reuse position.
                if unit
                    .get(kind, &id)?
                    .is_some_and(|row| row.revision == revision && row.position == position)
                {
                    unit.delete(kind, &id, revision)?;
                    deleted += 1;
                }
            }
            Ok(deleted)
        })
        .await
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use std::sync::{Arc, atomic::AtomicUsize};

    use async_trait::async_trait;
    use orch_core::storage::ContextEntry;
    use orch_core::store::fake::FakeStorage;
    use orch_core::store::{
        CommitEvidence, EntityKind, Principal, ReadSnapshot, Record, WriteWork,
    };

    pub(crate) const NOW: &str = "2026-01-02T01:00:00.000Z";
    pub(crate) const OLD: &str = "2000-not-a-date";
    pub(crate) const FUTURE: &str = "2026-01-02T01:00:00.001Z";

    pub(crate) fn caller(project: &str) -> Caller {
        Caller {
            project: project.into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    pub(crate) async fn seed(storage: &FakeStorage, project: &str, entities: Vec<Entity>) {
        storage
            .transaction(caller(project), Lane::Entities, move |unit| {
                for entity in entities {
                    unit.create(entity)?;
                }
                Ok(())
            })
            .await
            .unwrap();
    }

    pub(crate) async fn rows(storage: &FakeStorage, project: &str, filter: &Filter) -> Vec<Record> {
        storage
            .read(caller(project))
            .await
            .unwrap()
            .list(
                filter,
                &PageRequest {
                    limit: 1_000,
                    sort: Sort::Id,
                    ..PageRequest::default()
                },
            )
            .await
            .unwrap()
            .items
    }

    pub(crate) enum Intervention {
        RollBack(EntityKind),
        Replace(Box<(Entity, Entity)>),
        NoWrite,
    }

    /// Intervene after the scan, between reading candidates and applying the batch.
    pub(crate) struct Interposed<'a>(pub(crate) &'a FakeStorage, pub(crate) Intervention);

    #[async_trait]
    impl Storage for Interposed<'_> {
        async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>> {
            self.0.read(caller).await
        }

        async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> Result<()> {
            assert_eq!(lane, Lane::Maintenance);
            match &self.1 {
                Intervention::RollBack(kind) => {
                    let kind = *kind;
                    self.0
                        .write(
                            caller,
                            lane,
                            Box::new(move |unit| {
                                work(unit)?;
                                for id in ["first", "second"] {
                                    assert!(unit.get(kind, id)?.is_none());
                                }
                                Err(orch_core::Error::other("injected after both deletes").into())
                            }),
                        )
                        .await
                }
                Intervention::Replace(rows) => {
                    let (update, recreate) = rows.as_ref().clone();
                    self.0
                        .transaction(caller.clone(), Lane::Entities, move |unit| {
                            let old = unit.get(update.kind(), update.id())?.unwrap();
                            unit.update(update, old.revision)?;
                            let old = unit.get(recreate.kind(), recreate.id())?.unwrap();
                            unit.delete(recreate.kind(), recreate.id(), old.revision)?;
                            let new = unit.create(recreate)?;
                            assert_eq!(new.revision, old.revision);
                            assert_ne!(new.position, old.position);
                            Ok(())
                        })
                        .await?;
                    self.0.write(caller, lane, work).await
                }
                Intervention::NoWrite => panic!("a no-op scan should not submit a write"),
            }
        }

        async fn write_daemon_owned(
            &self,
            _: Caller,
            _: Lane,
            _: WriteWork,
            _: Arc<dyn CommitEvidence>,
        ) -> Result<()> {
            panic!("the expiry step uses a single maintenance transaction");
        }
    }

    const FILTER: Filter = Filter::Context { live_at: None };

    fn context(id: &str, expires: Option<&str>) -> Entity {
        Entity::Context(ContextEntry {
            key: id.into(),
            value: "synthetic".into(),
            created_at: NOW.into(),
            updated_at: NOW.into(),
            ttl_ms: None,
            expires_at: expires.map(Into::into),
        })
    }

    #[tokio::test]
    async fn context_pages_past_kept_rows_and_makes_bounded_progress() {
        let storage = FakeStorage::default();
        let kept = (0..=BATCH_SIZE).map(|n| context(&format!("a{n:03}"), None));
        let due = (0..=BATCH_SIZE).map(|n| context(&format!("z{n:03}"), Some(OLD)));
        let boundary = [context("equal", Some(NOW)), context("future", Some(FUTURE))];
        seed(&storage, "other", vec![context("z000", Some(OLD))]).await;
        let foreign = rows(&storage, "other", &FILTER).await;
        seed(
            &storage,
            "project",
            kept.chain(boundary).chain(due).collect(),
        )
        .await;
        let before = rows(&storage, "project", &FILTER).await;
        let remaining = before.len() - BATCH_SIZE - 1;

        for (deleted, left) in [(BATCH_SIZE, remaining + 1), (1, remaining)] {
            assert_eq!(
                expire(&storage, caller("project"), NOW).await.unwrap(),
                deleted
            );
            let mut expected = before[..remaining].to_vec();
            if left > remaining {
                expected.push(before.last().unwrap().clone());
            }
            assert_eq!(rows(&storage, "project", &FILTER).await, expected);
        }
        let replay = Interposed(&storage, Intervention::NoWrite);
        assert_eq!(expire(&replay, caller("project"), NOW).await.unwrap(), 0);
        assert_eq!(
            rows(&storage, "project", &FILTER).await,
            before[..remaining]
        );
        assert_eq!(rows(&storage, "other", &FILTER).await, foreign);
    }

    #[tokio::test]
    async fn context_rolls_back_the_batch_and_keeps_changed_rows() {
        let storage = FakeStorage::default();
        seed(
            &storage,
            "project",
            ["first", "second", "third"]
                .map(|id| context(id, Some(OLD)))
                .to_vec(),
        )
        .await;
        let before = rows(&storage, "project", &FILTER).await;
        let rolled_back = Interposed(&storage, Intervention::RollBack(EntityKind::Context));
        let error = expire(&rolled_back, caller("project"), NOW)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("injected after both deletes"));
        assert_eq!(rows(&storage, "project", &FILTER).await, before);

        let updated = context("first", Some(FUTURE));
        // Even an eligible replacement with revision one belongs to a later pass.
        let recreated = context("second", Some(OLD));
        let replaced = Interposed(
            &storage,
            Intervention::Replace(Box::new((updated.clone(), recreated.clone()))),
        );
        assert_eq!(expire(&replaced, caller("project"), NOW).await.unwrap(), 1);
        let left = rows(&storage, "project", &FILTER).await;
        assert_eq!(
            left.iter().map(|row| &row.entity).collect::<Vec<_>>(),
            [&updated, &recreated]
        );
        assert_eq!(expire(&storage, caller("project"), NOW).await.unwrap(), 1);
    }

    async fn seed_sweep(storage: &FakeStorage, expired: usize) {
        let due = (0..expired).map(|n| context(&format!("due{n:03}"), Some(OLD)));
        let kept = [
            context("equal", Some(NOW)),
            context("future", Some(FUTURE)),
            context("no-expiry", None),
        ];
        seed(storage, "project", due.chain(kept).collect()).await;
    }

    #[derive(Clone, Copy)]
    enum SweepIntervention {
        Replace(usize),
        FailRead(usize),
        FailWrite(usize),
        None,
    }

    struct SweepStorage<'a> {
        store: &'a FakeStorage,
        intervention: SweepIntervention,
        scans: AtomicUsize,
        writes: AtomicUsize,
    }

    impl<'a> SweepStorage<'a> {
        fn new(store: &'a FakeStorage, intervention: SweepIntervention) -> Self {
            Self {
                store,
                intervention,
                scans: AtomicUsize::new(0),
                writes: AtomicUsize::new(0),
            }
        }
    }

    #[async_trait]
    impl Storage for SweepStorage<'_> {
        async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>> {
            let scan = self.scans.fetch_add(1, Ordering::Relaxed) + 1;
            if matches!(self.intervention, SweepIntervention::FailRead(at) if at == scan) {
                return Err(orch_core::Error::other("injected scan error").into());
            }
            self.store.read(caller).await
        }

        async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> Result<()> {
            assert_eq!(lane, Lane::Maintenance);
            let write = self.writes.fetch_add(1, Ordering::Relaxed) + 1;
            if matches!(self.intervention, SweepIntervention::FailWrite(at) if at == write) {
                return Err(orch_core::Error::other("injected write error").into());
            }
            if let SweepIntervention::Replace(count) = self.intervention
                && write == 1
            {
                self.store
                    .transaction(caller.clone(), Lane::Entities, move |unit| {
                        for n in 0..count {
                            let id = format!("due{n:03}");
                            let old = unit
                                .get(EntityKind::Context, &id)?
                                .expect("the first scan found this row");
                            let replacement = context(&id, Some(FUTURE));
                            if n % 2 == 0 {
                                unit.delete(EntityKind::Context, &id, old.revision)?;
                                let new = unit.create(replacement)?;
                                assert_eq!(new.revision, old.revision);
                                assert_ne!(new.position, old.position);
                            } else {
                                unit.update(replacement, old.revision)?;
                            }
                        }
                        Ok(())
                    })
                    .await?;
            }
            self.store.write(caller, lane, work).await
        }

        async fn write_daemon_owned(
            &self,
            _: Caller,
            _: Lane,
            _: WriteWork,
            _: Arc<dyn CommitEvidence>,
        ) -> Result<()> {
            panic!("each sweep batch uses a maintenance transaction");
        }
    }

    #[tokio::test]
    async fn context_sweep_counts_expired_rows_at_one_cutoff() {
        for expired in [0, 1, 99, 100, 101, 250] {
            let storage = FakeStorage::default();
            seed_sweep(&storage, expired).await;
            let storage = SweepStorage::new(&storage, SweepIntervention::None);
            let submitted = AtomicBool::new(false);
            let clock_advanced = AtomicBool::new(false);
            let read_clock = || {
                if clock_advanced.load(Ordering::Relaxed) {
                    "2026-01-02T01:00:01.000Z"
                } else {
                    NOW
                }
            };
            let cutoff = read_clock();
            let (removed, interruption) = sweep(
                &storage,
                caller("project"),
                cutoff,
                || {
                    if storage.writes.load(Ordering::Relaxed) > 0 {
                        clock_advanced.store(true, Ordering::Relaxed);
                    }
                    false
                },
                &submitted,
            )
            .await
            .expect("the sweep completes");
            assert_eq!(removed, expired);
            assert!(interruption.is_none());
            assert_eq!(submitted.load(Ordering::Relaxed), expired != 0);
            assert_eq!(read_clock() > FUTURE, expired != 0);
            let kept = rows(storage.store, "project", &FILTER).await;
            assert_eq!(
                kept.iter().map(|row| row.entity.id()).collect::<Vec<_>>(),
                ["equal", "future", "no-expiry"]
            );
        }
    }

    #[tokio::test]
    async fn context_sweep_continues_past_a_replaced_full_batch() {
        for replaced in [1, BATCH_SIZE] {
            let storage = FakeStorage::default();
            seed_sweep(&storage, BATCH_SIZE + 1).await;
            let intercepted = SweepStorage::new(&storage, SweepIntervention::Replace(replaced));
            let (removed, interruption) = sweep(
                &intercepted,
                caller("project"),
                NOW,
                || false,
                &AtomicBool::new(false),
            )
            .await
            .expect("the sweep completes");
            assert!(interruption.is_none());
            assert_eq!(removed, BATCH_SIZE + 1 - replaced);
            let kept = rows(&storage, "project", &FILTER).await;
            assert_eq!(kept.len(), replaced + 3);
            for (n, row) in kept[..replaced].iter().enumerate() {
                assert_eq!(row.entity, context(&format!("due{n:03}"), Some(FUTURE)));
            }
        }
    }

    #[tokio::test]
    async fn context_sweep_stop_preserves_commits_and_allows_repeat() {
        let storage = FakeStorage::default();
        seed_sweep(&storage, BATCH_SIZE + 1).await;
        let observed = SweepStorage::new(&storage, SweepIntervention::None);
        let submitted = AtomicBool::new(false);
        assert!(matches!(
            sweep(&observed, caller("project"), NOW, || true, &submitted).await,
            Err(NativeReadError::Stopping)
        ));
        assert_eq!(observed.scans.load(Ordering::Relaxed), 0);
        assert!(!submitted.load(Ordering::Relaxed));
        let (removed, interruption) = sweep(
            &observed,
            caller("project"),
            NOW,
            || observed.writes.load(Ordering::Relaxed) == 1,
            &submitted,
        )
        .await
        .expect("a write was submitted before Stop");
        assert_eq!(removed, BATCH_SIZE);
        assert!(matches!(interruption, Some(NativeReadError::Stopping)));
        assert_eq!(observed.scans.load(Ordering::Relaxed), 1);
        assert_eq!(rows(&storage, "project", &FILTER).await.len(), 4);

        let (removed, interruption) = sweep(
            &storage,
            caller("project"),
            NOW,
            || false,
            &AtomicBool::new(false),
        )
        .await
        .expect("the next call finishes the sweep");
        assert_eq!(removed, 1);
        assert!(interruption.is_none());
    }

    #[tokio::test]
    async fn context_sweep_classifies_errors_by_submission() {
        for (intervention, message, expected_removed) in [
            (SweepIntervention::FailRead(1), "scan", None),
            (SweepIntervention::FailWrite(1), "write", Some(0)),
            (SweepIntervention::FailRead(2), "scan", Some(BATCH_SIZE)),
            (SweepIntervention::FailWrite(2), "write", Some(BATCH_SIZE)),
        ] {
            let storage = FakeStorage::default();
            seed_sweep(&storage, BATCH_SIZE + 1).await;
            let fault = SweepStorage::new(&storage, intervention);
            let submitted = AtomicBool::new(false);
            let result = sweep(&fault, caller("project"), NOW, || false, &submitted).await;
            let error = if let Some(expected) = expected_removed {
                let (removed, error) = result.expect("the write may have executed");
                assert_eq!(removed, expected);
                error.expect("the sweep ended early")
            } else {
                result.expect_err("the first scan failed")
            };
            assert!(matches!(error, NativeReadError::Store(_)));
            assert!(error.to_string().contains(message));
            assert_eq!(
                submitted.load(Ordering::Relaxed),
                expected_removed.is_some()
            );
            assert_eq!(
                rows(&storage, "project", &FILTER).await.len(),
                BATCH_SIZE + 4 - expected_removed.unwrap_or(0)
            );
        }
    }
}
