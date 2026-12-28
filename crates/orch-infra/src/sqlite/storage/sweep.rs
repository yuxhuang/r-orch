//! The storage steps of the inactive `blobs.sweep` job (R60): adopting the
//! objects that no project registers, a page of retirements and the removal of
//! temporaries. Nothing here performs a `blob.delete` intent or unlinks a
//! published object.

use std::time::{Duration, SystemTime};

use super::*;
use crate::blob::{BlobAdoption, BlobAdoptionPass, BlobError, BlobHash, TemporarySweep};
use crate::sqlite::DeletionExclusion;
use crate::sqlite::blob_delete::orphans::{RegistrationCheck, adopt};
use crate::sqlite::blob_delete::sweep::{Retirement, retire};

/// What one retirement page did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BlobRetirement {
    /// A deletion hold is out: nothing changed.
    Deferred,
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
        let after = after
            .map(|cursor| cursor.parse::<BlobHash>())
            .transpose()
            .map_err(|_| StoreError::InvalidPage("not a blob sweep cursor".into()))?;
        port(self.owner.shared.available())?;
        let shared = self.owner.shared.clone();
        let receipt = port(self.owner.writer.submit_blob_retirement(
            Retirement::Deferred,
            move |tx| {
                retire(
                    tx,
                    &shared.disk,
                    &exclusion,
                    &caller,
                    after.as_ref(),
                    now_ms,
                )
            },
        ))?;
        let retirement = tokio::task::spawn_blocking(move || receipt.wait())
            .await
            .map_err(|_| backend("the blob retirement waiter failed"))?;
        match port(retirement)? {
            Retirement::Deferred => Ok(BlobRetirement::Deferred),
            Retirement::Page { intents, next } => Ok(BlobRetirement::Page {
                retired: intents.len(),
                next: next.map(|hash| hash.to_string()),
            }),
        }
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
        if let Some(hash) = pass.candidates.pop_front() {
            let writer = self.owner.writer.clone();
            let adopted =
                tokio::task::spawn_blocking(move || adopt(&writer, disk, caller, hash, now_ms))
                    .await
                    .map_err(|_| backend("the blob adoption worker failed"))?;
            return Ok(BlobAdoption::Object(port(adopted)?));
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
                    return Ok(BlobAdoption::Complete {
                        partial: std::mem::take(&mut pass.partial),
                    });
                };
                pass.scan = Some(scan);
                pass.partial |= page.coverage_gap;
                pass.listed.insert(page).clone()
            }
        };
        let aged = page.aged.clone();
        let unregistered = self
            .read_settled(caller, move |view| {
                let mut check = RegistrationCheck::new(view.tx, aged);
                loop {
                    if let Some(unregistered) = check.step()? {
                        return Ok(unregistered);
                    }
                }
            })
            .await?;
        pass.listed = None;
        let answer = BlobAdoption::Page {
            candidates: unregistered.len(),
            registered: page.aged.len() - unregistered.len(),
            recent: page.recent,
            unknown: page.unknown,
            missing: page.missing,
            errors: page.errors,
        };
        pass.candidates = unregistered.into();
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

    fn page(storage: &SqliteStorage) -> impl Future<Output = store::Result<BlobRetirement>> {
        storage.retire_blob_page(owner(), DeletionExclusion::default(), None, DAY)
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
