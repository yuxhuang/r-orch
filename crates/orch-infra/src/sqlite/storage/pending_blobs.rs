//! One page of the storage-owned blob deletion replay (R28). The walk over the
//! pages belongs to the engine's maintenance module.

use std::sync::Arc;

use super::{
    ReadView, Result, SqliteStorage,
    sweep::{NamingOutcome, NamingTask},
};
use crate::blob::BlobError;
use crate::sqlite::blob_delete::{
    names::{Candidate, Candidates, Check, WINDOW, blobs_ceiling},
    submit_covered_blob_delete,
};
use crate::sqlite::{BlobDeleteOutcome, SqliteError, intents::Intents};
use orch_core::store::{
    self, Caller, StoreError,
    intents::{Intent, IntentKind},
};
use rusqlite::params;
use tokio::sync::oneshot;

const PAGE_SIZE: usize = 16;

/// The timer's Stop fence for each synchronous replay submission.
pub trait BlobReplayFence: Clone + Send + Sync + 'static {
    /// Hold admission open for one transfer to a storage worker.
    fn permit(&self) -> Option<impl Sized + '_>;
}

impl BlobReplayFence for () {
    fn permit(&self) -> Option<impl Sized + '_> {
        Some(())
    }
}

pub(super) fn hand_in<T>(fence: &impl BlobReplayFence, submit: impl FnOnce() -> T) -> Option<T> {
    let _permit = fence.permit()?;
    Some(submit())
}

pub(super) fn replay_stopping() -> StoreError {
    super::backend("blob replay is stopping")
}

pub(super) struct DeletionWindow {
    project: String,
    through: u64,
    end: u64,
    after: u64,
    walk: Option<NamingTask>,
    check: Option<Arc<Check>>,
}

/// What one page did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct PendingBlobPage {
    /// A naming observation is pending. Retry without advancing the cursor.
    pub checking: bool,
    /// The walk stopped conservatively. Pending intents remain for the next walk.
    pub incomplete: bool,
    pub scanned: usize,
    pub settled: usize,
    pub deferred: usize,
    pub refused: usize,
    pub unconfirmed: usize,
    /// The cursor of the next page. `None`: nothing through the sample is left.
    pub next: Option<u64>,
}

// Preserve the reader's failure classification and enrich only its ordinary
// reply. The locator contains no payload or backend diagnostics.
fn pending_read_error(
    error: StoreError,
    unreadable: &mut oneshot::Receiver<Option<u64>>,
) -> StoreError {
    if matches!(
        &error,
        StoreError::Backend(orch_core::Error::Domain(orch_domain::DomainError::Other(
            reason,
        ))) if reason == "SQLite storage operation failed"
    ) && let Ok(id) = unreadable.try_recv()
    {
        let reason = match id {
            Some(id) => format!("unreadable_pending_intent {id}"),
            None => "unreadable_pending_intent".into(),
        };
        return StoreError::InvalidIntent(reason);
    }
    error
}

impl SqliteStorage {
    /// Observe replay admission, the actual read and the deletion writer turn.
    /// Read and settlement observers may hold their respective storage workers.
    #[cfg(any(test, feature = "test-support"))]
    pub fn observe_blob_replay(
        &self,
        observer: impl Fn(crate::sqlite::test_support::BlobReplayPoint) + Send + Sync + 'static,
    ) {
        *self
            .owner
            .blob_replay_observer
            .lock()
            .expect("install the synthetic blob replay observer") = Some(Arc::new(observer));
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(in crate::sqlite) fn blob_replay_observer(
        &self,
    ) -> Option<crate::sqlite::test_support::BlobReplayObserver> {
        self.owner
            .blob_replay_observer
            .lock()
            .expect("read the synthetic blob replay observer")
            .clone()
    }

    pub(super) async fn read_blob_page<T: Send + 'static>(
        &self,
        fence: &impl BlobReplayFence,
        caller: Caller,
        read: impl FnOnce(&ReadView<'_, '_>) -> Result<T> + Send + 'static,
    ) -> store::Result<T> {
        self.read_settled_with(caller, read, |request| {
            hand_in(fence, || self.queue_read(request)).ok_or_else(replay_stopping)??;
            #[cfg(any(test, feature = "test-support"))]
            if let Some(observe) = self.blob_replay_observer() {
                observe(crate::sqlite::test_support::BlobReplayPoint::ReadSubmitted);
            }
            Ok(())
        })
        .await
    }

    /// The highest ID of the project's pending intents, of every kind: where a
    /// walk that starts now ends. Only an owner may ask.
    pub async fn highest_pending_intent(&self, caller: Caller) -> store::Result<Option<u64>> {
        super::outbound::owner(&caller)?;
        let project = caller.project.clone();
        self.read_settled(caller, move |view| {
            let highest: Option<i64> = view.tx.query_row(
                "SELECT max(id) FROM intents WHERE project_id=?1 AND done_at IS NULL",
                [&project],
                |row| row.get(0),
            )?;
            Ok(highest.map(i64::unsigned_abs))
        })
        .await
    }

    /// Read a settled owner-only page in the sampled ID range `(after, through]`.
    /// The fence covers submission and the read settles before an intent can be acted on.
    pub async fn read_pending_intents_through(
        &self,
        caller: Caller,
        after: u64,
        through: u64,
        limit: usize,
        fence: impl BlobReplayFence,
    ) -> store::Result<Vec<Intent>> {
        super::outbound::owner(&caller)?;
        let (report_unreadable, mut unreadable) = oneshot::channel();
        self.read_settled_with(
            caller,
            move |view| {
                Intents::new(view.tx, view.caller).list_pending_intents_through(
                    after,
                    through,
                    limit,
                    |id| {
                        let _ = report_unreadable.send(id);
                    },
                )
            },
            |request| {
                hand_in(&fence, || self.queue_read(request))
                    .ok_or_else(|| super::backend("pending intent read is stopping"))?
            },
        )
        .await
        .map_err(|error| pending_read_error(error, &mut unreadable))
    }

    /// Replays the hash-based blob deletions among at most 16 pending intents of
    /// the project, with IDs above `after` and not above `through`, as its
    /// owner. File-reference deletions are outside this pass. A decoded row
    /// that stays pending is counted and passed. An unreadable row aborts the
    /// whole page before any deletion is submitted.
    pub async fn replay_pending_blob_page(
        &self,
        caller: Caller,
        after: u64,
        through: u64,
        now_ms: i64,
    ) -> store::Result<PendingBlobPage> {
        self.replay_pending_blob_page_fenced(caller, after, through, now_ms, ())
            .await
    }

    /// As above, with the timer's Stop permit acquired for every storage hand-in.
    /// The permit is held only through synchronous submission. A closed
    /// fence ends the page after any previously accepted receipt has settled.
    pub async fn replay_pending_blob_page_fenced(
        &self,
        caller: Caller,
        after: u64,
        through: u64,
        now_ms: i64,
        fence: impl BlobReplayFence,
    ) -> store::Result<PendingBlobPage> {
        super::outbound::owner(&caller)?;
        let Ok(mut window) = self.owner.blob_deletion.try_lock() else {
            return Ok(PendingBlobPage {
                checking: true,
                ..Default::default()
            });
        };
        let matches = |active: &DeletionWindow| {
            active.project == caller.project && active.through == through && active.after == after
        };
        if window.as_ref().is_some_and(|active| !matches(active)) {
            *window = None;
        }
        if window.is_none() {
            #[cfg(any(test, feature = "test-support"))]
            if let Some(observe) = self.blob_replay_observer() {
                tokio::task::spawn_blocking(move || {
                    observe(crate::sqlite::test_support::BlobReplayPoint::BeforeFirstRead);
                })
                .await
                .expect("the first-read observation returned");
            }
            let project = caller.project.clone();
            let batch = self
                .read_blob_page(&fence, caller.clone(), move |view| {
                    if blobs_ceiling(view.tx)? {
                        return Ok(None);
                    }
                    let mut candidates = Vec::new();
                    if candidates.try_reserve_exact(WINDOW).is_err() {
                        return Ok(None);
                    }
                    let mut statement = view.tx.prepare_cached(
                        "SELECT id, CASE WHEN json_valid(payload) THEN
                               CASE WHEN json_type(payload,'$.hash')='text'
                                         AND octet_length(json_extract(payload,'$.hash'))=64
                                    THEN json_extract(payload,'$.hash') END END
                     FROM intents
                     WHERE project_id=?1 AND id>?2 AND id<=?3
                       AND done_at IS NULL AND kind='blob.delete'
                     ORDER BY id LIMIT ?4",
                    )?;
                    let mut rows = statement.query(params![
                        project,
                        i64::try_from(after).unwrap_or(i64::MAX),
                        i64::try_from(through).unwrap_or(i64::MAX),
                        WINDOW as i64,
                    ])?;
                    let mut last = after;
                    let mut count = 0;
                    while let Some(row) = rows.next()? {
                        let id: i64 = row.get(0)?;
                        last = id as u64;
                        count += 1;
                        if let Some(hash) = row.get::<_, Option<String>>(1)?
                            && let Ok(hash) = hash.parse()
                        {
                            candidates.push(Candidate { id, hash });
                        }
                    }
                    let end = if count == WINDOW { last } else { through };
                    Ok(Some((end, candidates)))
                })
                .await?;
            let Some((end, candidates)) = batch else {
                return Ok(PendingBlobPage {
                    incomplete: true,
                    ..Default::default()
                });
            };
            let walk = (!candidates.is_empty()).then(|| {
                NamingTask::start(
                    self,
                    caller.clone(),
                    Candidates::Rows(Arc::new(candidates)),
                    None,
                    fence.clone(),
                )
            });
            *window = Some(DeletionWindow {
                project: caller.project.clone(),
                through,
                end,
                after,
                walk,
                check: None,
            });
        }
        let active = window.as_mut().expect("selected a pending deletion window");
        if let Some(walk) = &mut active.walk {
            match walk.ready().await {
                Ok(None) => {
                    return Ok(PendingBlobPage {
                        checking: true,
                        ..Default::default()
                    });
                }
                Ok(Some(NamingOutcome::Complete(check))) => {
                    active.check = Some(check);
                    active.walk = None;
                }
                Ok(Some(NamingOutcome::Deferred | NamingOutcome::Ceiling)) => {
                    *window = None;
                    return Ok(PendingBlobPage {
                        incomplete: true,
                        ..Default::default()
                    });
                }
                Err(error) => {
                    *window = None;
                    return Err(error);
                }
            }
        }
        let end = active.end;
        let check = active.check.clone();
        // Wait for the worker to release its read custody before submitting
        // any deletion. The performer still rechecks all live naming rows.
        let (report_unreadable, mut unreadable) = oneshot::channel();
        #[cfg(any(test, feature = "test-support"))]
        let observe_read = self.blob_replay_observer();
        let rows = self
            .read_blob_page(&fence, caller.clone(), move |view| {
                #[cfg(any(test, feature = "test-support"))]
                if let Some(observe) = observe_read {
                    observe(crate::sqlite::test_support::BlobReplayPoint::Reading);
                }
                Intents::new(view.tx, view.caller).list_pending_intents_through(
                    after,
                    end,
                    PAGE_SIZE,
                    |id| {
                        let _ = report_unreadable.send(id);
                    },
                )
            })
            .await
            .map_err(|error| pending_read_error(error, &mut unreadable))?;
        let mut page = PendingBlobPage::default();
        let mut last = after;
        for row in rows {
            page.scanned += 1;
            last = row.id;
            let kind = row.payload.kind();
            if kind != IntentKind::BlobDelete || !kind.repeats_after_restart() {
                continue;
            }
            let who = caller.clone();
            let coverage = check.clone();
            let Some(submission) = hand_in(&fence, || {
                submit_covered_blob_delete(self, who, row.id, now_ms, coverage)
            }) else {
                *window = None;
                page.incomplete = true;
                return Ok(page);
            };
            let receipt = match submission {
                Ok(receipt) => receipt,
                Err(_) => {
                    page.refused += 1;
                    continue;
                }
            };
            #[cfg(any(test, feature = "test-support"))]
            if let Some(observe) = self.blob_replay_observer() {
                observe(crate::sqlite::test_support::BlobReplayPoint::Submitted(
                    row.id,
                ));
            }
            match tokio::task::spawn_blocking(move || receipt.wait()).await {
                Ok(Ok(BlobDeleteOutcome::NamingInvalid)) => {
                    *window = None;
                    page.incomplete = true;
                    page.deferred += 1;
                    return Ok(page);
                }
                Ok(Ok(BlobDeleteOutcome::Deferred)) => page.deferred += 1,
                Ok(Ok(_)) => page.settled += 1,
                Ok(Err(SqliteError::EntityPublication(
                    BlobError::Corrupt(_) | BlobError::TooLarge { .. },
                ))) => page.refused += 1,
                Ok(Err(_)) | Err(_) => page.unconfirmed += 1,
            }
        }
        // A short page ends the listing, and so does reaching the sample.
        page.next = if page.scanned == PAGE_SIZE && last < end {
            active.after = last;
            Some(last)
        } else {
            *window = None;
            (end < through).then_some(end)
        };
        Ok(page)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blob::{BlobHash, BlobReferences, DiskBlobStore};
    use crate::data_dir::DataDir;
    use crate::sqlite::{
        ConnectionRole, Lane, Result, StorageOptions, Synchronous, blob_delete::ObjectLock,
        migrations, open_connection, test_data,
    };
    use orch_core::store::{Principal, intents::IntentPayload};
    use rusqlite::Transaction;
    use std::{fs, path::PathBuf, sync::Arc, time::Duration};

    const NOW: i64 = 100;

    fn owner() -> Caller {
        Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    struct Project {
        storage: SqliteStorage,
        data: Arc<DataDir>,
        _temp: tempfile::TempDir,
    }

    impl Project {
        fn new() -> Self {
            let (temp, data) = test_data();
            let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
                .expect("open invented database");
            migrations::migrate(&data, &mut conn).expect("migrate invented database");
            conn.execute(
                "INSERT INTO projects VALUES ('p','p','synthetic','active',0,1)",
                [],
            )
            .expect("add invented project");
            drop(conn);
            let data = Arc::new(data);
            Self {
                storage: Self::open(&data),
                data,
                _temp: temp,
            }
        }

        fn open(data: &Arc<DataDir>) -> SqliteStorage {
            SqliteStorage::open(data.clone(), StorageOptions::default())
                .expect("open invented storage")
        }

        async fn restart(&mut self) {
            self.storage.close().await.expect("close invented storage");
            self.storage = Self::open(&self.data);
        }

        fn write<T: Send + 'static>(
            &self,
            work: impl FnOnce(&Transaction<'_>) -> Result<T> + Send + 'static,
        ) -> T {
            self.storage
                .owner
                .writer
                .submit(Lane::Maintenance, None, work)
                .expect("admit fixture write")
                .wait()
                .expect("commit fixture write")
        }

        fn disk(&self) -> DiskBlobStore {
            DiskBlobStore::open(self.data.root()).expect("open invented object tree")
        }

        fn object(&self, hash: &BlobHash) -> PathBuf {
            let name = hash.to_string();
            self.data
                .database_path()
                .with_file_name("blobs")
                .join("sha256")
                .join(&name[..2])
                .join(&name[2..4])
                .join(name)
        }

        fn nominate(&self, hash: &BlobHash) -> u64 {
            let hash = hash.to_string();
            self.write(move |tx| {
                Ok(Intents::new(tx, &owner())
                    .add_intent(&IntentPayload::BlobDelete { hash }, NOW)?
                    .id)
            })
        }

        fn other_rows(&self, count: usize) {
            self.write(move |tx| {
                let caller = owner();
                let mut intents = Intents::new(tx, &caller);
                for index in 0..count {
                    intents.add_intent(
                        &IntentPayload::WorkspaceRemove {
                            task: format!("synthetic-{index}"),
                        },
                        NOW,
                    )?;
                }
                Ok(())
            });
        }

        /// One row of the served project as stored, without decoding it.
        fn stored(&self, id: u64) -> (String, Option<i64>) {
            self.write(move |tx| {
                Ok(tx.query_row(
                    "SELECT payload, done_at FROM intents WHERE project_id='p' AND id=?1",
                    [id as i64],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?)
            })
        }

        fn object_bytes(&self, hash: &BlobHash) -> Vec<u8> {
            fs::read(self.object(hash)).expect("read a preserved object")
        }

        async fn pending(&self) -> Vec<u64> {
            self.storage
                .read_settled(owner(), |view| view.router.list_pending_intents(0, 100))
                .await
                .expect("read all fixture intents")
                .into_iter()
                .map(|row| row.id)
                .collect()
        }

        async fn sample(&self) -> Option<u64> {
            self.storage
                .highest_pending_intent(owner())
                .await
                .expect("sample invented project")
        }

        async fn page(&self, after: u64, through: u64) -> PendingBlobPage {
            loop {
                let page = self
                    .storage
                    .replay_pending_blob_page(owner(), after, through, NOW + 1)
                    .await
                    .expect("replay one page of the invented project");
                if !page.checking {
                    return page;
                }
                tokio::task::yield_now().await;
            }
        }

        async fn close(&self) {
            self.storage.close().await.expect("close invented storage");
        }
    }

    #[tokio::test]
    async fn bad_first_mixed_backlog() {
        let f = Project::new();
        let bad = f.disk().put(b"original").expect("publish first object");
        let good = f.disk().put(b"healthy").expect("publish later object");
        let bad_id = f.nominate(&bad);
        f.other_rows(1);
        f.nominate(&good);
        fs::write(f.object(&bad), b"wrong bytes").expect("damage the first synthetic object");

        assert_eq!(
            f.page(0, bad_id + 2).await,
            PendingBlobPage {
                scanned: 3,
                settled: 1,
                refused: 1,
                ..Default::default()
            }
        );
        assert_eq!(f.pending().await, [bad_id, bad_id + 1]);
        assert_eq!(
            fs::read(f.object(&bad)).expect("preserved bytes"),
            b"wrong bytes"
        );
        assert!(!f.object(&good).exists());
        f.close().await;
    }

    #[tokio::test]
    async fn duplicate_across_pages_and_restart() {
        let mut f = Project::new();
        let hash = f.disk().put(b"same hash").expect("publish synthetic bytes");
        let first = f.nominate(&hash);
        f.other_rows(PAGE_SIZE - 1);
        let second = f.nominate(&hash);
        assert_eq!(second, first + PAGE_SIZE as u64);

        let page = f.page(0, second).await;
        assert_eq!((page.scanned, page.settled), (PAGE_SIZE, 1));
        assert_eq!(page.next, Some(PAGE_SIZE as u64));
        assert!(!f.object(&hash).exists());

        // The cursor is not stored: the next start begins at 0 again.
        f.restart().await;
        let page = f.page(0, second).await;
        assert_eq!((page.scanned, page.settled), (PAGE_SIZE, 1));
        assert_eq!(page.next, None);
        assert!(!f.pending().await.contains(&second));
        f.close().await;
    }

    #[tokio::test]
    async fn an_unresolved_page_hands_back_its_cursor() {
        let f = Project::new();
        let bad = f.disk().put(b"first object").expect("publish first object");
        f.nominate(&bad);
        fs::write(f.object(&bad), b"damaged").expect("damage first synthetic object");
        f.other_rows(PAGE_SIZE - 1);
        let late = f.disk().put(b"late").expect("publish late object");
        let late_id = f.nominate(&late);

        assert_eq!(
            f.page(0, late_id).await,
            PendingBlobPage {
                scanned: PAGE_SIZE,
                refused: 1,
                next: Some(PAGE_SIZE as u64),
                ..Default::default()
            }
        );
        assert_eq!(
            f.page(PAGE_SIZE as u64, late_id).await,
            PendingBlobPage {
                scanned: 1,
                settled: 1,
                ..Default::default()
            }
        );
        assert!(!f.object(&late).exists());
        f.close().await;
    }

    #[tokio::test]
    async fn rows_above_the_sample_are_neither_performed_nor_counted() {
        let f = Project::new();
        let early = f.disk().put(b"early").expect("publish sampled object");
        let early_id = f.nominate(&early);
        assert_eq!(f.sample().await, Some(early_id));
        let late = f.disk().put(b"later").expect("publish later object");
        let late_id = f.nominate(&late);
        f.other_rows(PAGE_SIZE);

        assert_eq!(
            f.page(0, early_id).await,
            PendingBlobPage {
                scanned: 1,
                settled: 1,
                ..Default::default()
            }
        );
        assert!(f.pending().await.contains(&late_id));
        assert!(f.object(&late).exists());
        f.close().await;
    }

    #[tokio::test]
    async fn a_page_decodes_only_the_callers_pending_rows_inside_its_bounds() {
        let f = Project::new();
        f.other_rows(1); // 1: at the cursor, so below the page
        let first = f.disk().put(b"first").expect("publish the first object");
        let second = f.disk().put(b"second").expect("publish the second object");
        assert_eq!(f.nominate(&first), 2);
        f.other_rows(1); // 3: finished, inside the page's ID bounds
        assert_eq!(f.nominate(&second), 4); // 4: the sample
        let late = f.disk().put(b"late").expect("publish the late object");
        assert_eq!(f.nominate(&late), 5); // 5: above the sample
        f.write(|tx| {
            tx.execute(
                "INSERT INTO projects VALUES ('q','q','other','active',0,1)",
                [],
            )?;
            let other = Caller {
                project: "q".into(),
                ..owner()
            };
            let mut intents = Intents::new(tx, &other);
            for index in 0..3 {
                intents.add_intent(
                    &IntentPayload::WorkspaceRemove {
                        task: format!("other-{index}"),
                    },
                    NOW,
                )?;
            }
            Intents::new(tx, &owner()).finish_intent(3, NOW)?;
            // Every row outside the page is unreadable: decoding one fails it.
            tx.execute(
                "UPDATE intents SET payload='not a payload'
                 WHERE (project_id='p' AND id IN (1,3,5)) OR project_id='q'",
                [],
            )?;
            Ok(())
        });

        let bounded = f
            .storage
            .read_pending_intents_through(owner(), 1, 4, PAGE_SIZE, ())
            .await
            .expect("decode only the owner's pending rows in bounds");
        assert_eq!(bounded.iter().map(|row| row.id).collect::<Vec<_>>(), [2, 4]);
        assert!(matches!(
            f.storage.read_pending_intents_through(owner(), 4, 5, PAGE_SIZE, ()).await,
            Err(StoreError::InvalidIntent(locator)) if locator == "unreadable_pending_intent 5"
        ));

        assert_eq!(
            f.page(1, 4).await,
            PendingBlobPage {
                scanned: 2,
                settled: 2,
                ..Default::default()
            }
        );
        assert!(!f.object(&first).exists());
        assert!(!f.object(&second).exists());
        assert_eq!(f.stored(3), ("not a payload".to_string(), Some(NOW)));
        assert_eq!(f.stored(5), ("not a payload".to_string(), None));
        assert_eq!(f.object_bytes(&late), b"late");
        f.close().await;
    }

    #[tokio::test]
    async fn a_sample_that_ends_a_full_page_asks_for_no_further_page() {
        let f = Project::new();
        f.other_rows(PAGE_SIZE);
        let through = PAGE_SIZE as u64;
        f.other_rows(1);

        assert_eq!(
            f.page(0, through).await,
            PendingBlobPage {
                scanned: PAGE_SIZE,
                ..Default::default()
            }
        );
        f.close().await;
    }

    #[tokio::test]
    async fn the_sample_is_the_highest_pending_id_of_the_callers_project() {
        let f = Project::new();
        assert_eq!(f.sample().await, None);
        f.other_rows(3);
        f.write(|tx| {
            Intents::new(tx, &owner()).finish_intent(3, NOW)?;
            tx.execute(
                "INSERT INTO projects VALUES ('q','q','other','active',0,1)",
                [],
            )?;
            let other = Caller {
                project: "q".into(),
                ..owner()
            };
            let mut intents = Intents::new(tx, &other);
            for index in 0..5 {
                intents.add_intent(
                    &IntentPayload::WorkspaceRemove {
                        task: format!("other-{index}"),
                    },
                    NOW,
                )?;
            }
            Ok(())
        });

        assert_eq!(f.sample().await, Some(2));
        f.close().await;
    }

    #[tokio::test]
    async fn only_the_owner_samples_and_replays() {
        let f = Project::new();
        f.other_rows(1);
        let worker = Caller {
            project: "p".into(),
            principal: Principal::Worker {
                identity: "synthetic".into(),
            },
        };

        assert!(matches!(
            f.storage.highest_pending_intent(worker.clone()).await,
            Err(store::StoreError::Unrepresentable)
        ));
        assert!(matches!(
            f.storage
                .replay_pending_blob_page(worker.clone(), 0, 1, NOW)
                .await,
            Err(store::StoreError::Unrepresentable)
        ));
        assert!(matches!(
            f.storage
                .read_pending_intents_through(worker, 0, 1, PAGE_SIZE, ())
                .await,
            Err(store::StoreError::Unrepresentable)
        ));
        f.close().await;
    }

    #[tokio::test]
    async fn intervening_republication_survives() {
        let mut f = Project::new();
        let bytes = b"republished bytes";
        let hash = f.disk().put(bytes).expect("initial publication");
        let first = f.nominate(&hash);
        let stale = f.nominate(&hash);
        assert_eq!(f.page(0, first).await.settled, 1);
        assert!(!f.object(&hash).exists());
        f.restart().await;
        let disk = f.disk();
        let republished = f.write(move |tx| {
            let hash = disk.put(bytes).expect("republish synthetic bytes");
            BlobReferences::register_published(tx, "p", &hash, bytes.len() as i64, NOW)
                .expect("register the intervening publication");
            Ok(hash)
        });
        assert_eq!(republished, hash);
        assert_eq!(f.page(0, stale).await.settled, 1);
        assert!(!f.pending().await.contains(&stale));
        assert_eq!(f.disk().get(&hash).expect("read republished bytes"), bytes);
        f.close().await;
    }

    #[tokio::test]
    async fn held_exclusion_defers_without_waiting() {
        let f = Project::new();
        let hash = f
            .disk()
            .put(b"held bytes")
            .expect("publish synthetic bytes");
        let id = f.nominate(&hash);
        let hold = ObjectLock::hold_of(&f.data).expect("hold the same object exclusion");
        let report = tokio::time::timeout(Duration::from_secs(5), f.page(0, id))
            .await
            .expect("replay answers before the hold is released");
        assert_eq!(report.deferred, 1);
        assert_eq!(f.pending().await, [id]);
        assert!(f.object(&hash).exists());
        drop(hold);
        assert_eq!(f.page(0, id).await.settled, 1);
        assert!(f.pending().await.is_empty());
        assert!(!f.object(&hash).exists());
        f.close().await;
    }
}
