//! Custody of a joined interactive write until its SQLite receipt settles.

use std::{
    future::poll_fn,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use orch_core::store::Lane;
use tokio::{sync::oneshot, task::JoinSet};

use super::{
    AttachedWork, Caller, Error, Inactive, NativeReadError, PublishedAttachments, RetainedWrite,
    SqliteStorage, StoreError, WriteAttempt, WriteOutcome, WriteWork,
};

pub(super) type Receipt<T> = oneshot::Receiver<Result<T, NativeReadError>>;
type Expired = (usize, Option<NativeReadError>);

/// What a producer holds for one attached write and lends to the job that owns
/// it: its reserved request key and its staged tickets. A custody dropped
/// without [`Self::settled`] was told nothing, and has to prove for itself
/// that nothing was submitted before it gives anything back.
#[doc(hidden)]
pub trait AttachmentCustody: Send {
    /// The write's outcome is known. The owning job calls this once, before it
    /// sends the receipt, whether or not anybody still waits for that.
    fn settled(self: Box<Self>, committed: bool);
}

struct ParkedAttachment {
    // This same writer owns the publication's two deletion holds on Unknown.
    write: RetainedWrite,
    custody: Box<dyn AttachmentCustody>,
}

type ParkedAttachments = Arc<Mutex<Vec<ParkedAttachment>>>;

struct AttachmentJob {
    attachment: Option<ParkedAttachment>,
    parked: ParkedAttachments,
}

impl Drop for AttachmentJob {
    fn drop(&mut self) {
        // A job lost with an outstanding writer may still settle in SQLite.
        // Keep the writer and key just as for a received Unknown.
        if let Some(attachment) = self.attachment.take() {
            self.parked
                .lock()
                .expect("parked attachment writes")
                .push(attachment);
        }
    }
}

#[derive(Default)]
pub(super) struct Writes {
    jobs: Mutex<JoinSet<()>>,
    #[cfg(test)]
    probe: probe::Slot,
    parked_attachments: ParkedAttachments,
}

impl Writes {
    pub(super) fn start<T: Send + 'static>(
        &self,
        job: impl Future<Output = Result<T, NativeReadError>> + Send + 'static,
    ) -> Receipt<T> {
        let (reply, receipt) = oneshot::channel();
        let mut jobs = self.jobs.lock().expect("native write jobs");
        while jobs.try_join_next().is_some() {}
        jobs.spawn(async move {
            let _ = reply.send(job.await);
        });
        receipt
    }

    /// Test only: end every running job the way a runtime that goes away
    /// does, dropping each answer it still owed.
    #[cfg(test)]
    pub(super) fn abort_all(&self) {
        self.jobs.lock().expect("native write jobs").abort_all();
    }

    pub(super) async fn drain(&self) {
        // Leave the set in the owner if the shutdown waiter goes away.
        #[cfg(test)]
        let outstanding = self.jobs.lock().expect("native write jobs").len();
        let wait = async {
            while poll_fn(|cx| {
                self.jobs
                    .lock()
                    .expect("native write jobs")
                    .poll_join_next(cx)
            })
            .await
            .is_some()
            {}
        };
        #[cfg(test)]
        let wait = self.probe.report_wait(wait, outstanding);
        wait.await;
    }

    pub(super) fn attached_job(
        &self,
        storage: Arc<SqliteStorage>,
        caller: Caller,
        files: PublishedAttachments,
        submission: (AttachedWork, Box<dyn AttachmentCustody>),
    ) -> Receipt<WriteAttempt> {
        let parked = self.parked_attachments.clone();
        let deadline = Instant::now() + Duration::from_millis(200);
        self.start(async move {
            let (work, custody) = submission;
            let mut job = AttachmentJob {
                attachment: Some(ParkedAttachment {
                    write: storage.retained_write(caller, Lane::Entities, Some(deadline)),
                    custody,
                }),
                parked,
            };
            let result = job
                .attachment
                .as_mut()
                .expect("an attached job starts with its writer")
                .write
                .attempt_attached(files, work)
                .await;
            // An unknown outcome stays with the job, which parks it. A refusal
            // without a receipt releases the writer and tells custody nothing.
            match result.as_ref().map(|attempt| attempt.outcome) {
                Ok(WriteOutcome::Unknown) => {}
                Ok(outcome) => {
                    if let Some(custody) =
                        job.attachment.take().map(|attachment| attachment.custody)
                    {
                        custody.settled(outcome == WriteOutcome::Committed);
                    }
                }
                Err(_) => drop(job.attachment.take()),
            }
            // Transfer custody before the job can send the receipt.
            drop(job);
            Ok(result?)
        })
    }

    pub(super) fn write_job<F>(
        &self,
        storage: Arc<SqliteStorage>,
        caller: Caller,
        run: impl FnOnce(RetainedWrite) -> F + Send + 'static,
    ) -> Receipt<WriteAttempt>
    where
        F: Future<Output = orch_core::store::Result<WriteAttempt>> + Send + 'static,
    {
        let deadline = Instant::now() + Duration::from_millis(200);
        self.start(async move {
            let write = storage.retained_write(caller, Lane::Entities, Some(deadline));
            Ok(run(write).await?)
        })
    }
}

pub(super) async fn settle<T>(
    receipt: Result<Receipt<T>, NativeReadError>,
    lost: &'static str,
) -> Result<T, NativeReadError> {
    receipt?
        .await
        .map_err(|_| StoreError::Backend(Error::other(lost)))?
}

impl Inactive {
    pub(super) fn begin_stop_agent(
        &self,
        caller: Caller,
        agent: String,
        work: WriteWork,
    ) -> Receipt<WriteAttempt> {
        let storage = self.storage.clone();
        let lifecycle = self.lifecycle.clone();
        self.transitions
            .start(async move { lifecycle.stop_agent(storage, caller, agent, work).await })
    }

    pub(super) fn begin_expiry(
        &self,
        caller: Caller,
        now: String,
    ) -> (Receipt<Expired>, Arc<AtomicBool>) {
        let submitted = Arc::new(AtomicBool::new(false));
        let seen = submitted.clone();
        let storage = self.storage.clone();
        #[cfg(test)]
        let storage = self.writes.probe.hold(storage);
        let work = self.work.clone();
        let receipt = self.writes.start(async move {
            let result = crate::maintenance::context_expiry::sweep(
                storage.as_ref(),
                caller,
                &now,
                || work.is_sealed(),
                &seen,
            )
            .await;
            #[cfg(test)]
            storage.report_settled(&result);
            result
        });
        (receipt, submitted)
    }
}

pub(super) async fn settle_expiry(
    receipt: Result<(Receipt<Expired>, Arc<AtomicBool>), NativeReadError>,
) -> Result<Expired, NativeReadError> {
    let (receipt, submitted) = receipt?;
    match receipt.await {
        Ok(result) => result,
        Err(_) => {
            let error = StoreError::Backend(Error::other("context expiry receipt lost")).into();
            if submitted.load(Ordering::Relaxed) {
                Ok((0, Some(error)))
            } else {
                Err(error)
            }
        }
    }
}

/// Test only: one owner's rendezvous with one expiry sweep and the stop that
/// follows it. Each owner holds its own, and it does nothing until a test sets
/// it.
#[cfg(test)]
pub(super) mod probe {
    use std::{
        future::{Future, poll_fn},
        pin::pin,
        sync::{Arc, Mutex, OnceLock},
        time::Duration,
    };

    use async_trait::async_trait;
    use orch_core::store::{CommitEvidence, Lane, ReadSnapshot, Result, Storage};
    use tokio::sync::{mpsc, oneshot};

    use super::super::SqliteStorage;
    use super::{Caller, NativeReadError, WriteWork, Writes};

    /// How long a held write waits for a test that never releases it.
    const HELD: Duration = Duration::from_secs(60);

    /// What the held sweep and the stop did, in the order they did it.
    #[derive(Debug, PartialEq, Eq)]
    pub(crate) enum SweepStep {
        /// The sweep passed its last seal check; storage has not seen its write.
        Held,
        /// A write drain found this many jobs and one is unfinished.
        Draining(usize),
        /// The sweep ended with this result.
        Settled(String),
        /// The stop is about to close storage.
        Closing,
    }

    struct Probe {
        steps: mpsc::UnboundedSender<SweepStep>,
        release: Mutex<Option<oneshot::Receiver<()>>>,
    }

    impl Probe {
        fn report(&self, step: SweepStep) {
            // A test that has ended no longer listens.
            let _ = self.steps.send(step);
        }
    }

    #[derive(Default)]
    pub(super) struct Slot(OnceLock<Arc<Probe>>);

    impl Slot {
        /// The sweep's storage, which holds its first write if a test asked.
        pub(super) fn hold(&self, storage: Arc<SqliteStorage>) -> Arc<HeldStorage> {
            Arc::new(HeldStorage {
                storage,
                probe: self.0.get().cloned(),
            })
        }

        /// Run a drain's own wait and report the first time it has to wait.
        pub(super) async fn report_wait(&self, wait: impl Future<Output = ()>, jobs: usize) {
            let mut wait = pin!(wait);
            let mut reported = false;
            poll_fn(|context| {
                let polled = wait.as_mut().poll(context);
                if polled.is_pending() && !reported {
                    reported = true;
                    if let Some(probe) = self.0.get() {
                        probe.report(SweepStep::Draining(jobs));
                    }
                }
                polled
            })
            .await;
        }
    }

    impl Writes {
        /// Hold this owner's next expiry write until the returned sender is
        /// used or dropped.
        pub(crate) fn hold_expiry_write(
            &self,
        ) -> (mpsc::UnboundedReceiver<SweepStep>, oneshot::Sender<()>) {
            let (steps, seen) = mpsc::unbounded_channel();
            let (release, released) = oneshot::channel();
            let probe = Arc::new(Probe {
                steps,
                release: Mutex::new(Some(released)),
            });
            assert!(
                self.probe.0.set(probe).is_ok(),
                "one rendezvous for each owner"
            );
            (seen, release)
        }

        pub(crate) fn report_closing(&self) {
            if let Some(probe) = self.probe.0.get() {
                probe.report(SweepStep::Closing);
            }
        }
    }

    pub(super) struct HeldStorage {
        storage: Arc<SqliteStorage>,
        probe: Option<Arc<Probe>>,
    }

    impl HeldStorage {
        pub(super) fn report_settled(
            &self,
            result: &std::result::Result<(usize, Option<NativeReadError>), NativeReadError>,
        ) {
            if let Some(probe) = &self.probe {
                probe.report(SweepStep::Settled(format!("{result:?}")));
            }
        }
    }

    #[async_trait]
    impl Storage for HeldStorage {
        async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>> {
            self.storage.read(caller).await
        }

        async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> Result<()> {
            if let Some(probe) = &self.probe {
                let release = probe.release.lock().expect("sweep release").take();
                if let Some(release) = release {
                    probe.report(SweepStep::Held);
                    // A dropped sender releases too, so a failed test parks nothing.
                    let _ = tokio::time::timeout(HELD, release).await;
                }
            }
            self.storage.write(caller, lane, work).await
        }

        async fn write_daemon_owned(
            &self,
            caller: Caller,
            lane: Lane,
            work: WriteWork,
            evidence: Arc<dyn CommitEvidence>,
        ) -> Result<()> {
            self.storage
                .write_daemon_owned(caller, lane, work, evidence)
                .await
        }
    }
}

/// A job that goes away owing an answer is a lost job, not a store response.
/// Every write caller and agent stop ends in `settle`; only expiry has its own.
#[cfg(test)]
mod lost_tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::Duration,
    };

    use tokio::{sync::oneshot, time::timeout};

    use super::{Receipt, settle, settle_expiry};
    use crate::container::assembly::NativeReadError;

    /// The receipt of a job whose sender was dropped before it answered.
    fn lost<T>() -> Receipt<T> {
        let (reply, receipt) = oneshot::channel();
        drop(reply);
        receipt
    }

    fn lost_store(error: &NativeReadError, text: &str) -> bool {
        matches!(error, NativeReadError::Store(_)) && error.to_string().contains(text)
    }

    const BOUND: Duration = Duration::from_secs(5);

    #[tokio::test]
    async fn a_settle_whose_job_is_lost_reports_the_given_text() {
        let lost = timeout(BOUND, settle::<u8>(Ok(lost()), "agent stop receipt lost"))
            .await
            .expect("settle answers once its sender is dropped");
        assert!(
            lost_store(
                lost.as_ref().expect_err("no answer survives the job"),
                "agent stop receipt lost"
            ),
            "{lost:?}"
        );
    }

    #[tokio::test]
    async fn a_lost_expiry_that_submitted_reports_its_lost_receipt() {
        let submitted = Arc::new(AtomicBool::new(true));
        let settled = timeout(BOUND, settle_expiry(Ok((lost(), Arc::clone(&submitted)))))
            .await
            .expect("settle_expiry answers once its sender is dropped");
        let (count, error) = settled.expect("a submitted sweep is not a refusal");
        assert_eq!(count, 0);
        assert!(
            lost_store(
                error.as_ref().expect("the lost receipt is reported"),
                "context expiry receipt lost"
            ),
            "{error:?}"
        );
        assert!(submitted.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn a_lost_expiry_that_submitted_nothing_is_refused() {
        let settled = timeout(
            BOUND,
            settle_expiry(Ok((lost(), Arc::new(AtomicBool::new(false))))),
        )
        .await
        .expect("settle_expiry answers once its sender is dropped");
        let error = settled.expect_err("nothing was submitted");
        assert!(
            lost_store(&error, "context expiry receipt lost"),
            "{error:?}"
        );
    }
}

#[cfg(test)]
mod attached_tests {
    use super::super::{
        AttachmentRead, BlobHash, BlobRetirement, CommitControl, CommitFault, ConnectionRole,
        DataDir, DeletionExclusion, DiskBlobStore, Holder, LockKind, StorageOptions, Synchronous,
        open_attachment_storage, open_connection,
    };
    use super::*;
    use orch_core::{
        store::{Entity, Principal},
        test_support::{assert_hermetic, make_task},
    };

    const CONTENT: &[u8] = b"invented staged attachment";
    const NAME: &str = "picture.png";

    const BOUND: Duration = Duration::from_secs(10);
    const SWEEP_PAGES: usize = 512;
    const GRACE_MS: i64 = 7 * 24 * 60 * 60 * 1_000;

    fn fixture(project: &tempfile::TempDir) -> (Holder, Arc<DataDir>, Caller) {
        assert_hermetic(project.path());
        let holder = Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        };
        let data = Arc::new(
            DataDir::acquire(&project.path().join("data"), &holder)
                .expect("hold invented directory"),
        );
        let caller = Caller {
            project: "attachments".into(),
            principal: Principal::Owner {
                identity: "invented-owner".into(),
            },
        };
        SqliteStorage::seed_relocation_fixture(&data, &caller.project, project.path())
            .expect("seed invented project");
        (holder, data, caller)
    }

    fn publish(
        data: &Arc<DataDir>,
        caller: &Caller,
    ) -> (
        Arc<SqliteStorage>,
        CommitControl,
        PublishedAttachments,
        DeletionExclusion,
    ) {
        let exclusion = DeletionExclusion::default();
        let (storage, faults) =
            open_attachment_storage(data.clone(), StorageOptions::default()).expect("open storage");
        let files = storage
            .publish_attachments(
                caller.clone(),
                vec![(NAME.into(), CONTENT.to_vec())],
                &exclusion,
            )
            .expect("publish copied bytes");
        (Arc::new(storage), faults, files, exclusion)
    }

    async fn assert_sweep_defers(exclusion: &DeletionExclusion) {
        // Unknown COMMIT fences the attachment writer until reconciliation.
        // Use a separate invented writer to exercise the shared deletion hold
        // without changing that fence or releasing attachment custody.
        let project = tempfile::tempdir().expect("new invented sweep project");
        let (_, data, caller) = fixture(&project);
        // An aged, unnamed registration makes the sweep actionable even if
        // the attached write rolls back or commits a now-named object.
        let candidate = b"invented unnamed object";
        let disk = DiskBlobStore::open(data.root()).expect("open invented blob directory");
        let hash = disk.put(candidate).expect("publish the sweep candidate");
        open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open invented database to seed the sweep")
            .execute(
                "INSERT INTO blobs VALUES(?1,?2,?3,'disk',0,0)",
                (&caller.project, hash.to_string(), candidate.len() as i64),
            )
            .expect("register an aged sweep candidate");
        let storage = SqliteStorage::open(data, StorageOptions::default())
            .expect("open invented sweep storage");
        tokio::time::timeout(BOUND, async {
            for _ in 0..SWEEP_PAGES {
                let page = storage
                    .retire_blob_page(caller.clone(), exclusion.clone(), None, GRACE_MS)
                    .await
                    .expect("read sweep page while publication is held");
                if page != BlobRetirement::Checking {
                    assert_eq!(page, BlobRetirement::Deferred, "held sweep must defer");
                    return;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            panic!("sweep did not settle within {SWEEP_PAGES} pages");
        })
        .await
        .expect("held sweep must settle before the deadline");
        storage.close().await.expect("close invented sweep storage");
    }

    fn assert_object_lock_held(dir: &std::path::Path) {
        let directory = std::fs::File::open(dir).expect("open the invented data directory");
        assert!(
            matches!(directory.try_lock(), Err(std::fs::TryLockError::WouldBlock)),
            "parked publication must retain the attachment directory lock"
        );
    }

    /// The token stands for what a producer holds: it is released with it.
    impl AttachmentCustody for Arc<()> {
        fn settled(self: Box<Self>, _committed: bool) {}
    }

    struct Told(Arc<Mutex<Vec<bool>>>);

    impl AttachmentCustody for Told {
        fn settled(self: Box<Self>, committed: bool) {
            self.0.lock().expect("told outcomes").push(committed);
        }
    }

    fn attached_task() -> orch_domain::Task {
        orch_domain::Task {
            attachments: Some(vec![NAME.into()]),
            ..make_task()
        }
    }

    #[tokio::test]
    async fn attached_writer_keeps_unknown_publication_and_key_after_receipt_loss() {
        for (fault, committed) in [
            (CommitFault::CommittedUnknown, true),
            (CommitFault::RolledBackUnknown, false),
        ] {
            let project = tempfile::tempdir().expect("new invented project");
            let (holder, data, caller) = fixture(&project);
            let dir = project.path().join("data");
            let (storage, faults, files, exclusion) = publish(&data, &caller);
            let writes = Writes::default();
            let key_token = Arc::new(());
            let task = attached_task();
            let id = task.id.clone();
            faults.arm(fault).expect("arm only the attached commit");
            let receipt = writes.attached_job(
                storage.clone(),
                caller.clone(),
                files,
                (
                    Box::new(move |unit| {
                        let id = task.id.clone();
                        unit.create(Entity::Task(Box::new(task)))?;
                        Ok(Some(id))
                    }),
                    Box::new(key_token.clone()),
                ),
            );
            drop(receipt);

            tokio::time::timeout(BOUND, writes.drain())
                .await
                .expect("active writes drain while the unknown entry stays parked");
            assert_eq!(
                writes
                    .parked_attachments
                    .lock()
                    .expect("parked writes")
                    .len(),
                1
            );
            assert_eq!(Arc::strong_count(&key_token), 2, "parking owns the key");
            assert_sweep_defers(&exclusion).await;
            assert_object_lock_held(&dir);
            storage.close().await.expect("close with parking present");
            drop(writes);
            assert_eq!(Arc::strong_count(&key_token), 1, "runtime end releases key");
            drop(storage);
            drop(data);

            let data = Arc::new(DataDir::acquire(&dir, &holder).expect("reacquire directory"));
            let disk = DiskBlobStore::open(data.root()).expect("open invented blob directory");
            assert_eq!(
                disk.get(&BlobHash::of(CONTENT)).expect("read full object"),
                CONTENT
            );
            let reopened =
                SqliteStorage::open(data, StorageOptions::default()).expect("reopen storage");
            let (answer, _charge) = reopened
                .read_attachment(caller.clone(), &id, NAME)
                .await
                .expect("read durable naming state");
            assert_eq!(
                answer,
                if committed {
                    AttachmentRead::Found(CONTENT.to_vec())
                } else {
                    AttachmentRead::NoTask
                },
            );
            reopened.close().await.expect("close reopened storage");
        }
    }

    #[tokio::test]
    async fn the_owning_job_tells_custody_each_known_outcome_with_nobody_waiting() {
        for (rollback, fault, expected) in [
            (false, None, vec![true]),
            (true, None, vec![false]),
            (false, Some(CommitFault::CommittedUnknown), Vec::new()),
            (false, Some(CommitFault::RolledBackUnknown), Vec::new()),
        ] {
            let project = tempfile::tempdir().expect("new invented project");
            let (_, data, caller) = fixture(&project);
            let (storage, faults, files, _exclusion) = publish(&data, &caller);
            let writes = Writes::default();
            let told = Arc::new(Mutex::new(Vec::new()));
            if let Some(fault) = fault {
                faults.arm(fault).expect("arm the attached commit");
            }
            let task = attached_task();
            let receipt = writes.attached_job(
                storage.clone(),
                caller.clone(),
                files,
                (
                    Box::new(move |unit| {
                        let id = task.id.clone();
                        unit.create(Entity::Task(Box::new(task)))?;
                        if rollback {
                            return Err(StoreError::Unrepresentable);
                        }
                        Ok(Some(id))
                    }),
                    Box::new(Told(told.clone())),
                ),
            );
            drop(receipt);
            tokio::time::timeout(BOUND, writes.drain())
                .await
                .expect("the owned write drains");
            assert_eq!(*told.lock().expect("told outcomes"), expected);
            storage.close().await.expect("close storage");
        }
    }

    #[tokio::test]
    async fn attached_writer_releases_custody_after_known_commit_or_rollback() {
        for rollback in [false, true] {
            let project = tempfile::tempdir().expect("new invented project");
            let (_, data, caller) = fixture(&project);
            let (storage, _faults, files, exclusion) = publish(&data, &caller);
            assert_sweep_defers(&exclusion).await;
            let writes = Writes::default();
            let key_token = Arc::new(());
            let task = attached_task();
            let id = task.id.clone();
            let receipt = writes.attached_job(
                storage.clone(),
                caller.clone(),
                files,
                (
                    Box::new(move |unit| {
                        let id = task.id.clone();
                        unit.create(Entity::Task(Box::new(task)))?;
                        if rollback {
                            return Err(StoreError::Unrepresentable);
                        }
                        Ok(Some(id))
                    }),
                    Box::new(key_token.clone()),
                ),
            );
            let attempt = settle(Ok(receipt), "native write receipt lost");
            let attempt = tokio::time::timeout(BOUND, attempt)
                .await
                .expect("attached write answers")
                .expect("receive known settlement");
            if rollback {
                assert_eq!(attempt.outcome, WriteOutcome::RolledBack);
                assert!(matches!(attempt.result, Err(StoreError::Unrepresentable)));
            } else {
                assert_eq!(attempt.outcome, WriteOutcome::Committed);
                attempt.result.expect("commit succeeds");
            }
            tokio::time::timeout(BOUND, writes.drain())
                .await
                .expect("known write drains");
            assert!(
                writes
                    .parked_attachments
                    .lock()
                    .expect("parked writes")
                    .is_empty(),
                "known outcomes must not park"
            );
            assert_eq!(
                Arc::strong_count(&key_token),
                1,
                "known outcome releases key"
            );
            let (answer, _charge) = storage
                .read_attachment(caller, &id, NAME)
                .await
                .expect("read durable naming state");
            assert_eq!(
                answer,
                if rollback {
                    AttachmentRead::NoTask
                } else {
                    AttachmentRead::Found(CONTENT.to_vec())
                },
            );
            storage.close().await.expect("close storage");
        }
    }

    #[tokio::test]
    async fn aborted_attached_writer_keeps_committed_unknown_publication_and_key() {
        let project = tempfile::tempdir().expect("new invented project");
        let (_, data, caller) = fixture(&project);
        let (storage, faults, files, exclusion) = publish(&data, &caller);
        let writes = Writes::default();
        let key_token = Arc::new(());
        let task = attached_task();
        let (entered, wait_for_entry) = oneshot::channel();
        let (release, wait_for_release) = std::sync::mpsc::channel();
        faults
            .arm(CommitFault::CommittedUnknown)
            .expect("arm attached commit");
        let id = task.id.clone();
        let receipt = writes.attached_job(
            storage.clone(),
            caller.clone(),
            files,
            (
                Box::new(move |unit| {
                    let id = task.id.clone();
                    unit.create(Entity::Task(Box::new(task)))?;
                    entered.send(()).expect("observe submitted callback");
                    wait_for_release
                        .recv_timeout(BOUND)
                        .expect("release callback after abort");
                    Ok(Some(id))
                }),
                Box::new(key_token.clone()),
            ),
        );
        tokio::time::timeout(BOUND, wait_for_entry)
            .await
            .expect("SQLite callback enters")
            .expect("entry observed before abort");
        writes.abort_all();
        tokio::time::timeout(BOUND, writes.drain())
            .await
            .expect("abort drains while SQLite still holds the callback");
        let error = settle(Ok(receipt), "native write receipt lost")
            .await
            .err()
            .expect("aborted job loses its receipt");
        assert!(matches!(error, NativeReadError::Store(_)));
        assert!(error.to_string().contains("native write receipt lost"));
        let mut parked = {
            let mut entries = writes.parked_attachments.lock().expect("parked writes");
            assert_eq!(
                entries.len(),
                1,
                "abort transfers custody before settlement"
            );
            entries.pop().expect("writer parked by abort")
        };
        assert_eq!(Arc::strong_count(&key_token), 2, "abort retains key");

        // Observe the original settlement through the parked writer so the
        // sweep and snapshot cannot run before the SQLite transaction ends.
        release.send(()).expect("release original SQLite callback");
        let attempt = tokio::time::timeout(BOUND, parked.write.receive())
            .await
            .expect("original write settles")
            .expect("read parked writer receipt");
        assert_eq!(attempt.outcome, WriteOutcome::Unknown);
        assert!(attempt.result.is_err());
        writes
            .parked_attachments
            .lock()
            .expect("parked writes")
            .push(parked);
        assert_sweep_defers(&exclusion).await;
        assert_object_lock_held(&project.path().join("data"));
        let disk = DiskBlobStore::open(data.root()).expect("open invented blob directory");
        assert_eq!(
            disk.get(&BlobHash::of(CONTENT)).expect("read full object"),
            CONTENT
        );
        let (answer, _charge) = storage
            .read_attachment(caller, &id, NAME)
            .await
            .expect("read durable naming state after sweep");
        assert_eq!(answer, AttachmentRead::Found(CONTENT.to_vec()));
        storage.close().await.expect("close storage");
        drop(writes);
        assert_eq!(Arc::strong_count(&key_token), 1, "runtime end releases key");
    }
}
