//! `Job::SweepBlobs` over synthetic SQLite storage. Every data directory, row
//! and file here is made by the test. The job leaves intents for storage replay.

use std::{
    fs::{self, File},
    future::pending,
    ops::Range,
    path::PathBuf,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
    time::{Duration, SystemTime},
};

use orch_core::{
    clock::{Clock, iso_from_epoch_ms},
    store::{Entity, EntityKind, Lane, Principal, Storage, StorageExt, intents::IntentPayload},
    test_support::{assert_hermetic, make_task},
};
use orch_infra::{
    blob::{BlobError, BlobHash, DiskBlobStore},
    data_dir::{DataDir, Holder, LockKind},
    sqlite::{
        ConnectionHandle, ConnectionRole, StorageOptions, Synchronous, open_connection,
        test_support::{self, CommitControl, CommitFault},
    },
};
use tokio::sync::oneshot;

use super::*;
use crate::maintenance::{
    driver::{CheckpointTrigger, JobError, Jobs, Ran, WalSample},
    handlers::WithSweep,
    timer::Job,
};

const PROJECT: &str = "served";
const T0: i64 = 1_800_000_000_000;
const DAY: i64 = 86_400_000;
const WEEK: i64 = 7 * DAY;
const RETRY: i64 = 5 * 60_000;

fn owner() -> Caller {
    Caller {
        project: PROJECT.into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

struct At(AtomicI64);

impl Clock for At {
    fn now_ms(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }

    fn now_iso(&self) -> String {
        iso_from_epoch_ms(self.now_ms())
    }
}

/// The wrapped jobs. The sweep asks nothing of them.
struct NoJobs;

#[async_trait]
impl Jobs for NoJobs {
    async fn run(&self, job: Job) -> Result<Ran, JobError> {
        panic!("the sweep passed {job:?} on")
    }

    async fn look(&self) -> Result<WalSample, JobError> {
        panic!("the sweep does not sample the log")
    }

    async fn checkpoint(&self, _: CheckpointTrigger) -> Result<i64, JobError> {
        panic!("the sweep does not checkpoint")
    }

    async fn save_due(&self, _: Job, _: i64) -> store::Result<()> {
        panic!("the driver saves the due time, not the pass")
    }
}

fn open(
    root: &tempfile::TempDir,
    clock: Arc<At>,
) -> (Arc<DataDir>, Arc<SqliteStorage>, CommitControl) {
    let data = Arc::new(
        DataDir::acquire(
            &root.path().join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .unwrap(),
    );
    let (storage, control) = test_support::open(
        data.clone(),
        StorageOptions {
            clock,
            // Keep the pooled snapshot alive across the bounded sweep and replay.
            snapshot_idle: Duration::from_secs(120),
            ..StorageOptions::default()
        },
    )
    .unwrap();
    (data, Arc::new(storage), control)
}

/// One synthetic daemon: its storage, its exclusion and its clock.
struct Rig {
    storage: Arc<SqliteStorage>,
    data: Arc<DataDir>,
    control: CommitControl,
    clock: Arc<At>,
    exclusion: DeletionExclusion,
    // Last: the storage goes before its directory.
    root: tempfile::TempDir,
}

impl Rig {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        assert_hermetic(root.path());
        let clock = Arc::new(At(AtomicI64::new(T0)));
        let (data, storage, control) = open(&root, clock.clone());
        Self {
            storage,
            data,
            control,
            clock,
            exclusion: DeletionExclusion::default(),
            root,
        }
    }

    /// Close and reopen SQLite in this process with the same directory and clock.
    async fn restart(self) -> Self {
        let Self {
            storage,
            data,
            clock,
            root,
            ..
        } = self;
        storage.close().await.unwrap();
        drop((storage, data));
        let (data, storage, control) = open(&root, clock.clone());
        Self {
            storage,
            data,
            control,
            clock,
            exclusion: DeletionExclusion::default(),
            root,
        }
    }

    fn at(&self, now: i64) {
        self.clock.0.store(now, Ordering::SeqCst);
    }

    fn sweeper(&self) -> ObservedSweep {
        ObservedSweep {
            inner: SqliteBlobSweeper {
                storage: self.storage.clone(),
                exclusion: self.exclusion.clone(),
            },
            checking: AtomicBool::new(false),
        }
    }

    fn jobs<'a>(&'a self, sweeper: &'a dyn BlobSweeper) -> WithSweep<'a> {
        WithSweep::new(&NoJobs, sweeper, self.clock.as_ref(), owner())
    }

    fn raw(&self) -> ConnectionHandle<'_> {
        open_connection(&self.data, ConnectionRole::Writer, Synchronous::Normal).unwrap()
    }

    /// Registrations of the served project that no row names. Their hashes
    /// sort in the order of `numbers`.
    fn register(&self, numbers: Range<u32>, since: Option<i64>) {
        let conn = self.raw();
        for number in numbers {
            conn.execute(
                "INSERT INTO blobs VALUES(?1,?2,4,'disk',0,?3)",
                (PROJECT, format!("{number:064x}"), since),
            )
            .unwrap();
        }
    }

    /// The age mark of every registration, in hash order.
    fn marks(&self) -> Vec<Option<i64>> {
        let conn = self.raw();
        let mut statement = conn
            .prepare("SELECT unreferenced_since FROM blobs ORDER BY sha256")
            .unwrap();
        statement
            .query_map([], |row| row.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }

    fn hash_where(&self, sql: &'static str) -> String {
        self.raw().query_row(sql, [], |row| row.get(0)).unwrap()
    }

    /// The hashes of the pending `blob.delete` intents, oldest first.
    async fn pending(&self) -> Vec<String> {
        let view = self.storage.read(owner()).await.unwrap();
        view.read_pending_intents(0, 1_000)
            .await
            .unwrap()
            .into_iter()
            .map(|intent| {
                assert_eq!(intent.done_at, None);
                match intent.payload {
                    IntentPayload::BlobDelete { hash } => hash,
                    other => panic!("the sweep added {other:?}"),
                }
            })
            .collect()
    }

    /// What a stopped write leaves in `blobs/tmp/`, last written at `written`.
    fn temporary(&self, digit: char, written: i64) -> PathBuf {
        let path = self
            .root
            .path()
            .join("data/blobs/tmp")
            .join(digit.to_string().repeat(32));
        fs::write(&path, b"synthetic").unwrap();
        let written = SystemTime::UNIX_EPOCH + Duration::from_millis(written.unsigned_abs());
        File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(written)
            .unwrap();
        path
    }

    /// A task whose description is too long to be stored in its row.
    async fn create_task(&self, id: &'static str, fill: &'static str) {
        let mut task = make_task();
        task.id = id.into();
        task.description = fill.repeat(65_537);
        self.storage
            .transaction(owner(), Lane::Entities, move |unit| {
                unit.create(Entity::Task(Box::new(task)))?;
                Ok(())
            })
            .await
            .unwrap();
    }

    async fn delete_task(&self, id: &'static str) {
        self.storage
            .transaction(owner(), Lane::Entities, move |unit| {
                let revision = unit.get(EntityKind::Task, id)?.unwrap().revision;
                unit.delete(EntityKind::Task, id, revision)
            })
            .await
            .unwrap();
    }
}

/// Observe the real adapter's answer so a due-now committed page is distinct
/// from a due-now naming check.
struct ObservedSweep {
    inner: SqliteBlobSweeper,
    checking: AtomicBool,
}

#[async_trait]
impl BlobSweeper for ObservedSweep {
    async fn retire_page(
        &self,
        caller: Caller,
        after: Option<String>,
        now_ms: i64,
    ) -> store::Result<Retirement> {
        let result = self.inner.retire_page(caller, after, now_ms).await;
        self.checking.store(
            matches!(result, Ok(Retirement::Checking)),
            Ordering::Relaxed,
        );
        result
    }

    async fn clear_temporaries(&self, now_ms: i64) -> store::Result<Temporaries> {
        self.inner.clear_temporaries(now_ms).await
    }
}

async fn run_page(jobs: &WithSweep<'_>, sweeper: &ObservedSweep) -> Result<Ran, JobError> {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            sweeper.checking.store(false, Ordering::Relaxed);
            let ran = jobs.run(Job::SweepBlobs).await?;
            if !sweeper.checking.load(Ordering::Relaxed) {
                return Ok(ran);
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the naming observation must settle")
}

/// The next daily deadline of a completed round.
async fn due(jobs: &WithSweep<'_>, sweeper: &ObservedSweep) -> i64 {
    match run_page(jobs, sweeper).await.expect("the sweep completed") {
        Ran::Completed { next_due_at } => next_due_at,
        other => panic!("the sweep did not complete: {other:?}"),
    }
}

async fn retry_at(jobs: &WithSweep<'_>, sweeper: &ObservedSweep) -> i64 {
    match run_page(jobs, sweeper).await.expect("the sweep will retry") {
        Ran::Retry { next_due_at } => next_due_at,
        other => panic!("the sweep did not request a retry: {other:?}"),
    }
}

#[tokio::test]
async fn unreferenced_blob_is_deleted_after_seven_days() {
    let rig = Rig::new();
    let dropped = "d".repeat(65_537).into_bytes();
    let kept = "k".repeat(65_537).into_bytes();
    let object = BlobHash::of(&dropped);
    let named = BlobHash::of(&kept);
    rig.create_task("tsk_dropped", "d").await;
    rig.create_task("tsk_kept", "k").await;
    let sweeper = rig.sweeper();
    let jobs = rig.jobs(&sweeper);
    assert_eq!(due(&jobs, &sweeper).await, T0 + DAY);
    assert_eq!(rig.marks(), [None, None]);

    rig.delete_task("tsk_dropped").await;
    let unnamed = T0 + DAY;
    rig.at(unnamed);
    assert_eq!(due(&jobs, &sweeper).await, unnamed + DAY);
    assert_eq!(
        rig.marks().into_iter().flatten().collect::<Vec<_>>(),
        [unnamed]
    );
    let hash = object.to_string();
    assert_eq!(
        rig.hash_where("SELECT sha256 FROM blobs WHERE unreferenced_since IS NOT NULL"),
        hash
    );
    let disk = DiskBlobStore::open(rig.data.root()).expect("open the fixture object store");

    rig.at(unnamed + WEEK - 1);
    due(&jobs, &sweeper).await;
    assert!(
        rig.pending().await.is_empty(),
        "no deletion before seven days"
    );
    assert_eq!(rig.marks().len(), 2);
    assert_eq!(disk.get(&object).expect("bytes through grace"), dropped);

    rig.at(unnamed + WEEK);
    assert_eq!(due(&jobs, &sweeper).await, unnamed + WEEK + DAY);
    assert_eq!(rig.marks(), [None]);
    assert_eq!(rig.pending().await, std::slice::from_ref(&hash));
    // The intent is pending: nothing performed it and the object is whole.
    assert_eq!(
        disk.get(&object).expect("sweep only queued deletion"),
        dropped
    );

    // A later sweep adds no second intent and still performs none.
    rig.at(unnamed + WEEK + 1);
    due(&jobs, &sweeper).await;
    assert_eq!(rig.pending().await, std::slice::from_ref(&hash));
    assert!(disk.get(&object).is_ok());
    drop(disk);
    drop(sweeper);

    let rig = rig.restart().await;
    assert_eq!(rig.pending().await, [hash]);
    let page = replay_deletion(&rig).await;
    assert_eq!((page.scanned, page.settled, page.next), (1, 1, None));
    assert!(rig.pending().await.is_empty());
    let disk = DiskBlobStore::open(rig.data.root()).expect("open the reopened object store");
    assert!(matches!(disk.get(&object), Err(BlobError::NotFound(_))));
    assert_eq!(disk.get(&named).expect("the named object stays"), kept);
    assert_eq!(
        rig.hash_where("SELECT sha256 FROM blobs"),
        named.to_string()
    );
}

async fn replay_deletion(rig: &Rig) -> orch_infra::sqlite::PendingBlobPage {
    let through = rig
        .storage
        .highest_pending_intent(owner())
        .await
        .expect("read the pending bound")
        .expect("the sweep queued one deletion");
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let page = rig
                .storage
                .replay_pending_blob_page(owner(), 0, through, rig.clock.now_ms())
                .await
                .expect("replay the sweep's deletion");
            if !page.checking {
                break page;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the deletion replay answers")
}

#[tokio::test]
async fn an_older_snapshot_keeps_swept_blob_bytes_until_it_retires() {
    let rig = Rig::new();
    let id = "tsk_snapshot";
    let bytes = "s".repeat(65_537);
    let object = BlobHash::of(bytes.as_bytes());
    rig.create_task(id, "s").await;
    let old = rig
        .storage
        .read_bootstrap(owner())
        .await
        .expect("pin the snapshot before deletion");
    let original = old
        .snapshot()
        .get(EntityKind::Task, id)
        .await
        .expect("read the original task")
        .expect("the task exists in the old snapshot");
    let Entity::Task(task) = &original.entity else {
        panic!("the original record must be a task");
    };
    assert_eq!(task.description, bytes);

    rig.delete_task(id).await;
    let fresh = rig
        .storage
        .read_bootstrap(owner())
        .await
        .expect("open a fresh snapshot");
    assert!(
        fresh
            .snapshot()
            .get(EntityKind::Task, id)
            .await
            .expect("read after deletion")
            .is_none()
    );
    fresh.retire().await.expect("release the fresh snapshot");

    let sweeper = rig.sweeper();
    let jobs = rig.jobs(&sweeper);
    assert_eq!(due(&jobs, &sweeper).await, T0 + DAY);
    assert_eq!(rig.marks(), [Some(T0)]);
    assert!(rig.pending().await.is_empty());

    // Advance the job's clock while the actual read transaction remains pinned.
    rig.at(T0 + WEEK);
    assert_eq!(due(&jobs, &sweeper).await, T0 + WEEK + DAY);
    assert!(rig.marks().is_empty());
    let hash = object.to_string();
    assert_eq!(rig.pending().await, std::slice::from_ref(&hash));
    let page = replay_deletion(&rig).await;
    assert_eq!(
        (page.scanned, page.deferred, page.settled, page.next),
        (1, 1, 0, None)
    );
    assert_eq!(rig.pending().await, std::slice::from_ref(&hash));

    let disk = DiskBlobStore::open(rig.data.root()).expect("open the fixture object store");
    assert_eq!(
        disk.get(&object).expect("the original bytes remain"),
        bytes.as_bytes()
    );
    assert_eq!(
        old.snapshot()
            .get(EntityKind::Task, id)
            .await
            .expect("hydrate the deleted task from the old snapshot"),
        Some(original)
    );
    old.retire()
        .await
        .expect("release the snapshot's read custody");

    let page = replay_deletion(&rig).await;
    assert_eq!(
        (page.scanned, page.deferred, page.settled, page.next),
        (1, 0, 1, None)
    );
    assert!(rig.pending().await.is_empty());
    assert!(rig.marks().is_empty());
    assert!(matches!(disk.get(&object), Err(BlobError::NotFound(_))));
}

#[tokio::test]
async fn a_temporary_goes_only_when_it_is_more_than_a_day_old() {
    let rig = Rig::new();
    let left = rig.temporary('a', T0);
    let sweeper = rig.sweeper();
    let jobs = rig.jobs(&sweeper);
    rig.at(T0 + DAY);
    due(&jobs, &sweeper).await;
    assert!(left.exists());
    rig.at(T0 + DAY + 1);
    due(&jobs, &sweeper).await;
    assert!(!left.exists());
}

#[tokio::test]
async fn a_listing_advances_one_page_a_pass() {
    let rig = Rig::new();
    rig.register(0..130, None);
    let sweeper = rig.sweeper();
    let jobs = rig.jobs(&sweeper);
    assert!(matches!(
        jobs.run(Job::SweepBlobs)
            .await
            .expect("start the naming check"),
        Ran::Retry { next_due_at: T0 }
    ));
    assert!(sweeper.checking.load(Ordering::Relaxed));
    assert_eq!(rig.marks(), vec![None; 130]);
    assert_eq!(retry_at(&jobs, &sweeper).await, T0);
    assert_eq!(rig.marks(), [vec![Some(T0); 128], vec![None; 2]].concat());
    assert_eq!(due(&jobs, &sweeper).await, T0 + DAY);
    assert_eq!(rig.marks(), vec![Some(T0); 130]);

    rig.at(T0 + WEEK);
    assert_eq!(retry_at(&jobs, &sweeper).await, T0 + WEEK);
    assert_eq!(rig.marks().len(), 2);
    assert_eq!(rig.pending().await.len(), 128);
    assert_eq!(due(&jobs, &sweeper).await, T0 + WEEK + DAY);
    assert!(rig.marks().is_empty());
    assert_eq!(rig.pending().await.len(), 130);
}

#[tokio::test]
async fn a_restart_starts_at_the_head_over_what_the_pages_committed() {
    let rig = Rig::new();
    rig.register(0..130, None);
    let sweeper = rig.sweeper();
    assert_eq!(retry_at(&rig.jobs(&sweeper), &sweeper).await, T0);
    let first_marks = rig.marks();
    assert_eq!(first_marks, [vec![Some(T0); 128], vec![None; 2]].concat());
    drop(sweeper);

    // Stopped between two marking pages.
    let rig = rig.restart().await;
    rig.at(T0 + DAY);
    let sweeper = rig.sweeper();
    let jobs = rig.jobs(&sweeper);
    // The first 128 are still in their grace period. This page marks the last two.
    assert_eq!(due(&jobs, &sweeper).await, T0 + 2 * DAY);
    let marks = rig.marks();
    assert_eq!(
        marks,
        [vec![Some(T0); 128], vec![Some(T0 + DAY); 2]].concat()
    );
    assert_eq!(marks[..128], first_marks[..128]);

    // Only the first 128 are old enough to retire, so one page ends the round.
    rig.at(T0 + WEEK);
    assert_eq!(due(&jobs, &sweeper).await, T0 + WEEK + DAY);
    let first = rig.pending().await;
    assert_eq!(first.len(), 128);
    assert_eq!(rig.marks(), vec![Some(T0 + DAY); 2]);
    drop(sweeper);

    let rig = rig.restart().await;
    assert_eq!(rig.pending().await, first);
    let sweeper = rig.sweeper();
    let jobs = rig.jobs(&sweeper);
    // The head is now the two that are not seven days unnamed yet.
    assert_eq!(due(&jobs, &sweeper).await, T0 + WEEK + DAY);
    assert_eq!(rig.marks(), vec![Some(T0 + DAY); 2]);
    assert_eq!(rig.pending().await, first);
    rig.at(T0 + DAY + WEEK);
    assert_eq!(due(&jobs, &sweeper).await, T0 + 2 * DAY + WEEK);
    assert!(rig.marks().is_empty());
    let mut all = rig.pending().await;
    assert_eq!(all.len(), 130);
    all.sort();
    all.dedup();
    assert_eq!(all.len(), 130);
}

#[tokio::test]
async fn a_held_deletion_changes_nothing_keeps_the_cursor_and_is_retried() {
    let rig = Rig::new();
    rig.register(0..130, None);
    let left = rig.temporary('a', T0 - 2 * DAY);
    let sweeper = rig.sweeper();
    let jobs = rig.jobs(&sweeper);

    let backup = rig.exclusion.hold();
    assert_eq!(retry_at(&jobs, &sweeper).await, T0 + RETRY);
    assert_eq!(rig.marks(), vec![None; 130]);
    assert!(left.exists());
    drop(backup);
    assert_eq!(retry_at(&jobs, &sweeper).await, T0);
    assert!(!left.exists());

    let backup = rig.exclusion.hold();
    rig.at(T0 + 1);
    assert_eq!(retry_at(&jobs, &sweeper).await, T0 + 1 + RETRY);
    assert_eq!(rig.marks(), [vec![Some(T0); 128], vec![None; 2]].concat());
    drop(backup);
    // From the head there would be a page left, and the sweep due at once.
    assert_eq!(due(&jobs, &sweeper).await, T0 + 1 + DAY);
    assert_eq!(
        rig.marks(),
        [vec![Some(T0); 128], vec![Some(T0 + 1); 2]].concat()
    );
}

#[tokio::test]
async fn a_page_whose_commit_is_not_acknowledged_is_safe_to_ask_for_again() {
    for fault in [
        CommitFault::RolledBackUnknown,
        CommitFault::CommittedUnknown,
    ] {
        let rig = Rig::new();
        rig.register(0..2, Some(T0 - WEEK));
        let left = rig.temporary('a', T0 - 2 * DAY);
        let sweeper = rig.sweeper();
        let jobs = rig.jobs(&sweeper);
        assert!(matches!(
            jobs.run(Job::SweepBlobs)
                .await
                .expect("start the fault case's naming check"),
            Ran::Retry { next_due_at: T0 }
        ));
        assert!(sweeper.checking.load(Ordering::Relaxed));
        assert_eq!(rig.marks(), vec![Some(T0 - WEEK); 2]);
        assert!(rig.pending().await.is_empty());
        rig.control.arm(fault).expect("arm the acting commit");
        assert!(run_page(&jobs, &sweeper).await.is_err(), "{fault:?}");
        assert!(!left.exists(), "{fault:?}");
        let committed = fault == CommitFault::CommittedUnknown;
        let hashes = vec![format!("{:064x}", 0), format!("{:064x}", 1)];
        let (marks, pending) = if committed {
            (Vec::new(), hashes.clone())
        } else {
            (vec![Some(T0 - WEEK); 2], Vec::new())
        };
        assert_eq!(rig.marks(), marks, "{fault:?}");
        assert_eq!(rig.pending().await, pending, "{fault:?}");

        // An unknown commit defers retirement until the storage is reopened.
        assert_eq!(retry_at(&jobs, &sweeper).await, T0 + RETRY, "{fault:?}");
        assert_eq!(rig.marks(), marks, "{fault:?}");
        assert_eq!(rig.pending().await, pending, "{fault:?}");
        drop(sweeper);

        // Reopened, a page that rolled back is retired, and one that committed
        // gets no second intent.
        let rig = rig.restart().await;
        let sweeper = rig.sweeper();
        assert_eq!(
            due(&rig.jobs(&sweeper), &sweeper).await,
            T0 + DAY,
            "{fault:?}"
        );
        assert!(rig.marks().is_empty(), "{fault:?}");
        assert_eq!(rig.pending().await, hashes, "{fault:?}");
        drop(sweeper);

        let rig = rig.restart().await;
        let sweeper = rig.sweeper();
        assert_eq!(
            due(&rig.jobs(&sweeper), &sweeper).await,
            T0 + DAY,
            "{fault:?}"
        );
        assert!(rig.marks().is_empty(), "{fault:?}");
        assert_eq!(rig.pending().await, hashes, "{fault:?}");
    }
}

/// Forwards to the real sweeper, and never answers for a page that committed.
struct Unanswered<'a> {
    inner: &'a ObservedSweep,
    committed: Mutex<Option<oneshot::Sender<Retirement>>>,
}

#[async_trait]
impl BlobSweeper for Unanswered<'_> {
    async fn retire_page(
        &self,
        caller: Caller,
        after: Option<String>,
        now_ms: i64,
    ) -> store::Result<Retirement> {
        let done = self.inner.retire_page(caller, after, now_ms).await?;
        if matches!(done, Retirement::Page { .. }) {
            let committed = self
                .committed
                .lock()
                .expect("lock the receipt sender")
                .take()
                .expect("the committed page has a sender");
            committed.send(done).expect("send the committed page");
            pending().await
        } else {
            Ok(done)
        }
    }

    async fn clear_temporaries(&self, now_ms: i64) -> store::Result<Temporaries> {
        self.inner.clear_temporaries(now_ms).await
    }
}

#[tokio::test]
async fn a_pass_stopped_after_its_page_committed_repeats_both_steps_harmlessly() {
    let rig = Rig::new();
    rig.register(0..2, Some(T0 - WEEK));
    let left = rig.temporary('a', T0 - 2 * DAY);
    let sweeper = rig.sweeper();
    let (sent, committed) = oneshot::channel();
    let unanswered = Unanswered {
        inner: &sweeper,
        committed: Mutex::new(Some(sent)),
    };
    let jobs = rig.jobs(&unanswered);
    tokio::select! {
        result = run_page(&jobs, &sweeper) => panic!("the pass ended: {result:?}"),
        page = committed => assert_eq!(
            page.expect("receive the committed page"),
            Retirement::Page { retired: 2, next: None }
        ),
    }
    assert!(!left.exists());
    let settled = rig.pending().await;
    assert_eq!(settled.len(), 2);
    drop(jobs);
    drop(unanswered);
    drop(sweeper);

    let rig = rig.restart().await;
    let sweeper = rig.sweeper();
    assert_eq!(due(&rig.jobs(&sweeper), &sweeper).await, T0 + DAY);
    assert_eq!(rig.pending().await, settled);
}

#[tokio::test]
async fn a_refused_intent_rolls_its_page_back_and_the_sweep_keeps_its_place() {
    let rig = Rig::new();
    rig.register(0..128, None);
    rig.register(128..130, Some(T0 - WEEK));
    let sweeper = rig.sweeper();
    let jobs = rig.jobs(&sweeper);
    // Install the trigger before the observation so it can reach the acting turn.
    // The first registration and its intent are written before the refusal.
    rig.raw()
        .execute(
            "CREATE TRIGGER refuse_second BEFORE INSERT ON intents WHEN NEW.id=2
             BEGIN SELECT RAISE(ABORT,'refused'); END",
            [],
        )
        .expect("install the second-intent refusal");
    assert_eq!(retry_at(&jobs, &sweeper).await, T0);
    assert_eq!(rig.marks().len(), 130);
    assert!(run_page(&jobs, &sweeper).await.is_err());
    assert_eq!(rig.marks().len(), 130);
    assert!(rig.pending().await.is_empty());

    rig.raw()
        .execute("DROP TRIGGER refuse_second", [])
        .expect("remove the second-intent refusal");
    // The foreign schema commit invalidates the check, while the cursor survives.
    assert_eq!(retry_at(&jobs, &sweeper).await, T0 + RETRY);
    assert_eq!(rig.marks().len(), 130);
    assert!(rig.pending().await.is_empty());
    // From the head there would be a page left, and the sweep due at once.
    assert_eq!(due(&jobs, &sweeper).await, T0 + DAY);
    assert_eq!(rig.marks().len(), 128);
    assert_eq!(rig.pending().await.len(), 2);
}

/// F11: a retry diagnostic whose one-object manifest lists its entry twice.
#[tokio::test]
async fn damaged_retry_naming_marks_and_retires_nothing() {
    let rig = Rig::new();
    let chunk = serde_json::json!({ "sha256": "a".repeat(64), "size": 65_537 });
    let document = serde_json::json!({
        "v": 1,
        "blob": { "sha256": "a".repeat(64), "bytes": 65_537, "chunks": [chunk, chunk] },
    });
    rig.raw()
        .execute(
            "INSERT INTO retry_queue VALUES(?1,'tsk_damaged',1,0,?2)",
            (PROJECT, document.to_string()),
        )
        .unwrap();
    // One registration that is due and one that would be marked.
    rig.register(0..1, Some(T0 - WEEK));
    rig.register(1..2, None);
    let before = rig.marks();
    assert_eq!(before, [Some(T0 - WEEK), None]);
    let sweeper = rig.sweeper();
    let jobs = rig.jobs(&sweeper);
    assert!(run_page(&jobs, &sweeper).await.is_err());
    assert_eq!(rig.marks(), before);
    assert!(rig.pending().await.is_empty());

    // Without the damaged row the same page goes through.
    rig.storage
        .transaction(owner(), Lane::Entities, |unit| {
            unit.delete_retry("tsk_damaged")?;
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(due(&jobs, &sweeper).await, T0 + DAY);
    assert_eq!(rig.pending().await, [format!("{:064x}", 0)]);
    assert_eq!(rig.marks(), [Some(T0)]);
}
