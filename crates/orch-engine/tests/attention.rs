//! Disk-floor evaluation with invented probes on the file reference and SQLite.

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use orch_core::store::attention::{
    Attention, AttentionFacts, AttentionFilter, DiskSubject, MAX_ATTENTION_PAGE, ResolutionReason,
};
use orch_core::store::{
    self, Caller, CommitEvidence, Lane, Principal, ReadSnapshot, Storage, StorageExt, StoreError,
    WriteWork,
};
use orch_core::test_support::{FixedClock, assert_hermetic};
use orch_engine::attention::inputs::{DiskInput, DiskProbe, SAMPLE_LIMIT};
use orch_engine::attention::persist;
use orch_engine::disk_floor::FilesystemSpace;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::test_support::{self, CommitControl, CommitFault};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_infra::storage::v2::FileStorage;
use tempfile::TempDir;
use tokio::sync::{Semaphore, oneshot};

const GIB: u64 = 1 << 30;
const MINUTE: i64 = 60_000;
/// The stored time of the oldest rows.
const T0: i64 = 1_750_000_000_000;
const PROJECT: &str = "p1";
const DATA: &str = "/synthetic/data";
const WORKSPACES: &str = "/synthetic/workspaces";
/// Bounds a wait on the test's own signals, never a delay it relies on.
const PATIENCE: std::time::Duration = std::time::Duration::from_secs(10);

struct Store {
    _root: TempDir,
    port: Arc<dyn Storage>,
}

fn data_dir(root: &Path) -> Arc<DataDir> {
    let data = DataDir::acquire(
        &root.join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    Arc::new(data)
}

fn temp_root() -> TempDir {
    let root = tempfile::tempdir().unwrap();
    assert_hermetic(root.path());
    root
}

impl Store {
    fn new(sqlite: bool) -> Self {
        let root = temp_root();
        let port: Arc<dyn Storage> = match sqlite {
            true => Arc::new(
                SqliteStorage::open(data_dir(root.path()), StorageOptions::default()).unwrap(),
            ),
            false => Arc::new(FileStorage::new(root.path())),
        };
        Self { _root: root, port }
    }

    /// SQLite that can hide the receipt of its next COMMIT.
    fn with_commit_faults() -> (Self, CommitControl) {
        let root = temp_root();
        let (storage, control) =
            test_support::open(data_dir(root.path()), StorageOptions::default()).unwrap();
        let store = Self {
            _root: root,
            port: Arc::new(storage),
        };
        (store, control)
    }

    fn evaluator(&self) -> persist::Evaluator {
        persist::Evaluator::new(self.port.clone(), principal())
    }
}

macro_rules! on_both_stores {
    ($($scenario:ident),+ $(,)?) => {$(
        mod $scenario {
            #[tokio::test]
            async fn on_files() {
                super::$scenario(super::Store::new(false)).await;
            }

            #[tokio::test]
            async fn on_sqlite() {
                super::$scenario(super::Store::new(true)).await;
            }
        }
    )+};
}

on_both_stores!(
    disk_floor_opens_and_resolves,
    an_observation_the_queue_moved_past_is_refused,
    overlapping_evaluations_measure_one_after_the_other,
    a_measurement_that_does_not_return_releases_the_queue,
    retirement_joins_a_probe_that_has_lost_its_waiter,
    the_next_probe_waits_until_rollback_settles,
);

fn principal() -> Principal {
    Principal::Owner {
        identity: "synthetic".into(),
    }
}

fn caller(project: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: principal(),
    }
}

/// Filesystems by path, which can hold a measurement until the test lets go.
struct Probe {
    spaces: Mutex<HashMap<PathBuf, (u64, u64)>>,
    calls: AtomicUsize,
    hold: Mutex<Option<oneshot::Receiver<()>>>,
    entered: Semaphore,
}

impl Probe {
    fn new() -> Self {
        Self {
            spaces: Mutex::default(),
            calls: AtomicUsize::new(0),
            hold: Mutex::default(),
            entered: Semaphore::new(0),
        }
    }

    fn set(&self, path: &str, available: u64, total: u64) {
        self.spaces
            .lock()
            .unwrap()
            .insert(path.into(), (available, total));
    }

    /// Hold the next measurement until the returned sender is used or dropped.
    fn hold_next(&self) -> oneshot::Sender<()> {
        let (release, held) = oneshot::channel();
        *self.hold.lock().unwrap() = Some(held);
        // Only the held measurement may answer the next `entered`.
        self.entered.forget_permits(usize::MAX);
        release
    }

    async fn entered(&self) {
        tokio::time::timeout(PATIENCE, self.entered.acquire())
            .await
            .expect("a measurement starts")
            .unwrap()
            .forget();
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl DiskProbe for Probe {
    async fn space(&self, path: &Path) -> io::Result<FilesystemSpace> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let held = self.hold.lock().unwrap().take();
        self.entered.add_permits(1);
        if let Some(held) = held {
            // Either way the test has let go.
            let _ = held.await;
        }
        self.spaces
            .lock()
            .unwrap()
            .get(path)
            .map(|&(available_bytes, total_bytes)| FilesystemSpace {
                available_bytes,
                total_bytes,
            })
            .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))
    }
}

struct Disk {
    probe: Arc<Probe>,
    input: DiskInput,
    clock: FixedClock,
}

impl Disk {
    fn new(path: &str) -> Self {
        let probe = Arc::new(Probe::new());
        let input = DiskInput::new(probe.clone(), path);
        Self {
            probe,
            input,
            clock: FixedClock::at(T0),
        }
    }

    async fn evaluate(
        &self,
        evaluator: &persist::Evaluator,
        subject: DiskSubject,
    ) -> store::Result<Option<Attention>> {
        evaluator
            .disk_floor(subject, async || self.input.sample(&self.clock).await)
            .await
    }

    async fn data(
        &self,
        evaluator: &persist::Evaluator,
        available: u64,
        total: u64,
    ) -> store::Result<Option<Attention>> {
        self.probe.set(DATA, available, total);
        self.clock.advance_ms(1);
        self.evaluate(evaluator, DiskSubject::DataDirectory).await
    }
}

async fn rows(storage: &dyn Storage, project: &str) -> Vec<Attention> {
    let snapshot = storage.read(caller(project)).await.unwrap();
    let page = snapshot
        .read_attention_page(AttentionFilter::All, None, MAX_ATTENTION_PAGE)
        .await
        .unwrap();
    assert!(page.next.is_none());
    page.items
}

fn resolved_for(row: Option<Attention>) -> ResolutionReason {
    row.expect("an item was written")
        .resolution
        .expect("the item is resolved")
        .reason
}

fn disk_facts(row: &Attention) -> (u64, u64) {
    match &row.facts {
        AttentionFacts::DiskFloor {
            free_bytes,
            floor_bytes,
            ..
        } => (*free_bytes, *floor_bytes),
        other => panic!("not a disk item: {other:?}"),
    }
}

async fn disk_floor_opens_and_resolves(store: Store) {
    let evaluator = store.evaluator();
    let disk = Disk::new(DATA);
    // 5 GiB is the floor of a 40 GiB filesystem, 5% that of a 200 GiB one.
    for (total, floor) in [(40 * GIB, 5 * GIB), (200 * GIB, 10 * GIB)] {
        let before = rows(store.port.as_ref(), "").await.len();
        assert_eq!(disk.data(&evaluator, floor, total).await.unwrap(), None);
        assert_eq!(rows(store.port.as_ref(), "").await.len(), before);

        let opened = disk
            .data(&evaluator, floor - 1, total)
            .await
            .unwrap()
            .expect("under the floor opens");
        assert_eq!(disk_facts(&opened), (floor - 1, floor), "total={total}");
        assert_eq!(opened.opened_at, disk.clock_now());

        // Back over the floor, but not by more than 1 GiB.
        assert_eq!(
            disk.data(&evaluator, floor + GIB, total).await.unwrap(),
            None
        );
        assert_eq!(rows(store.port.as_ref(), "").await.last(), Some(&opened));

        let resolved = disk.data(&evaluator, floor + GIB + 1, total).await.unwrap();
        assert_eq!(
            resolved_for(resolved),
            ResolutionReason::DiskSpaceRecovered,
            "total={total}"
        );
    }

    // A measurement that fails decides nothing.
    let stored = rows(store.port.as_ref(), "").await;
    disk.probe.spaces.lock().unwrap().clear();
    let failed = disk.evaluate(&evaluator, DiskSubject::DataDirectory).await;
    assert!(
        matches!(&failed, Err(error) if error.to_string().contains(DATA)),
        "{failed:?}"
    );
    assert_eq!(rows(store.port.as_ref(), "").await, stored);

    // The workspaces of a project are their own subject and filesystem.
    let workspaces = Disk::new(WORKSPACES);
    workspaces.probe.set(WORKSPACES, 0, 40 * GIB);
    workspaces.clock.set_ms(disk.clock_now());
    let subject = DiskSubject::ProjectWorkspaces {
        project: PROJECT.into(),
    };
    let opened = workspaces
        .evaluate(&evaluator, subject.clone())
        .await
        .unwrap()
        .expect("an empty workspace filesystem opens");
    assert!(matches!(
        &opened.facts,
        AttentionFacts::DiskFloor { subject: stored, .. } if *stored == subject
    ));
    assert_eq!(rows(store.port.as_ref(), "").await.len(), stored.len() + 1);
}

impl Disk {
    fn clock_now(&self) -> i64 {
        use orch_core::clock::Clock;
        self.clock.now_ms()
    }
}

async fn an_observation_the_queue_moved_past_is_refused(store: Store) {
    let evaluator = store.evaluator();
    let disk = Disk::new(DATA);
    let port = store.port.as_ref();
    let opened = disk.data(&evaluator, 0, 40 * GIB).await.unwrap().unwrap();

    // The clock steps back under the open item: the write is refused whole.
    disk.probe.set(DATA, 40 * GIB, 40 * GIB);
    disk.clock.set_ms(T0 - MINUTE);
    let early = disk.evaluate(&evaluator, DiskSubject::DataDirectory).await;
    assert!(
        matches!(&early, Err(StoreError::InvalidAttention(why)) if why == "transition time moved backwards"),
        "{early:?}"
    );
    assert_eq!(rows(port, "").await, vec![opened.clone()]);

    // The owner acknowledges while the recovery is being measured.
    disk.clock.set_ms(T0 + MINUTE);
    let release = disk.probe.hold_next();
    let mut recovery = Box::pin(disk.evaluate(&evaluator, DiskSubject::DataDirectory));
    tokio::select! {
        () = disk.probe.entered() => {},
        result = &mut recovery => panic!("did not measure: {result:?}"),
    }
    let (id, revision) = (opened.id, opened.revision);
    let acknowledged = port
        .transaction(caller(""), Lane::Entities, move |unit| {
            unit.ack_attention(id, revision, T0 + MINUTE)
        })
        .await
        .unwrap();
    release.send(()).unwrap();
    let stale = recovery.await;
    assert!(
        matches!(&stale, Err(StoreError::StaleAttentionRevision { .. })),
        "{stale:?}"
    );
    assert_eq!(rows(port, "").await, vec![acknowledged.clone()]);

    // The next measurement clears it and keeps the acknowledgement.
    let cleared = disk
        .data(&evaluator, 40 * GIB, 40 * GIB)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cleared.acknowledgement, acknowledged.acknowledgement);
    assert_eq!(
        cleared.resolution.map(|resolution| resolution.reason),
        Some(ResolutionReason::DiskSpaceRecovered)
    );
}

async fn overlapping_evaluations_measure_one_after_the_other(store: Store) {
    let evaluator = store.evaluator();
    let disk = Disk::new(DATA);
    disk.probe.set(DATA, 0, 40 * GIB);
    let release = disk.probe.hold_next();
    let mut first = Box::pin(disk.evaluate(&evaluator, DiskSubject::DataDirectory));
    let mut second = Box::pin(disk.evaluate(&evaluator, DiskSubject::DataDirectory));
    tokio::select! {
        () = disk.probe.entered() => {},
        result = &mut first => panic!("did not measure: {result:?}"),
    }
    assert!(futures::poll!(&mut second).is_pending());
    assert_eq!(disk.probe.calls(), 1, "the second waits before measuring");
    release.send(()).unwrap();
    let (first, second) = tokio::time::timeout(PATIENCE, async { tokio::join!(first, second) })
        .await
        .unwrap();
    assert!(first.unwrap().is_some(), "the first opens");
    assert_eq!(second.unwrap(), None, "the second sees it open");
    assert_eq!(disk.probe.calls(), 2);
    assert_eq!(rows(store.port.as_ref(), "").await.len(), 1);
}

async fn a_measurement_that_does_not_return_releases_the_queue(store: Store) {
    let evaluator = store.evaluator();
    let disk = Disk::new(DATA);
    disk.probe.set(DATA, 0, 40 * GIB);
    let release = disk.probe.hold_next();
    let mut hung = Box::pin(disk.evaluate(&evaluator, DiskSubject::DataDirectory));
    let mut expiry = Box::pin(evaluator.expire("", i64::MAX, 10));
    tokio::select! {
        () = disk.probe.entered() => {},
        result = &mut hung => panic!("did not measure: {result:?}"),
    }
    assert!(futures::poll!(&mut expiry).is_pending());

    // The deadline was set just before this pause; leave it a margin each way.
    let margin = std::time::Duration::from_secs(1);
    tokio::time::pause();
    tokio::time::advance(SAMPLE_LIMIT - margin).await;
    assert!(
        futures::poll!(&mut hung).is_pending(),
        "not before the limit"
    );
    tokio::time::advance(margin * 2).await;
    let late = hung.await;
    tokio::time::resume();
    assert!(
        matches!(&late, Err(error) if error.to_string().contains("timed out")),
        "{late:?}"
    );
    assert_eq!(expiry.await.unwrap(), 0);

    // The abandoned call is still out, so no second one is made.
    let refused = disk.evaluate(&evaluator, DiskSubject::DataDirectory).await;
    assert!(
        matches!(&refused, Err(error) if error.to_string().contains("has not returned")),
        "{refused:?}"
    );
    assert_eq!(disk.probe.calls(), 1);
    assert!(rows(store.port.as_ref(), "").await.is_empty());

    // Once it returns, its late answer is dropped and measuring goes on.
    release.send(()).unwrap();
    let opened = tokio::time::timeout(PATIENCE, async {
        loop {
            match disk.evaluate(&evaluator, DiskSubject::DataDirectory).await {
                Ok(row) => return row,
                Err(_) => tokio::task::yield_now().await,
            }
        }
    })
    .await
    .unwrap();
    assert!(opened.is_some());
    assert_eq!(disk.probe.calls(), 2);
}

async fn retirement_joins_a_probe_that_has_lost_its_waiter(store: Store) {
    let evaluator = store.evaluator();
    let disk = Disk::new(DATA);
    disk.probe.set(DATA, 0, 40 * GIB);
    let release = disk.probe.hold_next();
    let mut abandoned = Box::pin(disk.evaluate(&evaluator, DiskSubject::DataDirectory));
    tokio::select! {
        () = disk.probe.entered() => {},
        result = &mut abandoned => panic!("did not measure: {result:?}"),
    }
    drop(abandoned);

    let refused = disk.evaluate(&evaluator, DiskSubject::DataDirectory).await;
    assert!(
        matches!(&refused, Err(error) if error.to_string().contains("has not returned")),
        "{refused:?}"
    );
    tokio::time::timeout(PATIENCE, async {
        evaluator.retire().await;
        disk.input.retire().await;
    })
    .await
    .expect("retirement joins a probe even with the hold still in place");
    assert!(
        release.is_closed(),
        "the probe future was dropped before retirement returned"
    );
    let refused = disk.input.sample(&disk.clock).await;
    assert!(
        matches!(&refused, Err(error) if error.to_string().contains("retired")),
        "{refused:?}"
    );
    assert_eq!(disk.probe.calls(), 1);
    assert!(rows(store.port.as_ref(), "").await.is_empty());

    let replacement = store.evaluator();
    let fresh = Disk::new(DATA);
    assert!(
        fresh
            .data(&replacement, 0, 40 * GIB)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(rows(store.port.as_ref(), "").await.len(), 1);
}

struct HoldRollback {
    inner: Arc<dyn Storage>,
    first: AtomicBool,
    rolled_back: Semaphore,
    release: Semaphore,
}

#[async_trait]
impl Storage for HoldRollback {
    async fn read(&self, caller: Caller) -> store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }

    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> store::Result<()> {
        self.inner.write(caller, lane, work).await
    }

    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> store::Result<()> {
        if !self.first.swap(false, Ordering::SeqCst) {
            return self
                .inner
                .write_daemon_owned(caller, lane, work, evidence)
                .await;
        }
        let result = self
            .inner
            .write_daemon_owned(
                caller,
                lane,
                Box::new(move |unit| {
                    work(unit)?;
                    Err(orch_core::Error::other("invented rollback").into())
                }),
                evidence,
            )
            .await;
        self.rolled_back.add_permits(1);
        self.release.acquire().await.unwrap().forget();
        result
    }
}

async fn the_next_probe_waits_until_rollback_settles(store: Store) {
    let held = Arc::new(HoldRollback {
        inner: store.port.clone(),
        first: AtomicBool::new(true),
        rolled_back: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    let evaluator = persist::Evaluator::new(held.clone(), principal());
    let disk = Disk::new(DATA);
    disk.probe.set(DATA, 0, 40 * GIB);
    let mut first = Box::pin(disk.evaluate(&evaluator, DiskSubject::DataDirectory));
    let mut second = Box::pin(disk.evaluate(&evaluator, DiskSubject::DataDirectory));
    tokio::select! {
        result = tokio::time::timeout(PATIENCE, held.rolled_back.acquire()) => {
            result.expect("the first write settles").unwrap().forget();
        }
        result = &mut first => panic!("the write returned before settlement was released: {result:?}"),
    }
    assert!(rows(store.port.as_ref(), "").await.is_empty());
    assert!(futures::poll!(&mut second).is_pending());
    assert_eq!(disk.probe.calls(), 1);
    held.release.add_permits(1);

    let failed = first.await;
    assert!(
        matches!(&failed, Err(error) if error.to_string().contains("invented rollback")),
        "{failed:?}"
    );
    assert!(second.await.unwrap().is_some());
    assert_eq!(disk.probe.calls(), 2);
    assert_eq!(rows(store.port.as_ref(), "").await.len(), 1);
}

#[tokio::test]
async fn a_rolled_back_opening_leaves_nothing_and_the_next_sample_opens() {
    let (store, control) = Store::with_commit_faults();
    let evaluator = store.evaluator();
    let disk = Disk::new(DATA);
    control.arm(CommitFault::RolledBackUnknown).unwrap();
    let unknown = disk.data(&evaluator, 0, 40 * GIB).await;
    assert!(unknown.is_err(), "{unknown:?}");
    assert!(rows(store.port.as_ref(), "").await.is_empty());

    assert!(disk.data(&evaluator, 0, 40 * GIB).await.unwrap().is_some());
    assert_eq!(rows(store.port.as_ref(), "").await.len(), 1);
}
