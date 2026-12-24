//! The inactive `db.status` read handler over the SQLite storage (R72, R54).
//! Synthetic rows in a private temporary directory; no daemon.
#![allow(
    clippy::unwrap_used,
    reason = "helpers outside #[test] functions; clippy.toml allows unwrap only inside them"
)]

use std::{
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use orch_core::store::{
    Caller, CommitEvidence, Lane, Principal, ReadSnapshot, Result, Storage, StorageExt, StoreError,
    WriteWork,
    entity::Entity,
    wal::{WalBacklog, WalStore},
};
use orch_core::test_support::{assert_hermetic, make_task};
use orch_domain::TaskStatus;
use orch_engine::db_status::{
    self, DbStatus, DbStatusError, Facts, Missing, Origin, Outcome, Report, Unchecked, Verification,
};
use orch_infra::{
    data_dir::{DataDir, Holder, LockKind},
    sqlite::{
        ConnectionRole, FailureSource, SqliteStorage, StorageOptions, Synchronous, open_connection,
    },
};

const SENTINEL: &str = "private-sentinel";

fn caller_of(project: &str, principal: Principal) -> Caller {
    Caller {
        project: project.into(),
        principal,
    }
}

fn owner(project: &str) -> Caller {
    caller_of(
        project,
        Principal::Owner {
            identity: format!("{SENTINEL}-owner"),
        },
    )
}

fn data_dir(root: &Path) -> Arc<DataDir> {
    assert_hermetic(root);
    Arc::new(
        DataDir::acquire(
            &root.join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .unwrap(),
    )
}

fn open(root: &Path) -> SqliteStorage {
    SqliteStorage::open(data_dir(root), StorageOptions::default()).unwrap()
}

async fn add_task(storage: &SqliteStorage, project: &str, id: &str) {
    add_task_as(storage, project, id, TaskStatus::Todo).await;
}

async fn add_task_as(storage: &SqliteStorage, project: &str, id: &str, status: TaskStatus) {
    let mut task = make_task();
    task.status = status;
    task.id = id.into();
    task.title = format!("{SENTINEL}-title");
    task.created_at = "2026-01-01T00:00:00.000Z".into();
    task.updated_at = task.created_at.clone();
    storage
        .transaction(owner(project), Lane::Entities, move |unit| {
            unit.create(Entity::Task(Box::new(task))).map(|_| ())
        })
        .await
        .unwrap();
}

async fn status(storage: &SqliteStorage) -> DbStatus {
    db_status::execute(storage, storage, owner("synthetic"), Origin::Local)
        .await
        .unwrap()
}

#[tokio::test]
async fn an_empty_project_reports_no_tasks() {
    let root = tempfile::tempdir().unwrap();
    let storage = open(root.path());

    let report = status(&storage).await;

    assert_eq!(report.tasks, 0);
    // An absent field must be named, so that it is never read as zero or healthy.
    assert_eq!(
        report.missing,
        [
            Missing::DatabasePath,
            Missing::Sizes,
            Missing::SchemaVersion,
            Missing::Generation,
            Missing::JournalAndSyncModes,
            Missing::FreeSpaceAndFloor,
            Missing::OtherRowCounts,
            Missing::MaintenanceJobRuns,
            Missing::ImportRecord,
            Missing::LegacyChanges,
        ]
    );
}

#[tokio::test]
async fn counts_every_task_of_the_callers_project_and_no_other() {
    let root = tempfile::tempdir().unwrap();
    let storage = open(root.path());
    add_task(&storage, "synthetic", "tsk_a").await;
    add_task_as(&storage, "synthetic", "tsk_b", TaskStatus::Done).await;
    add_task_as(&storage, "synthetic", "tsk_c", TaskStatus::Failed).await;
    add_task(&storage, "synthetic-other", "tsk_other").await;

    let report = status(&storage).await;

    assert_eq!(report.tasks, 3);
}

#[tokio::test]
async fn the_report_carries_no_stored_id_title_or_identity() {
    let root = tempfile::tempdir().unwrap();
    let storage = open(root.path());
    add_task(&storage, "synthetic", &format!("{SENTINEL}-id")).await;

    let report = status(&storage).await;

    assert_eq!(report.tasks, 1);
    assert!(!format!("{report:?}").contains(SENTINEL), "{report:?}");
}

#[tokio::test]
async fn the_statuss_own_snapshot_is_not_reported_as_the_oldest_read() {
    let root = tempfile::tempdir().unwrap();
    let storage = open(root.path());

    let alone = status(&storage).await;
    let held = storage.read(owner("synthetic")).await.unwrap();
    let beside_a_read = status(&storage).await;
    drop(held);

    assert_eq!(alone.oldest_read, None);
    assert!(beside_a_read.oldest_read.is_some());
}

#[tokio::test]
async fn the_log_backlog_is_the_one_the_port_reports() {
    let root = tempfile::tempdir().unwrap();
    let storage = open(root.path());
    add_task(&storage, "synthetic", "tsk_a").await;
    let expected = storage.wal_backlog(owner("synthetic")).unwrap().bytes;

    let report = status(&storage).await;

    assert!(expected.is_some_and(|bytes| bytes > 0), "{expected:?}");
    assert_eq!(report.wal_backlog_bytes, expected);
}

#[derive(Clone, Copy)]
enum OnSnapshot {
    Open,
    Refuse,
    InsertLateTask,
}

#[derive(Debug, PartialEq, Eq)]
enum Stage {
    Verify,
    Wal,
    OpenSnapshot,
    SnapshotOpened,
    Write,
    DaemonWrite,
    Checkpoint,
}

/// Observe the ports without replacing the snapshot's SQLite reads.
struct Observed {
    inner: SqliteStorage,
    on_snapshot: OnSnapshot,
    wal_sample: Option<WalBacklog>,
    stages: Mutex<Vec<Stage>>,
}

impl Observed {
    fn new(inner: SqliteStorage, on_snapshot: OnSnapshot) -> Self {
        Self {
            inner,
            on_snapshot,
            wal_sample: None,
            stages: Mutex::default(),
        }
    }

    fn record(&self, stage: Stage) {
        self.stages.lock().unwrap().push(stage);
    }

    fn assert_stages(&self, expected: &[Stage]) {
        assert_eq!(*self.stages.lock().unwrap(), expected);
    }
}

#[async_trait]
impl Storage for Observed {
    async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>> {
        self.record(Stage::OpenSnapshot);
        if matches!(self.on_snapshot, OnSnapshot::Refuse) {
            return Err(StoreError::Backend(orch_core::Error::other("overloaded")));
        }
        let snapshot = self.inner.read(caller).await?;
        self.record(Stage::SnapshotOpened);
        if matches!(self.on_snapshot, OnSnapshot::InsertLateTask) {
            add_task(&self.inner, "synthetic", "tsk_late").await;
        }
        Ok(snapshot)
    }
    async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> Result<()> {
        self.record(Stage::Write);
        Err(StoreError::Unrepresentable)
    }
    async fn write_daemon_owned(
        &self,
        _: Caller,
        _: Lane,
        _: WriteWork,
        _: Arc<dyn CommitEvidence>,
    ) -> Result<()> {
        self.record(Stage::DaemonWrite);
        Err(StoreError::Unrepresentable)
    }
}

#[async_trait]
impl WalStore for Observed {
    fn wal_backlog(&self, caller: Caller) -> Result<WalBacklog> {
        self.record(Stage::Wal);
        match self.wal_sample {
            Some(sample) => Ok(sample),
            None => self.inner.wal_backlog(caller),
        }
    }
    async fn checkpoint_wal(&self, _: Caller) -> Result<orch_core::store::wal::CheckpointCall> {
        self.record(Stage::Checkpoint);
        Err(StoreError::Unrepresentable)
    }
}

#[tokio::test]
async fn the_count_comes_from_one_snapshot_and_nothing_is_written() {
    let root = tempfile::tempdir().unwrap();
    let inner = open(root.path());
    add_task(&inner, "synthetic", "tsk_a").await;
    let storage = Observed::new(inner, OnSnapshot::InsertLateTask);

    let report = db_status::execute(&storage, &storage, owner("synthetic"), Origin::Local)
        .await
        .unwrap();

    assert_eq!(report.tasks, 1);
    storage.assert_stages(&[Stage::Wal, Stage::OpenSnapshot, Stage::SnapshotOpened]);
}

#[tokio::test]
async fn an_unknown_wal_backlog_stays_distinct_from_zero_regardless_of_oldest_read() {
    for bytes in [None, Some(0)] {
        for oldest_read in [None, Some(Duration::from_secs(3))] {
            let root = tempfile::tempdir().unwrap();
            let inner = open(root.path());
            add_task(&inner, "synthetic", "tsk_a").await;
            let mut storage = Observed::new(inner, OnSnapshot::Open);
            storage.wal_sample = Some(WalBacklog { bytes, oldest_read });

            let report = db_status::execute(&storage, &storage, owner("synthetic"), Origin::Local)
                .await
                .unwrap();

            assert_eq!(
                (report.wal_backlog_bytes, report.oldest_read),
                (bytes, oldest_read)
            );
            assert_eq!(report.tasks, 1);
            storage.assert_stages(&[Stage::Wal, Stage::OpenSnapshot, Stage::SnapshotOpened]);
        }
    }
}

#[tokio::test]
async fn snapshot_refusal_after_a_wal_sample_returns_only_the_refusal() {
    let root = tempfile::tempdir().unwrap();
    let storage = Observed::new(open(root.path()), OnSnapshot::Refuse);

    let error = db_status::execute(&storage, &storage, owner("synthetic"), Origin::Local)
        .await
        .unwrap_err();

    assert!(matches!(
        error,
        DbStatusError::Store(StoreError::Backend(_))
    ));
    assert_eq!(error.to_string(), "overloaded");
    storage.assert_stages(&[Stage::Wal, Stage::OpenSnapshot]);
}

#[tokio::test]
async fn a_failed_task_list_after_opening_the_snapshot_returns_only_the_storage_error() {
    let root = tempfile::tempdir().unwrap();
    let data = data_dir(root.path());
    let inner = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
    let task_id = format!("{SENTINEL}-id");
    add_task(&inner, "synthetic", &task_id).await;
    // Leave one task countable but make the list fail when it loads that task.
    let removed = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .unwrap()
        .execute(
            "DELETE FROM task_details WHERE project_id='synthetic' AND task_id=?1",
            [&task_id],
        )
        .unwrap();
    assert_eq!(removed, 1);
    let state = inner.failure_state();
    assert!(state.failure().is_none());
    let storage = Observed::new(inner, OnSnapshot::Open);

    let error = db_status::execute(&storage, &storage, owner("synthetic"), Origin::Local)
        .await
        .unwrap_err();

    assert!(matches!(
        error,
        DbStatusError::Store(StoreError::Backend(_))
    ));
    assert_eq!(error.to_string(), "storage_unavailable");
    storage.assert_stages(&[Stage::Wal, Stage::OpenSnapshot, Stage::SnapshotOpened]);
    assert_eq!(
        state.failure().unwrap().source,
        FailureSource::Reader,
        "the reader must have observed the damaged task during the list"
    );
}

/// A storage that only counts how often it is reached.
#[derive(Default)]
struct Untouched(AtomicUsize);

impl Untouched {
    fn reached<T>(&self) -> Result<T> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(StoreError::Unrepresentable)
    }
}

#[async_trait]
impl Storage for Untouched {
    async fn read(&self, _: Caller) -> Result<Box<dyn ReadSnapshot>> {
        self.reached()
    }
    async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> Result<()> {
        self.reached()
    }
    async fn write_daemon_owned(
        &self,
        _: Caller,
        _: Lane,
        _: WriteWork,
        _: Arc<dyn CommitEvidence>,
    ) -> Result<()> {
        self.reached()
    }
}

#[async_trait]
impl WalStore for Untouched {
    fn wal_backlog(&self, _: Caller) -> Result<orch_core::store::wal::WalBacklog> {
        self.reached()
    }
    async fn checkpoint_wal(&self, _: Caller) -> Result<orch_core::store::wal::CheckpointCall> {
        self.reached()
    }
}

/// Every caller and origin that is not the local owner.
fn refused_callers() -> Vec<(Caller, Origin)> {
    let worker = caller_of(
        "synthetic",
        Principal::Worker {
            identity: "worker".into(),
        },
    );
    let task = caller_of(
        "synthetic",
        Principal::Task {
            identity: "task".into(),
            task: "tsk_a".into(),
            run: "run_a".into(),
            lineage: "lineage".into(),
            epoch: 1,
        },
    );
    let mut refused = Vec::new();
    for origin in [Origin::Local, Origin::Mcp, Origin::Agent, Origin::Remote] {
        refused.push((worker.clone(), origin));
        refused.push((task.clone(), origin));
    }
    for origin in [Origin::Mcp, Origin::Agent, Origin::Remote] {
        refused.push((owner("synthetic"), origin));
    }
    refused
}

#[tokio::test]
async fn anyone_but_the_local_owner_is_refused_before_storage_is_reached() {
    let refused = refused_callers();
    let storage = Untouched::default();

    for (caller, origin) in refused {
        let what = format!("{:?} {origin:?}", caller.principal);
        let error = db_status::execute(&storage, &storage, caller, origin)
            .await
            .unwrap_err();
        assert!(matches!(error, DbStatusError::NotPermitted), "{what}");
        assert_eq!(
            error.to_string(),
            "database status is for the local owner only"
        );
    }

    assert_eq!(storage.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_storage_failure_is_an_error_and_not_an_empty_report() {
    let storage = Untouched::default();

    let error = db_status::execute(&storage, &storage, owner("synthetic"), Origin::Local)
        .await
        .unwrap_err();

    assert!(matches!(
        error,
        DbStatusError::Store(StoreError::Unrepresentable)
    ));
    assert_eq!(storage.0.load(Ordering::SeqCst), 1);
}

/// The combined read with a supplied, synthetic verification outcome.
async fn combined<S: Storage + WalStore>(storage: &S, verification: Verification) -> Report {
    db_status::execute_verified(
        storage,
        storage,
        owner("synthetic"),
        Origin::Local,
        move || async move { verification },
    )
    .await
    .unwrap()
}

/// Status facts with nothing left out, which no handler reports yet.
fn every_fact(wal_backlog_bytes: Option<u64>) -> Facts {
    Facts::Read(DbStatus {
        tasks: 1,
        wal_backlog_bytes,
        oldest_read: None,
        missing: &[],
    })
}

const COMPLETE_WALK: Verification = Verification::Finished {
    findings: 0,
    unchecked: &[],
};

#[tokio::test]
async fn anyone_but_the_local_owner_is_refused_before_verification_and_storage() {
    let storage = Untouched::default();
    let made = AtomicUsize::new(0);
    let polled = AtomicUsize::new(0);

    for (caller, origin) in refused_callers() {
        let what = format!("{:?} {origin:?}", caller.principal);
        let error = db_status::execute_verified(&storage, &storage, caller, origin, || {
            // Counted outside the future: a future that is made and never
            // polled has still called the factory.
            made.fetch_add(1, Ordering::SeqCst);
            async {
                polled.fetch_add(1, Ordering::SeqCst);
                Verification::Damaged
            }
        })
        .await
        .unwrap_err();
        assert!(matches!(error, DbStatusError::NotPermitted), "{what}");
        let reached = [&made, &polled, &storage.0].map(|count| count.load(Ordering::SeqCst));
        assert_eq!(reached, [0, 0, 0], "{what}: factory, polls, storage");
    }
}

#[tokio::test]
async fn damage_is_reported_without_reading_any_status_fact() {
    let storage = Untouched::default();

    let report = combined(&storage, Verification::Damaged).await;

    assert_eq!(report.outcome(), Outcome::Damaged);
    assert_eq!(report.verification, Verification::Damaged);
    assert!(matches!(report.status, Facts::NotRead), "{report:?}");
    assert_eq!(storage.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn the_verification_ends_before_the_first_status_read() {
    let root = tempfile::tempdir().unwrap();
    let storage = Observed::new(open(root.path()), OnSnapshot::Open);

    db_status::execute_verified(
        &storage,
        &storage,
        owner("synthetic"),
        Origin::Local,
        || async {
            tokio::task::yield_now().await;
            storage.record(Stage::Verify);
            COMPLETE_WALK
        },
    )
    .await
    .unwrap();

    storage.assert_stages(&[
        Stage::Verify,
        Stage::Wal,
        Stage::OpenSnapshot,
        Stage::SnapshotOpened,
    ]);
}

#[tokio::test]
async fn no_verification_is_clean_beside_the_status_reported_today() {
    let root = tempfile::tempdir().unwrap();
    let storage = open(root.path());
    add_task(&storage, "synthetic", "tsk_a").await;
    let finished = |findings, unchecked| Verification::Finished {
        findings,
        unchecked,
    };
    let cases = [
        (Verification::NotRun, Outcome::Incomplete),
        (Verification::FindingLimit { findings: 0 }, Outcome::Faulty),
        (Verification::FindingLimit { findings: 3 }, Outcome::Faulty),
        (Verification::KeyLimit { findings: 0 }, Outcome::Incomplete),
        (Verification::KeyLimit { findings: 1 }, Outcome::Faulty),
        (
            Verification::Unfinished { findings: 0 },
            Outcome::Incomplete,
        ),
        (Verification::Unfinished { findings: 2 }, Outcome::Faulty),
        (finished(1, &[]), Outcome::Faulty),
        (finished(1, &[Unchecked::Blobs]), Outcome::Faulty),
        (finished(0, &[Unchecked::Blobs]), Outcome::Incomplete),
        // The walk is complete, but R72 fields are still missing.
        (COMPLETE_WALK, Outcome::Incomplete),
    ];

    for (verification, expected) in cases {
        let report = combined(&storage, verification).await;

        assert_eq!(report.outcome(), expected, "{verification:?}");
        assert_eq!(report.verification, verification);
        let Facts::Read(status) = report.status else {
            panic!("{verification:?}: {:?}", report.status);
        };
        assert_eq!(status.tasks, 1);
        assert_eq!(status.missing, db_status::MISSING);
    }
}

#[test]
fn clean_needs_every_status_fact_and_a_complete_walk_without_findings() {
    let outcome = |verification, status| {
        Report {
            verification,
            status,
        }
        .outcome()
    };
    // For each known backlog the two walks differ in the finding count alone.
    for wal in [Some(0), Some(4096)] {
        for (findings, expected) in [(0, Outcome::Clean), (1, Outcome::Faulty)] {
            let walk = Verification::Finished {
                findings,
                unchecked: &[],
            };
            assert_eq!(
                outcome(walk, every_fact(wal)),
                expected,
                "{wal:?}, findings {findings}"
            );
        }
    }

    // Each control takes one thing away from the clean report.
    assert_eq!(
        outcome(COMPLETE_WALK, every_fact(None)),
        Outcome::Incomplete
    );
    let Facts::Read(mut status) = every_fact(Some(0)) else {
        unreachable!()
    };
    status.missing = &[Missing::Sizes];
    assert_eq!(
        outcome(COMPLETE_WALK, Facts::Read(status)),
        Outcome::Incomplete
    );
    assert_eq!(
        outcome(COMPLETE_WALK, Facts::Failed(StoreError::Unrepresentable)),
        Outcome::Incomplete
    );
    assert_eq!(outcome(COMPLETE_WALK, Facts::NotRead), Outcome::Incomplete);
    for unchecked in [
        &[Unchecked::OtherRows],
        &[Unchecked::ForeignKeys],
        &[Unchecked::Invariants],
        &[Unchecked::Blobs],
    ] {
        let walk = Verification::Finished {
            findings: 0,
            unchecked,
        };
        assert_eq!(outcome(walk, every_fact(Some(0))), Outcome::Incomplete);
    }
    for walk in [
        Verification::NotRun,
        Verification::KeyLimit { findings: 0 },
        Verification::Unfinished { findings: 0 },
    ] {
        assert_eq!(outcome(walk, every_fact(Some(0))), Outcome::Incomplete);
    }
    assert_eq!(
        outcome(
            Verification::FindingLimit { findings: 0 },
            every_fact(Some(0))
        ),
        Outcome::Faulty
    );
    assert_eq!(
        outcome(Verification::Damaged, every_fact(Some(0))),
        Outcome::Damaged
    );
}

#[tokio::test]
async fn a_failed_status_read_keeps_the_findings_and_is_never_clean() {
    for (findings, expected) in [(0, Outcome::Incomplete), (2, Outcome::Faulty)] {
        let root = tempfile::tempdir().unwrap();
        let storage = Observed::new(open(root.path()), OnSnapshot::Refuse);
        let verification = Verification::Finished {
            findings,
            unchecked: &[],
        };

        let report = combined(&storage, verification).await;

        assert_eq!(report.outcome(), expected);
        assert_eq!(report.verification, verification);
        let Facts::Failed(StoreError::Backend(error)) = &report.status else {
            panic!("{report:?}");
        };
        assert_eq!(error.to_string(), "overloaded");
        storage.assert_stages(&[Stage::Wal, Stage::OpenSnapshot]);
    }
}
