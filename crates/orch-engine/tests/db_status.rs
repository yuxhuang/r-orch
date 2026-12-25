//! The inactive `db.status` read handler over the SQLite storage (R72, R54).
//! Synthetic rows in a private temporary directory; no daemon.
#![allow(
    clippy::unwrap_used,
    reason = "helpers outside #[test] functions; clippy.toml allows unwrap only inside them"
)]

use std::{
    future::{Ready, ready},
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use orch_core::store::{
    Caller, Lane, Principal, Result, Storage, StorageExt, StoreError,
    entity::Entity,
    wal::{CheckpointCall, WalBacklog, WalStore},
};
use orch_core::test_support::{assert_hermetic, make_task};
use orch_domain::TaskStatus;
use orch_engine::db_status::{
    self, DatabaseFacts, DbStatus, DbStatusError, Facts, Missing, Origin, Outcome, Report,
    SyncMode, Unchecked, Verification,
};
use orch_infra::{
    data_dir::{DataDir, Holder, LockKind},
    sqlite::{
        ConnectionRole, DatabaseStatus, SqliteStorage, StorageOptions, Synchronous, open_connection,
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

/// The storage's own read in the engine's terms, as a daemon would hand it in.
async fn read_facts(storage: &SqliteStorage, caller: Caller) -> Result<DatabaseFacts> {
    let DatabaseStatus {
        tasks,
        schema_version,
        journal_mode,
        writer_sync,
    } = storage.database_status(caller).await?;
    Ok(DatabaseFacts {
        tasks,
        schema_version,
        journal_mode,
        writer_sync: match writer_sync {
            Synchronous::Normal => SyncMode::Normal,
            Synchronous::Full => SyncMode::Full,
        },
    })
}

async fn status(storage: &SqliteStorage) -> DbStatus {
    db_status::execute(storage, owner("synthetic"), Origin::Local, |caller| {
        read_facts(storage, caller)
    })
    .await
    .unwrap()
}

/// Facts that no default could produce.
fn synthetic_facts() -> DatabaseFacts {
    DatabaseFacts {
        tasks: 7,
        schema_version: 3,
        journal_mode: "synthetic-mode".into(),
        writer_sync: SyncMode::Full,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    Verify,
    Wal,
    Read,
    Checkpoint,
}

/// A log port and a status read that record when each is reached.
struct Observed {
    /// `None` refuses the sample.
    log: Option<WalBacklog>,
    stages: Mutex<Vec<Stage>>,
}

impl Observed {
    fn new() -> Self {
        Self::sampling(Some(WalBacklog {
            bytes: Some(4096),
            oldest_read: None,
        }))
    }

    fn sampling(log: Option<WalBacklog>) -> Self {
        Self {
            log,
            stages: Mutex::default(),
        }
    }

    fn record(&self, stage: Stage) {
        self.stages.lock().unwrap().push(stage);
    }

    fn assert_stages(&self, expected: &[Stage]) {
        assert_eq!(*self.stages.lock().unwrap(), expected);
    }

    /// A read that records the call of its factory, outside the future it makes.
    fn read(
        &self,
        answer: Result<DatabaseFacts>,
    ) -> impl FnOnce(Caller) -> Ready<Result<DatabaseFacts>> {
        move |_| {
            self.record(Stage::Read);
            ready(answer)
        }
    }
}

#[async_trait]
impl WalStore for Observed {
    fn wal_backlog(&self, _: Caller) -> Result<WalBacklog> {
        self.record(Stage::Wal);
        self.log.ok_or(StoreError::Unrepresentable)
    }
    async fn checkpoint_wal(&self, _: Caller) -> Result<CheckpointCall> {
        self.record(Stage::Checkpoint);
        Err(StoreError::Unrepresentable)
    }
}

#[tokio::test]
async fn an_empty_project_reports_no_tasks() {
    let root = tempfile::tempdir().unwrap();
    let data = data_dir(root.path());
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
    let version: u32 = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .unwrap()
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap();

    let report = status(&storage).await;

    assert_eq!(report.tasks, 0);
    assert_eq!(report.schema_version, version);
    assert_eq!(report.journal_mode, "wal");
    assert_eq!(report.writer_sync, SyncMode::Normal);
    // An absent field must be named, so that it is never read as zero or healthy.
    assert_eq!(
        report.missing,
        [
            Missing::DatabasePath,
            Missing::Sizes,
            Missing::Generation,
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

#[tokio::test]
async fn the_report_carries_the_facts_it_was_given() {
    let log = Observed::new();

    let report = db_status::execute(
        &log,
        owner("synthetic"),
        Origin::Local,
        log.read(Ok(synthetic_facts())),
    )
    .await
    .unwrap();

    assert_eq!(
        report,
        DbStatus {
            tasks: 7,
            schema_version: 3,
            journal_mode: "synthetic-mode".into(),
            writer_sync: SyncMode::Full,
            wal_backlog_bytes: Some(4096),
            oldest_read: None,
            missing: db_status::MISSING,
        }
    );
}

#[tokio::test]
async fn an_unknown_wal_backlog_stays_distinct_from_zero_regardless_of_oldest_read() {
    for bytes in [None, Some(0)] {
        for oldest_read in [None, Some(Duration::from_secs(3))] {
            let log = Observed::sampling(Some(WalBacklog { bytes, oldest_read }));

            let report = db_status::execute(
                &log,
                owner("synthetic"),
                Origin::Local,
                log.read(Ok(synthetic_facts())),
            )
            .await
            .unwrap();

            assert_eq!(
                (report.wal_backlog_bytes, report.oldest_read),
                (bytes, oldest_read)
            );
            // The log is sampled first, so the status read is not its own oldest.
            log.assert_stages(&[Stage::Wal, Stage::Read]);
        }
    }
}

#[tokio::test]
async fn a_refused_log_sample_reads_no_status() {
    let log = Observed::sampling(None);

    let error = db_status::execute(
        &log,
        owner("synthetic"),
        Origin::Local,
        log.read(Ok(synthetic_facts())),
    )
    .await
    .unwrap_err();

    assert!(matches!(
        error,
        DbStatusError::Store(StoreError::Unrepresentable)
    ));
    log.assert_stages(&[Stage::Wal]);
}

#[tokio::test]
async fn a_refused_read_is_an_error_and_not_a_zero_or_partial_report() {
    for (refusal, message) in [
        (
            StoreError::Unrepresentable,
            "input cannot be represented by storage",
        ),
        (
            StoreError::Backend(orch_core::Error::other("overloaded")),
            "overloaded",
        ),
    ] {
        let log = Observed::new();

        let error = db_status::execute(
            &log,
            owner("synthetic"),
            Origin::Local,
            log.read(Err(refusal)),
        )
        .await
        .unwrap_err();

        assert!(matches!(error, DbStatusError::Store(_)), "{error:?}");
        assert_eq!(error.to_string(), message);
        log.assert_stages(&[Stage::Wal, Stage::Read]);
    }
}

#[tokio::test]
async fn a_task_with_damaged_details_is_counted_and_latches_nothing() {
    let root = tempfile::tempdir().unwrap();
    let data = data_dir(root.path());
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
    let task_id = format!("{SENTINEL}-id");
    add_task(&storage, "synthetic", &task_id).await;
    let removed = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .unwrap()
        .execute(
            "DELETE FROM task_details WHERE project_id='synthetic' AND task_id=?1",
            [&task_id],
        )
        .unwrap();
    assert_eq!(removed, 1);

    // The status counts headers. Finding this damage is the verification's work.
    let report = status(&storage).await;

    assert_eq!(report.tasks, 1);
    assert!(storage.failure_state().failure().is_none());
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
async fn anyone_but_the_local_owner_is_refused_before_the_log_or_the_status_is_read() {
    let log = Observed::new();

    for (caller, origin) in refused_callers() {
        let what = format!("{:?} {origin:?}", caller.principal);
        let error = db_status::execute(&log, caller, origin, log.read(Ok(synthetic_facts())))
            .await
            .unwrap_err();
        assert!(matches!(error, DbStatusError::NotPermitted), "{what}");
        assert_eq!(
            error.to_string(),
            "database status is for the local owner only"
        );
    }

    log.assert_stages(&[]);
}

/// The combined read with a supplied, synthetic verification outcome.
async fn combined(storage: &SqliteStorage, verification: Verification) -> Report {
    db_status::execute_verified(
        storage,
        owner("synthetic"),
        Origin::Local,
        move || async move { verification },
        |caller| read_facts(storage, caller),
    )
    .await
    .unwrap()
}

/// Status facts with nothing left out, which no handler reports yet.
fn every_fact(wal_backlog_bytes: Option<u64>) -> Facts {
    Facts::Read(DbStatus {
        tasks: 1,
        schema_version: 1,
        journal_mode: "wal".into(),
        writer_sync: SyncMode::Normal,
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
    let log = Observed::new();
    let made = AtomicUsize::new(0);
    let polled = AtomicUsize::new(0);

    for (caller, origin) in refused_callers() {
        let what = format!("{:?} {origin:?}", caller.principal);
        let error = db_status::execute_verified(
            &log,
            caller,
            origin,
            || {
                // Counted outside the future: a future that is made and never
                // polled has still called the factory.
                made.fetch_add(1, Ordering::SeqCst);
                async {
                    polled.fetch_add(1, Ordering::SeqCst);
                    Verification::Damaged
                }
            },
            log.read(Ok(synthetic_facts())),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, DbStatusError::NotPermitted), "{what}");
        let verified = [&made, &polled].map(|count| count.load(Ordering::SeqCst));
        assert_eq!(verified, [0, 0], "{what}: factory, polls");
        log.assert_stages(&[]);
    }
}

#[tokio::test]
async fn damage_is_reported_without_reading_any_status_fact() {
    let log = Observed::new();

    let report = db_status::execute_verified(
        &log,
        owner("synthetic"),
        Origin::Local,
        || async { Verification::Damaged },
        log.read(Ok(synthetic_facts())),
    )
    .await
    .unwrap();

    assert_eq!(report.outcome(), Outcome::Damaged);
    assert_eq!(report.verification, Verification::Damaged);
    assert!(matches!(report.status, Facts::NotRead), "{report:?}");
    log.assert_stages(&[]);
}

#[tokio::test]
async fn the_verification_ends_before_the_first_status_read() {
    let log = Observed::new();

    db_status::execute_verified(
        &log,
        owner("synthetic"),
        Origin::Local,
        || async {
            tokio::task::yield_now().await;
            log.record(Stage::Verify);
            COMPLETE_WALK
        },
        log.read(Ok(synthetic_facts())),
    )
    .await
    .unwrap();

    log.assert_stages(&[Stage::Verify, Stage::Wal, Stage::Read]);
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

#[tokio::test]
async fn the_status_is_the_later_read_and_the_verification_keeps_what_it_found() {
    let root = tempfile::tempdir().unwrap();
    let storage = open(root.path());
    add_task(&storage, "synthetic", "tsk_a").await;
    let verification = Verification::Finished {
        findings: 2,
        unchecked: &[Unchecked::Blobs],
    };
    let storage = &storage;

    let report = db_status::execute_verified(
        storage,
        owner("synthetic"),
        Origin::Local,
        || ready(verification),
        |caller| async move {
            // Commit after verification and before admitting the status snapshot.
            add_task(storage, "synthetic", "tsk_after").await;
            read_facts(storage, caller).await
        },
    )
    .await
    .unwrap();

    assert_eq!(report.verification, verification);
    assert_eq!(report.outcome(), Outcome::Faulty);
    let Facts::Read(status) = report.status else {
        panic!("{:?}", report.status);
    };
    assert_eq!(status.tasks, 2);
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
        let log = Observed::new();
        let verification = Verification::Finished {
            findings,
            unchecked: &[],
        };
        let refusal = StoreError::Backend(orch_core::Error::other("overloaded"));

        let report = db_status::execute_verified(
            &log,
            owner("synthetic"),
            Origin::Local,
            move || async move { verification },
            log.read(Err(refusal)),
        )
        .await
        .unwrap();

        assert_eq!(report.outcome(), expected);
        assert_eq!(report.verification, verification);
        let Facts::Failed(StoreError::Backend(error)) = &report.status else {
            panic!("{report:?}");
        };
        assert_eq!(error.to_string(), "overloaded");
        log.assert_stages(&[Stage::Wal, Stage::Read]);
    }
}
