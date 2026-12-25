//! The startup dispatch policy (R44) over the inactive SQLite adapter, through
//! real reopens, including an interrupted start after schema migration.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use async_trait::async_trait;

use orch_core::store;
use orch_engine::maintenance::dispatch::{
    DataOrigin, SavedDispatch, StartupDispatch, start as start_dispatch,
};
use orch_infra::sqlite::test_support::CommitFault;
use orch_infra::sqlite::{
    ConnectionRole, DueJob, SavedDispatchStore, Synchronous, open_connection,
};
use tokio::time::{sleep, timeout};

use super::support::*;

/// How long a refused admission is asked again.
const ADMISSION: Duration = Duration::from_secs(60);

/// The policy's port over the SQLite adapter. It holds no value of its own.
struct SqliteDispatch(SavedDispatchStore);

impl SqliteDispatch {
    fn open(real: &Real) -> Self {
        Self(real.storage.saved_dispatch(owner()).unwrap())
    }
}

#[async_trait]
impl SavedDispatch for SqliteDispatch {
    async fn load(&self) -> store::Result<Option<bool>> {
        let deadline = Instant::now() + ADMISSION;
        loop {
            match self.0.load().await {
                Err(error) if overloaded(&error) && Instant::now() < deadline => {
                    sleep(Duration::from_millis(10)).await;
                }
                loaded => return loaded,
            }
        }
    }

    async fn save(&self, enabled: bool) -> store::Result<()> {
        self.0.save(enabled).await
    }
}

/// One start by new objects over the database as it is.
async fn start(
    real: &Real,
    origin: DataOrigin,
    migrated: bool,
    override_enabled: Option<bool>,
) -> store::Result<StartupDispatch> {
    let saved = SqliteDispatch::open(real);
    start_dispatch(&saved, origin, migrated, override_enabled).await
}

async fn ordinary_start(real: &Real) -> store::Result<StartupDispatch> {
    start(real, DataOrigin::Existing, false, None).await
}

fn returned(startup: StartupDispatch) -> (bool, &'static str) {
    (startup.enabled, startup.reason.as_str())
}

#[tokio::test]
async fn a_migration_persists_off_before_the_first_policy_start() {
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{
            SqliteStorage, StorageOptions,
            migrations::{DiskSpace, SHIPPED_STEPS, apply_migrations},
        },
    };
    use std::sync::Arc;

    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("data");
    let acquire = || {
        Arc::new(
            DataDir::acquire(
                &path,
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
    };
    let data = acquire();
    let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let space = DiskSpace {
        available: u64::MAX,
        total: 0,
    };
    apply_migrations(
        &data,
        &mut conn,
        &SHIPPED_STEPS[..SHIPPED_STEPS.len() - 1],
        space,
    )
    .unwrap();
    conn.execute("INSERT INTO daemon_config VALUES('dispatch','on',1)", [])
        .unwrap();
    apply_migrations(&data, &mut conn, &SHIPPED_STEPS, space).unwrap();
    // Discard the migrating start before it can run the startup policy.
    drop(conn);
    drop(data);

    for expected in [false, true] {
        let storage = SqliteStorage::open(acquire(), StorageOptions::default()).unwrap();
        let saved = SqliteDispatch(storage.saved_dispatch(owner()).unwrap());
        let startup = tokio::time::timeout(
            ADMISSION,
            start_dispatch(&saved, DataOrigin::Existing, false, None),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(returned(startup), (expected, "saved"));
        if !expected {
            saved.save(true).await.unwrap();
        }
        drop(saved);
        storage.close().await.unwrap();
    }
}

/// Every `daemon_config` row, read by a reader of the test's own. Nothing read
/// here reaches the policy.
fn config_rows(real: &Real) -> BTreeMap<String, (String, i64)> {
    let reader = open_connection(&real.data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
    let mut statement = reader
        .prepare("SELECT key, value, revision FROM daemon_config")
        .unwrap();
    statement
        .query_map([], |row| Ok((row.get(0)?, (row.get(1)?, row.get(2)?))))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// A database with both due times saved, and every row it then holds. None of
/// them is the dispatch row.
async fn seeded() -> (Real, BTreeMap<String, (String, i64)>) {
    let real = Real::new();
    {
        let due = real.storage.due_times(owner()).unwrap();
        due.save(DueJob::ExpireRequestKeys, T0 + 1).await.unwrap();
        due.save(DueJob::PerformIntents, T0 + 2).await.unwrap();
    }
    let neighbours = config_rows(&real);
    assert_eq!(
        neighbours.keys().collect::<Vec<_>>(),
        [
            "lineage",
            "maintenance/intents.perform",
            "maintenance/request_keys.expire"
        ]
    );
    (real, neighbours)
}

/// The other rows are as `neighbours` has them, and the dispatch row holds
/// `value` at `revision`.
#[track_caller]
fn holds(
    real: &Real,
    neighbours: &BTreeMap<String, (String, i64)>,
    value: &str,
    revision: i64,
    what: &str,
) {
    let mut rows = config_rows(real);
    let dispatch = rows.remove("dispatch");
    assert_eq!(&rows, neighbours, "{what}");
    assert_eq!(dispatch, Some((value.to_owned(), revision)), "{what}");
}

/// What one step of the sequence does.
#[derive(Debug, Clone, Copy)]
enum Act {
    /// A start: the origin, whether it migrated, the flag, and what it returns.
    Start(DataOrigin, bool, Option<bool>, (bool, &'static str)),
    /// The owner switches dispatch.
    Save(bool),
}

#[tokio::test]
async fn sqlite_reopens_resume_the_saved_dispatch_state_and_keep_each_reset() {
    use Act::{Save, Start};
    use DataOrigin::{Existing, Import, Restore};
    const REOPEN: bool = true;
    const SAME: bool = false;
    let resumes = |enabled| Start(Existing, false, None, (enabled, "saved"));
    let steps = [
        (
            SAME,
            Start(Existing, false, None, (false, "no saved state")),
            "off",
            1,
        ),
        (SAME, Save(true), "on", 2),
        (REOPEN, resumes(true), "on", 2),
        (
            REOPEN,
            Start(Restore, false, None, (false, "restore")),
            "off",
            3,
        ),
        (REOPEN, resumes(false), "off", 3),
        (SAME, Save(true), "on", 4),
        (
            REOPEN,
            Start(Import, true, None, (false, "import")),
            "off",
            5,
        ),
        (SAME, Save(true), "on", 6),
        (
            REOPEN,
            Start(Existing, true, None, (false, "migration")),
            "off",
            7,
        ),
        (
            REOPEN,
            Start(Existing, false, Some(true), (true, "override")),
            "on",
            8,
        ),
        (REOPEN, resumes(true), "on", 8),
        (
            REOPEN,
            Start(Existing, false, Some(false), (false, "override")),
            "off",
            9,
        ),
        (REOPEN, resumes(false), "off", 9),
    ];

    let (mut real, neighbours) = seeded().await;
    let mut before: Option<(&str, i64)> = None;
    for (number, (reopen, act, value, revision)) in (1..).zip(steps) {
        let what = format!("step {number}: {act:?}");
        if reopen {
            real = real.reopen().await;
            let (value, revision) = before.expect("an earlier step saved");
            holds(&real, &neighbours, value, revision, &what);
        }
        match act {
            Start(origin, migrated, flag, expected) => {
                let startup = start(&real, origin, migrated, flag).await.unwrap();
                assert_eq!(returned(startup), expected, "{what}");
            }
            Save(enabled) => SqliteDispatch::open(&real).save(enabled).await.unwrap(),
        }
        holds(&real, &neighbours, value, revision, &what);
        before = Some((value, revision));
    }
}

/// What keeps one save from the database.
#[derive(Debug, Clone, Copy)]
enum Lost {
    /// The writer rolls the save back and says so.
    Refused,
    /// The writer cannot tell what its COMMIT did, and the COMMIT rolled back.
    RolledBack,
}

#[tokio::test]
async fn a_reset_that_was_not_saved_establishes_no_state() {
    for (origin, migrated, reason) in [
        (DataOrigin::Restore, false, "restore"),
        (DataOrigin::Import, false, "import"),
        (DataOrigin::Existing, true, "migration"),
    ] {
        for lost in [Lost::Refused, Lost::RolledBack] {
            let what = format!("{reason}, {lost:?}");
            let (real, neighbours) = seeded().await;
            SqliteDispatch::open(&real).save(true).await.unwrap();

            // The next admitted write is the save of this start.
            match lost {
                Lost::Refused => real.control.expire_next_after_begin(),
                Lost::RolledBack => real.control.arm(CommitFault::RolledBackUnknown).unwrap(),
            }
            let startup = start(&real, origin, migrated, None).await;
            assert!(startup.is_err(), "{what}: {startup:?}");
            match lost {
                Lost::Refused => assert!(!real.control.expiry_pending(), "{what}"),
                // Only a consumed fault can be armed again. The reopen drops it.
                Lost::RolledBack => real
                    .control
                    .arm(CommitFault::RolledBackUnknown)
                    .expect("the fault was consumed"),
            }

            let real = real.reopen().await;
            holds(&real, &neighbours, "on", 1, &what);
            let again = start(&real, origin, migrated, None).await.unwrap();
            assert_eq!(returned(again), (false, reason), "{what}");
            holds(&real, &neighbours, "off", 2, &what);

            let real = real.reopen().await;
            let next = ordinary_start(&real).await.unwrap();
            assert_eq!(returned(next), (false, "saved"), "{what}");
            holds(&real, &neighbours, "off", 2, &what);
        }
    }
}

#[tokio::test]
async fn a_reset_lost_twice_stays_unapplied_and_the_third_start_saves_off() {
    const STEP_TIMEOUT: Duration = Duration::from_secs(60);

    for (origin, migrated, reason) in [
        (DataOrigin::Restore, false, "restore"),
        (DataOrigin::Import, false, "import"),
        (DataOrigin::Existing, true, "migration"),
    ] {
        for losses in [
            [Lost::Refused, Lost::RolledBack],
            [Lost::RolledBack, Lost::Refused],
        ] {
            for (reopen, retry) in [(false, "same storage"), (true, "reopened storage")] {
                let what = format!("{reason}, {losses:?}, {retry}");
                let (mut real, neighbours) = timeout(STEP_TIMEOUT, seeded())
                    .await
                    .unwrap_or_else(|_| panic!("{what}: seed timed out"));
                timeout(STEP_TIMEOUT, SqliteDispatch::open(&real).save(true))
                    .await
                    .unwrap_or_else(|_| panic!("{what}: initial save timed out"))
                    .unwrap();
                holds(&real, &neighbours, "on", 1, &what);

                for (attempt, lost) in (1..).zip(losses) {
                    let step = format!("{what}, attempt {attempt}: {lost:?}");
                    match lost {
                        Lost::Refused => real.control.expire_next_after_begin(),
                        Lost::RolledBack => {
                            real.control.arm(CommitFault::RolledBackUnknown).unwrap();
                        }
                    }
                    // The caller supplies the same reset facts on each attempt.
                    let startup = timeout(STEP_TIMEOUT, start(&real, origin, migrated, None))
                        .await
                        .unwrap_or_else(|_| panic!("{step}: start timed out"));
                    assert!(startup.is_err(), "{step}: {startup:?}");
                    holds(&real, &neighbours, "on", 1, &step);

                    match lost {
                        Lost::Refused => assert!(!real.control.expiry_pending(), "{step}"),
                        // Reopening drops the probe. Without a reopen, the third
                        // start must succeed with the same fault control still live.
                        Lost::RolledBack if reopen => real
                            .control
                            .arm(CommitFault::RolledBackUnknown)
                            .unwrap_or_else(|_| panic!("{step}: rollback fault was not consumed")),
                        Lost::RolledBack => {}
                    }
                    if reopen {
                        real = timeout(STEP_TIMEOUT, real.reopen())
                            .await
                            .unwrap_or_else(|_| panic!("{step}: reopen timed out"));
                        holds(&real, &neighbours, "on", 1, &format!("{step}, reopened"));
                    }
                }

                let startup = timeout(STEP_TIMEOUT, start(&real, origin, migrated, None))
                    .await
                    .unwrap_or_else(|_| panic!("{what}: third start timed out"))
                    .unwrap_or_else(|error| panic!("{what}: third start failed: {error:?}"));
                assert_eq!(returned(startup), (false, reason), "{what}");
                holds(&real, &neighbours, "off", 2, &what);

                let real = timeout(STEP_TIMEOUT, real.reopen())
                    .await
                    .unwrap_or_else(|_| panic!("{what}: final reopen timed out"));
                holds(&real, &neighbours, "off", 2, &format!("{what}, reopened"));
                let next = timeout(STEP_TIMEOUT, ordinary_start(&real))
                    .await
                    .unwrap_or_else(|_| panic!("{what}: ordinary start timed out"))
                    .unwrap_or_else(|error| panic!("{what}: ordinary start failed: {error:?}"));
                assert_eq!(returned(next), (false, "saved"), "{what}");
                holds(&real, &neighbours, "off", 2, &what);
            }
        }
    }
}

#[tokio::test]
async fn an_unknown_dispatch_commit_is_settled_before_a_state_is_returned() {
    // A reset that committed unheard is read back, and the start goes on.
    {
        let (real, neighbours) = seeded().await;
        SqliteDispatch::open(&real).save(true).await.unwrap();
        real.control.arm(CommitFault::CommittedUnknown).unwrap();
        let startup = start(&real, DataOrigin::Restore, false, None)
            .await
            .unwrap();
        assert_eq!(returned(startup), (false, "restore"));
        real.control
            .arm(CommitFault::CommittedUnknown)
            .expect("the fault was consumed");
        holds(&real, &neighbours, "off", 2, "a committed reset");
        let real = real.reopen().await;
        holds(&real, &neighbours, "off", 2, "a committed reset, reopened");
    }
    // An equal save writes nothing, so its unknown COMMIT proves nothing.
    for fault in [
        CommitFault::CommittedUnknown,
        CommitFault::RolledBackUnknown,
    ] {
        let what = format!("{fault:?}");
        let (real, neighbours) = seeded().await;
        SqliteDispatch::open(&real).save(false).await.unwrap();
        real.control.arm(fault).unwrap();
        let startup = ordinary_start(&real).await;
        assert!(startup.is_err(), "{what}: {startup:?}");
        real.control.arm(fault).expect("the fault was consumed");
        holds(&real, &neighbours, "off", 1, &what);

        let real = real.reopen().await;
        let next = ordinary_start(&real).await.unwrap();
        assert_eq!(returned(next), (false, "saved"), "{what}");
        holds(&real, &neighbours, "off", 1, &what);
    }
}
