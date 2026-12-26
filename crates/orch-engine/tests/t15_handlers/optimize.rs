//! `db.optimize` beside the checkpoint job over one database. These tests
//! observe independent driver slots and the acknowledged optimize due time.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use orch_core::store::wal::CheckpointCall;
use orch_core::store::{self, Caller, StoreError};
use orch_engine::maintenance::driver::{Driver, Stopped};
use orch_engine::maintenance::handlers::{DueTimes, WithOptimize};
use orch_engine::maintenance::optimize::Optimizer;
use orch_engine::maintenance::timer::Job;
use orch_infra::sqlite::test_support::CommitFault;
use orch_infra::sqlite::{
    ConnectionRole, DueJob, DueTimeStore, SqliteStorage, Synchronous, open_connection,
};
use tokio::sync::Notify;

use super::support::*;

const STATISTICS: Job = Job::OptimizeDb;
const CHECKPOINT: Job = Job::CheckpointWal;
const PERIOD: i64 = 5 * MINUTE;

/// The optimize time goes to the database. The checkpoint has no stored row, so
/// it stays in memory. Both pass through [`Due`], which records or refuses them.
struct Split {
    memory: Arc<Due>,
    database: DueTimeStore,
}

#[async_trait]
impl DueTimes for Split {
    async fn save(&self, job: Job, due_at: i64) -> store::Result<()> {
        self.memory.attempt(job, due_at).await?;
        if job == STATISTICS {
            self.database.save(DueJob::OptimizeDb, due_at).await?;
        }
        self.memory.confirm(job, due_at);
        Ok(())
    }
}

/// The checkpoint composition with the optimize time kept in the database.
fn composed(real: &Real, stored: BTreeMap<Job, i64>) -> Wired {
    let mut wired = Wired::new(real, stored);
    wired.handlers.due = Arc::new(Split {
        memory: wired.due.clone(),
        database: real.storage.due_times(owner()).unwrap(),
    });
    wired
}

/// The driver a daemon would build: each job is due at once unless an earlier
/// daemon stored a time.
fn starting(stored: BTreeMap<Job, i64>) -> Driver {
    Driver::with_defaults(stored, BTreeMap::from([(CHECKPOINT, T0), (STATISTICS, T0)]))
}

async fn run(
    real: &Real,
    wired: &Wired,
    optimizer: &dyn Optimizer,
    driver: Driver,
    meanwhile: impl Future<Output = ()>,
) -> Stopped {
    let jobs = WithOptimize {
        jobs: &wired.handlers,
        optimizer,
        clock: real.clock.as_ref(),
        caller: owner(),
    };
    wired.run_over(&jobs, driver, meanwhile).await
}

/// What a composer hands the job, the adapter's own operation, here counted,
/// and held or refused where a test says so.
struct Passes {
    real: SqliteStorage,
    calls: AtomicUsize,
    refuse: AtomicBool,
    hold: Mutex<Option<Arc<Notify>>>,
}

impl Passes {
    fn new(real: &Real) -> Self {
        Self {
            real: real.storage.clone(),
            calls: AtomicUsize::new(0),
            refuse: AtomicBool::new(false),
            hold: Mutex::default(),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Optimizer for Passes {
    async fn optimize_database(&self, caller: Caller) -> store::Result<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let hold = lock(&self.hold).take();
        if let Some(hold) = hold {
            hold.notified().await;
        }
        if self.refuse.load(Ordering::SeqCst) {
            return Err(StoreError::CounterExhausted);
        }
        self.real.optimize_database(caller).await
    }
}

/// Two more samples of the log, so the driver has been round its loop.
async fn looked(wired: &Wired) {
    let seen = wired.log.sampled();
    until("two more looks", || wired.log.sampled() >= seen + 2).await;
}

/// Whether a pass has left planner statistics in the database.
async fn has_statistics(real: &Real) -> bool {
    let data = real.data.clone();
    tokio::task::spawn_blocking(move || {
        let reader = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        reader
            .query_row(
                "SELECT count(*) FROM sqlite_schema WHERE name = 'sqlite_stat1'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap()
            == 1
    })
    .await
    .unwrap()
}

/// The `number`th save was acknowledged and asked for a time one `period`
/// after a completion no earlier than `from`.
fn assert_saved(wired: &Wired, job: Job, number: usize, from: i64, period: i64) {
    let saves = wired.due.of(job);
    assert_eq!(saves.len(), number, "{job:?}: {saves:?}");
    let (saved_at, due) = saves[number - 1];
    assert_eq!(wired.due.stored(job), Some(due), "{job:?}");
    assert!(
        (from + period..=saved_at + period).contains(&due),
        "{job:?}: {saves:?}"
    );
}

fn assert_stopped_at_save(wired: &Wired, stopped: &Stopped, job: Job) -> i64 {
    let (_, due) = wired.due.of(job).last().copied().expect("save attempted");
    assert_eq!(wired.due.stored(job), Some(due), "{job:?}");
    assert_eq!(stopped.due[&job], due, "{job:?}");
    due
}

async fn read_due(real: &Real) -> BTreeMap<DueJob, i64> {
    real.storage
        .due_times(owner())
        .unwrap()
        .load()
        .await
        .unwrap()
}

#[tokio::test]
async fn a_rolled_back_statistics_save_records_an_attempt_without_acknowledging_it() {
    let real = Real::new();
    let wired = composed(&real, BTreeMap::new());
    let due = T0 + DAY;
    real.control.arm(CommitFault::RolledBackUnknown).unwrap();

    let error = tokio::time::timeout(
        std::time::Duration::from_secs(15),
        wired.handlers.due.save(STATISTICS, due),
    )
    .await
    .expect("the rolled-back save settled")
    .unwrap_err();
    assert!(
        error.to_string().contains("daemon write did not commit"),
        "{error}"
    );
    let attempts = wired.due.of(STATISTICS);
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].1, due);
    assert_eq!(wired.due.refusals(STATISTICS), 0);
    assert_eq!(wired.due.stored(STATISTICS), None);
    assert!(read_due(&real).await.is_empty());
}

#[tokio::test]
async fn each_job_runs_at_its_own_due_time_and_moves_only_its_own() {
    const STATISTICS_DUE: i64 = T0 + MINUTE;
    const CHECKPOINT_DUE: i64 = T0 + 2 * MINUTE;
    let real = Real::new();
    real.settle_log().await;
    let wired = composed(&real, BTreeMap::new());
    let passes = Passes::new(&real);
    let driver = Driver::new(BTreeMap::from([
        (STATISTICS, STATISTICS_DUE),
        (CHECKPOINT, CHECKPOINT_DUE),
    ]));
    let stopped = run(&real, &wired, &passes, driver, async {
        looked(&wired).await;
        assert!(lock(&wired.due.asked).is_empty());
        assert!(lock(&wired.log.calls).is_empty());
        assert_eq!(passes.calls(), 0);
        assert!(!has_statistics(&real).await);

        real.clock.advance(MINUTE);
        let first_statistics = wired.due.wait_for_save(STATISTICS, None).await;
        looked(&wired).await;
        assert!(has_statistics(&real).await);
        assert!(lock(&wired.log.calls).is_empty());
        assert_saved(&wired, STATISTICS, 1, STATISTICS_DUE, DAY);
        assert!(wired.due.of(CHECKPOINT).is_empty());

        real.clock.advance(MINUTE);
        let first_checkpoint = wired.due.wait_for_save(CHECKPOINT, None).await;
        looked(&wired).await;
        assert_saved(&wired, CHECKPOINT, 1, CHECKPOINT_DUE, PERIOD);
        assert_eq!(wired.due.of(STATISTICS).len(), 1);

        // The shorter period comes round again, and the longer one does not.
        real.clock.advance(PERIOD);
        wired
            .due
            .wait_for_save(CHECKPOINT, Some(first_checkpoint))
            .await;
        looked(&wired).await;
        assert_saved(&wired, CHECKPOINT, 2, first_checkpoint, PERIOD);
        assert_eq!(wired.due.of(STATISTICS).len(), 1);
        assert_eq!(lock(&wired.log.calls).len(), 2);
        assert_eq!(passes.calls(), 1);

        real.clock.advance(DAY);
        wired
            .due
            .wait_for_save(STATISTICS, Some(first_statistics))
            .await;
        assert_saved(&wired, STATISTICS, 2, first_statistics, DAY);
        assert_eq!(passes.calls(), 2);
    })
    .await;
    let due = assert_stopped_at_save(&wired, &stopped, STATISTICS);
    assert_eq!(
        read_due(&real).await,
        BTreeMap::from([(DueJob::OptimizeDb, due)])
    );
}

#[tokio::test]
async fn a_restart_reads_the_stored_statistics_time_apart_from_the_checkpoint() {
    let real = Real::new();
    real.settle_log().await;
    let statistics_due = {
        let wired = composed(&real, BTreeMap::new());
        let passes = Passes::new(&real);
        let stopped = run(&real, &wired, &passes, starting(BTreeMap::new()), async {
            wired.due.wait_for_save(STATISTICS, None).await;
            wired.due.wait_for_save(CHECKPOINT, None).await;
        })
        .await;
        assert_stopped_at_save(&wired, &stopped, CHECKPOINT);
        assert_stopped_at_save(&wired, &stopped, STATISTICS)
    };

    let (real, rows) = real.reopen_reading_due().await;
    let stored = read_due(&real).await;
    assert_eq!(
        stored,
        BTreeMap::from([(DueJob::OptimizeDb, statistics_due)])
    );
    // One row: nothing keeps the checkpoint's time across a restart.
    assert_eq!(
        rows,
        [format!(
            "[Text(\"maintenance/db.optimize\"), Text(\"{statistics_due}\"), Integer(1)]"
        )]
    );

    let wired = composed(&real, BTreeMap::new());
    let passes = Passes::new(&real);
    let driver = starting(BTreeMap::from([(STATISTICS, stored[&DueJob::OptimizeDb])]));
    let stopped = run(&real, &wired, &passes, driver, async {
        // The default checkpoints at this start. The stored time holds back
        // the pass that the other default would have run.
        wired.due.wait_for_save(CHECKPOINT, None).await;
        looked(&wired).await;
        assert_eq!(passes.calls(), 0);
        assert!(wired.due.of(STATISTICS).is_empty());

        real.clock.advance(DAY);
        wired.due.wait_for_save(STATISTICS, None).await;
        assert_eq!(passes.calls(), 1);
        assert_saved(&wired, STATISTICS, 1, statistics_due, DAY);
    })
    .await;
    let due = assert_stopped_at_save(&wired, &stopped, STATISTICS);
    assert_eq!(
        read_due(&real).await,
        BTreeMap::from([(DueJob::OptimizeDb, due)])
    );
}

#[tokio::test]
async fn a_failing_statistics_pass_leaves_the_checkpoint_and_its_times_alone() {
    let real = Real::new();
    real.settle_log().await;
    let wired = composed(&real, BTreeMap::new());
    let passes = Passes::new(&real);
    passes.refuse.store(true, Ordering::SeqCst);
    let stopped = run(&real, &wired, &passes, starting(BTreeMap::new()), async {
        let first_checkpoint = wired.due.wait_for_save(CHECKPOINT, None).await;
        real.clock.advance(PERIOD);
        wired
            .due
            .wait_for_save(CHECKPOINT, Some(first_checkpoint))
            .await;
        until("three passes", || passes.calls() >= 3).await;
        assert!(wired.due.of(STATISTICS).is_empty());
        assert!(!has_statistics(&real).await);
    })
    .await;
    assert_eq!(stopped.due[&STATISTICS], T0);
    assert_stopped_at_save(&wired, &stopped, CHECKPOINT);
    assert!(read_due(&real).await.is_empty());
}

#[tokio::test]
async fn a_held_statistics_pass_does_not_delay_the_checkpoint() {
    let real = Real::new();
    real.settle_log().await;
    let wired = composed(&real, BTreeMap::new());
    let passes = Passes::new(&real);
    let release = Arc::new(Notify::new());
    *lock(&passes.hold) = Some(release.clone());
    let stopped = run(&real, &wired, &passes, starting(BTreeMap::new()), async {
        let first_checkpoint = wired.due.wait_for_save(CHECKPOINT, None).await;
        until("the held statistics pass", || passes.calls() == 1).await;
        real.clock.advance(PERIOD);
        wired
            .due
            .wait_for_save(CHECKPOINT, Some(first_checkpoint))
            .await;
        assert_eq!(passes.calls(), 1);
        assert!(wired.due.of(STATISTICS).is_empty());

        release.notify_one();
        wired.due.wait_for_save(STATISTICS, None).await;
        assert!(has_statistics(&real).await);
        assert_eq!(wired.due.of(CHECKPOINT).len(), 2);
    })
    .await;
    assert_stopped_at_save(&wired, &stopped, CHECKPOINT);
    let due = assert_stopped_at_save(&wired, &stopped, STATISTICS);
    assert_eq!(
        read_due(&real).await,
        BTreeMap::from([(DueJob::OptimizeDb, due)])
    );
}

#[tokio::test]
async fn a_failing_checkpoint_call_leaves_the_statistics_pass_and_its_times_alone() {
    let real = Real::new();
    real.settle_log().await;
    // The checkpoint connection refuses a database with a second link. The
    // writer, already open, is not asked again.
    let link = real.root.path().join("second-link");
    let database = real.database();
    let second_link = link.clone();
    tokio::task::spawn_blocking(move || std::fs::hard_link(database, second_link))
        .await
        .unwrap()
        .unwrap();
    let wired = composed(&real, BTreeMap::new());
    let passes = Passes::new(&real);
    let stopped = run(&real, &wired, &passes, starting(BTreeMap::new()), async {
        let first_statistics = wired.due.wait_for_save(STATISTICS, None).await;
        real.clock.advance(DAY);
        wired
            .due
            .wait_for_save(STATISTICS, Some(first_statistics))
            .await;
        until("three failed calls", || wired.log.answered() >= 3).await;
        assert!(wired.due.of(CHECKPOINT).is_empty());
    })
    .await;
    assert_eq!(passes.calls(), 2);
    let calls = lock(&wired.log.calls).clone();
    assert!(
        calls
            .iter()
            .all(|call| call.result == Some(CheckpointCall::Failed)),
        "{calls:?}"
    );
    assert_eq!(stopped.due[&CHECKPOINT], T0);
    let due = assert_stopped_at_save(&wired, &stopped, STATISTICS);
    // Restore single-link access before taking a read snapshot.
    tokio::task::spawn_blocking(move || std::fs::remove_file(link))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        read_due(&real).await,
        BTreeMap::from([(DueJob::OptimizeDb, due)])
    );
}

#[tokio::test]
async fn a_held_checkpoint_call_does_not_delay_the_statistics_pass() {
    let real = Real::new();
    real.settle_log().await;
    let wired = composed(&real, BTreeMap::new());
    let passes = Passes::new(&real);
    let release = Arc::new(Notify::new());
    *lock(&wired.log.hold) = Some(release.clone());
    let stopped = run(&real, &wired, &passes, starting(BTreeMap::new()), async {
        until("the held checkpoint call", || {
            lock(&wired.log.calls).len() == 1
        })
        .await;
        let first_statistics = wired.due.wait_for_save(STATISTICS, None).await;
        real.clock.advance(DAY);
        wired
            .due
            .wait_for_save(STATISTICS, Some(first_statistics))
            .await;
        assert_eq!(wired.log.answered(), 0);
        assert!(wired.due.of(CHECKPOINT).is_empty());

        release.notify_one();
        wired.due.wait_for_save(CHECKPOINT, None).await;
        assert_eq!(wired.due.of(STATISTICS).len(), 2);
    })
    .await;
    assert_stopped_at_save(&wired, &stopped, CHECKPOINT);
    let due = assert_stopped_at_save(&wired, &stopped, STATISTICS);
    assert_eq!(
        read_due(&real).await,
        BTreeMap::from([(DueJob::OptimizeDb, due)])
    );
}

#[tokio::test]
async fn a_refused_due_save_of_one_job_leaves_the_others_time() {
    for (refused, other) in [(STATISTICS, CHECKPOINT), (CHECKPOINT, STATISTICS)] {
        let real = Real::new();
        real.settle_log().await;
        let wired = composed(&real, BTreeMap::new());
        *lock(&wired.due.refused) = vec![refused];
        let passes = Passes::new(&real);
        let stopped = run(&real, &wired, &passes, starting(BTreeMap::new()), async {
            wired.due.wait_for_save(other, None).await;
            until("two fixture due-save refusals", || {
                wired.due.refusals(refused) >= 2
            })
            .await;
            assert_eq!(wired.due.stored(refused), None, "{refused:?}");
            assert_eq!(wired.due.of(other).len(), 1, "{refused:?}");
        })
        .await;
        assert_eq!(stopped.due[&refused], T0, "{refused:?}");
        let due = assert_stopped_at_save(&wired, &stopped, other);
        let expected = if other == STATISTICS {
            BTreeMap::from([(DueJob::OptimizeDb, due)])
        } else {
            BTreeMap::new()
        };
        assert_eq!(read_due(&real).await, expected, "{refused:?}");
    }
}
