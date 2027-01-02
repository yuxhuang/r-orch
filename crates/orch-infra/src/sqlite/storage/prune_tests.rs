//! The `db prune` driver on the real writer and read pool. Synthetic data only.
use super::prune::{CutClock, PruneReport, PruneSummary};
use super::*;
use crate::blob::DiskBlobStore;
use crate::data_dir::DataDir;
use crate::sqlite::events::retention::EventRetention;
use crate::sqlite::migrations::migrate;
use crate::sqlite::{ConnectionRole, Synchronous, WriteAccounting, open_connection};
use orch_core::clock::Clock;
use orch_core::store::{Principal, StorageExt};
use orch_domain::Run;
use rusqlite::{Connection, params};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicI64, AtomicUsize};

const DAY: i64 = 86_400_000;
// 2026-01-01 UTC.
const FINISH: i64 = 1_767_225_600_000;
const FINISHED: Option<&str> = Some("2026-01-01T00:00:00Z");
/// Past the 90-day class, inside the 365-day class.
const AFTER_SUCCESS: i64 = FINISH + 91 * DAY;
/// Past both default classes.
const AFTER_BOTH: i64 = FINISH + 366 * DAY;

struct At(i64);
impl Clock for At {
    fn now_ms(&self) -> i64 {
        self.0
    }
    fn now_iso(&self) -> String {
        orch_core::clock::iso_from_epoch_ms(self.0)
    }
}

fn owner(project: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

struct Seed {
    _temp: tempfile::TempDir,
    data: Arc<DataDir>,
    disk: DiskBlobStore,
}

impl Seed {
    fn new() -> Self {
        let (temp, data) = crate::sqlite::test_data();
        let disk = DiskBlobStore::open(data.root()).unwrap();
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        migrate(&data, &mut conn).unwrap();
        drop(conn);
        Self {
            _temp: temp,
            data: Arc::new(data),
            disk,
        }
    }
    /// A second connection, used only while the storage writer is idle or closed.
    fn raw(&self) -> Connection {
        Connection::open(self.data.database_path()).unwrap()
    }
    fn run(&self, project: &str, id: &str, status: &str, finished: Option<&str>, events: usize) {
        let run: Run = serde_json::from_value(serde_json::json!({
            "id":id,"task_id":"t","agent_id":"a","attempt":1,"status":status,
            "started_at":"2025-01-01T00:00:00Z", "finished_at":finished,
            "workspace_path":"/synthetic", "prompt":"retained prompt"
        }))
        .unwrap();
        let mut conn = self.raw();
        let tx = conn.transaction().unwrap();
        // Imported-style claim tuple, so that many runs of one task are legal.
        crate::sqlite::agent_team_run::NativeSql::new(&tx, &self.disk, project, FINISH)
            .create(Entity::Run(Box::new(run)))
            .unwrap();
        tx.commit().unwrap();
        self.events(project, id, events);
    }
    fn events(&self, project: &str, id: &str, events: usize) {
        let mut conn = self.raw();
        let tx = conn.transaction().unwrap();
        for seq in 1..=events {
            tx.execute(r#"INSERT INTO run_events(project_id,run_id,seq,at,type,payload) VALUES(?1,?2,?3,0,'agent_output','{"timestamp":"2026-01-01T00:00:00Z","type":"agent_output","data":{}}')"#, params![project,id,seq as i64]).unwrap();
        }
        tx.commit().unwrap();
    }
    fn left(&self, project: &str, id: &str) -> i64 {
        self.raw()
            .query_row(
                "SELECT count(*) FROM run_events WHERE project_id=?1 AND run_id=?2",
                params![project, id],
                |r| r.get(0),
            )
            .unwrap()
    }
    /// `(events_pruned_count, events_pruned_at)`.
    fn marks(&self, project: &str, id: &str) -> (Option<i64>, Option<i64>) {
        self.raw()
            .query_row(
                "SELECT events_pruned_count,events_pruned_at FROM runs
                 WHERE project_id=?1 AND id_form=0 AND id=?2",
                params![project, id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap()
    }
    fn open(&self, now: i64) -> SqliteStorage {
        self.open_with(now, |_| {})
    }
    fn open_with(&self, now: i64, set: impl FnOnce(&mut StorageOptions)) -> SqliteStorage {
        let mut options = StorageOptions {
            clock: Arc::new(At(now)),
            unbounded_read_admission: true,
            ..Default::default()
        };
        set(&mut options);
        SqliteStorage::open(self.data.clone(), options).unwrap()
    }
}

/// A cut clock that never advances: only the row bound can end a transaction.
fn frozen() -> CutClock {
    let start = Instant::now();
    Arc::new(move || start)
}

/// A cut clock that advances by `step` at every reading.
fn ticking(step: Duration) -> CutClock {
    let start = Instant::now();
    let reads = AtomicUsize::new(0);
    Arc::new(move || start + step * reads.fetch_add(1, Ordering::SeqCst) as u32)
}

async fn prune(
    storage: &SqliteStorage,
    project: &str,
    retention: EventRetention,
    dry_run: bool,
    clock: CutClock,
) -> (store::Result<PruneSummary>, Vec<WriteAccounting>) {
    let mut seen = Vec::new();
    let mut observe = |a| seen.push(a);
    // Bounded, so that a driver that stops making progress fails the test.
    let call = storage.prune_run_events_with(
        owner(project),
        retention,
        None,
        dry_run,
        clock,
        &mut observe,
    );
    let answer = await_test_result(storage, "the prune", call).await;
    (answer.map(|report| report.pruned), seen)
}

/// `prune` with an `--older-than`, keeping the whole report.
async fn report(
    storage: &SqliteStorage,
    configured: EventRetention,
    older_than: Option<u32>,
    dry_run: bool,
) -> PruneReport {
    let mut observe = |_| {};
    let call = storage.prune_run_events_with(
        owner("p"),
        configured,
        older_than,
        dry_run,
        frozen(),
        &mut observe,
    );
    await_test_result(storage, "the prune", call).await.unwrap()
}

fn rows(seen: &[WriteAccounting]) -> Vec<u64> {
    seen.iter().map(|a| a.rows).collect()
}

/// A default-retention prune of `p` on its own thread and runtime, held after
/// each of its transactions so that a test chooses the order of two passes.
struct Stepped {
    /// The rows of the transaction the pass is held behind.
    held: mpsc::Receiver<u64>,
    resume: mpsc::Sender<()>,
    pass: std::thread::JoinHandle<PruneSummary>,
}

impl Stepped {
    fn start(storage: &SqliteStorage) -> Self {
        let storage = storage.clone();
        let (hold, held) = mpsc::channel();
        let (resume, resumed) = mpsc::channel();
        let pass = std::thread::spawn(move || {
            // Owns both ends: they close when the pass ends.
            let mut observe = move |a: WriteAccounting| {
                hold.send(a.rows).unwrap();
                resumed.recv_timeout(TEST_WAIT).unwrap();
            };
            let call = storage.prune_run_events_with(
                owner("p"),
                EventRetention::default(),
                None,
                false,
                frozen(),
                &mut observe,
            );
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(await_test_result(&storage, "a stepped prune", call))
                .unwrap()
                .pruned
        });
        Self { held, resume, pass }
    }

    /// Waits for the pass's next transaction and returns its rows.
    fn transaction(&self) -> u64 {
        self.held.recv_timeout(TEST_WAIT).unwrap()
    }

    fn resume(&self) {
        self.resume.send(()).unwrap();
    }

    /// Lets a held pass run out: its answer and the rows of the transactions it
    /// still ran.
    fn finish(self) -> (PruneSummary, Vec<u64>) {
        self.finish_within(TEST_WAIT)
    }

    /// `finish`, waiting `wait` for each next step of the pass. A pass that
    /// neither reports nor ends in that time panics here, before the join, which
    /// could otherwise wait for ever; unwinding closes both ends.
    fn finish_within(self, wait: Duration) -> (PruneSummary, Vec<u64>) {
        let mut rest = Vec::new();
        self.resume();
        loop {
            match self.held.recv_timeout(wait) {
                Ok(rows) => {
                    rest.push(rows);
                    self.resume();
                }
                // The pass is over: it has dropped its end.
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    panic!("timed out waiting for a stepped prune to end after {wait:?}")
                }
            }
        }
        (self.pass.join().unwrap(), rest)
    }
}

#[test]
fn finishing_a_stepped_prune_that_does_not_end_panics_before_the_join() {
    let (hold, held) = mpsc::channel::<u64>();
    let (resume, resumed) = mpsc::channel();
    let (report, reported) = mpsc::channel();
    // Stands for a pass that does not end: it keeps its sender open and leaves
    // only when the driver's end closes.
    let pass = std::thread::spawn(move || {
        let _open = hold;
        resumed.recv_timeout(TEST_WAIT).unwrap();
        report.send(resumed.recv_timeout(TEST_WAIT)).unwrap();
        PruneSummary::default()
    });
    let stepped = Stepped { held, resume, pass };

    // No time passes: nothing is queued and the sender stays open.
    let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        stepped.finish_within(Duration::ZERO)
    }))
    .expect_err("finish must not return");

    assert_eq!(
        failure.downcast_ref::<String>().map(String::as_str),
        Some("timed out waiting for a stepped prune to end after 0ns")
    );
    // A join before the panic would have left the pass to time out instead.
    assert_eq!(
        reported.recv_timeout(TEST_WAIT),
        Ok(Err(mpsc::RecvTimeoutError::Disconnected))
    );
}

#[tokio::test]
async fn a_pass_excludes_a_second_and_counts_a_run_once_across_batches() {
    let seed = Seed::new();
    seed.run("p", "a", "succeeded", FINISHED, 2912);
    seed.run("p", "b", "succeeded", FINISHED, 3);
    let storage = seed.open(AFTER_SUCCESS);

    let first = Stepped::start(&storage);
    assert_eq!(first.transaction(), 1000);
    let error = storage
        .prune_retained_run_events(owner("p"), Some(90), Some(365))
        .await
        .expect_err("refuse a second pass while the first is held");
    assert_eq!(error.to_string(), backend("overloaded").to_string());

    let (got, rest) = first.finish();
    assert_eq!(
        got,
        PruneSummary {
            runs: 2,
            events: 2915
        }
    );
    assert_eq!(rest, [1000, 1000, 10]);
    assert_eq!(seed.marks("p", "a"), (Some(2912), Some(AFTER_SUCCESS)));
    assert_eq!(seed.marks("p", "b"), (Some(3), Some(AFTER_SUCCESS)));
    assert_eq!(seed.left("p", "a") + seed.left("p", "b"), 0);
    assert_eq!(
        storage
            .prune_retained_run_events(owner("p"), Some(90), Some(365))
            .await
            .expect("a follow-up pass finds the settled prune"),
        (0, 0)
    );
    storage
        .close()
        .await
        .expect("close the pass-exclusion fixture");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sealing_after_the_prune_child_is_scheduled_refuses_its_handover() {
    let seed = Seed::new();
    seed.run("p", "r", "succeeded", FINISHED, 3);
    let submissions = Arc::new(AtomicUsize::new(0));
    let observed = submissions.clone();
    let storage = seed.open_with(AFTER_SUCCESS, |options| {
        options.write_submitted_probe = Some(Arc::new(move || {
            observed.fetch_add(1, Ordering::SeqCst);
        }));
    });
    let (entered, child) = tokio::sync::oneshot::channel();
    let (release, held) = mpsc::channel();
    storage.before_event_prune_handover("p", move || {
        entered
            .send(())
            .expect("signal that the prune child reached handover");
        held.recv_timeout(TEST_WAIT)
            .expect("wait for the seal before resuming handover");
    });
    let pass = storage
        .begin_event_prune(owner("p"))
        .expect("register the pass before sealing");
    let driver = tokio::spawn(pass.run(Some(90), Some(365), None, false));
    tokio::time::timeout(TEST_WAIT, child)
        .await
        .expect("the scheduled child reaches the handover point in time")
        .expect("receive the scheduled child's handover signal");
    storage.seal_event_prune("p");
    let drain = storage.drain_event_prune("p");
    tokio::pin!(drain);
    assert!(futures::poll!(drain.as_mut()).is_pending());
    release
        .send(())
        .expect("release the scheduled child after sealing");
    let error = tokio::time::timeout(TEST_WAIT, driver)
        .await
        .expect("the scheduled prune answers after sealing")
        .expect("join the scheduled prune driver")
        .expect_err("sealing refuses the scheduled batch");
    assert!(super::prune::EventPruneAdmission::is_interruption(&error));
    tokio::time::timeout(TEST_WAIT, drain)
        .await
        .expect("the sealed pass retires in time")
        .expect("the refused handover drains cleanly");
    assert_eq!(submissions.load(Ordering::SeqCst), 0);
    assert_eq!(seed.left("p", "r"), 3);
    assert_eq!(seed.marks("p", "r"), (None, None));
    storage
        .close()
        .await
        .expect("close the pre-handover seal fixture");
}

#[tokio::test]
async fn accepted_prune_batch_settles_after_its_waiter_is_dropped() {
    let seed = Seed::new();
    seed.run("p", "r", "succeeded", FINISHED, 1_001);
    seed.run("q", "r", "succeeded", FINISHED, 3);
    let (entered, batch) = tokio::sync::oneshot::channel();
    let (release, held) = mpsc::channel();
    let entered = Mutex::new(Some(entered));
    let held = Mutex::new(Some(held));
    let storage = seed.open_with(AFTER_SUCCESS, |options| {
        options.write_completion_probe = Some(Arc::new(move |_| {
            if let Some(entered) = entered
                .lock()
                .expect("lock the writer completion signal")
                .take()
            {
                entered.send(()).expect("signal the writer completion hold");
                held.lock()
                    .expect("lock the writer completion release receiver")
                    .take()
                    .expect("take the one-shot completion release receiver")
                    .recv_timeout(TEST_WAIT)
                    .expect("wait for the held writer completion to be released");
            }
        }));
    });
    let pass = storage
        .begin_event_prune(owner("p"))
        .expect("register the pass before dropping its waiter");
    let driver = tokio::spawn(async move {
        pass.run_with(
            pass.cutoff(),
            EventRetention::default(),
            None,
            false,
            frozen(),
            &mut |_| {},
        )
        .await
    });
    tokio::time::timeout(TEST_WAIT, batch)
        .await
        .expect("the first batch reaches handover in time")
        .expect("receive the first batch's handover signal");
    driver.abort();
    assert!(
        driver
            .await
            .expect_err("the fixture aborted the caller's waiter")
            .is_cancelled()
    );
    assert!(matches!(
        storage.begin_event_prune(owner("p")),
        Err(super::prune::EventPruneAdmission::Busy)
    ));
    storage.seal_event_prune("p");
    let drain = storage.drain_event_prune("p");
    tokio::pin!(drain);
    assert!(futures::poll!(drain.as_mut()).is_pending());
    assert_eq!(seed.left("p", "r"), 1_001);
    release
        .send(())
        .expect("release the accepted batch after dropping its waiter");
    tokio::time::timeout(TEST_WAIT, drain)
        .await
        .expect("the accepted batch settles in time")
        .expect("the dropped waiter leaves a clean drain");
    assert_eq!(seed.left("p", "r"), 32);
    assert_eq!(seed.marks("p", "r"), (Some(969), None));
    assert_eq!(seed.left("q", "r"), 3);
    storage
        .close()
        .await
        .expect("close the dropped-waiter fixture");
    let reopened = seed.open(AFTER_SUCCESS);
    assert_eq!(
        reopened
            .prune_retained_run_events(owner("p"), Some(90), Some(365))
            .await
            .expect("a new pass prunes the remaining events after reopen"),
        (1, 32)
    );
    assert_eq!(seed.marks("p", "r"), (Some(1_001), Some(AFTER_SUCCESS)));
    assert_eq!(seed.left("q", "r"), 3);
    reopened
        .close()
        .await
        .expect("close the reopened dropped-waiter fixture");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn daily_and_on_demand_exclude_one_another_and_later_calls_resume() {
    for daily_first in [false, true] {
        let seed = Seed::new();
        seed.run("p", "r", "succeeded", FINISHED, 3);
        let storage = seed.open(AFTER_SUCCESS);
        let (entered, child) = tokio::sync::oneshot::channel();
        let (release, held) = mpsc::channel();
        storage.before_event_prune_handover("p", move || {
            entered
                .send(())
                .expect("signal the held contender's handover");
            held.recv_timeout(TEST_WAIT)
                .expect("wait for the contender assertions before resuming");
        });
        let first = storage.clone();
        let driver = tokio::spawn(async move {
            if daily_first {
                first
                    .prune_retained_run_events(owner("p"), Some(90), Some(365))
                    .await
            } else {
                first
                    .apply_run_event_prune(owner("p"), Some(90), Some(365), None)
                    .await
                    .map(|(runs, events, _)| (runs, events))
            }
        });
        tokio::time::timeout(TEST_WAIT, child)
            .await
            .expect("the first pass reaches the contention cut in time")
            .expect("receive the first pass's contention signal");
        if daily_first {
            for dry_run in [false, true] {
                let error = if dry_run {
                    storage
                        .preview_run_event_prune(owner("p"), Some(90), Some(365), None)
                        .await
                } else {
                    storage
                        .apply_run_event_prune(owner("p"), Some(90), Some(365), None)
                        .await
                }
                .expect_err("an active daily pass excludes the on-demand call");
                assert_eq!(error.to_string(), backend("overloaded").to_string());
            }
        } else {
            let error = storage
                .prune_retained_run_events(owner("p"), Some(90), Some(365))
                .await
                .expect_err("an active on-demand pass excludes daily prune");
            assert_eq!(error.to_string(), backend("overloaded").to_string());
        }
        assert_eq!(seed.left("p", "r"), 3);
        release
            .send(())
            .expect("release the first pass after checking contenders");
        assert_eq!(
            tokio::time::timeout(TEST_WAIT, driver)
                .await
                .expect("the released contention driver answers in time")
                .expect("join the contention driver")
                .expect("the first pass prunes its events after release"),
            (1, 3)
        );
        assert_eq!(
            storage
                .prune_retained_run_events(owner("p"), Some(90), Some(365))
                .await
                .expect("a new daily pass finds no events after settlement"),
            (0, 0)
        );
        assert_eq!(seed.marks("p", "r"), (Some(3), Some(AFTER_SUCCESS)));
        storage
            .close()
            .await
            .expect("close the daily and on-demand exclusion fixture");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_between_prune_transactions_preserves_the_settled_batch() {
    let seed = Seed::new();
    seed.run("p", "r", "succeeded", FINISHED, 1_001);
    let storage = seed.open(AFTER_SUCCESS);
    let (entered, committed) = tokio::sync::oneshot::channel();
    let (release, held) = mpsc::channel();
    let write = storage.clone();
    let driver = tokio::spawn(async move {
        let mut entered = Some(entered);
        let mut observe = move |accounting: WriteAccounting| {
            if let Some(entered) = entered.take() {
                entered
                    .send(accounting.rows)
                    .expect("report the first committed batch's accounting");
                held.recv_timeout(TEST_WAIT)
                    .expect("wait for the seal between batches");
            }
        };
        write
            .prune_run_events_with(
                owner("p"),
                EventRetention::default(),
                None,
                false,
                frozen(),
                &mut observe,
            )
            .await
    });
    assert_eq!(
        tokio::time::timeout(TEST_WAIT, committed)
            .await
            .expect("the first commit arrives in time")
            .expect("receive the first commit's row accounting"),
        1000
    );
    storage.seal_event_prune("p");
    release
        .send(())
        .expect("release the driver after sealing between batches");
    let error = tokio::time::timeout(TEST_WAIT, driver)
        .await
        .expect("the sealed driver answers in time")
        .expect("join the between-batches driver")
        .expect_err("the seal refuses the next prune batch");
    assert!(super::prune::EventPruneAdmission::is_interruption(&error));
    storage
        .drain_event_prune("p")
        .await
        .expect("the committed batch drains cleanly after the seal");
    assert_eq!(seed.left("p", "r"), 32);
    assert_eq!(seed.marks("p", "r"), (Some(969), None));
    storage
        .close()
        .await
        .expect("close the between-batches fixture");

    let reopened = seed.open(AFTER_SUCCESS);
    assert_eq!(
        reopened
            .prune_retained_run_events(owner("p"), Some(90), Some(365))
            .await
            .expect("the reopened pass prunes only the remaining events"),
        (1, 32)
    );
    assert_eq!(seed.marks("p", "r"), (Some(1_001), Some(AFTER_SUCCESS)));
    reopened
        .close()
        .await
        .expect("close the reopened between-batches fixture");
}

#[tokio::test]
async fn lost_prune_settlement_latches_failure_and_blocks_clean_drain() {
    let seed = Seed::new();
    seed.run("p", "r", "succeeded", FINISHED, 3);
    let (abort, child) = tokio::sync::oneshot::channel();
    let abort = Mutex::new(Some(abort));
    let storage = seed.open_with(AFTER_SUCCESS, |options| {
        options.daemon_operation_probe = Some(Arc::new(move |child| {
            if let Some(abort) = abort
                .lock()
                .expect("lock the detached child's abort signal")
                .take()
            {
                abort
                    .send(child)
                    .expect("send the detached child's abort handle");
            }
        }));
    });
    let pass = storage
        .begin_event_prune(owner("p"))
        .expect("register the pass before losing its settlement");
    let (submitted, release) = pass.hold_next_receipt();
    let driver = tokio::spawn(pass.run(Some(90), Some(365), None, false));
    let child = tokio::time::timeout(TEST_WAIT, child)
        .await
        .expect("the detached child exposes its abort handle in time")
        .expect("receive the detached child's abort handle");
    tokio::time::timeout(TEST_WAIT, submitted)
        .await
        .expect("the lost-settlement fixture hands over a batch in time")
        .expect("receive confirmation that the batch was submitted");
    child.abort();
    let error = tokio::time::timeout(TEST_WAIT, driver)
        .await
        .expect("the driver reports the lost settlement in time")
        .expect("join the lost-settlement driver")
        .expect_err("losing settlement refuses the prune result");
    drop(release);
    assert_eq!(
        error.to_string(),
        backend("storage_unavailable").to_string()
    );
    assert!(matches!(
        storage.begin_event_prune(owner("p")),
        Err(super::prune::EventPruneAdmission::Unsettled)
    ));
    storage.seal_event_prune("p");
    assert!(storage.drain_event_prune("p").await.is_err());
    let failure = storage
        .failure_state()
        .failure()
        .expect("lost settlement latches a writer failure");
    assert_eq!(failure.source, FailureSource::Writer);
    assert!(
        failure
            .causes
            .iter()
            .any(|(_, cause)| cause == &crate::sqlite::FatalCause::SettlementFailed)
    );
    storage
        .close()
        .await
        .expect("close the lost-settlement fixture");
}

#[tokio::test]
async fn dry_run_reports_what_the_prune_then_does_and_writes_nothing() {
    let seed = Seed::new();
    seed.run("p", "done", "succeeded", FINISHED, 70);
    seed.run("p", "young-failure", "failed", FINISHED, 3);
    seed.run("p", "running", "running", None, 4);
    seed.run("p", "unknown-age", "succeeded", Some("opaque"), 5);
    seed.run("p", "silent", "succeeded", FINISHED, 0);
    seed.run("q", "done", "succeeded", FINISHED, 6);
    // Events that no run record names are never deleted by retention.
    seed.events("p", "orphan", 2);
    let commits = Arc::new(AtomicUsize::new(0));
    let count = commits.clone();
    let storage = seed.open_with(AFTER_SUCCESS, |options| {
        options.writer_commit_probe = Some(Box::new(move |_| {
            count.fetch_add(1, Ordering::SeqCst);
            None
        }));
    });
    let before = commits.load(Ordering::SeqCst);
    let expected = PruneSummary {
        runs: 1,
        events: 70,
    };

    let (dry, seen) = prune(&storage, "p", EventRetention::default(), true, frozen()).await;
    assert_eq!(dry.unwrap(), expected);
    assert!(seen.is_empty(), "a dry run queues no write");
    assert_eq!(commits.load(Ordering::SeqCst), before);
    assert_eq!(seed.left("p", "done"), 70);
    assert_eq!(seed.marks("p", "done"), (None, None));

    let (real, seen) = prune(&storage, "p", EventRetention::default(), false, frozen()).await;
    assert_eq!(real.unwrap(), expected);
    // Three statements of 32, 32 and 6 events, each with its run update.
    assert_eq!(rows(&seen), [73]);
    assert_eq!(seed.left("p", "done"), 0);
    assert_eq!(seed.marks("p", "done"), (Some(70), Some(AFTER_SUCCESS)));
    for (project, id, events) in [
        ("p", "young-failure", 3),
        ("p", "running", 4),
        ("p", "unknown-age", 5),
        ("p", "orphan", 2),
        ("q", "done", 6),
    ] {
        assert_eq!(seed.left(project, id), events, "{project}/{id}");
    }
    assert_eq!(seed.marks("q", "done"), (None, None));

    let (again, seen) = prune(&storage, "p", EventRetention::default(), false, frozen()).await;
    assert_eq!(again.unwrap(), PruneSummary::default());
    assert!(
        seen.is_empty(),
        "nothing eligible takes no writer transaction"
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn one_run_is_pruned_in_transactions_of_at_most_1000_physical_rows() {
    let seed = Seed::new();
    seed.run("p", "r", "succeeded", FINISHED, 2003);
    let storage = seed.open(AFTER_SUCCESS);
    let (got, seen) = prune(&storage, "p", EventRetention::default(), false, frozen()).await;
    assert_eq!(
        got.unwrap(),
        PruneSummary {
            runs: 1,
            events: 2003
        }
    );
    // 30 statements of 32 events and one of 9 make 969 events; with their 31
    // run updates that is the whole row budget.
    assert_eq!(rows(&seen), [1000, 1000, 68]);
    assert_eq!(seed.left("p", "r"), 0);
    assert_eq!(seed.marks("p", "r"), (Some(2003), Some(AFTER_SUCCESS)));
    storage.close().await.unwrap();
}

#[tokio::test]
async fn several_runs_share_the_row_budget_of_one_transaction() {
    let seed = Seed::new();
    for id in ["a", "b", "c"] {
        seed.run("p", id, "failed", FINISHED, 400);
    }
    let storage = seed.open(AFTER_BOTH);
    let (got, seen) = prune(&storage, "p", EventRetention::default(), false, frozen()).await;
    assert_eq!(
        got.unwrap(),
        PruneSummary {
            runs: 3,
            events: 1200
        }
    );
    assert_eq!(seen[0].rows, 1000);
    assert_eq!(seen.len(), 2);
    // 1,200 events and one run update for each statement.
    assert!(rows(&seen).iter().all(|rows| *rows <= 1000), "{seen:?}");
    for id in ["a", "b", "c"] {
        assert_eq!(seed.left("p", id), 0);
        assert_eq!(seed.marks("p", id), (Some(400), Some(AFTER_BOTH)));
    }
    storage.close().await.unwrap();
}

#[tokio::test]
async fn no_statement_starts_once_20_ms_have_run_and_the_first_always_does() {
    // The clock is read once at the start and once before each later statement.
    for (step, expected) in [
        (Duration::from_millis(10), vec![66, 38]),
        (Duration::from_millis(20), vec![33, 33, 33, 5]),
        (Duration::from_secs(1), vec![33, 33, 33, 5]),
        (Duration::from_nanos(9_999_999), vec![99, 5]),
    ] {
        let seed = Seed::new();
        seed.run("p", "r", "succeeded", FINISHED, 100);
        let storage = seed.open(AFTER_SUCCESS);
        let (got, seen) = prune(
            &storage,
            "p",
            EventRetention::default(),
            false,
            ticking(step),
        )
        .await;
        assert_eq!(
            got.unwrap(),
            PruneSummary {
                runs: 1,
                events: 100
            }
        );
        assert_eq!(rows(&seen), expected, "{step:?}");
        assert_eq!(seed.marks("p", "r"), (Some(100), Some(AFTER_SUCCESS)));
        storage.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_failed_batch_rolls_back_whole_and_a_later_call_finishes_with_exact_counts() {
    let seed = Seed::new();
    seed.run("p", "a", "succeeded", FINISHED, 2000);
    seed.run("p", "b", "succeeded", FINISHED, 10);
    seed.raw()
        .execute_batch(
            "CREATE TRIGGER refuse_b BEFORE UPDATE OF events_pruned_count ON runs
             WHEN old.id='b' BEGIN SELECT RAISE(ABORT,'synthetic'); END",
        )
        .unwrap();
    let storage = seed.open(AFTER_SUCCESS);
    let (got, seen) = prune(&storage, "p", EventRetention::default(), false, frozen()).await;
    assert!(got.is_err());
    // The third transaction finished `a` before `b` failed: all of it is undone.
    assert_eq!(seen.len(), 3);
    assert!(rows(&seen).iter().all(|rows| *rows <= 1000), "{seen:?}");
    assert_eq!(seed.left("p", "a"), 2000 - 2 * 969);
    assert_eq!(seed.marks("p", "a"), (Some(2 * 969), None));
    assert_eq!(seed.left("p", "b"), 10);
    assert_eq!(seed.marks("p", "b"), (None, None));
    storage.close().await.unwrap();
    drop(storage);

    seed.raw().execute_batch("DROP TRIGGER refuse_b").unwrap();
    let storage = seed.open(AFTER_SUCCESS + 1);
    let (got, _) = prune(&storage, "p", EventRetention::default(), false, frozen()).await;
    assert_eq!(
        got.unwrap(),
        PruneSummary {
            runs: 2,
            events: 72
        }
    );
    assert_eq!(seed.marks("p", "a"), (Some(2000), Some(AFTER_SUCCESS + 1)));
    assert_eq!(seed.marks("p", "b"), (Some(10), Some(AFTER_SUCCESS + 1)));
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_busy_commit_retried_in_place_deletes_and_counts_once() {
    let seed = Seed::new();
    seed.run("p", "r", "succeeded", FINISHED, 40);
    let attempts = Arc::new(AtomicUsize::new(0));
    let armed = Arc::new(AtomicBool::new(false));
    let (count, arm) = (attempts.clone(), armed.clone());
    let storage = seed.open_with(AFTER_SUCCESS, |options| {
        options.writer_commit_probe = Some(Box::new(move |_| {
            (arm.load(Ordering::SeqCst) && count.fetch_add(1, Ordering::SeqCst) == 0).then(|| {
                Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                    None,
                ))
            })
        }));
    });
    armed.store(true, Ordering::SeqCst);
    let (got, seen) = prune(&storage, "p", EventRetention::default(), false, frozen()).await;
    assert_eq!(
        got.unwrap(),
        PruneSummary {
            runs: 1,
            events: 40
        }
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(rows(&seen), [42]);
    assert_eq!(seed.marks("p", "r"), (Some(40), Some(AFTER_SUCCESS)));
    storage.close().await.unwrap();
}

#[tokio::test]
async fn never_keeps_its_class_and_results_and_gaps_survive() {
    let seed = Seed::new();
    seed.run("p", "kept", "succeeded", FINISHED, 3);
    seed.run("p", "pruned", "cancelled", FINISHED, 3);
    seed.raw()
        .execute_batch(
            "INSERT INTO run_event_gaps VALUES('p','pruned',3,2);
             INSERT INTO results(project_id,run_id,task_id,summary,created_at)
             VALUES('p','pruned','t','kept',0);",
        )
        .unwrap();
    let storage = seed.open(AFTER_BOTH);
    let policy = EventRetention {
        success_days: None,
        failed_days: Some(365),
    };
    for dry_run in [true, false] {
        let (got, _) = prune(&storage, "p", policy, dry_run, frozen()).await;
        assert_eq!(got.unwrap(), PruneSummary { runs: 1, events: 3 });
    }
    assert_eq!(seed.left("p", "kept"), 3);
    assert_eq!(seed.marks("p", "kept"), (None, None));
    assert_eq!(seed.left("p", "pruned"), 0);
    let kept: (i64, i64) = seed
        .raw()
        .query_row(
            "SELECT (SELECT count(*) FROM results),(SELECT count(*) FROM run_event_gaps)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(kept, (1, 1));
    storage.close().await.unwrap();
}

#[tokio::test]
async fn the_daily_pass_deletes_under_the_configured_ages_in_the_callers_project() {
    let seed = Seed::new();
    seed.run("p", "succeeded", "succeeded", FINISHED, 40);
    seed.run("p", "failed", "failed", FINISHED, 3);
    seed.run("q", "succeeded", "succeeded", FINISHED, 6);
    let storage = seed.open(AFTER_BOTH);
    let pass = |success, failed| storage.prune_retained_run_events(owner("p"), success, failed);

    assert_eq!(pass(None, None).await.unwrap(), (0, 0));
    assert_eq!(pass(Some(400), Some(400)).await.unwrap(), (0, 0));
    assert_eq!(pass(None, Some(365)).await.unwrap(), (1, 3));
    assert_eq!(seed.left("p", "succeeded"), 40);
    assert_eq!(pass(Some(90), None).await.unwrap(), (1, 40));
    assert_eq!(seed.marks("p", "succeeded"), (Some(40), Some(AFTER_BOTH)));
    assert_eq!(seed.left("q", "succeeded"), 6);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn more_runs_than_one_read_page_are_all_visited() {
    let seed = Seed::new();
    for n in 0..70 {
        seed.run("p", &format!("r{n:02}"), "succeeded", FINISHED, 1);
    }
    let storage = seed.open(AFTER_SUCCESS);
    for dry_run in [true, false] {
        let (got, _) = prune(&storage, "p", EventRetention::default(), dry_run, frozen()).await;
        assert_eq!(
            got.unwrap(),
            PruneSummary {
                runs: 70,
                events: 70
            }
        );
    }
    assert_eq!(seed.left("p", "r00") + seed.left("p", "r69"), 0);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn events_left_after_a_completed_prune_are_reported_and_never_deleted() {
    let seed = Seed::new();
    seed.run("p", "r", "succeeded", FINISHED, 2);
    seed.raw()
        .execute_batch("UPDATE runs SET events_pruned_count=1,events_pruned_at=0")
        .unwrap();
    let storage = seed.open(AFTER_SUCCESS);
    for dry_run in [true, false] {
        let (got, seen) = prune(&storage, "p", EventRetention::default(), dry_run, frozen()).await;
        assert!(got.is_err(), "dry_run {dry_run}");
        assert!(seen.is_empty());
    }
    assert_eq!(seed.left("p", "r"), 2);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_run_with_no_events_gets_no_prune_stamp() {
    let seed = Seed::new();
    seed.run("p", "empty", "succeeded", FINISHED, 0);
    seed.run("p", "full", "succeeded", FINISHED, 2);
    let storage = seed.open(AFTER_SUCCESS);
    let (got, _) = prune(&storage, "p", EventRetention::default(), false, frozen()).await;
    got.unwrap();
    assert_eq!(seed.left("p", "full"), 0);
    assert_eq!(seed.marks("p", "full"), (Some(2), Some(AFTER_SUCCESS)));
    assert_eq!(seed.marks("p", "empty"), (None, None));
    storage.close().await.unwrap();
}

fn io_error() -> rusqlite::Error {
    rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR), None)
}

/// What a fixture saw of the settlement of an unknown COMMIT.
#[derive(Default)]
struct Settlement {
    state: OnceLock<crate::sqlite::FailureState>,
    commits: AtomicUsize,
    asked: AtomicUsize,
    asked_while_fenced: AtomicUsize,
}

/// Commit number `at` after `arm` reaches disk (`durable`) or is rolled back,
/// and either way reports an I/O error, so that its outcome is unknown.
fn unknown_commit(
    options: &mut StorageOptions,
    seen: &Arc<Settlement>,
    armed: &Arc<AtomicBool>,
    at: usize,
    durable: bool,
) {
    let (probe, arm) = (seen.clone(), armed.clone());
    if !durable {
        // Hide the rollback's own evidence, so that the outcome stays unknown.
        options.writer_setup = Some(Box::new(|c| {
            c.rollback_hook(None::<fn()>).unwrap();
        }));
    }
    options.writer_commit_probe = Some(Box::new(move |tx| {
        if !arm.load(Ordering::SeqCst) || probe.commits.fetch_add(1, Ordering::SeqCst) + 1 != at {
            return None;
        }
        tx.execute_batch(if durable { "COMMIT" } else { "ROLLBACK" })
            .unwrap();
        Some(Err(io_error()))
    }));
    let ask = seen.clone();
    options.daemon_ask_probe = Some(Arc::new(move || {
        ask.asked.fetch_add(1, Ordering::SeqCst);
        if ask.state.get().is_some_and(|s| s.claims_suppressed()) {
            ask.asked_while_fenced.fetch_add(1, Ordering::SeqCst);
        }
    }));
}

#[tokio::test]
async fn a_commit_that_happened_but_reported_failure_is_read_back_and_never_replayed() {
    let seed = Seed::new();
    seed.run("p", "r", "succeeded", FINISHED, 2003);
    let (seen, armed) = (Arc::new(Settlement::default()), Arc::default());
    let storage = seed.open_with(AFTER_SUCCESS, |o| unknown_commit(o, &seen, &armed, 2, true));
    seen.state.set(storage.failure_state()).ok().unwrap();
    armed.store(true, Ordering::SeqCst);
    let (got, accounting) = prune(&storage, "p", EventRetention::default(), false, frozen()).await;
    assert_eq!(
        got.unwrap(),
        PruneSummary {
            runs: 1,
            events: 2003
        }
    );
    assert_eq!(rows(&accounting), [1000, 1000, 68]);
    assert_eq!(seen.commits.load(Ordering::SeqCst), 3, "no batch replayed");
    assert_eq!(seen.asked.load(Ordering::SeqCst), 1);
    assert_eq!(seen.asked_while_fenced.load(Ordering::SeqCst), 1);
    assert_eq!(seed.marks("p", "r"), (Some(2003), Some(AFTER_SUCCESS)));
    assert!(!storage.failure_state().claims_suppressed());
    storage
        .transaction(owner("p"), store::Lane::Claims, |_| Ok(()))
        .await
        .unwrap();
    storage.close().await.unwrap();
}

#[tokio::test]
async fn an_unknown_commit_that_did_not_happen_fails_the_call_and_a_later_one_resumes() {
    let seed = Seed::new();
    seed.run("p", "r", "succeeded", FINISHED, 2003);
    let (seen, armed) = (Arc::new(Settlement::default()), Arc::default());
    let storage = seed.open_with(AFTER_SUCCESS, |o| {
        unknown_commit(o, &seen, &armed, 2, false)
    });
    seen.state.set(storage.failure_state()).ok().unwrap();
    armed.store(true, Ordering::SeqCst);
    let (got, _) = prune(&storage, "p", EventRetention::default(), false, frozen()).await;
    assert!(got.is_err());
    assert_eq!(seen.commits.load(Ordering::SeqCst), 2, "no batch replayed");
    assert_eq!(seen.asked_while_fenced.load(Ordering::SeqCst), 1);
    assert_eq!(seed.left("p", "r"), 2003 - 969);
    assert_eq!(seed.marks("p", "r"), (Some(969), None));
    assert!(!storage.failure_state().claims_suppressed());
    let (got, _) = prune(&storage, "p", EventRetention::default(), false, frozen()).await;
    assert_eq!(
        got.unwrap(),
        PruneSummary {
            runs: 1,
            events: 2003 - 969
        }
    );
    assert_eq!(seed.marks("p", "r"), (Some(2003), Some(AFTER_SUCCESS)));
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_caller_that_leaves_during_an_unknown_commit_does_not_release_the_fence_unread() {
    let seed = Seed::new();
    seed.run("p", "r", "succeeded", FINISHED, 40);
    let (seen, armed) = (
        Arc::new(Settlement::default()),
        Arc::<AtomicBool>::default(),
    );
    let (entered, at_commit) = oneshot::channel();
    let (release, held) = mpsc::sync_channel::<()>(1);
    let storage = seed.open_with(AFTER_SUCCESS, |o| {
        unknown_commit(o, &seen, &armed, 1, true);
        let (mut probe, mut entered, arm) = (
            o.writer_commit_probe.take().unwrap(),
            Some(entered),
            armed.clone(),
        );
        o.writer_commit_probe = Some(Box::new(move |tx| {
            if arm.load(Ordering::SeqCst)
                && let Some(entered) = entered.take()
            {
                entered.send(()).unwrap();
                held.recv_timeout(TEST_WAIT).unwrap();
            }
            probe(tx)
        }));
    });
    seen.state.set(storage.failure_state()).ok().unwrap();
    armed.store(true, Ordering::SeqCst);
    {
        let mut observe = |_| {};
        let call = storage.prune_run_events_with(
            owner("p"),
            EventRetention::default(),
            None,
            false,
            frozen(),
            &mut observe,
        );
        tokio::select! {
            _ = call => panic!("the COMMIT is held"),
            entered = at_commit => entered.unwrap(),
        }
    }
    release.send(()).unwrap();
    let mut claim = storage.retained_write(owner("p"), store::Lane::Claims, None);
    let answer = await_test_result(
        &storage,
        "the claim behind the fence",
        claim.attempt(Box::new(|_| Ok(()))),
    )
    .await
    .unwrap();
    assert!(answer.result.is_ok());
    assert_eq!(seen.asked_while_fenced.load(Ordering::SeqCst), 1);
    assert_eq!(seed.marks("p", "r"), (Some(40), Some(AFTER_SUCCESS)));
    assert!(!storage.failure_state().claims_suppressed());
    drop(claim);
    storage.close().await.unwrap();
}

/// A cut clock that reaches R27's 20 ms exactly while a unit that follows a
/// delete is being validated, and at no earlier point. The writer's authorizer
/// marks both: the DELETE, then the next read of the run's prune bookkeeping.
fn expiring_in_validation(options: &mut StorageOptions) -> CutClock {
    let expired = Arc::new(AtomicBool::new(false));
    let mark = expired.clone();
    options.writer_setup = Some(Box::new(move |connection| {
        let mut deleted = false;
        connection
            .authorizer(Some(move |ctx: rusqlite::hooks::AuthContext<'_>| {
                use rusqlite::hooks::{AuthAction, Authorization};
                match ctx.action {
                    AuthAction::Delete {
                        table_name: "run_events",
                    } => deleted = true,
                    AuthAction::Read {
                        table_name: "runs",
                        column_name: "events_pruned_at",
                    } if deleted => mark.store(true, Ordering::SeqCst),
                    _ => {}
                }
                Authorization::Allow
            }))
            .unwrap();
    }));
    let start = Instant::now();
    Arc::new(move || {
        if expired.load(Ordering::SeqCst) {
            start + Duration::from_millis(20)
        } else {
            start
        }
    })
}

#[tokio::test]
async fn a_unit_whose_validation_reaches_20_ms_is_left_to_the_next_transaction() {
    for (runs, events, expected) in [
        // Within one run, and between two runs: the cursor stays on the unit.
        (&["r"][..], 100, vec![33, 71]),
        (&["a", "b"][..], 10, vec![11, 11]),
    ] {
        let seed = Seed::new();
        for id in runs {
            seed.run("p", id, "succeeded", FINISHED, events);
        }
        let mut clock = None;
        let storage = seed.open_with(AFTER_SUCCESS, |o| {
            clock = Some(expiring_in_validation(o));
        });
        let (got, seen) = prune(
            &storage,
            "p",
            EventRetention::default(),
            false,
            clock.unwrap(),
        )
        .await;
        assert_eq!(
            got.unwrap(),
            PruneSummary {
                runs: runs.len() as u64,
                events: (runs.len() * events) as u64
            }
        );
        assert_eq!(rows(&seen), expected, "{runs:?}");
        for id in runs {
            assert_eq!(
                seed.marks("p", id),
                (Some(events as i64), Some(AFTER_SUCCESS))
            );
        }
        storage.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_stored_count_that_cannot_take_the_remaining_events_is_refused_alike_in_both_modes() {
    for (stored, events) in [(i64::MAX, 1), (i64::MAX - 40, 100)] {
        let seed = Seed::new();
        seed.run("p", "r", "succeeded", FINISHED, events);
        seed.raw()
            .execute("UPDATE runs SET events_pruned_count=?1", [stored])
            .unwrap();
        let storage = seed.open(AFTER_SUCCESS);
        let mut refusals = Vec::new();
        for dry_run in [true, false] {
            let (got, seen) =
                prune(&storage, "p", EventRetention::default(), dry_run, frozen()).await;
            refusals.push(got.expect_err("overflow").to_string());
            assert!(seen.is_empty(), "{stored} dry_run {dry_run}");
            assert_eq!(seed.left("p", "r"), events as i64);
            assert_eq!(seed.marks("p", "r"), (Some(stored), None));
        }
        assert_eq!(refusals[0], refusals[1]);
        storage.close().await.unwrap();
    }
}

/// The first reading answers `first` and every later one `later`.
struct Corrected {
    reads: AtomicUsize,
    first: AtomicI64,
    later: AtomicI64,
}
impl Clock for Corrected {
    fn now_ms(&self) -> i64 {
        if self.reads.fetch_add(1, Ordering::SeqCst) == 0 {
            self.first.load(Ordering::SeqCst)
        } else {
            self.later.load(Ordering::SeqCst)
        }
    }
    fn now_iso(&self) -> String {
        orch_core::clock::iso_from_epoch_ms(self.now_ms())
    }
}

#[tokio::test]
async fn a_utc_correction_after_selection_changes_the_stamp_and_not_eligibility() {
    let seed = Seed::new();
    seed.run("p", "r", "succeeded", FINISHED, 40);
    let earlier = FINISH + 89 * DAY;
    let clock = Arc::new(Corrected {
        reads: AtomicUsize::new(0),
        first: AtomicI64::new(AFTER_SUCCESS),
        later: AtomicI64::new(earlier),
    });
    let given = clock.clone();
    let storage = seed.open_with(AFTER_SUCCESS, |o| o.clock = given);
    clock.reads.store(0, Ordering::SeqCst);
    let (got, _) = prune(&storage, "p", EventRetention::default(), false, frozen()).await;
    assert_eq!(
        got.unwrap(),
        PruneSummary {
            runs: 1,
            events: 40
        }
    );
    assert_eq!(seed.marks("p", "r"), (Some(40), Some(earlier)));
    storage.close().await.unwrap();
}

#[tokio::test]
async fn an_applied_prune_answers_its_counts_and_explanations_from_one_cutoff() {
    let seed = Seed::new();
    seed.run("p", "ok", "succeeded", FINISHED, 2);
    seed.run("p", "bad", "failed", FINISHED, 2);
    let clock = Arc::new(Corrected {
        reads: AtomicUsize::new(0),
        first: AtomicI64::new(FINISH + 180 * DAY + 1),
        later: AtomicI64::new(FINISH + 180 * DAY),
    });
    let given = clock.clone();
    let storage = seed.open_with(FINISH, |o| o.clock = given);
    clock.reads.store(0, Ordering::SeqCst);
    let call = storage.apply_run_event_prune(owner("p"), Some(90), Some(365), Some(180));
    let got = await_test_result(&storage, "the prune", call)
        .await
        .unwrap();
    let kept = "failed runs: kept for 365 days by configuration; --older-than 180 has no effect. \
                To prune sooner, change retention.events.failed_days.";
    assert_eq!(got, (1, 2, vec![kept.to_owned()]));
    assert_eq!(seed.left("p", "ok"), 0);
    assert_eq!(seed.left("p", "bad"), 2);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn the_scan_only_moves_forward_and_a_later_call_takes_what_appeared_behind_it() {
    let seed = Seed::new();
    seed.run("p", "a", "succeeded", FINISHED, 0);
    seed.run("p", "b", "succeeded", FINISHED, 3);
    let mut once = true;
    let armed = Arc::new(AtomicBool::new(false));
    let arm = armed.clone();
    let storage = seed.open_with(AFTER_SUCCESS, |o| {
        o.writer_commit_probe = Some(Box::new(move |tx| {
            if arm.load(Ordering::SeqCst) && std::mem::take(&mut once) {
                tx.execute(r#"INSERT INTO run_events(project_id,run_id,seq,at,type,payload) VALUES('p','a',1,0,'agent_output','{"timestamp":"2026-01-01T00:00:00Z","type":"agent_output","data":{}}')"#, []).unwrap();
            }
            None
        }));
    });
    armed.store(true, Ordering::SeqCst);
    let (got, _) = prune(&storage, "p", EventRetention::default(), false, frozen()).await;
    assert_eq!(got.unwrap(), PruneSummary { runs: 1, events: 3 });
    assert_eq!(seed.left("p", "a"), 1);
    assert_eq!(seed.marks("p", "a"), (None, None));
    let (got, _) = prune(&storage, "p", EventRetention::default(), false, frozen()).await;
    assert_eq!(got.unwrap(), PruneSummary { runs: 1, events: 1 });
    assert_eq!(seed.marks("p", "a"), (Some(1), Some(AFTER_SUCCESS)));
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_damaged_run_stops_the_pass_and_earlier_commits_stand() {
    let seed = Seed::new();
    // One read page of sound runs, then the damaged one on the next.
    for n in 0..65 {
        seed.run("p", &format!("r{n:02}"), "succeeded", FINISHED, 1);
    }
    seed.raw()
        .execute_batch("UPDATE runs SET events_pruned_count=-1 WHERE id='r64'")
        .unwrap();
    let storage = seed.open(AFTER_SUCCESS);
    let (got, _) = prune(&storage, "p", EventRetention::default(), false, frozen()).await;
    assert!(got.is_err());
    assert_eq!(seed.marks("p", "r00"), (Some(1), Some(AFTER_SUCCESS)));
    assert_eq!(seed.marks("p", "r63"), (Some(1), Some(AFTER_SUCCESS)));
    assert_eq!(seed.left("p", "r64"), 1);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn older_than_keeps_each_class_for_the_longer_age_with_a_strict_boundary() {
    for (older_than, success, failed) in [
        (None, 90, 365),
        (Some(30), 90, 365),
        (Some(180), 180, 365),
        (Some(400), 400, 400),
    ] {
        for (status, days) in [("succeeded", success), ("failed", failed)] {
            let seed = Seed::new();
            seed.run("p", "r", status, FINISHED, 2);
            for (now, events) in [(FINISH + days * DAY, 0), (FINISH + days * DAY + 1, 2)] {
                let storage = seed.open(now);
                let case = format!("{older_than:?} {status} {now}");
                let dry = report(&storage, EventRetention::default(), older_than, true).await;
                assert_eq!(dry.pruned.events, events, "{case}");
                assert_eq!(seed.left("p", "r"), 2, "{case}");
                assert_eq!(seed.marks("p", "r"), (None, None), "{case}");
                let real = report(&storage, EventRetention::default(), older_than, false).await;
                assert_eq!(real, dry, "{case}");
                assert_eq!(seed.left("p", "r"), 2 - events as i64, "{case}");
                storage.close().await.unwrap();
                drop(storage);
            }
        }
    }
}

#[tokio::test]
async fn both_modes_say_why_each_unreached_class_is_kept() {
    const SUCCESS_NEVER: &str = "successful runs: events are kept forever by configuration \
        (never). To prune sooner, change retention.events.success_days.";
    const FAILED_NEVER_30: &str = "failed runs: events are kept forever by configuration \
        (never); --older-than 30 has no effect. To prune sooner, change \
        retention.events.failed_days.";
    const SUCCESS_NEVER_30: &str = "successful runs: events are kept forever by configuration \
        (never); --older-than 30 has no effect. To prune sooner, change \
        retention.events.success_days.";
    const SUCCESS_90: &str = "successful runs: kept for 90 days by configuration; \
        --older-than 30 has no effect. To prune sooner, change retention.events.success_days.";
    const FAILED_365_30: &str = "failed runs: kept for 365 days by configuration; \
        --older-than 30 has no effect. To prune sooner, change retention.events.failed_days.";
    const FAILED_365_180: &str = "failed runs: kept for 365 days by configuration; \
        --older-than 180 has no effect. To prune sooner, change retention.events.failed_days.";
    let policy = |success_days, failed_days| EventRetention {
        success_days,
        failed_days,
    };
    let default = EventRetention::default();
    let seed = Seed::new();
    seed.run("p", "ok", "succeeded", FINISHED, 2);
    seed.run("p", "bad", "failed", FINISHED, 2);
    // Nothing is old enough, so every case is also a no-op that still explains.
    let storage = seed.open(FINISH + DAY);
    for (configured, older_than, expected) in [
        (default, None, &[][..]),
        (default, Some(30), &[SUCCESS_90, FAILED_365_30]),
        (default, Some(90), &[FAILED_365_30]),
        (default, Some(180), &[FAILED_365_180]),
        (default, Some(365), &[]),
        (default, Some(400), &[]),
        (policy(None, Some(365)), None, &[SUCCESS_NEVER]),
        (
            policy(None, Some(365)),
            Some(30),
            &[SUCCESS_NEVER_30, FAILED_365_30],
        ),
        (
            policy(Some(90), None),
            Some(30),
            &[SUCCESS_90, FAILED_NEVER_30],
        ),
        (
            policy(None, None),
            Some(30),
            &[SUCCESS_NEVER_30, FAILED_NEVER_30],
        ),
    ] {
        // `--older-than 90` is not below the configured 90 days.
        let expected: Vec<String> = expected
            .iter()
            .map(|line| match older_than {
                Some(90) => line.replace("--older-than 30", "--older-than 90"),
                _ => (*line).to_owned(),
            })
            .collect();
        for dry_run in [true, false] {
            let got = report(&storage, configured, older_than, dry_run).await;
            assert_eq!(got.pruned, PruneSummary::default());
            assert_eq!(got.explanations, expected, "{older_than:?} {dry_run}");
        }
    }
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_never_class_survives_any_older_than_and_both_never_is_a_successful_no_op() {
    for (success_days, failed_days, pruned) in [
        (None, Some(365), &["bad"][..]),
        (Some(90), None, &["ok"]),
        (None, None, &[]),
    ] {
        let seed = Seed::new();
        seed.run("p", "ok", "succeeded", FINISHED, 2);
        seed.run("p", "bad", "failed", FINISHED, 2);
        let storage = seed.open(FINISH + 999 * DAY);
        let configured = EventRetention {
            success_days,
            failed_days,
        };
        let dry = report(&storage, configured, Some(400), true).await;
        let real = report(&storage, configured, Some(400), false).await;
        assert_eq!(real, dry);
        assert_eq!(real.pruned.runs, pruned.len() as u64);
        for id in ["ok", "bad"] {
            let left = if pruned.contains(&id) { 0 } else { 2 };
            assert_eq!(seed.left("p", id), left, "{id}");
        }
        storage.close().await.unwrap();
    }
}
