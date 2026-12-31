//! The checkpoint job against the real log. The backlog is counted in frames of
//! one page, so it can be exactly 64 MiB or a page under it, and nothing in
//! between: 64 MiB less one byte is answered in the adapter's place.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use async_trait::async_trait;
use orch_core::clock::Clock;
use orch_core::store::request_keys::RequestScope;
use orch_core::store::wal::{CheckpointCall, WalStore};
use orch_core::store::{self, Lane, StorageExt, StoreError};
use orch_engine::maintenance::driver::Driver;
use orch_engine::maintenance::handlers::DueTimes;
use orch_engine::maintenance::jobs::wal::SIZE_TRIGGER_BYTES;
use orch_engine::maintenance::timer::Job;
use orch_infra::sqlite::test_support::CommitFault;
use orch_infra::sqlite::{ConnectionRole, DueJob, DueTimeStore, Synchronous, open_connection};
use tokio::sync::{Notify, oneshot};
use tokio_util::sync::CancellationToken;

use super::support::*;

const PERIOD: i64 = 5 * MINUTE;
const RETRY: Duration = Duration::from_secs(1);
const CHECKPOINT_LIMIT: Duration = Duration::from_secs(30);

/// The one saved due time is five minutes from a call that ended after `from`.
fn assert_next_timer(wired: &Wired, from: i64) {
    let saves = wired.due.of(Job::CheckpointWal);
    let [(saved_at, due)] = saves[..] else {
        panic!("one save: {saves:?}");
    };
    assert!(
        (from + PERIOD..=saved_at + PERIOD).contains(&due),
        "{saves:?}"
    );
}

#[tokio::test]
async fn the_size_call_starts_at_exactly_64_mib_and_wins_over_a_due_timer() {
    const UNDER: u64 = TRIGGER_FRAMES - 1;
    const BYTE_UNDER: Option<u64> = Some(SIZE_TRIGGER_BYTES - 1);
    // Frames in the real log, the answer given in place of its size, whether
    // the timer is due and the call that is made.
    let cases = [
        (UNDER, None, false, None),
        (UNDER, BYTE_UNDER, false, None),
        (TRIGGER_FRAMES, None, false, Some("size")),
        (UNDER, None, true, Some("timer")),
        (UNDER, BYTE_UNDER, true, Some("timer")),
        (TRIGGER_FRAMES, None, true, Some("size")),
    ];
    for (frames, scripted, timer_due, trigger) in cases {
        let case = format!("{frames} frames, scripted {scripted:?}, timer due {timer_due}");
        let real = Real::new();
        real.settle_log().await;
        real.fill_to(frames).await;
        let wired = Wired::new(&real, BTreeMap::new());
        *lock(&wired.log.scripted) = scripted;
        let recorded = Recorded::default();
        let _guard = tracing::subscriber::set_default(recorded.clone());
        let started = real.clock.now_ms();
        let timer = if timer_due { T0 } else { T0 + DAY };
        wired
            .drive([(Job::CheckpointWal, timer)], async {
                match trigger {
                    Some(_) => {
                        until("a confirmed call", || {
                            wired.due.stored(Job::CheckpointWal).is_some()
                        })
                        .await;
                    }
                    // Two looks after the first, and still no call.
                    None => until("three looks", || wired.log.sampled() >= 3).await,
                }
            })
            .await;

        assert_eq!(lock(&wired.log.samples)[0].1, Some(frames * PAGE), "{case}");
        let expected: Vec<Logged> = trigger
            .into_iter()
            .map(|trigger| Logged {
                trigger: trigger.into(),
                outcome: "copied_all".into(),
                copied: Some(frames),
            })
            .collect();
        assert_eq!(recorded.calls(), expected, "{case}");
        if trigger.is_some() {
            assert_eq!(real.frames(), 0, "{case}");
            assert_next_timer(&wired, started);
        } else {
            assert_eq!(real.frames(), frames, "{case}");
            assert!(lock(&wired.log.calls).is_empty(), "{case}");
            assert!(wired.due.of(Job::CheckpointWal).is_empty(), "{case}");
        }
    }
}

#[tokio::test]
async fn a_backlog_a_reader_holds_is_credited_in_part_and_then_in_full() {
    let real = Real::new();
    real.settle_log().await;
    let reader = open_connection(&real.data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let before_reader = real.frames();
    reader
        .execute_batch("BEGIN; SELECT count(*) FROM sqlite_master;")
        .unwrap();
    // What the reader holds back is itself enough for a size call.
    real.fill_to(before_reader + TRIGGER_FRAMES).await;
    let wired = Wired::new(&real, BTreeMap::new());
    let recorded = Recorded::default();
    let _guard = tracing::subscriber::set_default(recorded.clone());
    wired
        .drive([(Job::CheckpointWal, T0 + DAY)], async {
            until("two calls", || wired.log.answered() >= 2).await;
            assert_eq!(real.frames(), TRIGGER_FRAMES);
            reader.execute_batch("COMMIT").unwrap();
            until("the rest copied", || {
                recorded
                    .calls()
                    .last()
                    .is_some_and(|call| call.outcome == "copied_all")
            })
            .await;
        })
        .await;

    let outcomes = recorded.outcomes();
    let held = outcomes.len() - 2;
    let mut expected = vec![("copied_part".to_owned(), Some(before_reader))];
    expected.extend(vec![("held_back".to_owned(), Some(0)); held]);
    expected.push(("copied_all".to_owned(), Some(TRIGGER_FRAMES)));
    assert_eq!(outcomes, expected);
    assert!(recorded.triggers().iter().all(|trigger| trigger == "size"));
    let calls = lock(&wired.log.calls).clone();
    assert!(
        calls
            .windows(2)
            .all(|pair| pair[1].started - pair[0].started >= RETRY),
        "{calls:?}"
    );
    assert_eq!(real.frames(), 0);
}

/// Hold the first call past a look and let it end half way to the next one.
/// Calls that end at once are a look apart whatever the job does; after this
/// one only a wait counted from its end puts a second before the next call.
async fn end_the_first_call_between_looks(wired: &Wired, release: &Notify) {
    until("the first call", || lock(&wired.log.calls).len() == 1).await;
    let seen = wired.log.sampled();
    until("a look beside the call", || wired.log.sampled() > seen).await;
    tokio::time::sleep(RETRY / 2).await;
    release.notify_one();
}

/// The calls answered so far all gave `failure`, each a second or more after
/// the one before it ended, and none of them moved the timer.
fn assert_retried(wired: &Wired, recorded: &Recorded, failure: (&str, CheckpointCall)) {
    let calls = lock(&wired.log.calls).clone();
    assert!(calls.len() >= 3, "{calls:?}");
    for call in &calls {
        assert_eq!(call.result, Some(failure.1), "{calls:?}");
    }
    for pair in calls.windows(2) {
        assert!(
            pair[1].started - pair[0].ended.unwrap() >= RETRY,
            "{calls:?}"
        );
    }
    let outcomes = recorded.outcomes();
    assert_eq!(outcomes, vec![(failure.0.to_owned(), None); calls.len()]);
    assert!(wired.due.of(Job::CheckpointWal).is_empty());
    assert_eq!(
        wired.handlers.wal.reports().failing_calls,
        Some(u32::try_from(calls.len()).unwrap())
    );
}

/// The driver a daemon would build: a checkpoint is due at once unless an
/// earlier daemon stored a time.
fn starting(stored: BTreeMap<Job, i64>) -> Driver {
    Driver::with_defaults(stored, BTreeMap::from([(Job::CheckpointWal, T0)]))
}

/// The real SQLite deadline store, with observation at the handler boundary.
struct SqliteWalDue {
    observed: Arc<Due>,
    database: DueTimeStore,
    stop_on_error: Option<CancellationToken>,
    /// Model a lost reply to the handler after SQLite settles the write.
    lose_next_ack: AtomicBool,
    error: Mutex<Option<String>>,
}

#[async_trait]
impl DueTimes for SqliteWalDue {
    async fn save(&self, job: Job, due_at: i64) -> store::Result<()> {
        assert_eq!(job, Job::CheckpointWal);
        self.observed.attempt(job, due_at).await?;
        let result = self.database.save(DueJob::CheckpointWal, due_at).await;
        let result = if result.is_ok() && self.lose_next_ack.swap(false, Ordering::SeqCst) {
            Err(StoreError::Backend(orch_core::Error::other(
                "synthetic lost WAL save acknowledgement",
            )))
        } else {
            result
        };
        if let Err(error) = &result {
            *lock(&self.error) = Some(error.to_string());
            if let Some(stop) = &self.stop_on_error {
                stop.cancel();
            }
        } else {
            self.observed.confirm(job, due_at);
        }
        result
    }
}

/// Load successfully before constructing a driver. Only a missing WAL row
/// lets the driver's default supply its first deadline.
async fn loaded_wal_driver(real: &Real) -> (Wired, Driver) {
    let (wired, driver, _) = wal_driver(real, false, false).await;
    (wired, driver)
}

async fn wal_driver(
    real: &Real,
    stop_on_error: bool,
    lose_ack: bool,
) -> (Wired, Driver, Arc<SqliteWalDue>) {
    let database = real.storage.due_times(owner()).unwrap();
    let stored: BTreeMap<_, _> = database
        .load()
        .await
        .unwrap()
        .get(&DueJob::CheckpointWal)
        .map(|&due| (Job::CheckpointWal, due))
        .into_iter()
        .collect();
    let driver = starting(stored.clone());
    let mut wired = Wired::new(real, stored);
    let due = Arc::new(SqliteWalDue {
        observed: wired.due.clone(),
        database,
        stop_on_error: stop_on_error.then(|| wired.stop.clone()),
        lose_next_ack: AtomicBool::new(lose_ack),
        error: Mutex::default(),
    });
    wired.handlers.due = due.clone();
    (wired, driver, due)
}

fn wal_row(due: i64, revision: i64) -> String {
    format!("[Text(\"maintenance/wal.checkpoint\"), Text(\"{due}\"), Integer({revision})]")
}

#[tokio::test]
async fn wal_deadline_survives_reopen_without_skipping_or_repeating_a_checkpoint() {
    let real = Real::with_manual_clock();
    real.settle_log().await;
    let job = Job::CheckpointWal;
    let recorded = Recorded::default();
    let _guard = tracing::subscriber::set_default(recorded.clone());
    let first_due = T0 + PERIOD;
    let second_due = first_due + PERIOD;
    let third_due = second_due + PERIOD;

    {
        let (wired, driver) = loaded_wal_driver(&real).await;
        assert_eq!(wired.due.stored(job), None);
        let stopped = wired
            .run(driver, async {
                assert_eq!(wired.due.wait_for_save(job, None).await, first_due);
            })
            .await;
        assert_eq!(stopped.due[&job], first_due);
        assert_eq!(wired.log.answered(), 1);
    }
    real.clock.advance(PERIOD - 1);

    let (real, rows) = real.reopen_reading_due().await;
    assert_eq!(rows, [wal_row(first_due, 1)]);
    {
        let (wired, driver) = loaded_wal_driver(&real).await;
        assert_eq!(wired.due.stored(job), Some(first_due));
        let stopped = wired
            .run(driver, async {
                until("a pre-deadline look", || wired.log.sampled() >= 2).await;
            })
            .await;
        assert!(lock(&wired.log.calls).is_empty());
        assert!(wired.due.of(job).is_empty());
        assert_eq!(stopped.due[&job], first_due);
    }
    real.clock.advance(1);

    let real = real.reopen().await;
    {
        let (wired, driver) = loaded_wal_driver(&real).await;
        let stopped = wired
            .run(driver, async {
                assert_eq!(
                    wired.due.wait_for_save(job, Some(first_due)).await,
                    second_due
                );
            })
            .await;
        assert_eq!(wired.log.answered(), 1);
        assert_eq!(wired.due.of(job), [(first_due, second_due)]);
        assert_eq!(stopped.due[&job], second_due);
    }

    let (real, rows) = real.reopen_reading_due().await;
    assert_eq!(rows, [wal_row(second_due, 2)]);
    {
        let (wired, driver) = loaded_wal_driver(&real).await;
        let stopped = wired
            .run(driver, async {
                until("a look after the deadline was advanced", || {
                    wired.log.sampled() >= 2
                })
                .await;
            })
            .await;
        assert!(lock(&wired.log.calls).is_empty());
        assert!(wired.due.of(job).is_empty());
        assert_eq!(stopped.due[&job], second_due);
    }

    real.settle_log().await;
    real.fill_to(TRIGGER_FRAMES).await;
    real.clock.advance(PERIOD);
    {
        let (wired, driver) = loaded_wal_driver(&real).await;
        let stopped = wired
            .run(driver, async {
                assert_eq!(
                    wired.due.wait_for_save(job, Some(second_due)).await,
                    third_due
                );
            })
            .await;
        assert_eq!(stopped.due[&job], third_due);
        assert_eq!(wired.log.answered(), 1);
        assert_eq!(lock(&wired.log.samples)[0].1, Some(SIZE_TRIGGER_BYTES));
    }
    let real = real.reopen().await;
    let (wired, _) = loaded_wal_driver(&real).await;
    assert_eq!(wired.due.stored(job), Some(third_due));
    assert_eq!(recorded.triggers(), ["timer", "timer", "size"]);
}

#[tokio::test]
async fn wal_save_with_hidden_commit_outcome_requires_acknowledgement_and_allows_exact_retry() {
    let next_due = T0 + PERIOD;
    for (fault, committed, expected_error) in [
        (
            CommitFault::RolledBackUnknown,
            false,
            "daemon write did not commit",
        ),
        (
            CommitFault::CommittedUnknown,
            true,
            "synthetic lost WAL save acknowledgement",
        ),
    ] {
        let real = Real::with_manual_clock();
        real.settle_log().await;
        {
            let (wired, driver, due) = wal_driver(&real, true, committed).await;
            real.control.arm(fault).unwrap();
            let stopped = wired
                .run(driver, async {
                    until("the save error", || lock(&due.error).is_some()).await;
                })
                .await;
            assert!(lock(&due.error).as_ref().unwrap().contains(expected_error));
            assert_eq!(wired.due.of(Job::CheckpointWal), [(T0, next_due)]);
            assert_eq!(wired.due.stored(Job::CheckpointWal), None);
            assert_eq!(stopped.due[&Job::CheckpointWal], T0);
            assert_eq!(wired.log.answered(), 1);
        }

        let (real, rows) = real.reopen_reading_due().await;
        assert_eq!(
            rows,
            committed
                .then(|| wal_row(next_due, 1))
                .into_iter()
                .collect::<Vec<_>>()
        );
        {
            let (wired, _, _) = wal_driver(&real, false, false).await;
            assert_eq!(
                wired.due.stored(Job::CheckpointWal),
                committed.then_some(next_due)
            );
            wired
                .handlers
                .due
                .save(Job::CheckpointWal, next_due)
                .await
                .unwrap();
            assert_eq!(wired.due.of(Job::CheckpointWal), [(T0, next_due)]);
            assert_eq!(wired.due.stored(Job::CheckpointWal), Some(next_due));
        }
        let (real, rows) = real.reopen_reading_due().await;
        assert_eq!(rows, [wal_row(next_due, 1)]);
        let (wired, driver) = loaded_wal_driver(&real).await;
        let stopped = wired
            .run(driver, async {
                until("a look after the acknowledged retry", || {
                    wired.log.sampled() >= 2
                })
                .await;
            })
            .await;
        assert!(lock(&wired.log.calls).is_empty());
        assert!(wired.due.of(Job::CheckpointWal).is_empty());
        assert_eq!(stopped.due[&Job::CheckpointWal], next_due);
    }
}

#[tokio::test]
async fn wal_driver_retries_a_refused_save_at_the_same_timestamp_without_another_checkpoint() {
    let real = Real::with_manual_clock();
    real.settle_log().await;
    let next_due = T0 + PERIOD;
    {
        let (wired, driver, due) = wal_driver(&real, false, false).await;
        real.control.arm(CommitFault::RolledBackUnknown).unwrap();
        let stopped = wired
            .run(driver, async {
                assert_eq!(
                    wired.due.wait_for_save(Job::CheckpointWal, None).await,
                    next_due
                );
            })
            .await;
        assert!(
            lock(&due.error)
                .as_ref()
                .unwrap()
                .contains("daemon write did not commit")
        );
        assert_eq!(wired.due.of(Job::CheckpointWal), [(T0, next_due); 2]);
        assert_eq!(stopped.due[&Job::CheckpointWal], next_due);
        assert_eq!(wired.log.answered(), 1);
    }
    let (_, rows) = real.reopen_reading_due().await;
    assert_eq!(rows, [wal_row(next_due, 1)]);
}

#[tokio::test]
async fn a_stop_during_a_call_lets_it_end_and_saves_no_time() {
    let real = Real::new();
    real.settle_log().await;
    let wired = Wired::new(&real, BTreeMap::new());
    let release = Arc::new(Notify::new());
    *lock(&wired.log.hold) = Some(release.clone());
    let stopped = wired
        .run(starting(BTreeMap::new()), async {
            until("the call", || lock(&wired.log.calls).len() == 1).await;
            wired.stop.cancel();
            // Two look periods after the stop, and the call has still to end.
            tokio::time::sleep(2 * RETRY).await;
            release.notify_one();
        })
        .await;

    let calls = lock(&wired.log.calls).clone();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert!(
        matches!(calls[0].result, Some(CheckpointCall::Succeeded(_))),
        "{calls:?}"
    );
    assert_eq!(real.frames(), 0);
    assert!(wired.due.of(Job::CheckpointWal).is_empty());
    assert_eq!(stopped.interrupted, BTreeSet::new());
    // The next start is given the time this one had.
    assert_eq!(stopped.due, BTreeMap::from([(Job::CheckpointWal, T0)]));
}

#[tokio::test]
async fn a_busy_call_saves_nothing_and_is_tried_again_no_sooner_than_a_second_later() {
    let real = Real::new();
    real.settle_log().await;
    let reader = open_connection(&real.data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    reader
        .execute_batch("BEGIN; SELECT count(*) FROM sqlite_master;")
        .unwrap();
    real.keys(0, 1, T0).await;
    // Another checkpointer. A restart waits for the reader and holds the
    // checkpoint lock while it does, so the job's calls find it busy.
    let data = real.data.clone();
    let other = std::thread::spawn(move || {
        let conn = open_connection(&data, ConnectionRole::Checkpoint, Synchronous::Normal).unwrap();
        conn.execute_batch("PRAGMA busy_timeout = 60000").unwrap();
        // It gives up at once when it finds another checkpoint running, so it
        // asks again until it has waited the reader out.
        while conn
            .query_row("PRAGMA wal_checkpoint(RESTART)", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap()
            != 0
        {
            std::thread::sleep(Duration::from_millis(1));
        }
    });
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while real.storage.checkpoint_wal(owner()).await.unwrap() != CheckpointCall::Busy {
        assert!(std::time::Instant::now() < deadline, "never held");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    let wired = Wired::new(&real, BTreeMap::new());
    let recorded = Recorded::default();
    let _guard = tracing::subscriber::set_default(recorded.clone());
    let started = real.clock.now_ms();
    let first = Arc::new(Notify::new());
    *lock(&wired.log.hold) = Some(first.clone());
    wired
        .drive([(Job::CheckpointWal, T0)], async {
            end_the_first_call_between_looks(&wired, &first).await;
            until("three busy calls", || wired.log.answered() >= 3).await;
            assert_retried(&wired, &recorded, ("busy", CheckpointCall::Busy));
            reader.execute_batch("COMMIT").unwrap();
            other.join().unwrap();
            until("a confirmed call", || {
                wired.due.stored(Job::CheckpointWal).is_some()
            })
            .await;
        })
        .await;

    let last = lock(&wired.log.calls).last().unwrap().result;
    assert!(
        matches!(last, Some(CheckpointCall::Succeeded(_))),
        "{last:?}"
    );
    assert_eq!(wired.handlers.wal.reports().failing_calls, None);
    assert_next_timer(&wired, started);
}

#[tokio::test]
async fn a_failed_call_saves_nothing_and_is_tried_again_without_latching_storage() {
    let real = Real::new();
    real.settle_log().await;
    // The checkpoint connection refuses a database with a second link. The
    // writer, already open, is not asked again.
    let link = real.root.path().join("second-link");
    std::fs::hard_link(real.database(), &link).unwrap();
    let wired = Wired::new(&real, BTreeMap::new());
    let recorded = Recorded::default();
    let _guard = tracing::subscriber::set_default(recorded.clone());
    let started = real.clock.now_ms();
    let first = Arc::new(Notify::new());
    *lock(&wired.log.hold) = Some(first.clone());
    wired
        .drive([(Job::CheckpointWal, T0)], async {
            end_the_first_call_between_looks(&wired, &first).await;
            until("three failed calls", || wired.log.answered() >= 3).await;
            assert_retried(&wired, &recorded, ("failed", CheckpointCall::Failed));
            assert!(real.storage.failure_state().failure().is_none());
            std::fs::remove_file(&link).unwrap();
            until("a confirmed call", || {
                wired.due.stored(Job::CheckpointWal).is_some()
            })
            .await;
        })
        .await;

    assert_eq!(wired.handlers.wal.reports().failing_calls, None);
    assert_eq!(real.frames(), 0);
    assert_next_timer(&wired, started);
}

#[tokio::test]
async fn the_real_log_is_sampled_each_second_while_a_call_and_then_its_save_are_held() {
    let real = Real::new();
    real.settle_log().await;
    real.fill_to(TRIGGER_FRAMES).await;
    let wired = Wired::new(&real, BTreeMap::new());
    let call = Arc::new(Notify::new());
    let save = Arc::new(Notify::new());
    *lock(&wired.log.hold) = Some(call.clone());
    *lock(&wired.due.hold) = Some(save.clone());
    wired
        .drive([(Job::CheckpointWal, T0 + DAY)], async {
            until("the call", || lock(&wired.log.calls).len() == 1).await;
            let seen = wired.log.sampled();
            until("three looks beside the call", || {
                wired.log.sampled() >= seen + 3
            })
            .await;
            assert_eq!(lock(&wired.log.calls).len(), 1);
            assert!(wired.due.of(Job::CheckpointWal).is_empty());

            call.notify_one();
            until("the save", || wired.due.of(Job::CheckpointWal).len() == 1).await;
            let seen = wired.log.sampled();
            until("three looks beside the save", || {
                wired.log.sampled() >= seen + 3
            })
            .await;
            assert_eq!(wired.due.stored(Job::CheckpointWal), None);
            assert_eq!(lock(&wired.log.samples).last().unwrap().1, Some(0));

            save.notify_one();
            until("the stored time", || {
                wired.due.stored(Job::CheckpointWal).is_some()
            })
            .await;
        })
        .await;

    let samples = lock(&wired.log.samples).clone();
    // A second apart, with a second more for a loaded host.
    assert!(
        samples
            .windows(2)
            .all(|pair| pair[1].0 - pair[0].0 < 2 * RETRY),
        "{samples:?}"
    );
    assert_eq!(lock(&wired.log.calls).len(), 1);
    let saved = wired.due.of(Job::CheckpointWal)[0].1;
    assert_eq!(wired.due.stored(Job::CheckpointWal), Some(saved));
}

#[tokio::test]
async fn the_log_is_sampled_and_called_while_the_writer_holds_a_transaction() {
    let real = Real::new();
    real.settle_log().await;
    real.fill_to(TRIGGER_FRAMES).await;
    let (entered, inside) = mpsc::channel();
    let (release, held) = mpsc::channel::<()>();
    let storage = real.storage.clone();
    let writer = tokio::spawn(async move {
        storage
            .transaction(owner(), Lane::Entities, move |_| {
                entered.send(()).unwrap();
                // A failed test drops the sender, which also lets it go.
                held.recv().ok();
                Ok(())
            })
            .await
    });
    tokio::task::spawn_blocking(move || inside.recv().unwrap())
        .await
        .unwrap();

    let wired = Wired::new(&real, BTreeMap::new());
    let recorded = Recorded::default();
    let _guard = tracing::subscriber::set_default(recorded.clone());
    wired
        .drive([(Job::CheckpointWal, T0 + DAY)], async {
            until("a confirmed call", || {
                wired.due.stored(Job::CheckpointWal).is_some()
            })
            .await;
            assert!(!writer.is_finished(), "the writer still holds it");
            assert_eq!(lock(&wired.log.samples).last().unwrap().1, Some(0));
        })
        .await;
    // A transaction that has written nothing leaves no frame behind the call.
    assert_eq!(
        recorded.outcomes(),
        [("copied_all".to_owned(), Some(TRIGGER_FRAMES))]
    );
    release.send(()).unwrap();
    writer.await.unwrap().unwrap();
}

/// The database file, which only a checkpoint writes. Reading it releases this
/// process's locks on it, which no other process here needs.
fn main_file(real: &Real) -> Vec<u8> {
    std::fs::read(real.database()).expect("read the test database bytes")
}

fn log_file_length(real: &Real) -> u64 {
    let mut path = real.database().into_os_string();
    path.push("-wal");
    std::fs::metadata(path).expect("stat the test WAL").len()
}

#[tokio::test]
async fn commits_of_the_storage_writer_past_the_default_threshold_run_no_checkpoint() {
    let real = Real::new();
    real.settle_log().await;
    let before = main_file(&real);
    // One bounded commit, well past the 1000 frames at which SQLite checkpoints
    // by default. Waiting for an exact backlog would not end if commits copied it.
    real.expired_large_keys(200).await;

    assert!(main_file(&real) == before, "a commit ran a checkpoint");
    assert!(real.frames() > 1_000, "{}", real.frames());
    let call = tokio::time::timeout(CHECKPOINT_LIMIT, real.storage.checkpoint_wal(owner()))
        .await
        .expect("the explicit checkpoint must return")
        .expect("call the explicit checkpoint");
    assert!(matches!(call, CheckpointCall::Succeeded(_)), "{call:?}");
    assert!(
        main_file(&real) != before,
        "the observation sees no checkpoint"
    );
}

#[tokio::test]
async fn checkpoints_run_on_their_own_connection() {
    let real = Real::new();
    tokio::time::timeout(CHECKPOINT_LIMIT, real.settle_log())
        .await
        .expect("settle the initial WAL before seeding");
    let before = main_file(&real);
    // One commit with a fixed payload budget of 12 × 64 KiB.
    tokio::time::timeout(CHECKPOINT_LIMIT, real.expired_large_keys(12))
        .await
        .expect("commit the bounded checkpoint seed");
    let committed = real.frames();
    assert!(committed > 0, "the checkpoint seed left no backlog");
    assert!(
        main_file(&real) == before,
        "the seed commit ran a checkpoint"
    );

    // Hold the writer after a real write, while also offering work to each lane.
    let (entered, inside) = oneshot::channel();
    let (release, held) = mpsc::channel::<()>();
    let storage = real.storage.clone();
    let writer = tokio::spawn(async move {
        storage
            .transaction(owner(), Lane::Entities, move |unit| {
                let scope = RequestScope::of(unit.caller(), "held-write-0000000")?;
                unit.store_request_key(&scope, "task.update", &"a".repeat(64), "held", T0)?;
                entered.send(()).expect("signal that the held write ran");
                // Dropping the sender on test failure also releases the writer.
                let _ = held.recv_timeout(2 * CHECKPOINT_LIMIT);
                Ok(())
            })
            .await
    });
    tokio::time::timeout(CHECKPOINT_LIMIT, inside)
        .await
        .expect("the writer must enter its transaction")
        .expect("the writer must signal after writing");
    let waiting: Vec<_> = [
        Lane::Claims,
        Lane::Entities,
        Lane::Events,
        Lane::Maintenance,
    ]
    .into_iter()
    .map(|lane| {
        let storage = real.storage.clone();
        tokio::spawn(async move { storage.transaction(owner(), lane, |_| Ok(())).await })
    })
    .collect();
    // Give the submitted tasks a chance to run. An unfinished task says
    // nothing about whether its request has reached a lane.
    tokio::task::yield_now().await;

    let call = tokio::time::timeout(CHECKPOINT_LIMIT, real.storage.checkpoint_wal(owner()))
        .await
        .expect("the call waited for the held writer")
        .expect("call the checkpoint while the writer is held");
    let CheckpointCall::Succeeded(facts) = call else {
        panic!("{call:?}");
    };
    assert_eq!(
        (facts.after.log, facts.after.copied),
        (committed, committed)
    );
    assert!(main_file(&real) != before);
    assert!(!writer.is_finished(), "the writer still holds it");
    assert!(waiting.iter().all(|request| !request.is_finished()));
    release.send(()).expect("release the held writer");
    tokio::time::timeout(CHECKPOINT_LIMIT, async {
        writer
            .await
            .expect("join the writer")
            .expect("commit the held write");
        for request in waiting {
            request
                .await
                .expect("join a submitted request")
                .expect("finish the submitted request");
        }
    })
    .await
    .expect("the writer and submitted requests must finish after release");

    // A connection is opened for the call, and opening refuses a database with
    // a second link. The writer, open already, commits on; its connection is not
    // used in place of the refused one.
    let link = real.root.path().join("second-link");
    std::fs::hard_link(real.database(), &link).expect("add the test database's second link");
    tokio::time::timeout(CHECKPOINT_LIMIT, real.keys(12, 1, T0))
        .await
        .expect("the open writer must commit with the second link present");
    let uncopied = real.frames();
    assert!(uncopied > 0);
    let before = main_file(&real);
    let call = tokio::time::timeout(CHECKPOINT_LIMIT, real.storage.checkpoint_wal(owner()))
        .await
        .expect("the refused checkpoint must return")
        .expect("ask for a checkpoint with the second link present");
    assert_eq!(call, CheckpointCall::Failed);
    assert!(main_file(&real) == before);
    assert_eq!(real.frames(), uncopied);
    std::fs::remove_file(&link).expect("remove the test database's second link");
    let call = tokio::time::timeout(CHECKPOINT_LIMIT, real.storage.checkpoint_wal(owner()))
        .await
        .expect("the recovery checkpoint must return")
        .expect("ask for a checkpoint after removing the second link");
    assert!(matches!(call, CheckpointCall::Succeeded(_)), "{call:?}");
    assert_eq!(real.frames(), 0);
}

#[tokio::test]
async fn the_backlog_is_zero_after_a_complete_checkpoint_while_the_file_keeps_its_length() {
    let real = Real::new();
    let before = main_file(&real);
    // Same bounded seed as the size-trigger test below: one commit with
    // 1,100 × 64 KiB of result data.
    tokio::time::timeout(CHECKPOINT_LIMIT, real.expired_large_keys(1_100))
        .await
        .expect("commit the bounded large WAL seed");
    let backlog = real.frames();
    assert!(
        backlog >= TRIGGER_FRAMES,
        "initial backlog: {backlog} frames"
    );
    assert!(
        main_file(&real) == before,
        "the seed commit ran a checkpoint"
    );
    let length = log_file_length(&real);
    let call = tokio::time::timeout(CHECKPOINT_LIMIT, real.storage.checkpoint_wal(owner()))
        .await
        .expect("the large WAL checkpoint must return")
        .expect("call the large WAL checkpoint");
    assert!(matches!(call, CheckpointCall::Succeeded(_)), "{call:?}");
    assert_eq!(real.frames(), 0);
    assert_eq!(log_file_length(&real), length);
    assert!(length > SIZE_TRIGGER_BYTES, "{length}");

    // The length alone starts no size call.
    let wired = Wired::new(&real, BTreeMap::new());
    wired
        .drive([(Job::CheckpointWal, T0 + DAY)], async {
            until("three looks", || wired.log.sampled() >= 3).await;
        })
        .await;
    assert!(lock(&wired.log.calls).is_empty());
    assert!(
        lock(&wired.log.samples)
            .iter()
            .all(|&(_, bytes)| bytes == Some(0))
    );

    // The next write starts the log again: a few frames in a file that is
    // still as long.
    tokio::time::timeout(CHECKPOINT_LIMIT, real.keys(1_100, 1, T0))
        .await
        .expect("commit one fresh key after the complete checkpoint");
    let frames = real.frames();
    assert!((1..100).contains(&frames), "{frames}");
    assert_eq!(log_file_length(&real), length);
}

#[tokio::test]
async fn the_size_call_runs_beside_the_batched_deletes_of_the_same_database() {
    let real = Real::new();
    // Expired keys with the largest result, so that they alone make a backlog
    // over the trigger.
    real.expired_large_keys(1_100).await;
    let backlog = real.frames();
    assert!(backlog >= TRIGGER_FRAMES, "{backlog}");
    let wired = Wired::new(&real, BTreeMap::new());
    let recorded = Recorded::default();
    let _guard = tracing::subscriber::set_default(recorded.clone());
    let started = real.clock.now_ms();
    let stopped = wired
        .drive(
            [
                (Job::PerformIntents, started),
                (Job::ExpireRequestKeys, started - MINUTE),
                (Job::PruneEvents, started),
                (Job::CheckpointWal, started + DAY),
            ],
            async {
                // The deletes write enough log to cross the trigger again, so
                // the last of it is a later call's.
                until("every job confirmed", || {
                    wired.due.of(Job::ExpireRequestKeys).len() >= 2
                        && wired.due.stored(Job::PerformIntents).is_some()
                        && wired.due.stored(Job::PruneEvents).is_some()
                        && wired.due.stored(Job::CheckpointWal).is_some()
                        && real.frames() < TRIGGER_FRAMES
                })
                .await;
            },
        )
        .await;

    assert_eq!(
        recorded.triggers().first().map(String::as_str),
        Some("size")
    );
    assert!(recorded.triggers().iter().all(|trigger| trigger == "size"));
    assert_eq!(real.keys_left(0, 1_100).await, 0);
    assert_eq!(wired.writes.count.load(Ordering::SeqCst), 3);
    assert_eq!(stopped.unwired, BTreeSet::new());
}
