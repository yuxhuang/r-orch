//! The checkpoint job against the real log. The backlog is counted in frames of
//! one page, so it can be exactly 64 MiB or a page under it, and nothing in
//! between: 64 MiB less one byte is answered in the adapter's place.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use orch_core::clock::Clock;
use orch_core::store::wal::{CheckpointCall, WalStore};
use orch_core::store::{Lane, StorageExt};
use orch_engine::maintenance::driver::Driver;
use orch_engine::maintenance::jobs::wal::SIZE_TRIGGER_BYTES;
use orch_engine::maintenance::timer::Job;
use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
use tokio::sync::Notify;

use super::support::*;

const PERIOD: i64 = 5 * MINUTE;
const RETRY: Duration = Duration::from_secs(1);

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

#[tokio::test]
async fn a_database_with_no_stored_time_is_checkpointed_at_the_start_by_its_default() {
    let real = Real::new();
    real.settle_log().await;
    let wired = Wired::new(&real, BTreeMap::new());
    let recorded = Recorded::default();
    let _guard = tracing::subscriber::set_default(recorded.clone());
    let started = real.clock.now_ms();
    wired
        .run(starting(BTreeMap::new()), async {
            until("a confirmed call", || {
                wired.due.stored(Job::CheckpointWal).is_some()
            })
            .await;
        })
        .await;
    assert_eq!(recorded.triggers(), ["timer"]);
    assert_eq!(real.frames(), 0);
    assert_next_timer(&wired, started);

    // The next start has the stored time, which the default does not replace.
    let stored = lock(&wired.due.stored).clone();
    let next = Wired::new(&real, stored.clone());
    let stopped = next
        .run(starting(stored.clone()), async {
            until("three looks", || next.log.sampled() >= 3).await;
        })
        .await;
    assert!(lock(&next.log.calls).is_empty());
    assert!(next.due.of(Job::CheckpointWal).is_empty());
    assert_eq!(stopped.due, stored);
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
