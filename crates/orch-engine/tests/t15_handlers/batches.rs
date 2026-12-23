//! Pruning, finished intents and request keys: what a pass takes from the real
//! database, and what an unknown COMMIT leaves of it.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

use orch_core::store::intents::DONE_RETENTION_MS;
use orch_core::store::request_keys::KEY_TTL_MS;
use orch_domain::RunStatus;
use orch_engine::maintenance::timer::Job;
use orch_infra::sqlite::test_support::CommitFault;

use super::support::*;

const SUCCESS_DAYS: i64 = 90;
const FAILED_DAYS: i64 = 365;
const INTENTS_PERIOD: i64 = 30_000;
const KEYS_PERIOD: i64 = 5 * MINUTE;

#[tokio::test]
async fn the_driver_prunes_only_the_events_that_retention_no_longer_keeps() {
    let real = Real::new();
    let runs = [
        ("succeeded-old", RunStatus::Succeeded, SUCCESS_DAYS + 1, 0),
        ("succeeded-new", RunStatus::Succeeded, SUCCESS_DAYS - 1, 3),
        ("failed-old", RunStatus::Failed, FAILED_DAYS + 1, 0),
        ("failed-new", RunStatus::Failed, FAILED_DAYS - 1, 3),
        ("running", RunStatus::Running, FAILED_DAYS + 1, 3),
    ];
    for (id, status, age, _) in runs {
        real.run(id, status, T0 - age * DAY, 3).await;
    }
    let wired = Wired::new(&real, BTreeMap::new());
    wired
        .drive([(Job::PruneEvents, T0)], async {
            until("a confirmed prune", || {
                wired.due.stored(Job::PruneEvents).is_some()
            })
            .await;
        })
        .await;

    for (id, _, _, left) in runs {
        assert_eq!(real.events(id).await, left, "{id}");
    }
    let snapshot = real.snapshot().await;
    for id in ["succeeded-old", "failed-old"] {
        let result = snapshot.read_run_result(id).await.unwrap().unwrap();
        assert_eq!(result.summary, format!("result of {id}"));
    }
    let [(saved_at, due)] = wired.due.of(Job::PruneEvents)[..] else {
        panic!("one save: {:?}", wired.due.of(Job::PruneEvents));
    };
    assert!((T0 + DAY..=saved_at + DAY).contains(&due), "{due}");
}

#[tokio::test]
async fn an_unknown_prune_commit_is_settled_before_a_due_time_is_saved() {
    // A commit that happened is read back and the first pass completes. One
    // that did not fails that pass, and the driver runs a second.
    for (fault, passes) in [
        (CommitFault::CommittedUnknown, vec![true]),
        (CommitFault::RolledBackUnknown, vec![false, true]),
    ] {
        let real = Real::new();
        real.run(
            "old",
            RunStatus::Succeeded,
            T0 - (SUCCESS_DAYS + 1) * DAY,
            3,
        )
        .await;
        let wired = Wired::new(&real, BTreeMap::new());
        real.control.arm(fault).unwrap();
        wired
            .drive([(Job::PruneEvents, T0)], async {
                until("a confirmed prune", || {
                    wired.due.stored(Job::PruneEvents).is_some()
                })
                .await;
            })
            .await;
        assert_eq!(*lock(&wired.pruner.passes), passes, "{fault:?}");
        assert_eq!(real.events("old").await, 0, "{fault:?}");
        assert_eq!(wired.due.of(Job::PruneEvents).len(), 1, "{fault:?}");
    }
}

/// How long after each save its due time is, having checked that the saves are
/// at least the driver's tick apart.
fn delays(saves: &[(i64, i64)]) -> Vec<i64> {
    assert!(
        saves.windows(2).all(|pair| pair[1].0 - pair[0].0 >= 1_000),
        "paced by the driver: {saves:?}"
    );
    saves.iter().map(|&(at, due)| due - at).collect()
}

/// Two full batches are due again at once and the third waits out `period`.
fn assert_three_passes(saves: &[(i64, i64)], period: i64) {
    let delays = delays(saves);
    assert_eq!(delays.len(), 3, "{saves:?}");
    // A due time is taken when the pass ends, just before it is saved.
    assert!(delays[0] <= 0 && delays[1] <= 0, "{saves:?}");
    assert!((period - 1_000..=period).contains(&delays[2]), "{saves:?}");
}

/// The saves so far end with one that waits: the backlog is gone.
fn caught_up(wired: &Wired, job: Job) -> bool {
    wired.due.of(job).last().is_some_and(|&(at, due)| due > at)
}

#[tokio::test]
async fn finished_intents_leave_the_database_a_thousand_a_pass() {
    let real = Real::new();
    let old = real.intents(2_001, T0 - DONE_RETENTION_MS).await;
    let kept = real.intents(1, T0).await;
    let wired = Wired::new(&real, BTreeMap::new());
    wired
        .drive([(Job::PerformIntents, T0 - MINUTE)], async {
            until("the last batch", || caught_up(&wired, Job::PerformIntents)).await;
        })
        .await;

    assert_eq!(wired.writes.count.load(Ordering::SeqCst), 3);
    assert_eq!(real.intents_left(&old).await, 0);
    assert_eq!(real.intents_left(&kept).await, 1);
    assert_three_passes(&wired.due.of(Job::PerformIntents), INTENTS_PERIOD);
}

#[tokio::test]
async fn expired_request_keys_leave_the_database_a_thousand_a_pass() {
    let real = Real::new();
    real.keys(0, 2_001, T0 - KEY_TTL_MS).await;
    real.keys(2_001, 1, T0).await;
    let wired = Wired::new(&real, BTreeMap::new());
    wired
        .drive([(Job::ExpireRequestKeys, T0 - MINUTE)], async {
            until("the last batch", || {
                caught_up(&wired, Job::ExpireRequestKeys)
            })
            .await;
        })
        .await;

    assert_eq!(wired.writes.count.load(Ordering::SeqCst), 3);
    assert_eq!(real.keys_left(0, 2_001).await, 0);
    assert_eq!(real.keys_left(2_001, 1).await, 1);
    assert_three_passes(&wired.due.of(Job::ExpireRequestKeys), KEYS_PERIOD);
}

#[tokio::test]
async fn a_batch_with_an_unknown_commit_saves_nothing_and_is_run_again() {
    // One more row than a batch holds. A first delete that did commit leaves
    // one row for the second pass; one that did not leaves all of them, which
    // takes a full batch and then a third pass.
    for job in [Job::PerformIntents, Job::ExpireRequestKeys] {
        for (fault, writes) in [
            (CommitFault::CommittedUnknown, 2),
            (CommitFault::RolledBackUnknown, 3),
        ] {
            let real = Real::new();
            let ids = if job == Job::PerformIntents {
                real.intents(1_001, T0 - DONE_RETENTION_MS).await
            } else {
                real.keys(0, 1_001, T0 - KEY_TTL_MS).await;
                Vec::new()
            };
            let wired = Wired::new(&real, BTreeMap::new());
            real.control.arm(fault).unwrap();
            wired
                .drive([(job, T0 - MINUTE)], async {
                    until("the last batch", || caught_up(&wired, job)).await;
                })
                .await;

            let case = format!("{job:?} {fault:?}");
            assert_eq!(wired.writes.count.load(Ordering::SeqCst), writes, "{case}");
            // The failed pass saved no due time.
            assert_eq!(wired.due.of(job).len(), writes - 1, "{case}");
            let left = if job == Job::PerformIntents {
                real.intents_left(&ids).await
            } else {
                real.keys_left(0, 1_001).await
            };
            assert_eq!(left, 0, "{case}");
        }
    }
}
