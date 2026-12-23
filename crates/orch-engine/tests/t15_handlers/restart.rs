//! A restart: the database is closed and opened again, and a new driver starts
//! from the due times that were confirmed.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

use orch_core::clock::Clock;
use orch_core::store::intents::DONE_RETENTION_MS;
use orch_core::store::request_keys::KEY_TTL_MS;
use orch_domain::RunStatus;
use orch_engine::maintenance::timer::Job;

use super::support::*;

const JOBS: [Job; 4] = [
    Job::PerformIntents,
    Job::ExpireRequestKeys,
    Job::PruneEvents,
    Job::CheckpointWal,
];

fn all_saved(wired: &Wired, jobs: &[Job]) -> bool {
    jobs.iter().all(|&job| !wired.due.of(job).is_empty())
}

/// Wait out two more looks of the driver, in which it starts what is due.
async fn two_looks(wired: &Wired) {
    let seen = wired.log.sampled();
    until("two more looks", || wired.log.sampled() >= seen + 2).await;
}

fn asked(wired: &Wired) -> Vec<Job> {
    let mut jobs: Vec<Job> = lock(&wired.due.asked)
        .iter()
        .map(|&(_, job, _)| job)
        .collect();
    jobs.sort();
    jobs
}

#[tokio::test]
async fn after_a_restart_each_job_runs_from_its_confirmed_due_time_and_not_before() {
    let real = Real::new();
    let wired = Wired::new(&real, BTreeMap::new());
    let stopped = wired
        .drive(JOBS.map(|job| (job, T0)), async {
            until("every first pass", || all_saved(&wired, &JOBS)).await;
        })
        .await;
    let stored = lock(&wired.due.stored).clone();
    assert_eq!(stored, stopped.due);
    drop(wired);

    let real = real.reopen().await;
    // Work for every job, which only a pass can take.
    let intents = real.intents(1, T0 - DONE_RETENTION_MS).await;
    real.keys(0, 1, T0 - KEY_TTL_MS).await;
    real.run("old", RunStatus::Succeeded, T0 - 91 * DAY, 1)
        .await;
    let wired = Wired::new(&real, stored.clone());
    wired
        .drive(stored.clone(), async {
            two_looks(&wired).await;
            assert_eq!(asked(&wired), []);
            assert_eq!(wired.writes.count.load(Ordering::SeqCst), 0);
            assert_eq!(lock(&wired.pruner.passes).len(), 0);
            assert!(lock(&wired.log.calls).is_empty());

            // Move the clock to each due time in turn.
            let past = |job: Job| {
                real.clock.advance(stored[&job] - real.clock.now_ms() + 1);
            };
            past(Job::PerformIntents);
            until("the intents", || all_saved(&wired, &[Job::PerformIntents])).await;
            two_looks(&wired).await;
            assert_eq!(asked(&wired), [Job::PerformIntents]);
            assert_eq!(real.intents_left(&intents).await, 0);
            assert_eq!(real.keys_left(0, 1).await, 1);

            past(Job::ExpireRequestKeys);
            past(Job::CheckpointWal);
            until("the keys and the log", || {
                all_saved(&wired, &[Job::ExpireRequestKeys, Job::CheckpointWal])
            })
            .await;
            two_looks(&wired).await;
            assert_eq!(real.keys_left(0, 1).await, 0);
            assert_eq!(lock(&wired.pruner.passes).len(), 0);
            assert_eq!(real.events("old").await, 1);

            past(Job::PruneEvents);
            until("the prune", || all_saved(&wired, &[Job::PruneEvents])).await;
            assert_eq!(real.events("old").await, 0);
        })
        .await;
}

#[tokio::test]
async fn a_due_time_that_was_not_confirmed_is_run_again_after_a_restart() {
    let real = Real::new();
    let initial = BTreeMap::from(JOBS.map(|job| (job, T0)));
    let wired = Wired::new(&real, initial.clone());
    let unconfirmed = [Job::ExpireRequestKeys, Job::CheckpointWal];
    *lock(&wired.due.refused) = unconfirmed.to_vec();
    let stopped = wired
        .drive(initial.clone(), async {
            until("every first pass", || all_saved(&wired, &JOBS)).await;
        })
        .await;
    let stored = lock(&wired.due.stored).clone();
    for job in unconfirmed {
        assert_eq!(stored[&job], T0, "{job:?}");
        // The driver does not use a time whose save it could not confirm.
        assert_eq!(stopped.due[&job], T0, "{job:?}");
    }
    drop(wired);

    let real = real.reopen().await;
    real.keys(0, 1, T0 - KEY_TTL_MS).await;
    let wired = Wired::new(&real, stored.clone());
    let recorded = Recorded::default();
    let _guard = tracing::subscriber::set_default(recorded.clone());
    wired
        .drive(stored, async {
            until("both passes again", || all_saved(&wired, &unconfirmed)).await;
            two_looks(&wired).await;
        })
        .await;

    assert_eq!(asked(&wired), unconfirmed);
    assert_eq!(lock(&wired.pruner.passes).len(), 0);
    assert_eq!(real.keys_left(0, 1).await, 0);
    // The first call since the database opened cannot tell what it copied.
    assert_eq!(recorded.outcomes(), [("unknown".to_owned(), None)]);
}
