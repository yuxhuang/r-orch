use std::num::NonZeroU64;

use orch_core::storage::ContextEntry;
use orch_core::store::{Entity, Filter, Record};
use orch_domain::{Message, MessageChannel, MessageStatus};

use super::attention::{CUTOFF, RETENTION, present, seed as seed_attention};
use super::optimize::Statistics;
use super::*;
use crate::attention::persist::Evaluator;
use crate::maintenance::context_expiry::tests::{rows, seed};

const CONTEXT: Filter = Filter::Context { live_at: None };
const MESSAGES: Filter = Filter::Messages {
    recipient: None,
    participant: None,
};
const CONTEXT_PERIOD: i64 = 10_000;
const MESSAGE_PERIOD: i64 = 30_000;
/// Expiry text before and after every time the test clock shows.
const EXPIRED: &str = "2000-01-01T00:00:00.000Z";
const LIVE: &str = "2999-01-01T00:00:00.000Z";

fn period(ms: i64) -> NonZeroU64 {
    NonZeroU64::new(u64::try_from(ms).unwrap()).unwrap()
}

fn context(id: &str, expires: &str) -> Entity {
    Entity::Context(ContextEntry {
        key: id.into(),
        value: "synthetic".into(),
        created_at: EXPIRED.into(),
        updated_at: EXPIRED.into(),
        ttl_ms: None,
        expires_at: Some(expires.into()),
    })
}

fn message(id: &str, expires: &str) -> Entity {
    Entity::Message(Box::new(Message {
        id: id.into(),
        channel: MessageChannel::Direct,
        from_agent_id: "sender".into(),
        to_agent_id: Some("receiver".into()),
        subject: "synthetic".into(),
        body: "synthetic".into(),
        created_at: EXPIRED.into(),
        expires_at: Some(expires.into()),
        status: MessageStatus::Pending,
        delivered_at: None,
        team_id: None,
        reply_to: None,
    }))
}

/// One row-expiry job, its rows and its period.
#[derive(Clone, Copy)]
struct Family {
    job: Job,
    filter: &'static Filter,
    row: fn(&str, &str) -> Entity,
    period: i64,
}

const FAMILIES: [Family; 2] = [
    Family {
        job: Job::ExpireContext,
        filter: &CONTEXT,
        row: context,
        period: CONTEXT_PERIOD,
    },
    Family {
        job: Job::ExpireMessages,
        filter: &MESSAGES,
        row: message,
        period: MESSAGE_PERIOD,
    },
];

impl Family {
    /// `expired` rows that are due for removal and one that is not.
    async fn seed(self, f: &Fixture, expired: usize) {
        let rows = (0..expired)
            .map(|n| (self.row)(&format!("old{n:03}"), EXPIRED))
            .chain([(self.row)("live", LIVE)])
            .collect();
        seed(&f.store.inner, "p", rows).await;
    }

    async fn rows(self, f: &Fixture) -> Vec<Record> {
        rows(&f.store.inner, "p", self.filter).await
    }
}

/// Every built step over one set of handlers, driven from `due` for `span`.
async fn run(f: &Fixture, due: impl IntoIterator<Item = (Job, i64)>, span: Duration) -> Stopped {
    let stop = CancellationToken::new();
    let evaluator = Evaluator::new(f.store.clone(), owner().principal);
    let handlers = f.handlers(&stop);
    let attention = handlers.with_attention_expiry(&evaluator, RETENTION);
    let expiry = WithRowExpiry {
        jobs: &attention,
        handlers: &handlers,
        context_period: period(CONTEXT_PERIOD),
        message_period: period(MESSAGE_PERIOD),
    };
    let statistics = Statistics::new(f);
    let jobs = WithOptimize {
        jobs: &expiry,
        optimizer: &statistics,
        clock: f.clock.as_ref(),
        caller: owner(),
    };
    let driver = Driver::new(due.into_iter().collect());
    let (stopped, ()) = tokio::join!(
        driver.run(&jobs, f.clock.as_ref(), stop.clone(), GRACE),
        async {
            sleep(span).await;
            stop.cancel();
        }
    );
    stopped
}

/// The jobs whose due time was asked to be saved, in order, without the log's.
fn saved_jobs(f: &Fixture) -> Vec<Job> {
    lock(&f.due.asked)
        .iter()
        .map(|&(_, job, _)| job)
        .filter(|&job| job != Job::CheckpointWal)
        .collect()
}

#[tokio::test(start_paused = true)]
async fn every_built_step_runs_oldest_first_with_ties_in_declared_order() {
    let f = Fixture::new();
    for family in FAMILIES {
        family.seed(&f, 1).await;
    }
    let attention = seed_attention(&f, [CUTOFF - 1]).await;
    let stopped = run(
        &f,
        [
            (Job::PruneEvents, at(-1)),
            (Job::ExpireMessages, at(-3)),
            (Job::ExpireContext, at(-3)),
            (Job::ExpireRequestKeys, at(-3)),
            (Job::PerformIntents, at(-2)),
            (Job::ExpireAttention, at(-5)),
            (Job::OptimizeDb, at(-6)),
            (Job::LeaseExpiry, at(0)),
            (Job::CheckpointWal, at(0)),
            (Job::EvaluateAttention, at(-9)),
            (Job::SweepBlobs, at(-9)),
        ],
        SEC / 2,
    )
    .await;

    assert_eq!(
        saved_jobs(&f),
        [
            Job::OptimizeDb,
            Job::ExpireAttention,
            Job::ExpireRequestKeys,
            Job::ExpireContext,
            Job::ExpireMessages,
            Job::PerformIntents,
            Job::PruneEvents,
        ]
    );
    for family in FAMILIES {
        let left = family.rows(&f).await;
        assert_eq!(left.len(), 1, "{:?}", family.job);
        assert_eq!(left[0].entity.id(), "live");
        assert_eq!(stopped.due[&family.job], at(0) + family.period);
    }
    assert_eq!(present(&f, &attention).await, [false, true]);
    assert_eq!(*lock(&f.expiry.calls), [at(0)]);
    assert_eq!(*lock(&f.log.calls), [at(0)]);
    // The two jobs that have no step keep their times and are named.
    let unwired = BTreeSet::from([Job::EvaluateAttention, Job::SweepBlobs]);
    assert_eq!(stopped.unwired, unwired);
    for job in unwired {
        assert_eq!(stopped.due[&job], at(-9));
    }
    assert_eq!(stopped.interrupted, BTreeSet::new());
}

#[tokio::test(start_paused = true)]
async fn row_expiry_waits_for_its_due_time_and_keeps_the_supplied_periods() {
    let due = [(Job::ExpireContext, at(2)), (Job::ExpireMessages, at(3))];
    let f = Fixture::new();
    for family in FAMILIES {
        family.seed(&f, 1).await;
    }
    let stopped = run(&f, due, SEC + SEC / 2).await;
    assert_eq!(lock(&f.due.asked).len(), 0);
    assert_eq!(f.store.writes.load(Ordering::SeqCst), 0);
    for (job, due_at) in due {
        assert_eq!(stopped.due[&job], due_at);
    }

    let f = Fixture::new();
    run(&f, due, Duration::from_millis(63_500)).await;
    let saved = |first: i64, period: i64, passes: i64| -> Vec<(i64, i64)> {
        (0..passes)
            .map(|n| at(first) + n * period)
            .map(|when| (when, when + period))
            .collect()
    };
    assert_eq!(f.due.of(Job::ExpireContext), saved(2, CONTEXT_PERIOD, 7));
    assert_eq!(f.due.of(Job::ExpireMessages), saved(3, MESSAGE_PERIOD, 3));
}

#[tokio::test(start_paused = true)]
async fn a_refused_row_expiry_save_keeps_the_due_time_and_a_restart_deletes_nothing_more() {
    for family in FAMILIES {
        let job = family.job;
        let f = Fixture::new();
        family.seed(&f, 1).await;
        let due = at(-1);
        lock(&f.due.stored).insert(job, due);
        f.due.refusals.store(1, Ordering::SeqCst);

        let stopped = run(&f, [(job, due)], SEC / 2).await;
        assert_eq!(f.due.of(job), [(at(0), at(0) + family.period)]);
        assert_eq!(f.due.stored(job), Some(due));
        assert_eq!(stopped.due[&job], due);
        let left = family.rows(&f).await;
        assert_eq!(left.len(), 1);

        // A new driver starts from what is stored, half a second later.
        let stored = f.due.stored(job).unwrap();
        let stopped = run(&f, [(job, stored)], SEC / 2).await;
        let next = at(0) + 500 + family.period;
        assert_eq!(f.due.stored(job), Some(next));
        assert_eq!(stopped.due[&job], next);
        assert_eq!(family.rows(&f).await, left);
        // Only the first pass had anything to write.
        assert_eq!(f.store.writes.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn an_unconfirmed_row_expiry_is_replayed_by_the_same_driver() {
    #[derive(Debug, Clone, Copy)]
    enum Failure {
        RolledBack,
        LostReply,
        LostSave,
    }
    for family in FAMILIES {
        for failure in [Failure::RolledBack, Failure::LostReply, Failure::LostSave] {
            let job = family.job;
            let f = Fixture::new();
            family.seed(&f, 1).await;
            match failure {
                Failure::RolledBack => &f.store.rollbacks,
                Failure::LostReply => &f.store.lose_replies,
                Failure::LostSave => &f.due.lost_replies,
            }
            .store(1, Ordering::SeqCst);

            let stopped = run(&f, [(job, at(-1))], SEC + SEC / 2).await;
            let context = format!("{job:?} {failure:?}");
            assert_eq!(family.rows(&f).await.len(), 1, "{context}");
            let next = at(1) + family.period;
            assert_eq!(f.due.stored(job), Some(next), "{context}");
            assert_eq!(stopped.due[&job], next, "{context}");
            // A batch that rolled back is written again; a committed one is not.
            let writes = if matches!(failure, Failure::RolledBack) {
                2
            } else {
                1
            };
            assert_eq!(f.store.writes.load(Ordering::SeqCst), writes, "{context}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_row_expiry_backlog_takes_one_batch_a_pass_and_lets_the_other_job_in() {
    let f = Fixture::new();
    for family in FAMILIES {
        family.seed(&f, 101).await;
    }
    let due = [(Job::ExpireContext, at(-2)), (Job::ExpireMessages, at(-1))];
    let stopped = run(&f, due, SEC / 2).await;
    for family in FAMILIES {
        assert_eq!(family.rows(&f).await.len(), 2, "{:?}", family.job);
        assert_eq!(stopped.due[&family.job], at(0), "{:?}", family.job);
        assert_eq!(f.due.stored(family.job), Some(at(0)));
    }
    assert_eq!(f.store.writes.load(Ordering::SeqCst), 2);

    // A restart finds both still due and takes what is left.
    let due = FAMILIES.map(|family| (family.job, f.due.stored(family.job).unwrap()));
    let stopped = run(&f, due, SEC / 2).await;
    for family in FAMILIES {
        assert_eq!(family.rows(&f).await.len(), 1, "{:?}", family.job);
        assert_eq!(stopped.due[&family.job], at(0) + 500 + family.period);
    }
    assert_eq!(f.store.writes.load(Ordering::SeqCst), 4);

    // In one driver, each takes a batch before either takes a second one.
    let f = Fixture::new();
    for family in FAMILIES {
        family.seed(&f, 101).await;
    }
    let due = [(Job::ExpireContext, at(-2)), (Job::ExpireMessages, at(-1))];
    run(&f, due, SEC + SEC / 2).await;
    assert_eq!(
        saved_jobs(&f),
        [
            Job::ExpireContext,
            Job::ExpireMessages,
            Job::ExpireContext,
            Job::ExpireMessages,
        ]
    );
    let when: Vec<_> = lock(&f.due.asked).iter().map(|&(when, ..)| when).collect();
    assert_eq!(when, [at(0), at(0), at(1), at(1)]);
}

#[tokio::test(start_paused = true)]
async fn a_stop_during_a_row_expiry_write_leaves_the_rows_and_the_due_time() {
    for family in FAMILIES {
        let job = family.job;
        let f = Fixture::new();
        family.seed(&f, 1).await;
        *lock(&f.store.held) = Some(Arc::new(Notify::new()));
        let due = at(-1);
        let stopped = run(&f, [(job, due)], SEC / 2).await;
        assert_eq!(stopped.interrupted, BTreeSet::from([job]));
        assert_eq!(stopped.due[&job], due);
        assert_eq!(lock(&f.due.asked).len(), 0);
        assert_eq!(family.rows(&f).await.len(), 2);

        run(&f, [(job, due)], SEC / 2).await;
        assert_eq!(family.rows(&f).await.len(), 1);
    }
}
