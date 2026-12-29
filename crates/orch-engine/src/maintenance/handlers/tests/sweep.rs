use std::collections::VecDeque;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use futures::FutureExt;
use futures::future::pending;
use orch_core::store::{Principal, StoreError};
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::maintenance::driver::Driver;

const T0: i64 = 1_800_000_000_000;
const DAY: i64 = 86_400_000;
const RETRY: i64 = 5 * 60_000;
const JOB: Job = Job::SweepBlobs;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().expect("read the scripted sweep state")
}

fn owner() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

struct At(AtomicI64);

impl Clock for At {
    fn now_ms(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
    fn now_iso(&self) -> String {
        orch_core::clock::iso_from_epoch_ms(self.now_ms())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Call {
    Temporaries(i64),
    Page(Option<String>, i64),
}

use Call::{Page, Temporaries as Tmp};

/// Records each call and answers as scripted. With no script a call finds
/// nothing to do, and the listing ends on its first page.
#[derive(Default)]
struct Sweeper {
    calls: Mutex<Vec<Call>>,
    pages: Mutex<VecDeque<store::Result<Retirement>>>,
    temporaries: Mutex<VecDeque<store::Result<Temporaries>>>,
    /// Pages that never return.
    hold_pages: Mutex<usize>,
}

impl Sweeper {
    fn page(&self, answer: store::Result<Retirement>) {
        lock(&self.pages).push_back(answer);
    }

    fn temporaries(&self, answer: store::Result<Temporaries>) {
        lock(&self.temporaries).push_back(answer);
    }

    /// The calls since the last look.
    fn took(&self) -> Vec<Call> {
        std::mem::take(&mut lock(&self.calls))
    }
}

fn more(next: &str) -> store::Result<Retirement> {
    Ok(Retirement::Page {
        retired: 1,
        next: Some(next.into()),
    })
}

fn after(cursor: &str) -> Call {
    Page(Some(cursor.into()), T0)
}

#[async_trait]
impl BlobSweeper for Sweeper {
    async fn retire_page(
        &self,
        caller: Caller,
        after: Option<String>,
        now_ms: i64,
    ) -> store::Result<Retirement> {
        assert_eq!(caller, owner());
        lock(&self.calls).push(Page(after, now_ms));
        let hold = {
            let mut left = lock(&self.hold_pages);
            let hold = *left > 0;
            *left = left.saturating_sub(1);
            hold
        };
        if hold {
            pending::<()>().await;
        }
        lock(&self.pages)
            .pop_front()
            .unwrap_or(Ok(Retirement::Page {
                retired: 0,
                next: None,
            }))
    }

    async fn clear_temporaries(&self, now_ms: i64) -> store::Result<Temporaries> {
        lock(&self.calls).push(Tmp(now_ms));
        lock(&self.temporaries)
            .pop_front()
            .unwrap_or(Ok(Temporaries::Cleared(0)))
    }
}

/// The wrapped jobs: records what reaches it.
#[derive(Default)]
struct Inner(Mutex<Vec<String>>);

#[async_trait]
impl Jobs for Inner {
    async fn run(&self, job: Job) -> Result<Ran, JobError> {
        lock(&self.0).push(format!("run {job:?}"));
        Ok(Ran::NotWired)
    }

    async fn look(&self) -> Result<WalSample, JobError> {
        lock(&self.0).push("look".into());
        Ok(WalSample::NotWired)
    }

    async fn checkpoint(&self, trigger: CheckpointTrigger) -> Result<i64, JobError> {
        lock(&self.0).push(format!("checkpoint {trigger:?}"));
        Ok(7)
    }

    async fn save_due(&self, job: Job, due_at: i64) -> store::Result<()> {
        lock(&self.0).push(format!("save {job:?} {due_at}"));
        Ok(())
    }
}

struct Fixture {
    inner: Inner,
    sweeper: Sweeper,
    clock: At,
}

impl Fixture {
    fn new() -> Self {
        Self {
            inner: Inner::default(),
            sweeper: Sweeper::default(),
            clock: At(AtomicI64::new(T0)),
        }
    }

    fn jobs(&self) -> WithSweep<'_> {
        WithSweep::new(&self.inner, &self.sweeper, &self.clock, owner())
    }
}

async fn ran(jobs: &WithSweep<'_>) -> Ran {
    jobs.run(JOB).await.expect("run one sweep pass")
}

fn completed(next_due_at: i64) -> Ran {
    Ran::Completed { next_due_at }
}

fn retry(next_due_at: i64) -> Ran {
    Ran::Retry { next_due_at }
}

#[tokio::test]
async fn a_sweep_runs_both_steps_and_the_next_one_is_due_a_day_later() {
    let f = Fixture::new();
    let jobs = f.jobs();
    for _ in 0..2 {
        assert_eq!(ran(&jobs).await, completed(T0 + DAY));
        assert_eq!(f.sweeper.took(), [Tmp(T0), Page(None, T0)]);
    }
    assert!(lock(&f.inner.0).is_empty());
}

#[tokio::test]
async fn every_other_job_and_call_stays_with_the_wrapped_jobs() {
    let f = Fixture::new();
    let jobs = f.jobs();
    assert_eq!(jobs.run(Job::PruneEvents).await.unwrap(), Ran::NotWired);
    jobs.look().await.unwrap();
    assert_eq!(jobs.checkpoint(CheckpointTrigger::Size).await.unwrap(), 7);
    jobs.save_due(JOB, 9).await.unwrap();
    assert_eq!(
        *lock(&f.inner.0),
        [
            "run PruneEvents",
            "look",
            "checkpoint Size",
            "save SweepBlobs 9"
        ]
    );
    assert_eq!(f.sweeper.took(), []);
}

/// A pass asks for one page, and the temporaries are not listed once a page.
#[tokio::test]
async fn a_listing_takes_one_page_a_pass_and_is_due_at_once_until_it_ends() {
    let f = Fixture::new();
    f.sweeper.page(more("a"));
    f.sweeper.page(more("b"));
    let jobs = f.jobs();
    assert_eq!(ran(&jobs).await, retry(T0));
    assert_eq!(f.sweeper.took(), [Tmp(T0), Page(None, T0)]);
    assert_eq!(ran(&jobs).await, retry(T0));
    assert_eq!(f.sweeper.took(), [after("a")]);
    assert_eq!(ran(&jobs).await, completed(T0 + DAY));
    assert_eq!(f.sweeper.took(), [after("b")]);
}

#[tokio::test]
async fn a_held_deletion_moves_no_cursor_and_is_asked_again_later() {
    let f = Fixture::new();
    f.sweeper.page(more("a"));
    f.sweeper.page(Ok(Retirement::Deferred));
    let jobs = f.jobs();
    assert_eq!(ran(&jobs).await, retry(T0));
    f.sweeper.took();
    assert_eq!(ran(&jobs).await, retry(T0 + RETRY));
    assert_eq!(f.sweeper.took(), [after("a")]);
    assert_eq!(ran(&jobs).await, completed(T0 + DAY));
    assert_eq!(f.sweeper.took(), [after("a")]);
}

#[tokio::test]
async fn deferred_temporaries_are_owed_without_holding_back_or_repeating_the_listing() {
    let f = Fixture::new();
    f.sweeper.temporaries(Ok(Temporaries::Deferred));
    f.sweeper.temporaries(Ok(Temporaries::Deferred));
    f.sweeper.page(more("a"));
    let jobs = f.jobs();
    // More pages: due at once, whatever the temporaries answered.
    assert_eq!(ran(&jobs).await, retry(T0));
    f.sweeper.took();
    // The listing ends and only the temporaries are left.
    assert_eq!(ran(&jobs).await, retry(T0 + RETRY));
    assert_eq!(f.sweeper.took(), [Tmp(T0), after("a")]);
    assert_eq!(ran(&jobs).await, completed(T0 + DAY));
    assert_eq!(f.sweeper.took(), [Tmp(T0)]);
}

#[tokio::test]
async fn a_failed_step_gives_no_due_time_and_does_not_undo_or_stop_the_other() {
    let f = Fixture::new();
    f.sweeper.temporaries(Err(StoreError::CounterExhausted));
    f.sweeper.page(more("a"));
    f.sweeper.page(Err(StoreError::CounterExhausted));
    let jobs = f.jobs();
    assert!(jobs.run(JOB).await.is_err());
    assert_eq!(f.sweeper.took(), [Tmp(T0), Page(None, T0)]);
    // The temporaries are still owed; the page fails and keeps its cursor.
    assert!(jobs.run(JOB).await.is_err());
    assert_eq!(f.sweeper.took(), [Tmp(T0), after("a")]);
    assert_eq!(ran(&jobs).await, completed(T0 + DAY));
    assert_eq!(f.sweeper.took(), [after("a")]);
}

/// A stop drops the pass, and a restart builds the jobs anew. The committed age
/// marks are the storage's, so neither loses them.
#[tokio::test]
async fn a_dropped_pass_keeps_its_place_and_a_new_binding_starts_at_the_head() {
    let f = Fixture::new();
    f.sweeper.page(more("a"));
    let jobs = f.jobs();
    assert_eq!(ran(&jobs).await, retry(T0));
    f.sweeper.took();
    *lock(&f.sweeper.hold_pages) = 1;
    assert!(jobs.run(JOB).now_or_never().is_none());
    assert_eq!(f.sweeper.took(), [after("a")]);
    assert_eq!(ran(&jobs).await, completed(T0 + DAY));
    assert_eq!(f.sweeper.took(), [after("a")]);

    f.sweeper.page(more("a"));
    assert_eq!(ran(&jobs).await, retry(T0));
    f.sweeper.took();
    assert_eq!(ran(&f.jobs()).await, completed(T0 + DAY));
    assert_eq!(f.sweeper.took(), [Tmp(T0), Page(None, T0)]);
}

#[tokio::test(start_paused = true)]
async fn the_driver_runs_the_sweep_at_its_due_time_and_saves_the_next_one() {
    let f = Fixture::new();
    let jobs = f.jobs();
    let stop = CancellationToken::new();
    let driver = Driver::new([(JOB, T0)].into());
    let (stopped, ()) = tokio::join!(
        driver.run(&jobs, &f.clock, stop.clone(), Duration::from_secs(5)),
        async {
            sleep(Duration::from_millis(1_500)).await;
            stop.cancel();
        }
    );
    assert_eq!(f.sweeper.took(), [Tmp(T0), Page(None, T0)]);
    // The driver also samples the log, which these jobs do not have.
    let mut reached = lock(&f.inner.0).clone();
    reached.retain(|call| call != "look");
    assert_eq!(reached, [format!("save SweepBlobs {}", T0 + DAY)]);
    assert_eq!(stopped.due[&JOB], T0 + DAY);
    assert!(!stopped.unwired.contains(&JOB));
}

#[tokio::test(start_paused = true)]
async fn a_partial_sweep_stopped_during_its_retry_keeps_the_loaded_deadline() {
    let _project = tempfile::tempdir().expect("create an invented project folder");
    let f = Fixture::new();
    f.sweeper.page(more("a"));
    f.sweeper.page(Ok(Retirement::Deferred));
    let jobs = f.jobs();
    let stop = CancellationToken::new();
    let loaded = T0 - DAY;
    let driver = Driver::new([(JOB, loaded)].into());
    let (stopped, ()) = tokio::join!(
        driver.run(&jobs, &f.clock, stop.clone(), Duration::from_secs(5)),
        async {
            sleep(Duration::from_millis(2_500)).await;
            stop.cancel();
        }
    );
    assert_eq!(f.sweeper.took(), [Tmp(T0), Page(None, T0), after("a")]);
    assert_eq!(stopped.due[&JOB], T0 + RETRY);
    assert!(
        !lock(&f.inner.0)
            .iter()
            .any(|call| call.starts_with("save "))
    );

    // Rebuilding with the same loaded value starts at the head immediately.
    let stop = CancellationToken::new();
    let restarted = f.jobs();
    let (stopped, ()) = tokio::join!(
        Driver::new([(JOB, loaded)].into()).run(
            &restarted,
            &f.clock,
            stop.clone(),
            Duration::from_secs(5)
        ),
        async {
            sleep(Duration::from_millis(500)).await;
            stop.cancel();
        }
    );
    assert_eq!(f.sweeper.took(), [Tmp(T0), Page(None, T0)]);
    assert!(lock(&f.inner.0).contains(&format!("save SweepBlobs {}", T0 + DAY)));
    assert_eq!(stopped.due[&JOB], T0 + DAY);
}

#[derive(Default)]
struct Deletions {
    pages: Mutex<VecDeque<crate::maintenance::pending_blobs::PendingPage>>,
    calls: Mutex<Vec<(u64, u64)>>,
}

#[async_trait]
impl crate::maintenance::pending_blobs::PendingBlobPages for Deletions {
    async fn highest_pending(&self, caller: Caller) -> store::Result<Option<u64>> {
        assert_eq!(caller, owner());
        lock(&self.calls).push((0, 0));
        Ok(Some(17))
    }

    async fn replay_page(
        &self,
        caller: Caller,
        after: u64,
        through: u64,
        _: i64,
    ) -> store::Result<crate::maintenance::pending_blobs::PendingPage> {
        assert_eq!(caller, owner());
        lock(&self.calls).push((after, through));
        Ok(lock(&self.pages).pop_front().expect("scripted replay page"))
    }
}

#[tokio::test]
async fn the_sweep_owner_retries_replay_without_restarting_the_round() {
    use crate::maintenance::pending_blobs::{PendingPage, WithPendingBlobs};

    let _project = tempfile::tempdir().expect("create an invented project folder");
    let f = Fixture::new();
    let sweep = f.jobs();
    let deletions = Deletions::default();
    let stop = CancellationToken::new();
    let saved = T0 + DAY / 2;
    let jobs = WithPendingBlobs::new(&sweep, &deletions, &f.clock, owner(), &stop, saved);
    *lock(&deletions.pages) = [
        PendingPage {
            deferred: 1,
            next: Some(16),
            ..PendingPage::default()
        },
        PendingPage {
            settled: 1,
            ..PendingPage::default()
        },
        PendingPage {
            settled: 1,
            ..PendingPage::default()
        },
        PendingPage {
            incomplete: true,
            ..PendingPage::default()
        },
        PendingPage {
            unconfirmed: 1,
            next: Some(16),
            ..PendingPage::default()
        },
        PendingPage {
            settled: 1,
            ..PendingPage::default()
        },
        PendingPage {
            settled: 1,
            ..PendingPage::default()
        },
    ]
    .into();

    assert_eq!(
        jobs.run(JOB).await.expect("try startup replay"),
        retry(T0 + RETRY)
    );
    assert_eq!(f.sweeper.took(), []);
    f.clock.0.store(T0 + RETRY, Ordering::SeqCst);
    assert_eq!(
        jobs.run(JOB).await.expect("retry startup replay"),
        retry(saved)
    );
    assert_eq!(f.sweeper.took(), []);
    assert_eq!(
        *lock(&deletions.calls),
        [(0, 0), (0, 17), (16, 17), (0, 0), (0, 17)]
    );
    lock(&deletions.calls).clear();

    f.clock.0.store(saved, Ordering::SeqCst);
    assert_eq!(
        jobs.run(JOB).await.expect("sweep then try replay"),
        retry(saved + RETRY)
    );
    assert_eq!(f.sweeper.took(), [Tmp(saved), Page(None, saved)]);
    f.clock.0.store(saved + RETRY, Ordering::SeqCst);
    assert_eq!(
        jobs.run(JOB)
            .await
            .expect("retry with one unconfirmed deletion"),
        retry(saved + 2 * RETRY)
    );
    assert_eq!(f.sweeper.took(), []);
    assert!(
        lock(&f.inner.0).is_empty(),
        "the daily deadline was not saved"
    );
    assert_eq!(
        *lock(&deletions.calls),
        [(0, 0), (0, 17), (0, 0), (0, 17), (16, 17)]
    );

    f.clock.0.store(saved + 2 * RETRY, Ordering::SeqCst);
    assert_eq!(
        jobs.run(JOB)
            .await
            .expect("retry after the completed sweep"),
        completed(saved + DAY)
    );
    assert_eq!(f.sweeper.took(), []);
    assert_eq!(
        *lock(&deletions.calls),
        [(0, 0), (0, 17), (0, 0), (0, 17), (16, 17), (0, 0), (0, 17)]
    );

    assert_eq!(
        jobs.run(JOB).await.expect("retry an unconfirmed due save"),
        completed(saved + DAY)
    );
    assert_eq!(f.sweeper.took(), []);
    assert_eq!(lock(&deletions.calls).len(), 7);
}
