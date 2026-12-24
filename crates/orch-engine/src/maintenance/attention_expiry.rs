//! One `attention.expire` step (R84): resolved attention items older than the
//! retention are deleted, one bounded batch per call, through the shared
//! [`Evaluator`], so that a delete never overtakes an evaluation.
//!
//! Inactive: no job calls it. The step holds no storage handle, so it has no
//! other way to delete.

#![allow(dead_code, reason = "inactive: no maintenance job calls this yet")]

use std::num::NonZeroU64;
use std::time::Duration;

use orch_core::clock::Clock;
use orch_core::store::StoreError;
use orch_core::store::attention::MAX_ATTENTION_DELETE;

use super::timer::next_due_at;
use crate::attention::persist::Evaluator;

/// From a completed pass that found less than a full batch to the next one
/// (spec, "Maintenance jobs").
pub(crate) const PERIOD_MS: NonZeroU64 =
    NonZeroU64::new(24 * 60 * 60 * 1_000).expect("a day is not zero");

/// A batch that committed, and the due time that replaces the job's old one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Completion {
    pub(crate) deleted: usize,
    pub(crate) next_due_at: i64,
}

/// Why a step gives no due time. The job keeps its old one.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ExpiryError {
    /// The delete was refused, or its outcome is unknown. Either way it is not
    /// submitted again here.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// Nothing was submitted.
    #[error("the attention retention reaches back past stored time")]
    CutoffOutOfRange,
    /// The batch committed.
    #[error("the next attention expiry is past the largest timestamp")]
    DueOutOfRange,
}

/// Delete at most one batch of one queue: `project`'s, or the daemon-wide one
/// for the empty string. An item goes when it was resolved more than `retention`
/// before the clock's time, and one resolved exactly then stays. Open items
/// stay, acknowledged or not.
///
/// A full batch may have left some, so the job is due again at once. Otherwise
/// it is due a period after this pass completed.
pub(crate) async fn step(
    evaluator: &Evaluator,
    project: &str,
    clock: &dyn Clock,
    retention: Duration,
) -> Result<Completion, ExpiryError> {
    let cutoff = cutoff(clock.now_ms(), retention).ok_or(ExpiryError::CutoffOutOfRange)?;
    let deleted = evaluator
        .expire(project, cutoff, MAX_ATTENTION_DELETE)
        .await?;
    let completed_at = clock.now_ms();
    let next_due_at = if deleted < MAX_ATTENTION_DELETE {
        next_due_at(completed_at, PERIOD_MS).ok_or(ExpiryError::DueOutOfRange)?
    } else {
        completed_at
    };
    Ok(Completion {
        deleted,
        next_due_at,
    })
}

/// The time an item must have been resolved before to go. Stored times start at
/// zero, so a retention reaching back further is refused, not shortened.
fn cutoff(now_ms: i64, retention: Duration) -> Option<i64> {
    let retention = i64::try_from(retention.as_millis()).ok()?;
    now_ms.checked_sub(retention).filter(|&cutoff| cutoff >= 0)
}

#[cfg(test)]
mod tests {
    mod sqlite;

    use super::*;

    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};

    use async_trait::async_trait;
    use orch_core::store::attention::{
        Attention, AttentionFacts, AttentionFilter, DiskSubject, ResolutionReason,
    };
    use orch_core::store::fake::FakeStorage;
    use orch_core::store::{
        Caller, CommitEvidence, Lane, Principal, ReadSnapshot, Result, Storage, StorageExt,
        WriteWork,
    };
    use tokio::sync::Semaphore;

    const DAY: i64 = 86_400_000;
    const RETENTION: Duration = Duration::from_secs(90 * 86_400);
    const NOW: i64 = 100 * DAY;
    /// An item resolved here is exactly the retention old at `NOW`.
    const CUTOFF: i64 = 10 * DAY;
    const PROJECT: &str = "p1";
    const FOREIGN: &str = "p2";
    const DAEMON: &str = "";

    /// Each reading is one millisecond after the last, so that a due time shows
    /// which reading it came from.
    struct Ticking(AtomicI64);

    impl Ticking {
        fn at(now: i64) -> Self {
            Self(AtomicI64::new(now))
        }
    }

    impl Clock for Ticking {
        fn now_ms(&self) -> i64 {
            self.0.fetch_add(1, Ordering::SeqCst)
        }
        fn now_iso(&self) -> String {
            orch_core::clock::iso_from_epoch_ms(self.0.load(Ordering::SeqCst))
        }
    }

    /// Reads `now`, then `completed`.
    struct Jumping(AtomicUsize, i64, i64);

    impl Clock for Jumping {
        fn now_ms(&self) -> i64 {
            match self.0.fetch_add(1, Ordering::SeqCst) {
                0 => self.1,
                _ => self.2,
            }
        }
        fn now_iso(&self) -> String {
            orch_core::clock::iso_from_epoch_ms(self.1)
        }
    }

    fn principal() -> Principal {
        Principal::Owner {
            identity: "synthetic".into(),
        }
    }

    fn caller(project: &str) -> Caller {
        Caller {
            project: project.into(),
            principal: principal(),
        }
    }

    fn fixture() -> (Arc<FakeStorage>, Evaluator) {
        let storage = Arc::new(FakeStorage::default());
        let evaluator = Evaluator::new(storage.clone(), principal());
        (storage, evaluator)
    }

    /// Answers its first write with an unknown outcome, after really committing
    /// or really discarding it, and counts every submission.
    struct Unknown {
        inner: Arc<FakeStorage>,
        commits: bool,
        hide: AtomicBool,
        writes: AtomicUsize,
    }

    #[async_trait]
    impl Storage for Unknown {
        async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>> {
            self.inner.read(caller).await
        }

        async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> Result<()> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            if !self.hide.swap(false, Ordering::SeqCst) {
                return self.inner.write(caller, lane, work).await;
            }
            let commits = self.commits;
            let settled = self
                .inner
                .write(
                    caller,
                    lane,
                    Box::new(move |unit| {
                        work(unit)?;
                        match commits {
                            true => Ok(()),
                            false => Err(orch_core::Error::other("rolled back").into()),
                        }
                    }),
                )
                .await;
            assert_eq!(settled.is_ok(), commits);
            Err(orch_core::Error::other("commit outcome unknown").into())
        }

        async fn write_daemon_owned(
            &self,
            _: Caller,
            _: Lane,
            _: WriteWork,
            _: Arc<dyn CommitEvidence>,
        ) -> Result<()> {
            panic!("expiry uses a plain maintenance write");
        }
    }

    fn stranded(run: &str) -> AttentionFacts {
        AttentionFacts::StrandedLease {
            run: run.into(),
            task: "tsk_synthetic".into(),
            lineage: "0123456789abcdef0123456789abcdef".into(),
            epoch: 1,
            task_in_progress: true,
            agent_busy: false,
        }
    }

    fn waiting() -> AttentionFacts {
        AttentionFacts::DispatchOffWithWork {
            waiting_tasks: 1,
            oldest_waiting_at: 0,
        }
    }

    fn disk() -> AttentionFacts {
        AttentionFacts::DiskFloor {
            subject: DiskSubject::DataDirectory,
            free_bytes: 1,
            floor_bytes: 2,
        }
    }

    /// `count` items of one queue, each opened and resolved at `resolved_at`.
    async fn seed_resolved(storage: &dyn Storage, project: &str, resolved_at: i64, count: usize) {
        let (facts, reason) = if project == DAEMON {
            (disk(), ResolutionReason::DiskSpaceRecovered)
        } else {
            (waiting(), ResolutionReason::DispatchEnabled)
        };
        storage
            .transaction(caller(project), Lane::Maintenance, move |unit| {
                for _ in 0..count {
                    let item = unit.open_attention(&facts, resolved_at)?;
                    unit.resolve_attention(item.id, item.revision, reason, resolved_at)?;
                }
                Ok(())
            })
            .await
            .unwrap();
    }

    async fn rows(storage: &dyn Storage, project: &str) -> Vec<Attention> {
        let snapshot = storage.read(caller(project)).await.unwrap();
        let (mut rows, mut after) = (Vec::new(), None);
        loop {
            let page = snapshot
                .read_attention_page(AttentionFilter::All, after.as_ref(), 1_000)
                .await
                .unwrap();
            rows.extend(page.items);
            if page.next.is_none() {
                return rows;
            }
            after = page.next;
        }
    }

    #[tokio::test]
    async fn resolved_attention_expires() {
        let (storage, evaluator) = fixture();
        let s = storage.as_ref();
        for resolved_at in [CUTOFF - 1, CUTOFF, CUTOFF + 1] {
            seed_resolved(s, PROJECT, resolved_at, 1).await;
        }
        // Both are older than the cutoff and still open.
        s.transaction(caller(PROJECT), Lane::Maintenance, |unit| {
            let seen = unit.open_attention(&stranded("run_acknowledged"), 1)?;
            unit.ack_attention(seen.id, seen.revision, 2)?;
            unit.open_attention(&stranded("run_open"), 1)?;
            Ok(())
        })
        .await
        .unwrap();
        seed_resolved(s, FOREIGN, CUTOFF - 1, 1).await;
        seed_resolved(s, DAEMON, CUTOFF - 1, 1).await;
        let mut kept = rows(s, PROJECT).await;
        assert_eq!(kept.len(), 5);
        kept.remove(0);
        let (foreign, daemon) = (rows(s, FOREIGN).await, rows(s, DAEMON).await);

        let done = step(&evaluator, PROJECT, &Ticking::at(NOW), RETENTION)
            .await
            .unwrap();

        let expected = Completion {
            deleted: 1,
            next_due_at: NOW + 1 + DAY,
        };
        assert_eq!(done, expected);
        assert_eq!(rows(s, PROJECT).await, kept);
        assert_eq!(rows(s, FOREIGN).await, foreign);
        assert_eq!(rows(s, DAEMON).await, daemon);

        // The daemon-wide queue is its own call.
        let done = step(&evaluator, DAEMON, &Ticking::at(NOW), RETENTION)
            .await
            .unwrap();
        assert_eq!(done.deleted, 1);
        assert!(rows(s, DAEMON).await.is_empty());
        assert_eq!(rows(s, FOREIGN).await, foreign);
    }

    #[tokio::test]
    async fn a_full_batch_is_due_at_once_and_a_short_one_a_period_later() {
        let (storage, evaluator) = fixture();
        let s = storage.as_ref();
        // Over one batch, then exactly one batch: the count of a full batch
        // cannot tell whether more remain.
        for (seeded, passes) in [(1_001, [1_000, 1]), (1_000, [1_000, 0])] {
            seed_resolved(s, PROJECT, CUTOFF - 1, seeded).await;
            let mut left = seeded;
            for deleted in passes {
                let done = step(&evaluator, PROJECT, &Ticking::at(NOW), RETENTION)
                    .await
                    .unwrap();
                let next_due_at = if deleted == 1_000 {
                    NOW + 1
                } else {
                    NOW + 1 + DAY
                };
                let expected = Completion {
                    deleted,
                    next_due_at,
                };
                assert_eq!(done, expected, "{seeded}");
                left -= deleted;
                assert_eq!(rows(s, PROJECT).await.len(), left, "{seeded}");
            }
        }
    }

    #[tokio::test]
    async fn a_cutoff_before_stored_time_submits_nothing() {
        let (storage, evaluator) = fixture();
        let s = storage.as_ref();
        seed_resolved(s, PROJECT, 0, 1).await;
        let before = rows(s, PROJECT).await;

        for (now, retention) in [
            (NOW, Duration::MAX),
            (NOW, Duration::from_millis(u64::MAX)),
            (NOW, Duration::from_millis(NOW.unsigned_abs() + 1)),
            (i64::MIN, Duration::from_millis(1)),
            (-1, Duration::ZERO),
        ] {
            let result = step(&evaluator, PROJECT, &Ticking::at(now), retention).await;
            assert!(
                matches!(result, Err(ExpiryError::CutoffOutOfRange)),
                "{now} {retention:?} {result:?}"
            );
        }
        // The last retention that fits puts the cutoff at zero, where the item
        // resolved then is kept.
        let whole = Duration::from_millis(NOW.unsigned_abs());
        let done = step(&evaluator, PROJECT, &Ticking::at(NOW), whole)
            .await
            .unwrap();
        assert_eq!(done.deleted, 0);
        assert_eq!(rows(s, PROJECT).await, before);
    }

    #[tokio::test]
    async fn an_unrepresentable_due_time_is_refused_after_the_batch() {
        let last = i64::MAX - DAY;
        let (storage, evaluator) = fixture();
        let s = storage.as_ref();
        let run = async |completed| {
            let clock = Jumping(AtomicUsize::new(0), NOW, completed);
            step(&evaluator, PROJECT, &clock, RETENTION).await
        };
        seed_resolved(s, PROJECT, 0, 1).await;
        assert_eq!(run(last).await.unwrap().next_due_at, i64::MAX);

        seed_resolved(s, PROJECT, 0, 1).await;
        let result = run(last + 1).await;
        assert!(
            matches!(result, Err(ExpiryError::DueOutOfRange)),
            "{result:?}"
        );
        assert!(rows(s, PROJECT).await.is_empty());

        // A full batch adds no period, so it has nothing to overflow.
        seed_resolved(s, PROJECT, 0, 1_000).await;
        assert_eq!(run(i64::MAX).await.unwrap().next_due_at, i64::MAX);
    }

    #[tokio::test]
    async fn a_retired_generation_deletes_nothing() {
        let (storage, evaluator) = fixture();
        let s = storage.as_ref();
        seed_resolved(s, PROJECT, 0, 1).await;
        let before = rows(s, PROJECT).await;
        evaluator.retire().await;

        let result = step(&evaluator, PROJECT, &Ticking::at(NOW), RETENTION).await;

        assert!(
            matches!(&result, Err(ExpiryError::Store(error))
                if error.to_string().contains("attention evaluator retired")),
            "{result:?}"
        );
        assert_eq!(rows(s, PROJECT).await, before);
    }

    /// The step must not delete the history an evaluation in flight has sighted
    /// (#1061), and a step still waiting at retirement deletes nothing.
    #[tokio::test]
    async fn the_step_waits_behind_an_evaluation_in_flight() {
        for retire in [false, true] {
            let (storage, evaluator) = fixture();
            let s = storage.as_ref();
            seed_resolved(s, PROJECT, 0, 1).await;
            let before = rows(s, PROJECT).await;
            let (sighted, release) = (Semaphore::new(0), Semaphore::new(0));
            let samples = AtomicUsize::new(0);
            let mut evaluation = Box::pin(evaluator.dispatch_off(PROJECT, async || {
                samples.fetch_add(1, Ordering::SeqCst);
                sighted.add_permits(1);
                release.acquire().await.unwrap().forget();
                let work = crate::attention::WaitingWork {
                    tasks: NonZeroU64::MIN,
                    oldest_waiting_at: 0,
                };
                Ok((false, Some(work), NOW))
            }));
            tokio::select! {
                permit = sighted.acquire() => permit.unwrap().forget(),
                result = &mut evaluation => panic!("did not wait: {result:?}"),
            }
            let clock = Ticking::at(NOW);
            let mut expiry = Box::pin(step(&evaluator, PROJECT, &clock, RETENTION));
            // Long enough for a delete that did not wait to have finished.
            let early = tokio::time::timeout(Duration::from_millis(200), &mut expiry).await;
            assert!(early.is_err(), "{early:?}");
            assert_eq!(rows(s, PROJECT).await, before);

            if retire {
                evaluator.retire().await;
                assert!(expiry.await.is_err());
                assert!(evaluation.await.is_err());
                assert_eq!(rows(s, PROJECT).await, before);
                continue;
            }
            release.add_permits(2);
            let (opened, done) = tokio::join!(evaluation, expiry);
            let opened = opened.unwrap().unwrap();
            assert_eq!(done.unwrap().deleted, 1);
            // Overtaking it would have made it sample again.
            assert_eq!(samples.load(Ordering::SeqCst), 1);
            assert_eq!(rows(s, PROJECT).await, [opened]);
        }
    }

    #[tokio::test]
    async fn an_unknown_outcome_gives_no_count_or_due_time_and_is_not_resubmitted() {
        for commits in [true, false] {
            let inner = Arc::new(FakeStorage::default());
            // One over a batch: a second delete would show after either outcome.
            seed_resolved(inner.as_ref(), PROJECT, 0, 1_001).await;
            let storage = Arc::new(Unknown {
                inner: inner.clone(),
                commits,
                hide: AtomicBool::new(true),
                writes: AtomicUsize::new(0),
            });
            let evaluator = Evaluator::new(storage.clone(), principal());

            let result = step(&evaluator, PROJECT, &Ticking::at(NOW), RETENTION).await;

            assert!(
                matches!(result, Err(ExpiryError::Store(_))),
                "{commits} {result:?}"
            );
            assert_eq!(storage.writes.load(Ordering::SeqCst), 1, "{commits}");
            let left = if commits { 1 } else { 1_001 };
            assert_eq!(rows(inner.as_ref(), PROJECT).await.len(), left, "{commits}");

            // A later pass counts only what it deletes itself.
            let done = step(&evaluator, PROJECT, &Ticking::at(NOW), RETENTION)
                .await
                .unwrap();
            assert_eq!(done.deleted, left.min(1_000), "{commits}");
        }
    }
}
