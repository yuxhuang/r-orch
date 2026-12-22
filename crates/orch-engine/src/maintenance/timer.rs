//! Deadline policy for the single maintenance timer (R43). Deadlines are
//! absolute UTC milliseconds. The caller loads them on startup and persists
//! replacements only after the corresponding job has completed.

use std::collections::BTreeMap;
use std::num::NonZeroU64;

/// The order also breaks ties between equal deadlines.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Job {
    LeaseExpiry,
    PerformIntents,
    EvaluateAttention,
    ExpireRequestKeys,
    ExpireContext,
    ExpireMessages,
    CheckpointWal,
    PruneEvents,
    SweepBlobs,
    ExpireAttention,
    OptimizeDb,
}

/// What the timer can do with its currently loaded deadlines.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimerDecision {
    Idle,
    WaitUntil(i64),
    Due { job: Job, due_at: i64 },
}

/// Select at most one job, oldest due time first. An absent deadline supplies
/// no timer work. The job owner handles first-pass eligibility and triggers
/// outside the timer, such as intent recovery and checkpoint backlog.
pub fn decide(deadlines: &BTreeMap<Job, i64>, now_ms: i64) -> TimerDecision {
    match deadlines.iter().min_by_key(|&(_, due_at)| due_at) {
        Some((&job, &due_at)) if due_at <= now_ms => TimerDecision::Due { job, due_at },
        Some((_, &due_at)) => TimerDecision::WaitUntil(due_at),
        None => TimerDecision::Idle,
    }
}

/// Calculate a replacement deadline from confirmed completion. Missed periods
/// coalesce into one run. A failed or unresolved job keeps its old deadline.
/// The job owner is responsible for atomically accepting the replacement.
/// Lease expiry uses its own writer-time completion contract.
pub fn next_due_at(completed_at: i64, period_ms: NonZeroU64) -> Option<i64> {
    // An unrepresentable deadline must be refused instead of making the job
    // repeatedly eligible at the largest stored timestamp.
    i64::try_from(i128::from(completed_at) + i128::from(period_ms.get())).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    const PERIOD: NonZeroU64 = NonZeroU64::new(30).unwrap();

    #[test]
    fn empty_schedule_is_idle() {
        assert_eq!(decide(&BTreeMap::new(), i64::MAX), TimerDecision::Idle);
    }

    #[test]
    fn due_boundary_is_inclusive() {
        let deadlines = BTreeMap::from([(Job::EvaluateAttention, 20)]);
        assert_eq!(decide(&deadlines, 19), TimerDecision::WaitUntil(20));
        let due = TimerDecision::Due {
            job: Job::EvaluateAttention,
            due_at: 20,
        };
        assert_eq!(decide(&deadlines, 20), due);
        assert_eq!(decide(&deadlines, 21), due);
    }

    #[test]
    fn selects_oldest_job_with_stable_ties() {
        let mut deadlines = BTreeMap::from([
            (Job::LeaseExpiry, 20),
            (Job::ExpireContext, 10),
            (Job::ExpireMessages, 10),
        ]);
        assert_eq!(
            decide(&deadlines, 20),
            TimerDecision::Due {
                job: Job::ExpireContext,
                due_at: 10,
            }
        );
        deadlines.remove(&Job::ExpireContext);
        assert_eq!(
            decide(&deadlines, 20),
            TimerDecision::Due {
                job: Job::ExpireMessages,
                due_at: 10,
            }
        );
    }

    #[test]
    fn equal_deadlines_select_every_job_in_declared_order() {
        let order = [
            Job::LeaseExpiry,
            Job::PerformIntents,
            Job::EvaluateAttention,
            Job::ExpireRequestKeys,
            Job::ExpireContext,
            Job::ExpireMessages,
            Job::CheckpointWal,
            Job::PruneEvents,
            Job::SweepBlobs,
            Job::ExpireAttention,
            Job::OptimizeDb,
        ];
        let mut reversed = order;
        reversed.reverse();
        let mut rotated = order;
        rotated.rotate_left(5);
        for input in [order, reversed, rotated] {
            let mut deadlines = BTreeMap::from(input.map(|job| (job, 10)));
            for job in order {
                assert_eq!(
                    decide(&deadlines, 10),
                    TimerDecision::Due { job, due_at: 10 }
                );
                deadlines.remove(&job);
            }
            assert_eq!(decide(&deadlines, 10), TimerDecision::Idle);
        }
    }

    #[test]
    fn restart_reuses_unmodified_deadlines_until_completion() {
        let stored = BTreeMap::from([(Job::PerformIntents, 30), (Job::EvaluateAttention, 45)]);
        assert_eq!(decide(&stored, 29), TimerDecision::WaitUntil(30));
        let due = TimerDecision::Due {
            job: Job::PerformIntents,
            due_at: 30,
        };
        assert_eq!(decide(&stored, 34), due);
        // An interrupted attempt wrote nothing and a fresh read still sees D.
        let mut reopened = stored.clone();
        assert_eq!(decide(&reopened, 38), due);
        reopened.insert(Job::PerformIntents, next_due_at(40, PERIOD).unwrap());
        assert_eq!(decide(&reopened, 40), TimerDecision::WaitUntil(45));
        assert_eq!(
            decide(&reopened, 45),
            TimerDecision::Due {
                job: Job::EvaluateAttention,
                due_at: 45,
            }
        );
        assert_eq!(reopened[&Job::PerformIntents], 70);
    }

    #[test]
    fn overdue_job_has_one_replacement_after_completion() {
        let mut deadlines = BTreeMap::from([(Job::PerformIntents, 30)]);
        assert_eq!(
            decide(&deadlines, 125),
            TimerDecision::Due {
                job: Job::PerformIntents,
                due_at: 30,
            }
        );
        deadlines.insert(Job::PerformIntents, next_due_at(130, PERIOD).unwrap());
        assert_eq!(decide(&deadlines, 130), TimerDecision::WaitUntil(160));
    }

    #[test]
    fn clock_rollback_waits_for_original_absolute_deadline() {
        let deadlines = BTreeMap::from([(Job::CheckpointWal, 5)]);
        assert_eq!(decide(&deadlines, i64::MIN), TimerDecision::WaitUntil(5));
        assert_eq!(next_due_at(-25, PERIOD), Some(5));
    }

    #[test]
    fn signed_timestamp_limits_are_checked() {
        let deadlines = BTreeMap::from([(Job::LeaseExpiry, i64::MIN)]);
        assert_eq!(
            decide(&deadlines, i64::MAX),
            TimerDecision::Due {
                job: Job::LeaseExpiry,
                due_at: i64::MIN,
            }
        );
        assert_eq!(next_due_at(i64::MAX - 30, PERIOD), Some(i64::MAX));
        assert_eq!(next_due_at(i64::MAX - 29, PERIOD), None);
        assert_eq!(next_due_at(i64::MIN, NonZeroU64::MAX), Some(i64::MAX));
        assert_eq!(next_due_at(0, NonZeroU64::MAX), None);
    }
}
