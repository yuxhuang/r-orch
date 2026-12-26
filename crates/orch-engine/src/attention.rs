//! Attention decisions over caller-supplied observations (R82, R83), in
//! [`persist`] the transactions that apply them and in [`waiting`] the sample
//! that the dispatch-off evaluation is given.
//!
//! Inactive: nothing calls them. [`inputs`] owns observation tasks for a
//! caller-supplied disk probe.

pub mod inputs;
pub mod persist;
pub mod waiting;

use std::num::NonZeroU64;

use orch_core::store::attention::{AttentionFacts, ResolutionReason};

/// What the caller owes one attention item, given whether it is open now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttentionStep {
    /// Open an item with these facts.
    Open(AttentionFacts),
    /// Leave the item as it is, open or absent.
    Retain,
    /// Resolve the open item.
    Resolve(ResolutionReason),
}

/// The tasks that could be dispatched now, by the caller's eligibility rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WaitingWork {
    pub tasks: NonZeroU64,
    /// UTC milliseconds since which the longest-waiting of them has waited.
    pub oldest_waiting_at: i64,
}

/// The `dispatch_off_with_work` item owed to the served project (R83).
///
/// A closed item opens once dispatch is off and eligible work has waited ten
/// minutes by `now_ms`. An open one stays while dispatch is off and any
/// eligible work remains, however long that work has waited.
pub fn dispatch_off_step(
    dispatch_enabled: bool,
    waiting: Option<WaitingWork>,
    item_open: bool,
    now_ms: i64,
) -> AttentionStep {
    const TEN_MINUTES_MS: i64 = 10 * 60 * 1000;
    let resolve = |reason| match item_open {
        true => AttentionStep::Resolve(reason),
        false => AttentionStep::Retain,
    };
    if dispatch_enabled {
        return resolve(ResolutionReason::DispatchEnabled);
    }
    let Some(work) = waiting else {
        return resolve(ResolutionReason::NoDispatchableWork);
    };
    if !item_open && now_ms.saturating_sub(work.oldest_waiting_at) >= TEN_MINUTES_MS {
        AttentionStep::Open(AttentionFacts::DispatchOffWithWork {
            waiting_tasks: work.tasks.get(),
            oldest_waiting_at: work.oldest_waiting_at,
        })
    } else {
        AttentionStep::Retain
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEN_MINUTES: i64 = 600_000;
    const SINCE: i64 = 1_000;

    fn work(tasks: u64, oldest_waiting_at: i64) -> Option<WaitingWork> {
        Some(WaitingWork {
            tasks: NonZeroU64::new(tasks).unwrap(),
            oldest_waiting_at,
        })
    }

    #[test]
    fn warning_opens_once_work_has_waited_ten_minutes_with_dispatch_off() {
        for waited in [0, 1, TEN_MINUTES - 1] {
            assert_eq!(
                dispatch_off_step(false, work(3, SINCE), false, SINCE + waited),
                AttentionStep::Retain,
                "waited={waited}"
            );
        }
        for waited in [TEN_MINUTES, TEN_MINUTES + 1] {
            let now = SINCE + waited;
            let facts = AttentionFacts::DispatchOffWithWork {
                waiting_tasks: 3,
                oldest_waiting_at: SINCE,
            };
            facts.validate("p1", now).unwrap();
            assert_eq!(
                dispatch_off_step(false, work(3, SINCE), false, now),
                AttentionStep::Open(facts),
                "waited={waited}"
            );
        }
    }

    #[test]
    fn open_warning_stays_while_eligible_work_remains_with_dispatch_off() {
        // The task that opened it may be gone, leaving only younger ones.
        for waited in [0, TEN_MINUTES - 1, TEN_MINUTES, TEN_MINUTES + 1] {
            assert_eq!(
                dispatch_off_step(false, work(1, SINCE), true, SINCE + waited),
                AttentionStep::Retain,
                "waited={waited}"
            );
        }
    }

    #[test]
    fn enabling_dispatch_resolves_and_never_opens() {
        let now = SINCE + TEN_MINUTES;
        for waiting in [None, work(3, SINCE)] {
            assert_eq!(
                dispatch_off_step(true, waiting, true, now),
                AttentionStep::Resolve(ResolutionReason::DispatchEnabled)
            );
            assert_eq!(
                dispatch_off_step(true, waiting, false, now),
                AttentionStep::Retain
            );
        }
    }

    #[test]
    fn losing_all_eligible_work_resolves_and_never_opens() {
        let now = SINCE + TEN_MINUTES;
        assert_eq!(
            dispatch_off_step(false, None, true, now),
            AttentionStep::Resolve(ResolutionReason::NoDispatchableWork)
        );
        assert_eq!(
            dispatch_off_step(false, None, false, now),
            AttentionStep::Retain
        );
    }

    #[test]
    fn a_time_before_the_wait_began_does_not_open_or_overflow() {
        for (since, now) in [(SINCE, 0), (SINCE, i64::MIN), (i64::MAX, i64::MIN)] {
            assert_eq!(
                dispatch_off_step(false, work(1, since), false, now),
                AttentionStep::Retain,
                "since={since} now={now}"
            );
        }
        assert!(matches!(
            dispatch_off_step(false, work(u64::MAX, 0), false, i64::MAX),
            AttentionStep::Open(_)
        ));
    }
}
