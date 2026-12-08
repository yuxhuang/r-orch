//! The pass/fail rule for work series, and controls proving it can fail.
//!
//! A series is (pairs, growing work) at 1x, 2x and 4x. Linear means three things,
//! all size independent constants:
//! 1. total work is bounded by `WORK_PER_PAIR_MAX * pairs + WORK_FIXED_MAX`;
//! 2. the marginal cost between neighbouring sizes never exceeds `WORK_PER_PAIR_MAX`;
//! 3. work grows no faster than the size ratio, within `GROWTH_SLACK_PERCENT`.
//!
//! A growing-prefix rescan has a marginal cost proportional to the prefix. Rule 3
//! catches even a thinned rescan whose coefficient is too small for 1 and 2.

/// Row visits of orch code per Task/Run pair across the whole import, covering
/// every signed fixed point (first full validation, first check after intervening
/// work, W2, W3, completion) each walking both rows of a pair, plus plan digests.
/// Tune against the measured fixed-point fix, with headroom; never against size.
pub const WORK_PER_PAIR_MAX: u64 = 32;
/// Size-independent work (project record, catalogue, counters, retries, totals).
pub const WORK_FIXED_MAX: u64 = 64;
/// Whole-prefix (cold) observations in one fault-free invocation. The signed
/// points are a small fixed set; spurious transitions must not scale with size.
/// Slack on rule 3. Counters are deterministic, so this absorbs only rounding
/// and a fixed part that does not scale; it is not a noise allowance.
pub const GROWTH_SLACK_PERCENT: u64 = 12;
pub const COLD_TRANSITIONS_MAX: u64 = 8;

#[derive(Debug, PartialEq, Eq)]
pub enum Verdict {
    Linear,
    /// Total work exceeded the named per-pair bound at this size.
    OverBudget {
        pairs: usize,
        work: u64,
        budget: u64,
    },
    /// Work between two sizes grew faster than the named per-pair bound.
    SuperLinear {
        from: usize,
        to: usize,
        marginal_x1000: u64,
    },
    /// Work grew faster than the size ratio between two sizes.
    FasterThanSize {
        from: usize,
        to: usize,
        work_from: u64,
        work_to: u64,
    },
}

pub fn judge(series: &[(usize, u64)]) -> Verdict {
    for &(pairs, work) in series {
        let budget = WORK_PER_PAIR_MAX * pairs as u64 + WORK_FIXED_MAX;
        if work > budget {
            return Verdict::OverBudget {
                pairs,
                work,
                budget,
            };
        }
    }
    for window in series.windows(2) {
        let ((n1, w1), (n2, w2)) = (window[0], window[1]);
        assert!(n2 > n1, "series must grow");
        let marginal_x1000 = w2.saturating_sub(w1) * 1000 / (n2 - n1) as u64;
        if marginal_x1000 > WORK_PER_PAIR_MAX * 1000 {
            return Verdict::SuperLinear {
                from: n1,
                to: n2,
                marginal_x1000,
            };
        }
        // work(n2) <= (n2/n1) * work(n1) * (1 + slack), in integers.
        if w2 * n1 as u64 * 100 > w1 * n2 as u64 * (100 + GROWTH_SLACK_PERCENT) {
            return Verdict::FasterThanSize {
                from: n1,
                to: n2,
                work_from: w1,
                work_to: w2,
            };
        }
    }
    Verdict::Linear
}

pub fn cold_ok(series: &[(usize, u64)]) -> bool {
    series.iter().all(|&(_, cold)| cold <= COLD_TRANSITIONS_MAX)
}

#[cfg(test)]
mod controls {
    use super::*;
    use crate::fixture::BASE_PAIRS;

    const SIZES: [usize; 3] = [BASE_PAIRS, 2 * BASE_PAIRS, 4 * BASE_PAIRS];

    fn not_linear(v: &Verdict) -> bool {
        !matches!(v, Verdict::Linear)
    }

    fn series(f: impl Fn(u64) -> u64) -> Vec<(usize, u64)> {
        SIZES.iter().map(|&n| (n, f(n as u64))).collect()
    }

    #[test]
    fn a_fixed_point_import_with_five_walks_per_pair_is_linear() {
        assert_eq!(judge(&series(|n| 10 * n + 12)), Verdict::Linear);
    }

    #[test]
    fn a_growing_prefix_rescan_per_group_is_super_linear() {
        // One whole-prefix walk per committed pair: sum of 1..n rows.
        let v = judge(&series(|n| n * (n + 1) / 2));
        assert!(not_linear(&v), "{v:?}");
    }

    #[test]
    fn three_walks_of_the_prefix_per_group_are_super_linear() {
        // The measured 754755674 defect: three re-validations per recovery group.
        let v = judge(&series(|n| 3 * (n * (n + 1) / 2)));
        assert!(not_linear(&v), "{v:?}");
    }

    #[test]
    fn a_rescan_every_eighth_group_is_still_super_linear() {
        // Thinning the rescan does not make it linear; only removing it does.
        let v = judge(&series(|n| 4 * n + (n / 8) * (n / 2)));
        assert!(matches!(v, Verdict::FasterThanSize { .. }), "{v:?}");
    }

    #[test]
    fn a_plan_digest_rebuilt_per_call_is_super_linear() {
        // `state_digest` re-encodes the whole plan on every state check.
        let v = judge(&series(|n| n * (2 * n)));
        assert!(not_linear(&v), "{v:?}");
    }

    #[test]
    fn work_that_exceeds_the_per_pair_budget_at_one_size_is_refused() {
        let v = judge(&[(
            BASE_PAIRS,
            WORK_PER_PAIR_MAX * BASE_PAIRS as u64 + WORK_FIXED_MAX + 1,
        )]);
        assert!(matches!(v, Verdict::OverBudget { .. }), "{v:?}");
    }

    #[test]
    fn cold_transitions_that_grow_with_pairs_exceed_the_constant() {
        assert!(!cold_ok(&series(|n| n / 4)));
        assert!(cold_ok(&series(|_| COLD_TRANSITIONS_MAX)));
    }
}
