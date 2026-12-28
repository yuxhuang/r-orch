//! The stop ledger: one atomic word that is the outcome of a stop (controls
//! rule 2, points 7 to 13). It holds two bits for each line, whether
//! `Accepted` was admitted, and whether it is unopened, open or settled. No
//! step takes a lock, so no stalled holder can hold back the outcome.

use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::time::{Duration, Instant};

use orch_engine::joined_controls::{DRAIN_BOUND, LineEnd};

/// The limit of the storage lines and of the composition, counted from T0.
pub(crate) const STORAGE_BOUND: Duration = Duration::from_secs(15);

/// One thing that a clean stop needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Line {
    Build,
    Transport,
    Seats,
    Runs,
    Finishes,
    Disposals,
    OwedOff,
    SaveInFlight,
    Collectors,
    Maintenance,
    Reads,
    Checkpoint,
    WriterLanes,
    StorageClose,
    Composition,
}

impl Line {
    pub(crate) const ALL: [Line; 15] = [
        Line::Build,
        Line::Transport,
        Line::Seats,
        Line::Runs,
        Line::Finishes,
        Line::Disposals,
        Line::OwedOff,
        Line::SaveInFlight,
        Line::Collectors,
        Line::Maintenance,
        Line::Reads,
        Line::Checkpoint,
        Line::WriterLanes,
        Line::StorageClose,
        Line::Composition,
    ];

    /// How long after T0 the line may still end.
    pub(crate) fn bound(self) -> Duration {
        match self {
            Line::Build
            | Line::Transport
            | Line::Seats
            | Line::Runs
            | Line::Finishes
            | Line::Disposals
            | Line::OwedOff
            | Line::SaveInFlight
            | Line::Collectors
            | Line::Maintenance => DRAIN_BOUND,
            Line::Reads
            | Line::Checkpoint
            | Line::WriterLanes
            | Line::StorageClose
            | Line::Composition => STORAGE_BOUND,
        }
    }

    /// The name a stop's report gives the line.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Line::Build => "build",
            Line::Transport => "transport",
            Line::Seats => "seats and drain places",
            Line::Runs => "runs and reaping",
            Line::Finishes => "finishes",
            Line::Disposals => "disposals",
            Line::OwedOff => "owed off",
            Line::SaveInFlight => "save in flight",
            Line::Collectors => "collectors and events",
            Line::Maintenance => "maintenance",
            Line::Reads => "reads",
            Line::Checkpoint => "checkpoint call",
            Line::WriterLanes => "writer lanes",
            Line::StorageClose => "storage close",
            Line::Composition => "composition",
        }
    }

    fn shift(self) -> u32 {
        2 * self as u32
    }

    /// Whether work of the line may still begin: an expired step neither starts
    /// nor becomes clean later.
    pub(crate) fn may_begin(self, t0: Instant, now: Instant) -> bool {
        now < t0 + self.bound()
    }
}

const DONE: u64 = 1;
const FAILED: u64 = 2;
const MISSED: u64 = 3;
const LINE_MASK: u64 = 3;
const OPEN: u64 = 1 << 30;
const SETTLED: u64 = 2 << 30;
const STATE_MASK: u64 = 3 << 30;
const ACCEPTED: u64 = 1 << 32;

fn bits(word: u64, line: Line) -> u64 {
    (word >> line.shift()) & LINE_MASK
}

/// Every still open line that `missed` names becomes missed.
fn miss(mut word: u64, missed: impl Fn(Line) -> bool) -> u64 {
    for line in Line::ALL {
        if bits(word, line) == 0 && missed(line) {
            word |= MISSED << line.shift();
        }
    }
    word
}

/// The change that closes the last open line also settles the word.
fn settle_if_closed(word: u64) -> u64 {
    if Line::ALL.iter().all(|line| bits(word, *line) != 0) {
        (word & !STATE_MASK) | SETTLED
    } else {
        word
    }
}

/// What a settled ledger says. It is the same for every reader.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Outcome {
    pub(crate) failed: Vec<Line>,
    pub(crate) missed: Vec<Line>,
}

impl Outcome {
    pub(crate) fn clean(&self) -> bool {
        self.failed.is_empty() && self.missed.is_empty()
    }
}

/// Unopened when made.
#[derive(Debug, Default)]
pub(crate) struct Ledger(AtomicU64);

impl Ledger {
    /// Repeats one compare-and-set until it succeeds or `change` declines.
    fn update(&self, change: impl Fn(u64) -> Option<u64>) -> bool {
        let mut word = self.0.load(SeqCst);
        while let Some(new) = change(word) {
            match self.0.compare_exchange(word, new, SeqCst, SeqCst) {
                Ok(_) => return true,
                Err(current) => word = current,
            }
        }
        false
    }

    /// Unopened to open. The opener then looks at the parts and reports those
    /// already at rest.
    pub(crate) fn open(&self) -> bool {
        self.0.compare_exchange(0, OPEN, SeqCst, SeqCst).is_ok()
    }

    /// A line has ended. `reading` is the caller's one look at the clock after
    /// that end held; at or after the line's limit the line is missed. Only an
    /// open line of an open ledger changes, so the first final change wins.
    pub(crate) fn report(&self, line: Line, end: LineEnd, t0: Instant, reading: Instant) -> bool {
        let value = match end {
            _ if !line.may_begin(t0, reading) => MISSED,
            LineEnd::Done => DONE,
            LineEnd::Failed => FAILED,
        };
        self.update(|word| {
            (word & STATE_MASK == OPEN && bits(word, line) == 0)
                .then(|| settle_if_closed(word | value << line.shift()))
        })
    }

    /// At a limit, the open lines of that limit are missed.
    pub(crate) fn sweep(&self, t0: Instant, now: Instant) {
        self.update(|word| {
            let swept = miss(word, |line| !line.may_begin(t0, now));
            (word & STATE_MASK == OPEN && swept != word).then(|| settle_if_closed(swept))
        });
    }

    /// The exit guard's own settlement at T0 + 19 s, also of an unopened
    /// ledger. It waits for nobody and allocates nothing. Every failure is a
    /// real change of the word, so with N lines it fails at most N + 2 times.
    /// Answers how often it failed.
    pub(crate) fn settle_by_guard(&self) -> u32 {
        self.settle_by_guard_between(|| ())
    }

    fn settle_by_guard_between(&self, mut between: impl FnMut()) -> u32 {
        let mut failed = 0;
        let mut word = self.0.load(SeqCst);
        while word & STATE_MASK != SETTLED {
            let settled = settle_if_closed(miss(word, |_| true));
            between();
            match self.0.compare_exchange(word, settled, SeqCst, SeqCst) {
                Ok(_) => break,
                Err(current) => {
                    word = current;
                    failed += 1;
                }
            }
        }
        failed
    }

    /// The admission of `Accepted`: once, and only while open and unsettled.
    /// The mark changes no line and no outcome.
    pub(crate) fn accept(&self) -> bool {
        self.update(|word| {
            (word & STATE_MASK == OPEN && word & ACCEPTED == 0).then_some(word | ACCEPTED)
        })
    }

    #[cfg(test)]
    pub(crate) fn line_is_open(&self, line: Line) -> bool {
        let word = self.0.load(SeqCst);
        word & STATE_MASK == OPEN && bits(word, line) == 0
    }

    pub(crate) fn outcome(&self) -> Option<Outcome> {
        let word = self.0.load(SeqCst);
        if word & STATE_MASK != SETTLED {
            return None;
        }
        let ended = |value| {
            Line::ALL
                .into_iter()
                .filter(|line| bits(word, *line) == value)
                .collect()
        };
        Some(Outcome {
            failed: ended(FAILED),
            missed: ended(MISSED),
        })
    }
}

#[cfg(test)]
mod tests {
    //! `k` numbers name paper traces of the controls contract.

    use super::*;

    const MS: Duration = Duration::from_millis(1);

    fn opened() -> Ledger {
        let ledger = Ledger::default();
        assert!(ledger.open());
        ledger
    }

    /// Reports every line but `except` as done, punctually.
    fn done_except(ledger: &Ledger, t0: Instant, except: &[Line]) {
        for line in Line::ALL {
            if !except.contains(&line) {
                assert!(ledger.report(line, LineEnd::Done, t0, t0));
            }
        }
    }

    #[test]
    fn the_lines_are_ten_at_cut_and_five_at_the_storage_bound() {
        let at_cut = Line::ALL
            .iter()
            .filter(|l| l.bound() == DRAIN_BOUND)
            .count();
        assert_eq!((at_cut, Line::ALL.len() - at_cut), (10, 5));
        for (index, line) in Line::ALL.into_iter().enumerate() {
            assert_eq!(line as usize, index);
        }
    }

    #[test]
    fn k22_every_line_is_missed_from_its_limit_on() {
        let t0 = Instant::now();
        for line in Line::ALL {
            let limit = t0 + line.bound();
            for (reading, missed) in [(limit - MS, false), (limit, true), (limit + MS, true)] {
                let ledger = opened();
                done_except(&ledger, t0, &[line]);
                assert_eq!(ledger.outcome(), None, "{line:?} is open");
                assert!(ledger.report(line, LineEnd::Done, t0, reading));
                let outcome = ledger.outcome().expect("a settled ledger");
                assert_eq!(outcome.clean(), !missed, "{line:?}");
                assert_eq!(outcome.missed == [line], missed);
            }
        }
    }

    #[test]
    fn every_line_failed_alone_makes_the_stop_incomplete_under_its_name() {
        let t0 = Instant::now();
        let mut names = std::collections::BTreeSet::new();
        for line in Line::ALL {
            let ledger = opened();
            assert!(ledger.report(line, LineEnd::Failed, t0, t0));
            done_except(&ledger, t0, &[line]);
            let outcome = ledger.outcome().expect("a settled ledger");
            assert!(!outcome.clean(), "{line:?}");
            assert_eq!((outcome.failed, outcome.missed), (vec![line], vec![]));
            names.insert(line.name());
        }
        assert_eq!(names.len(), Line::ALL.len(), "each line has its own name");
    }

    #[test]
    fn a_failed_line_is_named_and_the_first_final_change_wins() {
        let t0 = Instant::now();
        let ledger = opened();
        assert!(ledger.report(Line::Build, LineEnd::Failed, t0, t0));
        assert!(!ledger.report(Line::Build, LineEnd::Done, t0, t0));
        done_except(&ledger, t0, &[Line::Build]);
        let outcome = ledger.outcome().expect("a settled ledger");
        assert_eq!(outcome.failed, [Line::Build]);
        assert_eq!(outcome.failed[0].name(), "build");
    }

    #[test]
    fn k18_and_k21_a_sweep_takes_only_its_limit_and_later_reports_change_nothing() {
        let t0 = Instant::now();
        let ledger = opened();
        ledger.sweep(t0, t0 + DRAIN_BOUND);
        assert_eq!(ledger.outcome(), None, "the storage lines stay open");
        assert!(!ledger.report(Line::OwedOff, LineEnd::Done, t0, t0));
        assert!(ledger.report(Line::Reads, LineEnd::Done, t0, t0 + DRAIN_BOUND));
        ledger.sweep(t0, t0 + STORAGE_BOUND);
        let settled = ledger.outcome().expect("a settled ledger");
        assert_eq!(settled.missed.len(), 14);
        assert!(!settled.missed.contains(&Line::Reads));
        for line in Line::ALL {
            assert!(!ledger.report(line, LineEnd::Done, t0, t0));
        }
        assert_eq!(ledger.settle_by_guard(), 0);
        assert_eq!(ledger.outcome(), Some(settled));
    }

    #[test]
    fn k82_a_punctual_reading_counts_only_while_the_line_is_open() {
        let t0 = Instant::now();
        let reading = t0 + STORAGE_BOUND - MS;
        for sweep_first in [false, true] {
            let ledger = opened();
            done_except(&ledger, t0, &[Line::StorageClose]);
            if sweep_first {
                ledger.sweep(t0, t0 + STORAGE_BOUND);
            }
            let counted = ledger.report(Line::StorageClose, LineEnd::Done, t0, reading);
            assert_eq!(counted, !sweep_first);
            assert_eq!(
                ledger.outcome().expect("a settled ledger").clean(),
                !sweep_first
            );
        }
    }

    #[test]
    fn k84_the_guard_settles_an_unopened_ledger_and_nothing_reopens_it() {
        let t0 = Instant::now();
        let ledger = Ledger::default();
        assert!(!ledger.report(Line::Build, LineEnd::Done, t0, t0));
        assert!(!ledger.accept(), "not open");
        assert_eq!(ledger.settle_by_guard(), 0);
        assert!(!ledger.open());
        assert!(!ledger.report(Line::Build, LineEnd::Done, t0, t0));
        assert!(!ledger.accept());
        assert_eq!(
            ledger.outcome().expect("a settled ledger").missed,
            Line::ALL
        );
    }

    #[test]
    fn k88_accepted_is_admitted_before_settlement_or_never() {
        let t0 = Instant::now();
        // K-88a: the guard first.
        let ledger = opened();
        ledger.settle_by_guard();
        assert!(!ledger.accept());

        // K-88b and K-88c: admitted, then the guard: same names, mark or not.
        let ledger = opened();
        assert!(ledger.accept());
        assert!(!ledger.accept(), "admitted once");
        ledger.settle_by_guard();
        let without = opened();
        without.settle_by_guard();
        assert_eq!(ledger.outcome(), without.outcome());

        // K-88d: admission between the guard's read and its change.
        let ledger = opened();
        let mut admitted = false;
        let failed = ledger.settle_by_guard_between(|| {
            if !admitted {
                admitted = ledger.accept();
            }
        });
        assert_eq!((failed, admitted), (1, true));
        assert_eq!(
            ledger.outcome().expect("a settled ledger").missed,
            Line::ALL
        );

        // K-88e: opening, admission and every report each hit the guard once.
        let ledger = Ledger::default();
        let mut steps = 0;
        let failed = ledger.settle_by_guard_between(|| {
            match steps {
                0 => assert!(ledger.open()),
                1 => assert!(ledger.accept()),
                n => assert!(ledger.report(Line::ALL[n - 2], LineEnd::Done, t0, t0)),
            }
            steps += 1;
        });
        assert_eq!(failed, 17);
        assert!(ledger.outcome().expect("a settled ledger").clean());
    }
}
