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

    pub(crate) const STORAGE: [Line; 4] = [
        Line::Reads,
        Line::Checkpoint,
        Line::WriterLanes,
        Line::StorageClose,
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
const NOT_ADMITTED: u64 = 1 << 33;

const BEFORE_BUILD: [Line; 6] = [
    Line::Transport,
    Line::Runs,
    Line::Finishes,
    Line::Disposals,
    Line::Collectors,
    Line::Maintenance,
];

#[derive(Clone, Copy)]
enum Cut {
    Reconcile,
    Deadline { t0: Instant, now: Instant },
    Ordinary,
    Guard,
}

fn value(line: Line, end: LineEnd, t0: Instant, reading: Instant) -> u64 {
    if !line.may_begin(t0, reading) {
        return MISSED;
    }
    match end {
        LineEnd::Done => DONE,
        LineEnd::Failed => FAILED,
    }
}

fn credit(mut word: u64, absent: impl Fn(Line) -> bool) -> u64 {
    for line in Line::ALL {
        if bits(word, line) == 0 && absent(line) {
            word |= DONE << line.shift();
        }
    }
    word
}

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
    /// Recompute against the winning word, with the caller's original sample.
    fn update_between(
        &self,
        change: impl Fn(u64) -> Option<u64>,
        mut between: impl FnMut(),
    ) -> (bool, u32) {
        let mut failed = 0;
        let mut word = self.0.load(SeqCst);
        while let Some(new) = change(word) {
            between();
            match self.0.compare_exchange(word, new, SeqCst, SeqCst) {
                Ok(_) => return (true, failed),
                Err(current) => {
                    word = current;
                    failed += 1;
                }
            }
        }
        (false, failed)
    }

    fn update(&self, change: impl Fn(u64) -> Option<u64>) -> bool {
        self.update_between(change, || ()).0
    }

    pub(crate) fn open(&self, not_admitted: bool) -> bool {
        let classification = if not_admitted { NOT_ADMITTED } else { 0 };
        self.0
            .compare_exchange(0, OPEN | classification, SeqCst, SeqCst)
            .is_ok()
    }

    /// Ordinary ends settle one line. A late Build is classified only by cut.
    pub(crate) fn record(&self, line: Line, end: LineEnd, t0: Instant, reading: Instant) -> bool {
        let value = value(line, end, t0, reading);
        if Line::STORAGE.contains(&line) || (line == Line::Build && value == MISSED) {
            return false;
        }
        self.update(|word| {
            (word & STATE_MASK == OPEN && bits(word, line) == 0)
                .then(|| settle_if_closed(word | value << line.shift()))
        })
    }

    /// All four storage lines describe the same result and the same reading.
    pub(crate) fn record_close(&self, end: LineEnd, t0: Instant, reading: Instant) -> bool {
        let value = value(Line::Reads, end, t0, reading);
        self.update(|word| {
            (word & STATE_MASK == OPEN && bits(word, Line::Reads) == 0).then(|| {
                let quartet = Line::STORAGE
                    .into_iter()
                    .fold(word, |word, line| word | value << line.shift());
                settle_if_closed(quartet)
            })
        })
    }

    pub(crate) fn not_admitted(&self) -> bool {
        self.0.load(SeqCst) & NOT_ADMITTED != 0
    }

    pub(crate) fn build_published(&self) -> bool {
        matches!(bits(self.0.load(SeqCst), Line::Build), DONE | FAILED)
    }

    pub(crate) fn reconcile(&self) {
        self.cut(Cut::Reconcile, || ());
    }

    pub(crate) fn sweep(&self, t0: Instant, now: Instant) {
        self.cut(Cut::Deadline { t0, now }, || ());
    }

    #[cfg(test)]
    pub(crate) fn sweep_between(&self, t0: Instant, now: Instant, between: impl FnMut()) -> u32 {
        self.cut(Cut::Deadline { t0, now }, between)
    }

    #[cfg(test)]
    pub(crate) fn word(&self) -> u64 {
        self.0.load(SeqCst)
    }

    /// The caller has taken irreversible ordinary custody. The same word
    /// still has to establish a published Build or that none was admitted.
    pub(crate) fn finish_ordinary(&self) {
        self.cut(Cut::Ordinary, || ());
    }

    /// Direct fallback, including from Unopened. At most N+2 failures:
    /// opening, Accepted, and one first final transition per line.
    pub(crate) fn settle_by_guard(&self) -> u32 {
        self.cut(Cut::Guard, || ())
    }

    fn cut(&self, policy: Cut, between: impl FnMut()) -> u32 {
        self.update_between(
            |word| {
                let state = word & STATE_MASK;
                if matches!(policy, Cut::Guard) {
                    return (state != SETTLED).then(|| settle_if_closed(miss(word, |_| true)));
                }
                if state != OPEN {
                    return None;
                }

                let not_admitted = word & NOT_ADMITTED != 0;
                let credited = if not_admitted {
                    credit(word, |line| line != Line::Composition)
                } else {
                    word
                };
                let next = match policy {
                    Cut::Reconcile => credited,
                    Cut::Deadline { t0, now } => {
                        let classified =
                            if now >= t0 + DRAIN_BOUND && bits(credited, Line::Build) == 0 {
                                credit(credited, |line| BEFORE_BUILD.contains(&line))
                            } else {
                                credited
                            };
                        miss(classified, |line| !line.may_begin(t0, now))
                    }
                    Cut::Ordinary
                        if not_admitted || matches!(bits(word, Line::Build), DONE | FAILED) =>
                    {
                        miss(credited, |_| true)
                    }
                    Cut::Ordinary => return None,
                    Cut::Guard => unreachable!("the direct guard is handled before classification"),
                };
                (next != word).then(|| settle_if_closed(next))
            },
            between,
        )
        .1
    }

    /// The admission of `Accepted`: once, and only while open and unsettled.
    /// The mark changes no line and no outcome.
    pub(crate) fn accept(&self) -> bool {
        self.update(|word| {
            (word & STATE_MASK == OPEN && word & ACCEPTED == 0).then_some(word | ACCEPTED)
        })
    }

    pub(crate) fn accepted(&self) -> bool {
        self.0.load(SeqCst) & ACCEPTED != 0
    }

    #[cfg(test)]
    pub(crate) fn line_is_open(&self, line: Line) -> bool {
        let word = self.0.load(SeqCst);
        word & STATE_MASK == OPEN && bits(word, line) == 0
    }

    /// Whether every line but `line` has ended done, so that only `line` can
    /// still say that the stop was not clean.
    pub(crate) fn all_done_but(&self, line: Line) -> bool {
        let word = self.0.load(SeqCst);
        Line::ALL
            .into_iter()
            .all(|other| other == line || bits(word, other) == DONE)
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
    use crate::composition::settled_stop_reply;
    use crate::session::intake::{Attached, Intake, Settled, StopAdmission, StopProgress};
    use crate::session::{Peer, ServerConfig};
    use orch_proto::handshake::{
        HandshakeReply, Hello, HelloFrame, ProjectId, RejectCode, Reply, StopState,
    };
    use orch_proto::path::WirePath;
    use std::sync::Arc;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::sync::watch;

    const MS: Duration = Duration::from_millis(1);

    fn opened() -> Ledger {
        let ledger = Ledger::default();
        assert!(ledger.open(false));
        ledger
    }

    /// Reports every line but `except` as done, punctually.
    fn record(ledger: &Ledger, line: Line, end: LineEnd, t0: Instant, at: Instant) -> bool {
        if Line::STORAGE.contains(&line) {
            ledger.record_close(end, t0, at)
        } else {
            ledger.record(line, end, t0, at)
        }
    }

    fn done_except(ledger: &Ledger, t0: Instant, except: &[Line]) {
        for line in Line::ALL {
            if !except.contains(&line) && !Line::STORAGE.contains(&line) {
                ledger.record(line, LineEnd::Done, t0, t0);
            }
        }
        if !except.iter().any(|line| Line::STORAGE.contains(line)) {
            ledger.record_close(LineEnd::Done, t0, t0);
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
                if line == Line::Build && missed {
                    assert!(!ledger.record(line, LineEnd::Done, t0, reading));
                    ledger.sweep(t0, reading);
                } else {
                    assert!(record(&ledger, line, LineEnd::Done, t0, reading));
                }
                let outcome = ledger.outcome().expect("a settled ledger");
                assert_eq!(outcome.clean(), !missed, "{line:?}");
                let expected = if Line::STORAGE.contains(&line) {
                    &Line::STORAGE[..]
                } else {
                    std::slice::from_ref(&line)
                };
                assert_eq!(outcome.missed == expected, missed);
            }
        }
    }

    #[test]
    fn every_line_failed_alone_makes_the_stop_incomplete_under_its_name() {
        let t0 = Instant::now();
        let mut names = std::collections::BTreeSet::new();
        for line in Line::ALL {
            let ledger = opened();
            assert!(record(&ledger, line, LineEnd::Failed, t0, t0));
            done_except(&ledger, t0, &[line]);
            let outcome = ledger.outcome().expect("a settled ledger");
            assert!(!outcome.clean(), "{line:?}");
            let expected = if Line::STORAGE.contains(&line) {
                &Line::STORAGE[..]
            } else {
                std::slice::from_ref(&line)
            };
            assert_eq!(outcome.failed, expected);
            assert!(outcome.missed.is_empty());
            names.insert(line.name());
        }
        assert_eq!(names.len(), Line::ALL.len(), "each line has its own name");
    }

    #[test]
    fn a_failed_line_is_named_and_the_first_final_change_wins() {
        let t0 = Instant::now();
        let ledger = opened();
        assert!(ledger.record(Line::Build, LineEnd::Failed, t0, t0));
        assert!(!ledger.record(Line::Build, LineEnd::Done, t0, t0));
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
        assert!(!ledger.record(Line::OwedOff, LineEnd::Done, t0, t0));
        assert!(ledger.record_close(LineEnd::Done, t0, t0 + DRAIN_BOUND));
        ledger.sweep(t0, t0 + STORAGE_BOUND);
        let settled = ledger.outcome().expect("a settled ledger");
        assert_eq!(settled.missed.len(), 5);
        assert!(!settled.missed.contains(&Line::Reads));
        for line in Line::ALL {
            assert!(!ledger.record(line, LineEnd::Done, t0, t0));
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
            let counted = ledger.record_close(LineEnd::Done, t0, reading);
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
        assert!(!ledger.record(Line::Build, LineEnd::Done, t0, t0));
        assert!(!ledger.accept(), "not open");
        assert_eq!(ledger.settle_by_guard(), 0);
        assert!(!ledger.open(false));
        assert!(!ledger.record(Line::Build, LineEnd::Done, t0, t0));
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
        let failed = ledger.cut(Cut::Guard, || {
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
        let failed = ledger.cut(Cut::Guard, || {
            match steps {
                0 => assert!(ledger.open(false)),
                1 => assert!(ledger.accept()),
                2..=11 => assert!(ledger.record(Line::ALL[steps - 2], LineEnd::Done, t0, t0)),
                12 => assert!(ledger.record_close(LineEnd::Done, t0, t0)),
                _ => assert!(ledger.record(Line::Composition, LineEnd::Done, t0, t0)),
            }
            steps += 1;
        });
        assert_eq!(failed, 14);
        assert!(ledger.outcome().expect("a settled ledger").clean());
    }

    #[test]
    fn e722_all_settlement_orders_keep_first_finals_and_the_storage_quartet() {
        let t0 = Instant::now();
        let at_cut = t0 + DRAIN_BOUND;
        let at_storage = t0 + STORAGE_BOUND;
        let cut = || Cut::Deadline { t0, now: at_cut };
        let storage = || Cut::Deadline {
            t0,
            now: at_storage,
        };

        // Interleave the two deadlines, reconciliation, eligible force and
        // guard, with every prior Composition state. Force and guard may also
        // lose a strong CAS after reading the pre-winner word.
        for composition in [0, DONE, FAILED] {
            for first in 0..5 {
                for second in 0..5 {
                    let ledger = Ledger::default();
                    assert!(ledger.open(true));
                    assert!(ledger.accept());
                    if composition != 0 {
                        let end = if composition == DONE {
                            LineEnd::Done
                        } else {
                            LineEnd::Failed
                        };
                        assert!(ledger.record(Line::Composition, end, t0, t0));
                    }
                    let apply = |index| match index {
                        0 => ledger.reconcile(),
                        1 => ledger.sweep(t0, at_cut),
                        2 => ledger.sweep(t0, at_storage),
                        3 => ledger.finish_ordinary(),
                        4 => {
                            ledger.settle_by_guard();
                        }
                        _ => unreachable!("five policies"),
                    };
                    apply(first);
                    let mut absent = if first == 4 { MISSED } else { DONE };
                    let mut last = composition;
                    if first >= 2 && last == 0 {
                        last = MISSED;
                    }
                    assert_vector(&ledger, absent, last, true);
                    apply(second);
                    if last == 0 && second >= 2 {
                        last = MISSED;
                    }
                    assert_vector(&ledger, absent, last, true);
                    for late in 0..5 {
                        apply(late);
                        if last == 0 && late >= 2 {
                            last = MISSED;
                        }
                        assert_vector(&ledger, absent, last, true);
                    }
                    assert!(!ledger.accept());
                    assert!(!ledger.open(false));
                    assert!(!ledger.record(Line::Build, LineEnd::Done, t0, t0));
                    assert!(!ledger.record_close(LineEnd::Failed, t0, t0));
                    assert_vector(&ledger, absent, last, true);

                    let ledger = Ledger::default();
                    assert!(ledger.open(true));
                    absent = if second == 4 { MISSED } else { DONE };
                    let policy = if first == 4 { Cut::Guard } else { storage() };
                    let count = ledger.cut(policy, || match second {
                        0 => ledger.reconcile(),
                        1 => ledger.sweep(t0, at_cut),
                        2 => ledger.sweep(t0, at_storage),
                        3 => ledger.finish_ordinary(),
                        4 => {
                            ledger.settle_by_guard();
                        }
                        _ => unreachable!("five policies"),
                    });
                    assert_eq!(count, 1, "the first attempt used the stale word");
                    assert_vector(&ledger, absent, MISSED, false);
                }
            }
        }

        // Opener and Accepted can win before the direct guard or both lose.
        let unopened = Ledger::default();
        assert!(!unopened.record(Line::Build, LineEnd::Done, t0, t0));
        unopened.settle_by_guard();
        assert_vector(&unopened, MISSED, MISSED, false);
        assert!(!unopened.open(true));
        assert!(!unopened.accept());

        // A staged sample gains authority only on publication. Compare an
        // early, equality, late and absent Build against each first cutoff.
        for source in [None, Some(at_cut - MS), Some(at_cut), Some(at_cut + MS)] {
            for end in [LineEnd::Done, LineEnd::Failed] {
                for (first, expected_credited) in
                    [(cut(), true), (storage(), true), (Cut::Guard, false)]
                {
                    for report_first in [false, true] {
                        let ledger = opened();
                        let publish =
                            || source.is_some_and(|at| ledger.record(Line::Build, end, t0, at));
                        let timely = source.is_some_and(|at| at < at_cut);
                        if report_first {
                            assert_eq!(publish(), timely);
                        }
                        ledger.finish_ordinary();
                        assert_eq!(ledger.outcome().is_some(), report_first && timely);
                        ledger.cut(first, || ());
                        let stored = ledger.0.load(SeqCst);
                        let build = if report_first && timely {
                            value(Line::Build, end, t0, t0)
                        } else {
                            MISSED
                        };
                        assert_eq!(bits(stored, Line::Build), build);
                        for line in BEFORE_BUILD {
                            assert_eq!(
                                bits(stored, line),
                                if expected_credited && build == MISSED {
                                    DONE
                                } else {
                                    MISSED
                                }
                            );
                        }
                        assert!(!publish());
                        ledger.sweep(t0, at_storage);
                        let settled = ledger.0.load(SeqCst);
                        ledger.sweep(t0, at_cut);
                        ledger.finish_ordinary();
                        ledger.settle_by_guard();
                        assert!(!ledger.accept());
                        assert_eq!(ledger.0.load(SeqCst), settled);
                    }
                }
            }
        }

        // Equal and late storage samples lose the deadline even when first to
        // publish. A stale deadline must retain the winner's entire quartet.
        for end in [LineEnd::Done, LineEnd::Failed] {
            for at in [at_storage - MS, at_storage, at_storage + MS] {
                for policy in [storage(), Cut::Ordinary, Cut::Guard] {
                    for report_first in [false, true] {
                        let ledger = opened();
                        assert!(ledger.record(Line::Build, LineEnd::Done, t0, t0));
                        if report_first {
                            let mut published = false;
                            assert_eq!(
                                ledger.cut(policy, || {
                                    if !published {
                                        assert!(ledger.record_close(end, t0, at));
                                        published = true;
                                    }
                                }),
                                1
                            );
                        } else {
                            ledger.cut(policy, || ());
                            assert!(!ledger.record_close(end, t0, at));
                        }
                        let settled = ledger.0.load(SeqCst);
                        assert_eq!(settled & STATE_MASK, SETTLED);
                        for line in Line::STORAGE {
                            assert_eq!(
                                bits(settled, line),
                                if report_first {
                                    value(line, end, t0, at)
                                } else {
                                    MISSED
                                }
                            );
                            assert!(!ledger.record(line, end, t0, at));
                        }
                        assert!(!ledger.accept());
                        assert_eq!(ledger.0.load(SeqCst), settled);
                    }
                }
            }
        }
    }

    /// The ten lines that precede the storage quartet and the composition, by
    /// their wire names, in the order of the report.
    const TEN_NAMES: &str = "build, transport, seats and drain places, runs and reaping, \
         finishes, disposals, owed off, save in flight, collectors and events, maintenance";
    const STORAGE_NAMES: &str = "reads, checkpoint call, writer lanes, storage close";
    const INCOMPLETE: &str = "daemon cleanup was incomplete; recovery evidence is kept";

    /// The five policies that can hold a stale word: reconciliation, the drain cut,
    /// +15 s, authorized ordinary force and the direct guard.
    const POLICIES: usize = 5;
    /// The five policies again as winners, then the composition ending done
    /// and failed, then the storage quartet ending done and failed.
    const WINNERS: usize = 9;

    fn stale_policy(index: usize, t0: Instant) -> Cut {
        match index {
            0 => Cut::Reconcile,
            1 => Cut::Deadline {
                t0,
                now: t0 + DRAIN_BOUND,
            },
            2 => Cut::Deadline {
                t0,
                now: t0 + STORAGE_BOUND,
            },
            3 => Cut::Ordinary,
            4 => Cut::Guard,
            _ => unreachable!("five policies"),
        }
    }

    fn apply_winner(ledger: &Ledger, t0: Instant, index: usize) {
        match index {
            0 => ledger.reconcile(),
            1 => ledger.sweep(t0, t0 + DRAIN_BOUND),
            2 => ledger.sweep(t0, t0 + STORAGE_BOUND),
            3 => ledger.finish_ordinary(),
            4 => {
                ledger.settle_by_guard();
            }
            5 => {
                ledger.record(Line::Composition, LineEnd::Done, t0, t0);
            }
            6 => {
                ledger.record(Line::Composition, LineEnd::Failed, t0, t0);
            }
            7 => {
                ledger.record_close(LineEnd::Done, t0, t0);
            }
            8 => {
                ledger.record_close(LineEnd::Failed, t0, t0);
            }
            _ => unreachable!("nine winners"),
        }
    }

    /// What an Open NotAdmitted word becomes after these steps in this order,
    /// by plain rules and per line, in the order of `Line::ALL`. Nothing changes
    /// once every line has ended.
    fn expected_values(steps: &[usize]) -> [u64; 15] {
        let mut lines = [0_u64; 15];
        for &step in steps {
            if lines.iter().all(|value| *value != 0) {
                break;
            }
            if step <= 3 {
                // Absence is credited to the fourteen lines but the composition.
                for value in lines[..14].iter_mut().filter(|value| **value == 0) {
                    *value = DONE;
                }
            }
            match step {
                2 | 3 if lines[14] == 0 => lines[14] = MISSED,
                4 => {
                    for value in lines.iter_mut().filter(|value| **value == 0) {
                        *value = MISSED;
                    }
                }
                5 | 6 if lines[14] == 0 => lines[14] = if step == 5 { DONE } else { FAILED },
                7 | 8 if lines[10] == 0 => {
                    for value in &mut lines[10..14] {
                        *value = if step == 7 { DONE } else { FAILED };
                    }
                }
                _ => {}
            }
        }
        lines
    }

    /// The complete word of a NotAdmitted ledger that was never accepted.
    fn not_admitted_word(lines: [u64; 15]) -> u64 {
        let state = if lines.iter().all(|value| *value != 0) {
            SETTLED
        } else {
            OPEN
        };
        let mut word = NOT_ADMITTED | state;
        for (index, value) in lines.into_iter().enumerate() {
            word |= value << (2 * index);
        }
        word
    }

    /// A stale NotAdmitted loser: the winner has changed the word after the
    /// loser's read and before its first strong compare-and-swap.
    fn stale_loser_after(winner: usize, stale: usize, t0: Instant) -> (Ledger, u32) {
        let ledger = Ledger::default();
        assert!(ledger.open(true));
        let mut first_cas = true;
        let failed = ledger.cut(stale_policy(stale, t0), || {
            if first_cas {
                first_cas = false;
                assert_eq!(ledger.word(), OPEN | NOT_ADMITTED);
                apply_winner(&ledger, t0, winner);
                assert_eq!(
                    ledger.word(),
                    not_admitted_word(expected_values(&[winner])),
                    "stale policy {stale} after winner {winner}, before retry"
                );
            }
        });
        (ledger, failed)
    }

    #[test]
    fn e722_stale_not_admitted_losers_meet_every_admissible_winner() {
        let t0 = Instant::now();
        for stale in 0..POLICIES {
            for winner in 0..WINNERS {
                let (ledger, failed) = stale_loser_after(winner, stale, t0);
                let at = format!("stale policy {stale} after winner {winner}");
                assert_eq!(failed, 1, "{at}");
                let word = ledger.0.load(SeqCst);
                assert_eq!(
                    word,
                    not_admitted_word(expected_values(&[winner, stale])),
                    "{at}"
                );
                assert_eq!(word & ACCEPTED, 0, "{at}");
                assert!(!ledger.accepted(), "{at}");
                apply_winner(&ledger, t0, stale);
                assert_eq!(ledger.word(), word, "{at}, then the same policy again");
                if word & STATE_MASK != SETTLED {
                    continue;
                }
                // A settled word is immutable under every later change.
                for late in 0..WINNERS {
                    apply_winner(&ledger, t0, late);
                    assert_eq!(ledger.0.load(SeqCst), word, "{at}, then {late}");
                }
                for line in Line::ALL {
                    assert!(!ledger.record(line, LineEnd::Done, t0, t0), "{at}");
                }
                assert!(!ledger.accept(), "{at}");
                assert!(!ledger.open(false), "{at}");
                assert_eq!(ledger.0.load(SeqCst), word, "{at}");
            }
        }
    }

    /// The reply the owner's Stop gets after the winner and then the stale
    /// loser, written out by hand. `None`: the word is not settled and nothing
    /// is sent. `Some(None)`: a clean stop.
    fn expected_reply(winner: usize, stale: usize) -> Option<Option<String>> {
        let missed = |names: &str| Some(Some(format!("{INCOMPLETE}; missed: {names}")));
        match (winner, stale) {
            (0..=3, _) if winner >= 2 || stale >= 2 => missed("composition"),
            (0..=3, _) => None,
            (4, _) => missed(&format!("{TEN_NAMES}, {STORAGE_NAMES}, composition")),
            (5, 0..=3) => Some(None),
            (5, _) => missed(&format!("{TEN_NAMES}, {STORAGE_NAMES}")),
            (6, 0..=3) => Some(Some(format!("{INCOMPLETE}; failed: composition"))),
            (6, _) => Some(Some(format!(
                "{INCOMPLETE}; failed: composition; missed: {TEN_NAMES}, {STORAGE_NAMES}"
            ))),
            (7, 0 | 1) | (8, 0 | 1) => None,
            (7, 2 | 3) => missed("composition"),
            (7, _) => missed(&format!("{TEN_NAMES}, composition")),
            (8, 2 | 3) => Some(Some(format!(
                "{INCOMPLETE}; failed: {STORAGE_NAMES}; missed: composition"
            ))),
            (8, _) => Some(Some(format!(
                "{INCOMPLETE}; failed: {STORAGE_NAMES}; missed: {TEN_NAMES}, composition"
            ))),
            _ => unreachable!("nine winners and five policies"),
        }
    }

    /// The composer's side of an owner's Stop, with an outcome already settled.
    struct Composer {
        progress: watch::Sender<StopProgress>,
        cutoff: tokio::time::Instant,
    }

    impl StopAdmission for Composer {
        fn admit(&self) -> Option<Attached> {
            Some(Attached {
                progress: self.progress.subscribe(),
                cutoff: self.cutoff,
            })
        }
    }

    /// The real startup intake answers a Stop over an invented stream, so the
    /// reply is the one that the real renderer writes for a settled outcome.
    async fn stop_reply(settled: Settled) -> Reply {
        let euid = nix::unistd::geteuid().as_raw();
        let project = ProjectId { dev: 7, ino: 11 };
        let config = ServerConfig {
            project_root: "/invented/project".into(),
            project_id: project,
            instance: "ledger-test".into(),
            pid: 4242,
            protocol: orch_proto::LOCAL_PROTOCOL,
            binary: orch_proto::BINARY_VERSION.into(),
            euid,
        };
        let composer = Arc::new(Composer {
            progress: watch::channel(StopProgress {
                accepted: false,
                settled: Some(settled),
            })
            .0,
            cutoff: tokio::time::Instant::now() + Duration::from_secs(20),
        });
        let intake = Intake::new(config, composer, None);
        let (client, daemon) = tokio::io::duplex(1024 * 1024);
        intake.admit(
            daemon,
            Peer {
                uid: Some(euid),
                pid: None,
            },
        );
        let root = WirePath::new("/invented/project").expect("a short path");
        let mut frame = serde_json::to_vec(&HelloFrame {
            hello: Hello::stop(root, project),
        })
        .expect("a hello encodes");
        frame.push(b'\n');
        let mut client = BufReader::new(client);
        client.write_all(&frame).await.expect("the hello is sent");
        let mut line = String::new();
        tokio::time::timeout(Duration::from_secs(10), client.read_line(&mut line))
            .await
            .expect("a reply in time")
            .expect("a readable reply");
        tokio::time::timeout(Duration::from_secs(10), intake.close())
            .await
            .expect("nothing is left waiting");
        serde_json::from_str::<HandshakeReply>(&line)
            .expect("a handshake reply")
            .into_reply()
            .expect("exactly one of welcome and reject")
    }

    #[tokio::test(start_paused = true)]
    async fn e722_every_settled_stale_loser_word_gets_its_exact_ordered_stop_reply() {
        let t0 = Instant::now();
        for stale in 0..POLICIES {
            for winner in 0..WINNERS {
                let at = format!("stale policy {stale} after winner {winner}");
                let (ledger, _) = stale_loser_after(winner, stale, t0);
                let expected = expected_reply(winner, stale);
                let Some(settled) = settled_stop_reply(&ledger) else {
                    assert_eq!(expected, None, "{at}");
                    continue;
                };
                let expected = expected.expect("a reply is owed to a settled word");
                let outcome = ledger
                    .outcome()
                    .expect("the publisher read a terminal word");
                match (stop_reply(settled).await, expected) {
                    (Reply::Welcome(welcome), None) => {
                        assert_eq!(welcome.stop_state, Some(StopState::Completed), "{at}");
                        assert!(outcome.clean(), "{at}");
                    }
                    (Reply::Reject(reject), Some(text)) => {
                        assert_eq!(reject.code, RejectCode::StopFailed, "{at}");
                        assert_eq!(reject.message.as_str(), text, "{at}");
                        assert!(!outcome.clean(), "{at}");
                    }
                    (reply, expected) => panic!("{at}: {reply:?} against {expected:?}"),
                }
            }
        }
    }

    fn assert_vector(ledger: &Ledger, absent: u64, composition: u64, accepted: bool) {
        let word = ledger.0.load(SeqCst);
        for line in Line::ALL {
            assert_eq!(
                bits(word, line),
                if line == Line::Composition {
                    composition
                } else {
                    absent
                },
                "{line:?}"
            );
        }
        assert_eq!(word & ACCEPTED != 0, accepted);
        assert_eq!(
            word & STATE_MASK,
            if composition == 0 { OPEN } else { SETTLED }
        );
        if composition == 0 {
            assert_eq!(ledger.outcome(), None);
        } else {
            let outcome = ledger.outcome().expect("a settled word");
            assert_eq!(outcome.clean(), absent == DONE && composition == DONE);
            assert_eq!(
                outcome.failed,
                if composition == FAILED {
                    vec![Line::Composition]
                } else {
                    vec![]
                }
            );
            let mut missed = Vec::new();
            if absent == MISSED {
                missed.extend(&Line::ALL[..14]);
            }
            if composition == MISSED {
                missed.push(Line::Composition);
            }
            assert_eq!(outcome.missed, missed);
        }
    }
}
