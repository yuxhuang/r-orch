//! What a native stop tells its caller as its parts end, for a caller that
//! keeps its own account of the stop.

use std::{sync::Arc, time::Instant};

use crate::joined_controls::{BookLines, LineEnd};
use crate::orchestrator::lifecycle_v2::assembly::Report;

/// One part of a native stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum StopPart {
    /// Everything that was started, as one. It stays one until the parts of
    /// one start can be told apart (7.7).
    Seats,
    Runs,
    Finishes,
    Disposals,
    /// The `off` that the saved switch owes.
    OwedOff,
    /// The save of the saved switch.
    SaveInFlight,
    /// The run output collectors, which end with their runs.
    Collectors,
    /// The maintenance timer and the event prune.
    Maintenance,
    /// This part and the three below share one end: the storage close.
    Reads,
    Checkpoint,
    WriterLanes,
    StorageClose,
}

/// Told how a part ended, once, as soon as that is known. The stop calls it
/// from its own tasks, so it must not block. A part it is never told of is not
/// known to have ended.
pub type StopReporter = Arc<dyn Fn(StopPart, LineEnd, Instant) + Send + Sync>;

fn end(clean: bool) -> LineEnd {
    if clean {
        LineEnd::Done
    } else {
        LineEnd::Failed
    }
}

/// What the lifecycle's report separates once its jobs are joined.
pub(super) fn lifecycle(to: &StopReporter, report: &Report) {
    let at = Instant::now();
    let runs = end(!report.runs_unsettled());
    to(StopPart::Runs, runs, at);
    to(StopPart::Collectors, runs, at);
    to(StopPart::Finishes, end(!report.finishes_unsettled()), at);
}

/// The disposals, once no workspace duty is left to wait for.
pub(super) fn disposals(to: &StopReporter, report: &Report) {
    to(
        StopPart::Disposals,
        end(!report.disposals_unsettled()),
        Instant::now(),
    );
}

/// Whether nothing in a joined lifecycle report is left or failed.
pub(super) fn clean(report: &Report) -> bool {
    report.failed() == 0
        && !report.runs_unsettled()
        && !report.finishes_unsettled()
        && !report.disposals_unsettled()
}

/// The seats as one line, after every drain: `drained` is [`clean`], and
/// `lines` the book's, or `None` where the runtime has no book.
pub(super) fn seats(to: &StopReporter, drained: bool, lines: Option<BookLines>) {
    // A seat that is still open is not known to have ended.
    if let Some(seats) = lines.map_or(Some(LineEnd::Done), |lines| lines.seats) {
        to(
            StopPart::Seats,
            end(drained && seats == LineEnd::Done),
            Instant::now(),
        );
    }
}

/// The saved switch's two lines. A runtime with no switch has nothing to save.
pub(super) fn switch(to: &StopReporter, lines: Option<BookLines>, tell_debt: bool) {
    let at = Instant::now();
    let (owed_off, save) = lines.map_or((Some(LineEnd::Done), Some(LineEnd::Done)), |lines| {
        (lines.owed_off, lines.save_in_flight)
    });
    if tell_debt && let Some(owed_off) = owed_off {
        to(StopPart::OwedOff, owed_off, at);
    }
    if let Some(save) = save {
        to(StopPart::SaveInFlight, save, at);
    }
}

/// The one end that the reads, checkpoint, writer lanes and storage close
/// share.
pub(super) fn storage(to: &StopReporter, closed: bool, at: Instant) {
    for part in [
        StopPart::Reads,
        StopPart::Checkpoint,
        StopPart::WriterLanes,
        StopPart::StorageClose,
    ] {
        to(part, end(closed), at);
    }
}

pub(super) fn maintenance(to: &StopReporter, ended: bool) {
    to(StopPart::Maintenance, end(ended), Instant::now());
}

/// Pure mappings over made-up reports and book lines: no runtime, no storage.
#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::{Mutex, PoisonError};

    pub(in super::super) const ALL: [StopPart; 12] = [
        StopPart::Seats,
        StopPart::Runs,
        StopPart::Finishes,
        StopPart::Disposals,
        StopPart::OwedOff,
        StopPart::SaveInFlight,
        StopPart::Collectors,
        StopPart::Maintenance,
        StopPart::Reads,
        StopPart::Checkpoint,
        StopPart::WriterLanes,
        StopPart::StorageClose,
    ];

    /// A reporter that keeps what it is told.
    #[derive(Default, Clone)]
    pub(in super::super) struct Told(Arc<Mutex<Vec<(StopPart, LineEnd)>>>);

    impl Told {
        pub(in super::super) fn reporter(&self) -> StopReporter {
            let told = self.0.clone();
            Arc::new(move |part, end, _| {
                told.lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push((part, end));
            })
        }

        /// By part, each told at most once.
        pub(in super::super) fn parts(&self) -> BTreeMap<StopPart, LineEnd> {
            let mut parts = BTreeMap::new();
            for (part, end) in self.0.lock().unwrap_or_else(PoisonError::into_inner).iter() {
                assert!(parts.insert(*part, *end).is_none(), "{part:?} told twice");
            }
            parts
        }
    }

    /// Every part done, but for those in `other`: `None` is one never told.
    pub(in super::super) fn done_but(
        other: &[(StopPart, Option<LineEnd>)],
    ) -> BTreeMap<StopPart, LineEnd> {
        let mut parts: BTreeMap<_, _> = ALL.map(|part| (part, LineEnd::Done)).into();
        for (part, end) in other {
            match end {
                Some(end) => parts.insert(*part, *end),
                None => parts.remove(part),
            };
        }
        parts
    }

    fn lines(
        save_in_flight: Option<LineEnd>,
        owed_off: Option<LineEnd>,
        seats: Option<LineEnd>,
    ) -> Option<BookLines> {
        Some(BookLines {
            save_in_flight,
            owed_off,
            seats,
        })
    }

    #[test]
    fn a_switch_line_that_is_still_open_is_not_told() {
        const DONE: Option<LineEnd> = Some(LineEnd::Done);
        const FAILED: Option<LineEnd> = Some(LineEnd::Failed);
        for (given, owed_off, save) in [
            (None, DONE, DONE),
            (lines(DONE, DONE, DONE), DONE, DONE),
            (lines(DONE, FAILED, DONE), FAILED, DONE),
            (lines(DONE, None, DONE), None, DONE),
            (lines(None, DONE, DONE), DONE, None),
            (lines(None, None, DONE), None, None),
        ] {
            let told = Told::default();
            switch(&told.reporter(), given, true);
            let parts = told.parts();
            assert_eq!(
                parts.get(&StopPart::OwedOff).copied(),
                owed_off,
                "{given:?}"
            );
            assert_eq!(
                parts.get(&StopPart::SaveInFlight).copied(),
                save,
                "{given:?}"
            );
        }
    }

    #[test]
    fn the_seats_are_done_only_after_clean_drains_with_no_open_seat() {
        const DONE: Option<LineEnd> = Some(LineEnd::Done);
        const FAILED: Option<LineEnd> = Some(LineEnd::Failed);
        for (drained, given, seat_line) in [
            (true, None, DONE),
            (false, None, FAILED),
            (true, lines(None, None, DONE), DONE),
            (true, lines(DONE, DONE, FAILED), FAILED),
            (false, lines(DONE, DONE, DONE), FAILED),
            (true, lines(DONE, DONE, None), None),
            (false, lines(DONE, DONE, None), None),
        ] {
            let told = Told::default();
            seats(&told.reporter(), drained, given);
            assert_eq!(
                told.parts().get(&StopPart::Seats).copied(),
                seat_line,
                "{drained} {given:?}"
            );
        }
    }

    #[test]
    fn the_storage_end_is_shared_by_exactly_four_parts() {
        for (closed, end) in [(true, LineEnd::Done), (false, LineEnd::Failed)] {
            let told = Told::default();
            storage(&told.reporter(), closed, Instant::now());
            let shared = [
                StopPart::Reads,
                StopPart::Checkpoint,
                StopPart::WriterLanes,
                StopPart::StorageClose,
            ];
            assert_eq!(told.parts(), shared.map(|part| (part, end)).into());
        }
    }
}
