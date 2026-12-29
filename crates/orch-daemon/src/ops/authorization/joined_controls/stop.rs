//! What the control mutex holds: the start transition, the build's admission
//! and return, the READY permit and the stop cell. Each step takes `&mut`, so
//! the caller holds the mutex, and takes its one observation after that. The
//! book is a leaf below it. Nothing here runs a build, a drain or a timer.
//!
//! [`answer`] is apart from that state: it is the session caller's side of the
//! same latch, and only waits for the outcome the composer publishes.

use std::time::Instant;

use orch_engine::joined_controls::{Book, DRAIN_BOUND, LineEnd, Seen};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::results::StopOutcome;
use tokio::time::timeout_at;

use super::ledger::{Ledger, Line, Outcome};
use crate::session::intake::{Attached, Settled, StopAdmission, incomplete};

/// Callers that can watch one stop besides the one that started it.
pub(crate) const OBSERVER_PLACES: usize = 16;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Phase {
    #[default]
    Starting,
    Ready,
    Stopping,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Build {
    #[default]
    NotAdmitted,
    Outstanding,
    Returned {
        end: LineEnd,
        at: Instant,
    },
    /// Came back at or after `cut`. It is parked and nothing runs for it.
    Late,
}

/// What a returned build is good for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Install {
    /// Ready for activation.
    Ready,
    /// A stop is admitted and time is left: the normal stop.
    Stop,
    /// Park it: drop its transport in place, keep the rest to the process end.
    Late,
    /// Only a loss is visible: kept for the stop that follows, never ready.
    KeptForStop,
    Failed,
}

/// What a caller finds in the stop cell once a stop is admitted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Watch {
    /// The stop runs and the caller has a place.
    Attached,
    /// The stop runs and every place is taken.
    AtCapacity,
    Settled(Outcome),
}

#[derive(Debug, Default)]
pub(crate) struct Control {
    phase: Phase,
    build: Build,
    ready_permit: bool,
    observers: usize,
}

impl Control {
    pub(crate) fn phase(&self) -> Phase {
        self.phase
    }

    /// The point before the first write of migration or recovery.
    pub(crate) fn admit_build(&mut self, seen: Seen) -> bool {
        let admitted =
            self.phase == Phase::Starting && self.build == Build::NotAdmitted && seen.fresh();
        if admitted {
            self.build = Build::Outstanding;
        }
        admitted
    }

    /// The build has come back, with or without a failure. `None` if no build
    /// was outstanding.
    pub(crate) fn build_returned(
        &mut self,
        end: LineEnd,
        at: Instant,
        book: &mut Book,
        ledger: &Ledger,
        seen: Seen,
    ) -> Option<Install> {
        if self.build != Build::Outstanding {
            return None;
        }
        let late = seen.t0().is_some_and(|t0| {
            if at >= t0 + DRAIN_BOUND {
                ledger.sweep(t0, seen.now());
                return true;
            }
            ledger.record(Line::Build, end, t0, at);
            self.phase == Phase::Stopping && !ledger.build_published()
        });
        self.build = if late {
            Build::Late
        } else {
            Build::Returned { end, at }
        };
        // No effect before the ledger is open; the opener reports it then.
        if let Some(t0) = seen.t0()
            && self.phase == Phase::Stopping
            && !late
        {
            report_startup_switch(book, ledger, seen, t0);
        }
        Some(if late {
            Install::Late
        } else if end == LineEnd::Failed {
            Install::Failed
        } else if seen.t0().is_some() {
            Install::Stop
        } else if seen.lost() {
            Install::KeptForStop
        } else {
            Install::Ready
        })
    }

    /// Starting to ready, with a fresh permission and a build that succeeded.
    pub(crate) fn activate(&mut self, book: &mut Book, seen: Seen) -> bool {
        let built = matches!(
            self.build,
            Build::Returned {
                end: LineEnd::Done,
                ..
            }
        );
        if self.phase != Phase::Starting || !built || !seen.fresh() {
            return false;
        }
        book.activate(seen);
        self.phase = Phase::Ready;
        self.ready_permit = true;
        true
    }

    /// The one publication of READY. A stop or a loss withdraws the permit.
    pub(crate) fn use_ready_permit(&mut self, seen: Seen) -> bool {
        seen.fresh() && std::mem::take(&mut self.ready_permit)
    }

    /// The locked step of Stop, after T0 was published without a lock: seal,
    /// phase, stop cell and ledger. Answers true only for the call that did
    /// it. The caller then closes READY and admits `Accepted`.
    pub(crate) fn lock_stop(&mut self, book: &mut Book, ledger: &Ledger, seen: Seen) -> bool {
        let Some(t0) = seen.t0() else {
            return false;
        };
        if self.phase == Phase::Stopping {
            return false;
        }
        book.seal(seen);
        self.phase = Phase::Stopping;
        self.ready_permit = false;
        ledger.open(self.build == Build::NotAdmitted);
        // Parts that do not exist, and those already at rest.
        match self.build {
            Build::NotAdmitted => ledger.reconcile(),
            Build::Returned { end, at } => {
                ledger.record(Line::Build, end, t0, at);
                if end == LineEnd::Failed {
                    report_startup_switch(book, ledger, seen, t0);
                }
            }
            Build::Late => ledger.sweep(t0, seen.now()),
            Build::Outstanding => {}
        }
        true
    }

    /// Attach or read, in one step, so that nobody starts a second drain.
    /// `None` while the cell is empty: that caller starts the stop, and it needs
    /// no free place.
    pub(crate) fn watch(&mut self, ledger: &Ledger) -> Option<Watch> {
        if self.phase != Phase::Stopping {
            return None;
        }
        Some(match ledger.outcome() {
            Some(outcome) => Watch::Settled(outcome),
            None if self.observers < OBSERVER_PLACES => {
                self.observers += 1;
                Watch::Attached
            }
            None => Watch::AtCapacity,
        })
    }

    /// An admitted build that has not returned.
    pub(crate) fn build_outstanding(&self) -> bool {
        self.build == Build::Outstanding
    }

    /// Storage is not told to stop beside a begun build, nor for a late one.
    pub(crate) fn storage_may_stop(&self) -> bool {
        !matches!(self.build, Build::Outstanding | Build::Late)
    }
}

/// `daemon.stop` of a session whose caller has passed authorization.
///
/// The admission is made on the first poll, so the stop then goes on whatever
/// becomes of the caller. Nothing here holds the runtime, a request lease or a
/// lock, so the stop does not wait for this caller.
pub(crate) async fn answer(admission: &dyn StopAdmission) -> Result<StopOutcome, ErrorBody> {
    // Whether the daemon stopped is not known to a caller that is not told.
    let unknown = |code, message: &str| ErrorBody::new(code, message, Execution::Unknown);
    let Some(Attached {
        mut progress,
        cutoff,
    }) = admission.admit()
    else {
        return Err(unknown(
            ErrorCode::Overloaded,
            "daemon.stop was received, but no place is left to watch it",
        ));
    };
    let settled = timeout_at(
        cutoff,
        progress.wait_for(|progress| progress.settled.is_some()),
    )
    .await
    .ok()
    .and_then(Result::ok)
    .and_then(|progress| progress.settled.clone());
    match settled {
        None => Err(unknown(
            ErrorCode::General,
            "the daemon stop did not report its outcome",
        )),
        Some(settled) if settled == Settled::default() => Ok(StopOutcome { clean: true }),
        Some(settled) => Err(unknown(ErrorCode::General, &incomplete(&settled))),
    }
}

/// Ticket settlement and build completion are both required for these R5
/// lines. A debt with a live replacement still has no final result.
fn report_startup_switch(book: &mut Book, ledger: &Ledger, seen: Seen, t0: Instant) {
    let lines = book.lines(false, seen);
    for (line, end) in [
        (Line::SaveInFlight, lines.save_in_flight),
        (Line::OwedOff, lines.owed_off),
    ] {
        if let Some(end) = end {
            ledger.record(line, end, t0, seen.now());
        }
    }
}

#[cfg(test)]
mod tests {
    //! `k` numbers name paper traces of the controls contract.

    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use orch_engine::joined_controls::{DRAIN_BOUND, Fences};
    use tokio::sync::watch;

    use super::super::ledger::STORAGE_BOUND;
    use super::*;
    use crate::session::intake::StopProgress;

    const MS: Duration = Duration::from_millis(1);

    struct Process {
        base: Instant,
        fences: Fences,
        control: Control,
        book: Book,
        ledger: Ledger,
    }

    impl Process {
        fn new() -> Self {
            let base = Instant::now();
            Self {
                base,
                fences: Fences::new(base),
                control: Control::default(),
                book: Book::default(),
                ledger: Ledger::default(),
            }
        }

        fn at(&self, after: Duration) -> Seen {
            self.fences.see(|| self.base + after)
        }

        fn stop(&mut self) -> bool {
            self.fences.publish_stop(self.base);
            let seen = self.at(MS);
            self.control.lock_stop(&mut self.book, &self.ledger, seen)
        }

        fn returns(&mut self, end: LineEnd, after: Duration) -> Option<Install> {
            let seen = self.at(after);
            self.control
                .build_returned(end, seen.now(), &mut self.book, &self.ledger, seen)
        }

        /// Settles what the limits leave and answers the outcome's missed and
        /// failed lines.
        fn swept(&self) -> (Vec<Line>, Vec<Line>) {
            self.ledger.sweep(self.base, self.base + STORAGE_BOUND);
            let outcome = self.ledger.outcome().expect("a settled ledger");
            (outcome.missed, outcome.failed)
        }
    }

    fn building() -> Process {
        let mut process = Process::new();
        let seen = process.at(Duration::ZERO);
        assert!(process.control.admit_build(seen));
        process
    }

    /// One latch that hands out the progress the test drives.
    struct Latch {
        admitted: AtomicUsize,
        place: Option<watch::Sender<StopProgress>>,
    }

    impl Latch {
        fn new() -> Self {
            Self {
                admitted: AtomicUsize::new(0),
                place: Some(watch::channel(StopProgress::default()).0),
            }
        }

        fn settle(&self, failed: &[&'static str], missed: &[&'static str]) {
            self.place
                .as_ref()
                .expect("a place")
                .send_replace(StopProgress {
                    accepted: true,
                    settled: Some(Settled {
                        failed: failed.to_vec(),
                        missed: missed.to_vec(),
                    }),
                });
        }
    }

    impl StopAdmission for Latch {
        fn admit(&self) -> Option<Attached> {
            self.admitted.fetch_add(1, Ordering::SeqCst);
            self.place.as_ref().map(|place| Attached {
                progress: place.subscribe(),
                cutoff: tokio::time::Instant::now() + CUTOFF,
            })
        }
    }

    const CUTOFF: Duration = Duration::from_secs(20);

    fn refusal(code: ErrorCode, message: &str) -> ErrorBody {
        ErrorBody::new(code, message, Execution::Unknown)
    }

    #[tokio::test(start_paused = true)]
    async fn a_session_stop_waits_for_the_outcome_and_answers_clean() {
        let latch = Latch::new();
        let started = tokio::time::Instant::now();
        let later = async {
            tokio::time::sleep(Duration::from_secs(12)).await;
            latch.settle(&[], &[]);
        };
        let (reply, ()) = tokio::join!(answer(&latch), later);
        assert_eq!(reply, Ok(StopOutcome { clean: true }));
        assert_eq!(started.elapsed(), Duration::from_secs(12));
        assert_eq!(latch.admitted.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_session_stop_never_answers_an_incomplete_stop_as_done() {
        let latch = Latch::new();
        let later = async { latch.settle(&["runs"], &["reads"]) };
        let (reply, ()) = tokio::join!(answer(&latch), later);
        assert_eq!(
            reply,
            Err(refusal(
                ErrorCode::General,
                "daemon cleanup was incomplete; recovery evidence is kept; failed: runs; missed: reads"
            ))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_session_stop_without_a_place_to_watch_says_only_that() {
        let latch = Latch {
            admitted: AtomicUsize::new(0),
            place: None,
        };
        assert_eq!(
            answer(&latch).await,
            Err(refusal(
                ErrorCode::Overloaded,
                "daemon.stop was received, but no place is left to watch it"
            ))
        );
        assert_eq!(latch.admitted.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_session_stop_gives_up_at_the_cutoff_or_when_the_latch_is_gone() {
        let unknown = refusal(
            ErrorCode::General,
            "the daemon stop did not report its outcome",
        );
        let latch = Latch::new();
        let started = tokio::time::Instant::now();
        assert_eq!(answer(&latch).await, Err(unknown.clone()));
        assert_eq!(started.elapsed(), CUTOFF);

        let mut latch = Latch::new();
        let place = latch.place.take().expect("a place");
        let progress = place.subscribe();
        drop(place);
        struct Gone(watch::Receiver<StopProgress>);
        impl StopAdmission for Gone {
            fn admit(&self) -> Option<Attached> {
                Some(Attached {
                    progress: self.0.clone(),
                    cutoff: tokio::time::Instant::now() + CUTOFF,
                })
            }
        }
        let started = tokio::time::Instant::now();
        assert_eq!(answer(&Gone(progress)).await, Err(unknown));
        assert_eq!(started.elapsed(), Duration::ZERO);
    }

    #[test]
    fn k24_stop_before_admit_build_refuses_the_build_and_can_be_clean() {
        let mut process = Process::new();
        assert!(process.stop());
        assert!(!process.stop(), "one stop");
        let seen = process.at(MS);
        assert!(!process.control.admit_build(seen));
        assert!(process.ledger.accept());
        assert!(process.ledger.record(
            Line::Composition,
            LineEnd::Done,
            process.base,
            process.base + MS
        ));
        assert!(process.ledger.outcome().expect("a settled ledger").clean());
    }

    #[test]
    fn k25_to_k29_the_return_decides_by_its_own_time() {
        for (after, install, missed) in [
            (DRAIN_BOUND - MS, Install::Stop, false),
            (DRAIN_BOUND, Install::Late, true),
            (DRAIN_BOUND + MS, Install::Late, true),
            (STORAGE_BOUND, Install::Late, true),
        ] {
            let mut process = building();
            assert!(process.stop());
            assert!(process.control.build_outstanding());
            assert!(!process.control.storage_may_stop());
            assert_eq!(process.returns(LineEnd::Done, after), Some(install));
            assert_eq!(process.control.storage_may_stop(), !missed);
            assert_eq!(
                process.swept().0.contains(&Line::Build),
                missed,
                "{after:?}"
            );
        }
    }

    #[test]
    fn a_return_before_the_ledger_opens_keeps_its_own_reading() {
        // K-80: T0 is published, the locked step is late.
        let mut process = building();
        process.fences.publish_stop(process.base);
        assert_eq!(
            process.returns(LineEnd::Done, DRAIN_BOUND - MS),
            Some(Install::Stop)
        );
        let seen = process.at(DRAIN_BOUND + MS);
        assert!(
            process
                .control
                .lock_stop(&mut process.book, &process.ledger, seen)
        );
        assert!(!process.swept().0.contains(&Line::Build));
    }

    #[test]
    fn k32_activation_and_stop_in_both_orders() {
        // Activation first: an ordinary stop.
        let mut process = building();
        assert_eq!(process.returns(LineEnd::Done, MS), Some(Install::Ready));
        let seen = process.at(MS);
        assert!(process.control.activate(&mut process.book, seen));
        assert_eq!(process.control.phase(), Phase::Ready);
        assert!(process.control.use_ready_permit(seen));
        assert!(!process.control.use_ready_permit(seen), "once");
        assert!(process.stop());
        assert_eq!(process.control.phase(), Phase::Stopping);

        // Stop first, also before its locked step.
        let mut process = building();
        process.returns(LineEnd::Done, MS);
        process.fences.publish_stop(process.base);
        let seen = process.at(MS);
        assert!(!process.control.activate(&mut process.book, seen));
        assert!(process.stop());
        assert!(!process.control.use_ready_permit(process.at(MS)));
    }

    #[test]
    fn a_stop_or_a_loss_withdraws_an_unused_ready_permit() {
        for lose in [false, true] {
            let mut process = building();
            process.returns(LineEnd::Done, MS);
            let seen = process.at(MS);
            assert!(process.control.activate(&mut process.book, seen));
            if lose {
                // K-86: the loss is visible and T0 is not.
                process.fences.publish_loss();
            } else {
                process.fences.publish_stop(process.base);
            }
            let seen = process.at(MS);
            assert!(!process.control.use_ready_permit(seen), "lose={lose}");
        }
    }

    #[test]
    fn k78_and_k86_no_fresh_permission_after_a_stop_or_a_loss() {
        for lose in [false, true] {
            let mut process = Process::new();
            if lose {
                process.fences.publish_loss();
            } else {
                process.fences.publish_stop(process.base);
            }
            let seen = process.at(MS);
            assert!(!process.control.admit_build(seen), "lose={lose}");

            let mut process = building();
            if lose {
                process.fences.publish_loss();
                assert_eq!(
                    process.returns(LineEnd::Done, MS),
                    Some(Install::KeptForStop)
                );
                let seen = process.at(MS);
                assert!(!process.control.activate(&mut process.book, seen));
            }
        }
    }

    #[test]
    fn k33_a_failed_build_is_incomplete_on_both_sides_of_cut() {
        for (after, in_failed) in [(DRAIN_BOUND - MS, true), (DRAIN_BOUND, false)] {
            let mut process = building();
            process.stop();
            assert_eq!(
                process.returns(LineEnd::Failed, after),
                Some(if in_failed {
                    Install::Failed
                } else {
                    Install::Late
                })
            );
            assert_eq!(process.returns(LineEnd::Done, after), None, "once");
            let (missed, failed) = process.swept();
            assert_eq!(failed.contains(&Line::Build), in_failed);
            assert_eq!(missed.contains(&Line::Build), !in_failed);
        }
    }

    #[test]
    fn a_stop_needs_t0_and_a_later_caller_attaches_or_reads() {
        let mut process = Process::new();
        let seen = process.at(MS);
        assert!(
            !process
                .control
                .lock_stop(&mut process.book, &process.ledger, seen)
        );
        assert_eq!(process.control.watch(&process.ledger), None, "empty cell");
        assert!(process.stop());
        for _ in 0..OBSERVER_PLACES {
            let watch = process.control.watch(&process.ledger);
            assert_eq!(watch, Some(Watch::Attached));
        }
        assert_eq!(
            process.control.watch(&process.ledger),
            Some(Watch::AtCapacity)
        );
        process
            .ledger
            .sweep(process.base, process.base + STORAGE_BOUND);
        let outcome = process.ledger.outcome().expect("a settled ledger");
        assert_eq!(
            process.control.watch(&process.ledger),
            Some(Watch::Settled(outcome))
        );
    }
}
