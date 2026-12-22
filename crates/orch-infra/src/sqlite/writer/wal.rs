//! The logical backlog of the log (R126), the same-generation counts of a checkpoint call
//! and what it left to copy (R137), kept from SQLite's own counts alone: the writer's
//! commit callback (frames in the log) and each checkpoint's result (frames in the log and
//! frames copied). No checkpoint is run to learn them and no file is read.
//!
//! What the counts do not say is whether the log has started again. SQLite starts it again
//! only inside a write, and only when every frame of it has been copied. So a report
//! smaller than the last one proves a new start, frames left behind prove that there was
//! none, and a report after a complete copy that is no smaller may be either. That last
//! case counts every frame of the report and credits no copy.
//!
//! A result alone does not say what is left either. SQLite takes the size of the log from
//! the copy of the header that it read before copying, so later commits are not in it, and
//! it reads the copied count afterwards, so a new start between the two answers the old
//! size beside no copied frame. What the writer did meanwhile settles it, and where that
//! cannot be told the result is uncertain.
//!
//! Only checkpoints that pass through `begin_call` are known here. Every checkpoint of a
//! database that a job reads through this has to. The one that does not is offline import's
//! growth admission (`growth::admit`), which truncates on the writer's connection while no
//! daemon, and so no job, is running.
use orch_core::store::wal::{CheckpointExtent, WalFrames};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

#[derive(Default)]
pub(in crate::sqlite) struct WalLog {
    // One call at a time: the counts of two calls in flight cannot be ordered.
    calls: Mutex<()>,
    counts: Mutex<Counts>,
    writer: OnceLock<WriterSide>,
    #[cfg(test)]
    pub(in crate::sqlite) seams: Seams,
}

struct WriterSide {
    page_size: u64,
    // Set around the writer's COMMIT, inside which SQLite reports the commit.
    committing: Arc<AtomicBool>,
    // Counted up as the writer enters and leaves a transaction: odd while one is open.
    transactions: Arc<AtomicU64>,
}

#[derive(Default, Clone, Copy)]
struct Counts {
    log: u64,
    copied: u64,
    // Something has reported since open.
    seen: bool,
    // `log` and `copied` were both told by SQLite, for one generation.
    known: bool,
    commits: u64,
    // The writer's last report, and the reports that were no larger than the one before.
    // A commit adds at least one frame, so each of those is a new start of the log.
    reported: u64,
    new_starts: u64,
}

/// The one checkpoint slot.
pub(in crate::sqlite) struct Slot<'a> {
    wal: &'a WalLog,
    _one: MutexGuard<'a, ()>,
}

/// One checkpoint in flight, from just before SQLite is called.
pub(in crate::sqlite) struct Call<'a> {
    wal: &'a WalLog,
    before: Option<WalFrames>,
    commits: u64,
    new_starts: u64,
    transactions: u64,
}

/// What a call's result says, settled as the result is captured.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::sqlite) struct Counted {
    /// The counts before the call, where a copy may be credited from them (R137).
    pub(in crate::sqlite) before: Option<WalFrames>,
    pub(in crate::sqlite) extent: CheckpointExtent,
}

#[cfg(test)]
type Hook = Mutex<Option<Box<dyn FnOnce() + Send>>>;

/// Where a test steps into a call.
#[cfg(test)]
#[derive(Default)]
pub(in crate::sqlite) struct Seams {
    during_call: Hook,
    at_release: Hook,
    failing_call: Mutex<Option<std::ffi::c_int>>,
    waiting: AtomicU64,
    begun: AtomicU64,
}

#[cfg(test)]
impl Seams {
    /// Runs `during` once, after the next checkpoint has returned and before its result
    /// is applied.
    pub(in crate::sqlite) fn during_next_call(&self, during: impl FnOnce() + Send + 'static) {
        *lock(&self.during_call) = Some(Box::new(during));
    }
    /// Runs `check` once, as the slot is next given up.
    pub(in crate::sqlite) fn at_next_release(&self, check: impl FnOnce() + Send + 'static) {
        *lock(&self.at_release) = Some(Box::new(check));
    }
    /// The next call answers `code` in place of asking SQLite.
    pub(in crate::sqlite) fn fail_next_call(&self, code: std::ffi::c_int) {
        *lock(&self.failing_call) = Some(code);
    }
    pub(in crate::sqlite) fn injected_failure(&self) -> Option<rusqlite::Error> {
        lock(&self.failing_call)
            .take()
            .map(|code| rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(code), None))
    }
    /// Calls that have asked for the slot, and calls that have gone on to SQLite.
    pub(in crate::sqlite) fn waiting_and_begun(&self) -> (u64, u64) {
        (
            self.waiting.load(Ordering::SeqCst),
            self.begun.load(Ordering::SeqCst),
        )
    }
    fn run(hook: &Hook) {
        let hook = lock(hook).take();
        if let Some(hook) = hook {
            hook();
        }
    }
}

#[cfg(test)]
impl Drop for Slot<'_> {
    fn drop(&mut self) {
        Seams::run(&self.wal.seams.at_release);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl WalLog {
    pub(super) fn attach(
        &self,
        page_size: u64,
        committing: Arc<AtomicBool>,
        transactions: Arc<AtomicU64>,
    ) {
        let _ = self.writer.set(WriterSide {
            page_size,
            committing,
            transactions,
        });
    }

    /// The writer's commit callback: the frames in the log after a commit.
    pub(super) fn committed(&self, frames: u64) {
        let mut counts = lock(&self.counts);
        if frames < counts.log {
            // The log has started again, so nothing of it is copied yet.
            counts.copied = 0;
            counts.known = true;
        } else if counts.copied == counts.log {
            // Appended to, or started again: assume the larger backlog.
            counts.copied = 0;
            counts.known = false;
        }
        counts.log = frames;
        counts.seen = true;
        counts.commits += 1;
        if frames <= counts.reported {
            counts.new_starts += 1;
        }
        counts.reported = frames;
    }

    fn transactions(&self) -> u64 {
        self.writer
            .get()
            .map_or(0, |writer| writer.transactions.load(Ordering::SeqCst))
    }

    /// Unscaled until a writer is attached, which is before storage serves any call.
    pub(in crate::sqlite) fn backlog_bytes(&self) -> Option<u64> {
        let counts = *lock(&self.counts);
        let page_size = self.writer.get()?.page_size;
        counts
            .seen
            .then(|| (counts.log - counts.copied).saturating_mul(page_size))
    }

    /// Wait for the one checkpoint slot.
    pub(in crate::sqlite) fn slot(&self) -> Slot<'_> {
        #[cfg(test)]
        self.seams.waiting.fetch_add(1, Ordering::SeqCst);
        Slot {
            wal: self,
            _one: lock(&self.calls),
        }
    }
}

impl Slot<'_> {
    /// Call just before a checkpoint, and `finish` with its result. A call that failed is
    /// dropped instead: it copied nothing that SQLite records.
    pub(in crate::sqlite) fn begin(&self) -> Call<'_> {
        #[cfg(test)]
        self.wal.seams.begun.fetch_add(1, Ordering::SeqCst);
        let transactions = self.wal.transactions();
        let counts = *lock(&self.wal.counts);
        Call {
            wal: self.wal,
            before: counts.known.then_some(WalFrames {
                log: counts.log,
                copied: counts.copied,
            }),
            commits: counts.commits,
            new_starts: counts.new_starts,
            transactions,
        }
    }
}

impl Call<'_> {
    /// Apply the call's result, and answer what it left and the counts before it where
    /// they are of the same generation as that result.
    pub(in crate::sqlite) fn finish(self, log: u64, copied: u64) -> Counted {
        #[cfg(test)]
        Seams::run(&self.wal.seams.during_call);
        let mut counts = lock(&self.wal.counts);
        let committed = counts.commits != self.commits;
        let committing = self
            .wal
            .writer
            .get()
            .is_some_and(|writer| writer.committing.load(Ordering::SeqCst));
        // A write too large for the writer's cache reaches the log, and may start it again,
        // before its commit: an open transaction counts as writing.
        let wrote = committed
            || committing
            || self.transactions % 2 == 1
            || self.transactions != self.wal.transactions();
        // Only after a complete copy can the log start again, and then none of it is copied.
        let maybe_reset = copied == 0 && log > 0 && wrote;
        let extent = if counts.new_starts != self.new_starts || maybe_reset {
            CheckpointExtent::Uncertain
        } else if copied < log {
            CheckpointExtent::Remaining
        } else if committed {
            // A larger report holds frames that this result does not. Any other may be of
            // a log that started again and grew back.
            if counts.log > log {
                CheckpointExtent::Remaining
            } else {
                CheckpointExtent::Uncertain
            }
        } else if committing {
            CheckpointExtent::Uncertain
        } else {
            CheckpointExtent::Complete
        };
        // With frames left behind the log could not start again before this call copied
        // them. After a complete copy only a log that no write touched is surely the same.
        let before = self.before.filter(|before| {
            extent != CheckpointExtent::Uncertain
                && log >= before.log
                && copied >= before.copied
                && (before.copied < before.log || (log == before.log && !committed && !committing))
        });
        if committed && copied >= log {
            // The log may have started again since this result: keep the latest report,
            // count all of it.
            counts.copied = 0;
            counts.known = false;
        } else {
            counts.log = if committed { log.max(counts.log) } else { log };
            counts.copied = copied;
            // After an ambiguous pair the next call is credited nothing either.
            counts.known = !maybe_reset;
        }
        counts.seen = true;
        Counted { before, extent }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PAGE: u64 = 4096;

    fn log() -> (WalLog, Arc<AtomicBool>) {
        let wal = WalLog::default();
        let committing = Arc::new(AtomicBool::new(false));
        wal.attach(PAGE, committing.clone(), Arc::default());
        (wal, committing)
    }
    fn frames(log: u64, copied: u64) -> Option<WalFrames> {
        Some(WalFrames { log, copied })
    }
    fn settle(wal: &WalLog, during: impl FnOnce(), log: u64, copied: u64) -> Counted {
        let slot = wal.slot();
        let call = slot.begin();
        during();
        call.finish(log, copied)
    }
    fn call(wal: &WalLog, log: u64, copied: u64) -> Option<WalFrames> {
        settle(wal, || (), log, copied).before
    }
    /// The writer enters or leaves a transaction.
    fn step(wal: &WalLog) {
        let writer = wal.writer.get().unwrap();
        writer.transactions.fetch_add(1, Ordering::SeqCst);
    }
    /// A call during which the writer reports `commit`.
    fn racing(wal: &WalLog, commit: u64, log: u64, copied: u64) -> Option<WalFrames> {
        settle(wal, || wal.committed(commit), log, copied).before
    }

    #[test]
    fn nothing_is_known_until_something_reports_and_the_backlog_is_in_pages() {
        let (wal, _) = log();
        assert_eq!(wal.backlog_bytes(), None);
        wal.committed(7);
        assert_eq!(wal.backlog_bytes(), Some(7 * PAGE));
        // Nothing has told how much of an existing log was copied: no credit.
        assert_eq!(call(&wal, 7, 7), None);
        assert_eq!(wal.backlog_bytes(), Some(0));
    }

    #[test]
    fn a_result_is_exact_and_each_call_is_told_only_its_own_counts() {
        let (wal, _) = log();
        wal.committed(100);
        assert_eq!(call(&wal, 100, 60), None);
        assert_eq!(wal.backlog_bytes(), Some(40 * PAGE));
        // Frames were left, so a larger report is the same generation.
        wal.committed(130);
        assert_eq!(wal.backlog_bytes(), Some(70 * PAGE));
        assert_eq!(call(&wal, 130, 130), frames(130, 60));
        assert_eq!(wal.backlog_bytes(), Some(0));
        // Repeated: the totals stand, and nothing lies between before and after.
        assert_eq!(call(&wal, 130, 130), frames(130, 130));
        assert_eq!(call(&wal, 130, 130), frames(130, 130));
        assert_eq!(wal.backlog_bytes(), Some(0));
    }

    #[test]
    fn a_smaller_report_is_a_new_generation() {
        let (wal, _) = log();
        wal.committed(100);
        call(&wal, 100, 100);
        wal.committed(3);
        assert_eq!(wal.backlog_bytes(), Some(3 * PAGE));
        assert_eq!(call(&wal, 3, 3), frames(3, 0));
    }

    #[test]
    fn after_a_complete_copy_a_report_no_smaller_counts_every_frame() {
        for report in [100, 101, 250] {
            let (wal, _) = log();
            wal.committed(100);
            call(&wal, 100, 100);
            wal.committed(report);
            assert_eq!(wal.backlog_bytes(), Some(report * PAGE), "{report}");
            // It stays the larger count on later commits, and the next call has no credit.
            wal.committed(report + 1);
            assert_eq!(wal.backlog_bytes(), Some((report + 1) * PAGE));
            assert_eq!(call(&wal, report + 1, report + 1), None);
            assert_eq!(wal.backlog_bytes(), Some(0));
        }
    }

    #[test]
    fn a_result_older_than_the_log_it_is_compared_with_credits_nothing() {
        for (log_frames, copied) in [(50, 50), (100, 30)] {
            let (wal, _) = log();
            wal.committed(100);
            call(&wal, 100, 60);
            assert_eq!(
                call(&wal, log_frames, copied),
                None,
                "{log_frames}/{copied}"
            );
        }
    }

    #[test]
    fn commits_during_a_call_that_left_frames_are_added_to_its_result() {
        let (wal, _) = log();
        wal.committed(100);
        call(&wal, 100, 40);
        assert_eq!(racing(&wal, 120, 100, 70), frames(100, 40));
        assert_eq!(wal.backlog_bytes(), Some(50 * PAGE));
        assert_eq!(call(&wal, 120, 120), frames(120, 70));
        // A report that the call's own result already holds changes nothing.
        let (wal, _) = log();
        wal.committed(100);
        assert_eq!(racing(&wal, 110, 130, 70), None);
        assert_eq!(wal.backlog_bytes(), Some(60 * PAGE));
    }

    #[test]
    fn commits_during_a_complete_copy_count_the_whole_latest_report() {
        // Appended to (120), or started again (100, 5): either way the latest report,
        // whole, and a copy is credited only where the log surely did not start again.
        for (report, credit) in [(100, None), (120, frames(100, 40)), (5, None)] {
            let (wal, _) = log();
            wal.committed(100);
            call(&wal, 100, 40);
            assert_eq!(racing(&wal, report, 100, 100), credit, "{report}");
            assert_eq!(wal.backlog_bytes(), Some(report * PAGE), "{report}");
            assert_eq!(call(&wal, report, report), None, "{report}");
        }
    }

    #[test]
    fn a_complete_log_is_the_same_one_only_if_no_write_touched_it() {
        let (wal, committing) = log();
        wal.committed(8);
        call(&wal, 8, 8);
        committing.store(true, Ordering::SeqCst);
        assert_eq!(call(&wal, 8, 8), None);
        committing.store(false, Ordering::SeqCst);
        assert_eq!(call(&wal, 8, 8), frames(8, 8));
        // Frames left behind cannot be overtaken by a commit in progress, but whether
        // it has left anything to copy is not told, and such a result credits nothing.
        let (wal, committing) = log();
        wal.committed(8);
        call(&wal, 8, 2);
        committing.store(true, Ordering::SeqCst);
        let counted = settle(&wal, || (), 8, 8);
        assert_eq!(counted.extent, CheckpointExtent::Uncertain);
        assert_eq!(counted.before, None);
        // The report that arrives after its result still counts every frame.
        wal.committed(8);
        assert_eq!(wal.backlog_bytes(), Some(8 * PAGE));
    }

    #[test]
    fn a_dropped_call_changes_nothing() {
        let (wal, _) = log();
        wal.committed(100);
        call(&wal, 100, 60);
        // A call that failed: begun and never finished.
        let _ = wal.slot().begin();
        assert_eq!(wal.backlog_bytes(), Some(40 * PAGE));
        assert_eq!(call(&wal, 100, 100), frames(100, 60));
    }

    #[test]
    fn what_is_left_is_settled_when_the_result_is_captured() {
        use CheckpointExtent::{Complete, Remaining, Uncertain};
        // Every frame of the result is copied. What the writer reported meanwhile decides.
        for (report, extent) in [
            (None, Complete),
            (Some(20), Remaining),
            (Some(14), Uncertain),
            (Some(3), Uncertain),
        ] {
            let (wal, _) = log();
            wal.committed(14);
            call(&wal, 14, 8);
            let during = || {
                if let Some(report) = report {
                    wal.committed(report);
                }
            };
            let counted = settle(&wal, during, 14, 14);
            assert_eq!(counted.extent, extent, "{report:?}");
            let credit = (extent != Uncertain).then(|| frames(14, 8)).flatten();
            assert_eq!(counted.before, credit, "{report:?}");
        }
        // A commit that SQLite may already hold and has not reported.
        let (wal, committing) = log();
        wal.committed(14);
        call(&wal, 14, 8);
        committing.store(true, Ordering::SeqCst);
        assert_eq!(settle(&wal, || (), 14, 14).extent, Uncertain);
    }

    /// The pinned SQLite reads the size of the log from its own copy of the header and the
    /// copied count from the shared one. A new start between the two answers the old size
    /// beside no copied frame.
    #[test]
    fn nothing_copied_beside_a_write_may_be_a_new_start_and_is_uncertain() {
        use CheckpointExtent::{Remaining, Uncertain};
        #[derive(Debug, Clone, Copy)]
        enum Write {
            None,
            Reported,
            Committing,
            Open,
            OpenAndClosed,
        }
        for write in [
            Write::None,
            Write::Reported,
            Write::Committing,
            Write::Open,
            Write::OpenAndClosed,
        ] {
            let (wal, committing) = log();
            wal.committed(14);
            call(&wal, 14, 14);
            if matches!(write, Write::Open) {
                step(&wal);
            }
            let during = || match write {
                Write::None | Write::Open => (),
                Write::Reported => wal.committed(2),
                Write::Committing => committing.store(true, Ordering::SeqCst),
                Write::OpenAndClosed => {
                    step(&wal);
                    step(&wal);
                }
            };
            let counted = settle(&wal, during, 14, 0);
            let extent = if matches!(write, Write::None) {
                Remaining
            } else {
                Uncertain
            };
            assert_eq!(counted.extent, extent, "{write:?}");
            assert_eq!(counted.before, None, "{write:?}");
            // The upper bound stays, and an ambiguous result credits no later copy.
            assert_eq!(wal.backlog_bytes(), Some(14 * PAGE), "{write:?}");
            if !matches!(write, Write::None) {
                assert_eq!(call(&wal, 14, 14), None, "{write:?}");
            }
        }
    }

    #[test]
    fn a_partial_copy_is_uncertain_only_if_the_log_started_again() {
        use CheckpointExtent::{Remaining, Uncertain};
        // Frames were copied, so the copied count was read before any new start.
        let (wal, _) = log();
        wal.committed(14);
        call(&wal, 14, 8);
        step(&wal);
        let counted = settle(&wal, || wal.committed(20), 14, 10);
        assert_eq!((counted.extent, counted.before), (Remaining, frames(14, 8)));
        let counted = settle(&wal, || wal.committed(5), 5, 2);
        assert_eq!((counted.extent, counted.before), (Uncertain, None));
    }
}
