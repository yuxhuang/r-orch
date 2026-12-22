//! The logical backlog of the log (R126) and the same-generation counts of a checkpoint
//! call (R137), kept from SQLite's own counts alone: the writer's commit callback (frames
//! in the log) and each checkpoint's result (frames in the log and frames copied). No
//! checkpoint is run to learn them and no file is read.
//!
//! What the counts do not say is whether the log has started again. SQLite starts it again
//! only inside a write, and only when every frame of it has been copied. So a report
//! smaller than the last one proves a new start, frames left behind prove that there was
//! none, and a report after a complete copy that is no smaller may be either. That last
//! case counts every frame of the report and credits no copy.
//!
//! Only checkpoints that pass through `begin_call` are known here. Every checkpoint of a
//! database that a job reads through this has to. The one that does not is offline import's
//! growth admission (`growth::admit`), which truncates on the writer's connection while no
//! daemon, and so no job, is running.
use orch_core::store::wal::WalFrames;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

#[derive(Default)]
pub(in crate::sqlite) struct WalLog {
    // One call at a time: the counts of two calls in flight cannot be ordered.
    calls: Mutex<()>,
    counts: Mutex<Counts>,
    writer: OnceLock<WriterSide>,
    #[cfg(test)]
    during_call: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

struct WriterSide {
    page_size: u64,
    // Set around the writer's COMMIT, inside which SQLite reports the commit.
    committing: Arc<AtomicBool>,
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
}

pub(in crate::sqlite) struct Call<'a> {
    wal: &'a WalLog,
    _one: MutexGuard<'a, ()>,
    before: Option<WalFrames>,
    commits: u64,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl WalLog {
    pub(super) fn attach(&self, page_size: u64, committing: Arc<AtomicBool>) {
        let _ = self.writer.set(WriterSide {
            page_size,
            committing,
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
    }

    /// Unscaled until a writer is attached, which is before storage serves any call.
    pub(in crate::sqlite) fn backlog_bytes(&self) -> Option<u64> {
        let counts = *lock(&self.counts);
        let page_size = self.writer.get()?.page_size;
        counts
            .seen
            .then(|| (counts.log - counts.copied).saturating_mul(page_size))
    }

    /// Call before a checkpoint, and `finish` with its result. A call that failed is
    /// dropped instead: it copied nothing that SQLite records.
    pub(in crate::sqlite) fn begin_call(&self) -> Call<'_> {
        let one = lock(&self.calls);
        let counts = *lock(&self.counts);
        Call {
            wal: self,
            _one: one,
            before: counts.known.then_some(WalFrames {
                log: counts.log,
                copied: counts.copied,
            }),
            commits: counts.commits,
        }
    }

    /// Runs `during` once, after the next checkpoint has returned and before its result
    /// is applied.
    #[cfg(test)]
    pub(in crate::sqlite) fn during_next_call(&self, during: impl FnOnce() + Send + 'static) {
        *lock(&self.during_call) = Some(Box::new(during));
    }
}

impl Call<'_> {
    /// Apply the call's result, and answer the counts before it where they are of the
    /// same generation as that result.
    pub(in crate::sqlite) fn finish(self, log: u64, copied: u64) -> Option<WalFrames> {
        #[cfg(test)]
        {
            let during = lock(&self.wal.during_call).take();
            if let Some(during) = during {
                during();
            }
        }
        let mut counts = lock(&self.wal.counts);
        let committed = counts.commits != self.commits;
        let committing = self
            .wal
            .writer
            .get()
            .is_some_and(|writer| writer.committing.load(Ordering::SeqCst));
        // With frames left behind the log could not start again before this call copied
        // them. After a complete copy only a log that no write touched is surely the same.
        let before = self.before.filter(|before| {
            log >= before.log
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
            counts.known = true;
        }
        counts.seen = true;
        before
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PAGE: u64 = 4096;

    fn log() -> (WalLog, Arc<AtomicBool>) {
        let wal = WalLog::default();
        let committing = Arc::new(AtomicBool::new(false));
        wal.attach(PAGE, committing.clone());
        (wal, committing)
    }
    fn frames(log: u64, copied: u64) -> Option<WalFrames> {
        Some(WalFrames { log, copied })
    }
    fn call(wal: &WalLog, log: u64, copied: u64) -> Option<WalFrames> {
        wal.begin_call().finish(log, copied)
    }
    /// A call during which the writer reports `commit`.
    fn racing(wal: &WalLog, commit: u64, log: u64, copied: u64) -> Option<WalFrames> {
        let call = wal.begin_call();
        wal.committed(commit);
        call.finish(log, copied)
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
        // Appended to (120), or started again (5): either way the latest report, whole.
        for report in [100, 120, 5] {
            let (wal, _) = log();
            wal.committed(100);
            call(&wal, 100, 40);
            assert_eq!(racing(&wal, report, 100, 100), frames(100, 40), "{report}");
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
        // Frames left behind cannot be overtaken by a commit in progress.
        let (wal, committing) = log();
        wal.committed(8);
        call(&wal, 8, 2);
        committing.store(true, Ordering::SeqCst);
        assert_eq!(call(&wal, 8, 8), frames(8, 2));
        // The report that arrives after its result still counts every frame.
        wal.committed(8);
        assert_eq!(wal.backlog_bytes(), Some(8 * PAGE));
    }

    #[test]
    fn a_dropped_call_changes_nothing() {
        let (wal, _) = log();
        wal.committed(100);
        call(&wal, 100, 60);
        drop(wal.begin_call());
        assert_eq!(wal.backlog_bytes(), Some(40 * PAGE));
        assert_eq!(call(&wal, 100, 100), frames(100, 60));
    }
}
