//! What the writer and its log give `writer_commit_seconds` and `wal_file_bytes`
//! (R126). `wal_bytes` is the backlog that `WalStore::wal_backlog` already reads.
//!
//! COMMIT time is kept apart from `WriteAccounting::work`, which still includes
//! it. The backlog and the log file's length are two figures: SQLite does not
//! shorten the file after a checkpoint, so its length says nothing of what is
//! left to copy, and no rule acts on it.
use crate::data_dir::confined::ConfinedDir;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

/// One sample for each physical transaction that ran COMMIT, whatever it
/// answered: its attempts summed, the waits between BUSY retries left out.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(in crate::sqlite) struct CommitTime {
    pub(in crate::sqlite) count: u64,
    pub(in crate::sqlite) total: Duration,
    /// Zero while `count` is.
    pub(in crate::sqlite) last: Duration,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(in crate::sqlite) struct Figures {
    pub(in crate::sqlite) commit: CommitTime,
    /// The sample of the latest transaction known to have committed. A failed
    /// or unknown COMMIT leaves it as it was.
    pub(in crate::sqlite) committed: Option<Duration>,
}

#[derive(Default)]
pub(super) struct Collector {
    figures: Mutex<Figures>,
}

impl Collector {
    fn lock(&self) -> MutexGuard<'_, Figures> {
        self.figures.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The COMMIT time of one physical transaction.
    pub(super) fn sampled(&self, time: Duration) {
        let commit = &mut self.lock().commit;
        commit.count = commit.count.saturating_add(1);
        commit.total = commit.total.saturating_add(time);
        commit.last = time;
    }

    /// The COMMIT time of a transaction that SQLite reported committed.
    pub(super) fn committed(&self, time: Duration) {
        self.lock().committed = Some(time);
    }

    pub(super) fn figures(&self) -> Figures {
        *self.lock()
    }
}

/// The length of `orch.db-wal` now, never followed (R102). `None` where there is
/// no log, where the name is anything but a regular file, and where it cannot be
/// read: zero says only that the log is empty.
pub(in crate::sqlite) fn file_length(root: &ConfinedDir) -> Option<u64> {
    let length = crate::sqlite::init::size(root, "orch.db-wal");
    length.ok().flatten().and_then(|n| u64::try_from(n).ok())
}
