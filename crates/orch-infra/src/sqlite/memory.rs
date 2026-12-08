//! One destination's shared heap/log admission context. Clone this context, not
//! a whole budget per connection. Keep it through the last receipt and close.
use super::{Result, SqliteError};
use crate::{
    data_dir::confined::{ConfinedDir, FileAccess},
    import::memory::{Budget, Mechanism, Reservation},
};
use nix::{
    fcntl::AtFlags,
    sys::stat::{fstat, fstatat},
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

// A WAL <= ALLOWANCE has at most ALLOWANCE/512 frames (including conservative
// frame-header slack). Each WAL-index region is 32768 bytes for 4096 frames;
// the first region holds fewer entries, so retain one extra region. Existing
// oversized SHM files are independently refused, not silently truncated.
pub(super) const SHM_ALLOWANCE: u64 = (super::growth::ALLOWANCE / 512 / 4096 + 1) * 32768;

struct Context {
    budget: Budget,
    heap: u64,
    offline: bool,
    directory: Mutex<Option<(u64, u64)>>,
    /// Set once this invocation may have written a destination table or row.
    written: AtomicBool,
    _logs: Reservation,
    _fixed: Reservation,
}
/// A cloneable context for exactly one offline destination. Its reservations
/// are shared by completion, baseline, migration, readers, writer and cleanup.
#[derive(Clone)]
pub struct SqliteMemory(Arc<Context>);
impl SqliteMemory {
    pub fn new(budget: Budget) -> Result<Self> {
        Self::with_policy(budget, true)
    }
    pub(super) fn compatibility() -> Result<Self> {
        Self::with_policy(Budget::new(Default::default()), false)
    }
    fn with_policy(budget: Budget, offline: bool) -> Result<Self> {
        let fixed = budget.reserve(
            Mechanism::Fixed,
            (std::mem::size_of::<Context>() + 2 * std::mem::size_of::<usize>()) as u64,
        )?;
        let logs = budget.reserve(Mechanism::Log, super::growth::ALLOWANCE + SHM_ALLOWANCE)?;
        let heap = budget.sqlite_heap(super::growth::HEAP)?;
        Ok(Self(Arc::new(Context {
            budget,
            heap,
            offline,
            directory: Mutex::new(None),
            written: AtomicBool::new(false),
            _logs: logs,
            _fixed: fixed,
        })))
    }
    pub fn budget(&self) -> &Budget {
        &self.0.budget
    }
    pub(crate) fn is_offline(&self) -> bool {
        self.0.offline
    }
    pub(crate) fn heap_bytes(&self) -> u64 {
        self.0.heap
    }
    /// Record that a destination table or row may now differ because of this
    /// invocation: a migration is about to change the database, or a write unit
    /// changed rows. It is conservative (a unit that later rolled back still
    /// counts) and never cleared, so a refusal is never called pre-write after a
    /// possible write.
    pub(crate) fn note_destination_write(&self) {
        self.0.written.store(true, Ordering::SeqCst);
    }
    /// Whether this invocation's first destination table or row write may have
    /// happened (E26 phase). Opening the directory, the holder and an empty
    /// database file are not table or row writes.
    pub fn destination_written(&self) -> bool {
        self.0.written.load(Ordering::SeqCst)
    }
    pub(crate) fn observe(&self, error: &SqliteError) {
        match error {
            SqliteError::Sql(e)
                if e.sqlite_error_code() == Some(rusqlite::ErrorCode::OutOfMemory) =>
            {
                self.budget().opaque_heap_failure();
            }
            SqliteError::OperationRollback {
                operation,
                rollback,
            } => {
                self.observe(operation);
                if rollback.sqlite_error_code() == Some(rusqlite::ErrorCode::OutOfMemory) {
                    self.budget().opaque_heap_failure();
                }
            }
            _ => {}
        }
    }
    /// Maximum WAL bytes, then maximum existing SHM bytes, that [`Self::admit`]
    /// accepts. Both are the same typed byte counts `admit` compares against,
    /// so a caller predicting a snapshot charge cannot drift from enforcement.
    /// Reads no budget, directory, connection or reservation and does no I/O.
    pub(crate) fn snapshot_log_limits() -> (u64, u64) {
        (super::growth::ALLOWANCE, SHM_ALLOWANCE)
    }
    /// No descriptor opens/closes on SQLite's database/WAL/SHM inodes. The
    /// caller's private locked destination root excludes cooperating writers.
    pub(crate) fn admit(&self, root: &ConfinedDir) -> Result<()> {
        let stat = fstat(root).map_err(std::io::Error::from)?;
        let identity = (stat.st_dev, stat.st_ino);
        {
            let mut directory = self
                .0
                .directory
                .lock()
                .map_err(|_| self.budget().overflow(Mechanism::Fixed))?;
            if directory.is_some_and(|old| old != identity) {
                return Err(SqliteError::Migration(
                    "memory context belongs to another destination".into(),
                ));
            }
            *directory = Some(identity);
        }
        if !self.0.offline {
            return Ok(());
        }
        let mut logs = 0u64;
        for name in ["orch.db-wal", "orch.db-journal", "orch.db-shm"] {
            match root.check_file(name, FileAccess::Untrusted) {
                Ok(()) => {}
                Err(crate::data_dir::confined::ConfinedError::Io(e))
                    if e.kind() == std::io::ErrorKind::NotFound =>
                {
                    continue;
                }
                Err(e) => return Err(e.into()),
            }
            let size = fstatat(root, name, AtFlags::AT_SYMLINK_NOFOLLOW)
                .map_err(std::io::Error::from)?
                .st_size;
            let size = u64::try_from(size).map_err(|_| self.budget().overflow(Mechanism::Log))?;
            if name == "orch.db-shm" {
                if size > SHM_ALLOWANCE {
                    return Err(SqliteError::Overloaded);
                }
            } else {
                logs = logs
                    .checked_add(size)
                    .ok_or_else(|| self.budget().overflow(Mechanism::Log))?;
            }
        }
        if logs > super::growth::ALLOWANCE {
            return Err(SqliteError::Overloaded);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::import::memory::{MemoryFailure, MemoryLimit};
    #[test]
    fn low_selection_refuses_before_opening_or_creating_a_destination() {
        let b = Budget::new("1".parse().unwrap());
        assert!(matches!(
            SqliteMemory::new(b.clone()),
            Err(SqliteError::Memory(MemoryFailure {
                mechanism: Mechanism::Fixed,
                ..
            }))
        ));
        assert_eq!(b.remaining().unwrap(), 1);
    }
    #[test]
    fn cloned_context_and_multiple_contexts_charge_heap_once() {
        let b = Budget::new(MemoryLimit::default());
        let first = SqliteMemory::new(b.clone()).unwrap();
        let after = b.remaining().unwrap();
        let clone = first.clone();
        assert_eq!(b.remaining().unwrap(), after);
        let second = SqliteMemory::new(b.clone()).unwrap();
        assert_eq!(
            after - b.remaining().unwrap(),
            super::super::growth::ALLOWANCE
                + SHM_ALLOWANCE
                + (std::mem::size_of::<Context>() + 2 * std::mem::size_of::<usize>()) as u64
        );
        drop((first, clone, second));
        assert_eq!(
            b.remaining().unwrap(),
            b.limit().bytes() - super::super::growth::HEAP
        );
    }
    #[test]
    fn physical_log_and_shm_equality_and_one_over() {
        let tmp = tempfile::tempdir().unwrap();
        let root = ConfinedDir::open(tmp.path()).unwrap();
        let wal = root.create_file("orch.db-wal").unwrap();
        let shm = root.create_file("orch.db-shm").unwrap();
        let memory = SqliteMemory::new(Budget::new(MemoryLimit::default())).unwrap();
        wal.set_len(super::super::growth::ALLOWANCE).unwrap();
        shm.set_len(SHM_ALLOWANCE).unwrap();
        memory.admit(&root).unwrap();
        wal.set_len(super::super::growth::ALLOWANCE + 1).unwrap();
        assert!(matches!(memory.admit(&root), Err(SqliteError::Overloaded)));
        wal.set_len(0).unwrap();
        shm.set_len(SHM_ALLOWANCE + 1).unwrap();
        assert!(matches!(memory.admit(&root), Err(SqliteError::Overloaded)));
    }
    #[test]
    fn snapshot_log_limits_are_the_admit_limits_and_need_no_context() {
        // Callable without a budget, destination or connection.
        let (wal, shm) = SqliteMemory::snapshot_log_limits();
        assert_eq!(wal, 192 * 1024 * 1024);
        assert_eq!(shm, (192 * 1024 * 1024 / 512 / 4096 + 1) * 32768);
        assert_eq!(shm, 3_178_496);
        assert_eq!((wal, shm), (super::super::growth::ALLOWANCE, SHM_ALLOWANCE));
        // The returned values are the exact accept/refuse boundary of admit.
        let tmp = tempfile::tempdir().unwrap();
        let root = ConfinedDir::open(tmp.path()).unwrap();
        let wal_file = root.create_file("orch.db-wal").unwrap();
        let shm_file = root.create_file("orch.db-shm").unwrap();
        let memory = SqliteMemory::new(Budget::new(MemoryLimit::default())).unwrap();
        wal_file.set_len(wal).unwrap();
        shm_file.set_len(shm).unwrap();
        memory.admit(&root).unwrap();
        wal_file.set_len(wal + 1).unwrap();
        assert!(matches!(memory.admit(&root), Err(SqliteError::Overloaded)));
        wal_file.set_len(wal).unwrap();
        shm_file.set_len(shm + 1).unwrap();
        assert!(matches!(memory.admit(&root), Err(SqliteError::Overloaded)));
    }
    #[test]
    fn ordinary_frame_lengths_fit_default_preopen_envelope() {
        let tmp = tempfile::tempdir().unwrap();
        let root = ConfinedDir::open(tmp.path()).unwrap();
        let wal = root.create_file("orch.db-wal").unwrap();
        let memory = SqliteMemory::new(Budget::new(MemoryLimit::default())).unwrap();
        for length in [16_739_592, 17_369_952] {
            wal.set_len(length).unwrap();
            memory.admit(&root).unwrap();
        }
        // Length admission alone does not qualify either archived operation.
    }
    #[test]
    fn selected_log_refusal_has_checked_total_and_no_destination_access() {
        let b = Budget::new("1048576".parse().unwrap());
        let failure = SqliteMemory::new(b.clone()).err().unwrap();
        assert!(matches!(
            failure,
            SqliteError::Memory(MemoryFailure {
                mechanism: Mechanism::Log,
                observed: Some(_),
                ..
            })
        ));
        assert_eq!(b.remaining().unwrap(), 1_048_576);
    }
    #[test]
    fn context_cannot_admit_another_destination() {
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        let memory = SqliteMemory::new(Budget::new(MemoryLimit::default())).unwrap();
        memory.admit(&ConfinedDir::open(a.path()).unwrap()).unwrap();
        assert!(memory.admit(&ConfinedDir::open(b.path()).unwrap()).is_err());
    }
}
