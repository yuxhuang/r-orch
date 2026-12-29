//! Fixed-size read-only snapshot pool. It borrows the locked data directory;
//! no connection can escape a callback or outlive its exclusive directory guard.
//!
//! Every read reports to the shared `FailureState` (R140): a fatal result on any
//! pooled connection fails the writer at once, and a read whose callback
//! observed one returns the refusal instead of its partial result.
mod active;
pub(in crate::sqlite) use active::ActiveReads;
pub use active::CheckpointObservation;

use super::writer::failure::{FailureSource, FailureState};
use super::{ConnectionHandle, ConnectionRole, Result, SqliteError, Synchronous};
use crate::data_dir::DataDir;
use rusqlite::Transaction;
use std::sync::{
    Arc, Condvar, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::Instant;

pub struct ReadPool<'a> {
    data: &'a DataDir,
    memory: super::SqliteMemory,
    sync: Synchronous,
    // Each vector element is one FREE slot; None is a slot whose failed
    // connection must be reopened, not permission to grow the pool.
    free: Mutex<Vec<Option<ConnectionHandle<'a>>>>,
    available: Condvar,
    state: FailureState,
    pub(in crate::sqlite) active: Arc<ActiveReads>,
    #[cfg(test)]
    progress_probe: Option<ProgressProbe>,
    /// The one armed pause at the end of a transaction, for the proof that a
    /// snapshot's retirement receipt is answered only after the transaction
    /// ended and the lease returned.
    #[cfg(test)]
    transaction_end_pause: Option<TransactionEndPause>,
    /// Per-read ordering record of actual slot returns and retirement receipt
    /// sends, for the proof that the lease is back in the pool before success
    /// is sent on the receipt.
    #[cfg(test)]
    retirement_trace: Option<RetirementTrace>,
    _slots: crate::import::memory::Reservation,
}

#[cfg(test)]
type ProgressProbe = Arc<Mutex<Box<dyn FnMut() -> bool + Send>>>;

/// A test's armed pause of the next transaction that ends on this pool. The
/// reader reports on the sender and stays until the receiver is used, once
/// after its last job and before the commit, and once more after the commit
/// and before the lease is returned.
#[cfg(test)]
pub(in crate::sqlite) type TransactionEndPause = Arc<
    Mutex<
        Option<(
            std::sync::mpsc::Sender<()>,
            std::sync::mpsc::Receiver<()>,
            u8,
        )>,
    >,
>;

/// Per-read retirement milestones recorded under one mutex so tests can assert
/// the actual ordering between `ReadLease::drop` returning the pool slot and
/// the worker sending the retirement receipt.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::sqlite) enum RetirementEvent {
    /// `ReadLease::drop` pushed this read's slot back into `free` and notified
    /// waiters.
    SlotReturned,
    /// The reader worker sent `Ok(())` on this read's retirement receipt.
    SuccessReceiptSent,
    /// The reader worker sent `Err(_)` on this read's retirement receipt.
    ErrorReceiptSent,
}

#[cfg(test)]
type RetirementLog = Vec<(Arc<AtomicBool>, RetirementEvent)>;

#[cfg(test)]
#[derive(Clone, Default)]
pub(in crate::sqlite) struct RetirementTrace {
    events: Arc<Mutex<Option<RetirementLog>>>,
}

#[cfg(test)]
impl RetirementTrace {
    pub(in crate::sqlite) fn arm(&self) {
        *self.events.lock().expect("retirement trace lock") = Some(Vec::new());
    }

    pub(in crate::sqlite) fn record(&self, read_id: Arc<AtomicBool>, event: RetirementEvent) {
        let mut guard = self.events.lock().expect("retirement trace lock");
        if let Some(events) = guard.as_mut() {
            events.push((read_id, event));
        }
    }

    pub(in crate::sqlite) fn events_for(&self, read_id: &Arc<AtomicBool>) -> Vec<RetirementEvent> {
        let guard = self.events.lock().expect("retirement trace lock");
        guard
            .as_ref()
            .expect("retirement trace armed")
            .iter()
            .filter(|(id, _)| Arc::ptr_eq(id, read_id))
            .map(|(_, event)| *event)
            .collect()
    }
}

impl<'a> ReadPool<'a> {
    pub const DEFAULT_CONNECTIONS: usize = 4;

    /// Open only after schema setup. Size is storage.read_connections; never
    /// open an extra connection when all configured slots are checked out.
    pub fn open(data: &'a DataDir, sync: Synchronous, size: usize) -> Result<Self> {
        Self::open_with_state(data, sync, size, FailureState::new())
    }

    /// Share the writer's `FailureState`, so that a fatal read fails the writer.
    pub fn open_with_state(
        data: &'a DataDir,
        sync: Synchronous,
        size: usize,
        state: FailureState,
    ) -> Result<Self> {
        let memory = super::SqliteMemory::compatibility()?;
        Self::open_with_state_and_memory(data, sync, size, state, &memory)
    }
    pub fn open_with_state_and_memory(
        data: &'a DataDir,
        sync: Synchronous,
        size: usize,
        state: FailureState,
        memory: &super::SqliteMemory,
    ) -> Result<Self> {
        if size == 0 {
            return Err(SqliteError::InvalidCapacity);
        }
        let bytes = size
            .checked_mul(std::mem::size_of::<Option<ConnectionHandle<'_>>>())
            .and_then(|n| n.checked_mul(2))
            .ok_or_else(|| {
                memory
                    .budget()
                    .overflow(crate::import::memory::Mechanism::Orch)
            })?;
        let _slots = memory
            .budget()
            .reserve(crate::import::memory::Mechanism::Orch, bytes as u64)?;
        let mut free = Vec::with_capacity(size);
        for _ in 0..size {
            free.push(Some(super::open_connection_with_memory(
                data,
                ConnectionRole::Reader,
                sync,
                memory,
            )?));
        }
        Ok(Self {
            data,
            memory: memory.clone(),
            _slots,
            sync,
            free: Mutex::new(free),
            available: Condvar::new(),
            state,
            active: Arc::new(ActiveReads::default()),
            #[cfg(test)]
            progress_probe: None,
            #[cfg(test)]
            transaction_end_pause: None,
            #[cfg(test)]
            retirement_trace: None,
        })
    }

    // Install test SQL hooks before the owned workers borrow the pool. The
    // production path exposes neither mutable connections nor hook callbacks.
    #[cfg(test)]
    pub(super) fn configure_test_readers(&self, setup: impl Fn(&mut rusqlite::Connection)) {
        for connection in self.free.lock().unwrap().iter_mut().flatten() {
            setup(connection.for_migration());
        }
    }

    #[cfg(test)]
    pub(in crate::sqlite) fn configure_progress_for_test(
        &mut self,
        probe: Box<dyn FnMut() -> bool + Send>,
    ) {
        self.progress_probe = Some(Arc::new(Mutex::new(probe)));
    }

    /// Install the pause the storage arms for a test, before the owned
    /// workers borrow the pool.
    #[cfg(test)]
    pub(in crate::sqlite) fn pause_transaction_ends(&mut self, pause: TransactionEndPause) {
        self.transaction_end_pause = Some(pause);
    }

    /// Install the per-read retirement trace shared with the storage workers.
    #[cfg(test)]
    pub(in crate::sqlite) fn record_retirement_trace(&mut self, trace: RetirementTrace) {
        self.retirement_trace = Some(trace);
    }

    #[cfg(test)]
    fn record_slot_returned(&self, read_id: Option<Arc<AtomicBool>>) {
        if let (Some(trace), Some(read_id)) = (self.retirement_trace.as_ref(), read_id) {
            trace.record(read_id, RetirementEvent::SlotReturned);
        }
    }

    /// The reader at the end of its transaction stays at an armed pause. Does
    /// nothing to a transaction for which no pause is armed.
    #[cfg(test)]
    fn pause_at_transaction_end(&self) {
        let Some(armed) = self.transaction_end_pause.as_ref() else {
            return;
        };
        let mut armed = armed.lock().expect("pause lock");
        if let Some((entered, released, stops)) = armed.as_mut() {
            let _ = entered.send(());
            let _ = released.recv_timeout(std::time::Duration::from_secs(60));
            *stops -= 1;
            if *stops == 0 {
                *armed = None;
            }
        }
    }

    /// The state this pool reports to. A callback captures it to report what it catches.
    pub fn failure_state(&self) -> &FailureState {
        &self.state
    }

    /// Admission waits only until the supplied deadline. The deferred read
    /// transaction pins a snapshot at its first statement through its last.
    /// Callbacks are trusted adapter code, never untrusted SQL or user code.
    pub fn read<T>(
        &self,
        deadline: Instant,
        read: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        self.read_tracked(deadline, Arc::new(AtomicBool::new(false)), read)
    }

    /// Run a passive checkpoint and retire only readers over both R127 limits.
    /// T15 owns scheduling and repeat/backlog reporting; this call starts no job.
    pub fn checkpoint(&self) -> Result<CheckpointObservation> {
        // A pool on its own has no writer whose commits it could count.
        self.active
            .checkpoint_with_memory(self.data, self.sync, &self.state, &self.memory, None)
            .map(|(observation, _)| observation)
    }

    pub(in crate::sqlite) fn read_tracked<T>(
        &self,
        deadline: Instant,
        expired: Arc<AtomicBool>,
        read: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        let mut lease = self.acquire(deadline)?;
        #[cfg(test)]
        {
            lease.read_id = Some(expired.clone());
        }
        // A pinned snapshot retains no file bytes (issue 135): hold from before the pin, on
        // this thread, until the transaction has ended.
        let _reading = super::blob_delete::ObjectLock::hold_of(self.data)?;
        let observed = self.state.fatal_observations();
        let result = (|| {
            if lease.connection.is_none() {
                lease.connection = Some(super::open_connection_with_memory(
                    self.data,
                    ConnectionRole::Reader,
                    self.sync,
                    &self.memory,
                )?);
            }
            // sqlite3_interrupt is immediate for running SQL, but has no effect
            // between statements. The progress guard also refuses a statement
            // that starts just after the checkpoint marked this view expired.
            let interrupted = expired.clone();
            #[cfg(test)]
            let probe = self.progress_probe.clone();
            lease
                .connection
                .as_mut()
                .expect("read slot opened")
                .for_migration()
                .progress_handler(
                    1000,
                    Some(move || {
                        #[cfg(test)]
                        if let Some(probe) = &probe
                            && probe.lock().unwrap()()
                        {
                            return true;
                        }
                        interrupted.load(Ordering::SeqCst)
                    }),
                )?;
            let transaction = lease
                .connection
                .as_mut()
                .expect("read slot opened")
                .transaction()?;
            let registration = self.active.register(&transaction, expired.clone());
            #[cfg(test)]
            self.active.pause_pinned_reader(&transaction)?;
            let result = read(&transaction);
            if registration.finish() {
                // Preserve any raw error before the typed retirement result.
                // Concurrent expiry must never hide newly observed corruption.
                if let Err(error) = &result {
                    self.memory.observe(error);
                    self.state.observe(FailureSource::Reader, error);
                }
                if self.state.fatal_observations() != observed {
                    self.state.ensure_available()?;
                }
                return Err(SqliteError::SnapshotExpired);
            }
            let value = result?;
            #[cfg(test)]
            self.pause_at_transaction_end();
            transaction.commit()?;
            #[cfg(test)]
            self.pause_at_transaction_end();
            Ok(value)
        })();
        if let Err(error) = &result {
            self.memory.observe(error);
            // The error is classified here, before the caller converts it. The
            // connection is opened afresh on its next use, fatal or not.
            self.state.observe(FailureSource::Reader, error);
            lease.connection.take();
        }
        // A fatal observation since this read began, its own callback's or a
        // concurrent one: a value that the callback returned may come from
        // damaged data, so none is returned. A read's own error stays its answer.
        let result = match result {
            Ok(value) if self.state.fatal_observations() != observed => {
                match self.state.ensure_available() {
                    Err(refusal) => Err(refusal),
                    Ok(()) => Ok(value),
                }
            }
            other => other,
        };
        self.state.pool_read_finished(result.as_ref().err());
        result
    }

    fn acquire(&self, deadline: Instant) -> Result<ReadLease<'_, 'a>> {
        let mut free = self.free.lock().expect("read pool lock poisoned");
        loop {
            // A late woken waiter must consume a released slot rather than
            // swallow the sole wakeup and leave other waiters asleep.
            if let Some(connection) = free.pop() {
                return Ok(ReadLease {
                    pool: self,
                    connection,
                    #[cfg(test)]
                    read_id: None,
                });
            }
            if Instant::now() >= deadline {
                return Err(SqliteError::Overloaded);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            (free, _) = self
                .available
                .wait_timeout(free, remaining)
                .expect("read pool lock poisoned");
        }
    }
}

struct ReadLease<'p, 'a> {
    pool: &'p ReadPool<'a>,
    connection: Option<ConnectionHandle<'a>>,
    #[cfg(test)]
    read_id: Option<Arc<AtomicBool>>,
}

impl Drop for ReadLease<'_, '_> {
    fn drop(&mut self) {
        // Includes unwinding: a failed implicit rollback must never return an
        // open transaction to the next reader.
        if self
            .connection
            .as_ref()
            .is_some_and(|conn| !conn.is_autocommit())
        {
            self.connection.take();
        }
        self.pool
            .free
            .lock()
            .expect("read pool lock poisoned")
            .push(self.connection.take());
        self.pool.available.notify_one();
        #[cfg(test)]
        self.pool.record_slot_returned(self.read_id.take());
    }
}

#[cfg(test)]
mod tests;
