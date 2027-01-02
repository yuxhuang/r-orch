//! Trusted transaction executor, not a client-facing arbitrary SQL endpoint.
//! `SqliteStorage` uses this executor; the daemon switches from files at T24.
//! Producers own event aggregation and reconstruction after confirmed rollback.
//!
//! What this executor enforces: one writing connection, claims first and then the
//! earliest deadline, a bounded queue, a request deadline checked before BEGIN and
//! again once BEGIN IMMEDIATE holds the reservation, rollback of a failed or
//! panicking body, and admission closure on `close` or on dropping the last handle.
//! It also keeps a request atomic whatever its callback does (see `Gate`): a commit
//! that is not the executor's own is refused by SQLite, and a request whose
//! transaction ended before the callback returned (SQLite's own rollback, a
//! callback's COMMIT or ROLLBACK) answers `TransactionAborted` and commits nothing,
//! even when the callback swallowed the error and went on.
//!
//! It also owns the shared fatal state (`FailureState`, issue 127, R128, R140):
//! the result of BEGIN, the body, commit and rollback is classified before it
//! reaches a receipt; a fatal cause latches the state, even one that the body
//! caught before returning success; a latched state refuses every later
//! mutation (every lane, claims included) and a body that returned success after
//! a fatal cause, or after a failed savepoint rollback, is rolled back, never
//! committed. The read pool and the checkpoint job report to the same state.
//! An explicit rollback of the top-level transaction that fails and leaves the
//! connection inside a transaction latches `FatalCause::RollbackLeftTransactionOpen`
//! before the request is answered (ruling of issue 127, R128): no further statement
//! runs on that connection, every queued and later request answers
//! `StorageUnavailable`, and the worker then ends by a panic, which releases the
//! write lock the open transaction holds. The latch is checked before
//! `TransactionAborted` is chosen, so a latched request answers `StorageUnavailable`.
//!
//! The SQLite-private `contain` boundary contains a callback that must not end the writer
//! (spec Amendment 3, issue 379; `contain`): a panic of the callback rolls the
//! request back, is answered as `CallbackPanicked` for the caller to resume, and
//! latches nothing, and the writer serves what follows. The typed unwind that a
//! leaf raises when its savepoint cleanup fails is not that panic: it is adapter
//! code, reported to the failure state (so a fatal cause latches although the
//! outer rollback succeeds) and raised again, and the `Writer::run` behaviour
//! below applies. `submit` keeps that behaviour for every panic.
//!
//! A request may arm a commit fence from its own callback (`arm_commit_fence`):
//! every COMMIT attempt of that request, each BUSY retry included, then takes
//! the fence's publication lock, re-reads the latch under it and holds the lock
//! through COMMIT's return. A latch set before the attempt refuses it (the
//! request rolls back, rows unchanged, and the request's marker names the
//! refusal); a publisher that arrives during the attempt waits and publishes
//! after it. Only the request that armed is affected, and nothing is kept past it.
//!
//! An operation may require a synced COMMIT (`Episode::sync_commit`,
//! `execute_synced`). After an I/O error at any COMMIT that syncs, the outcome is
//! unknown even when the rollback succeeds (spec R51; `commit_syncs`).
//!
//! Eligible BEGIN failures retain the original FnOnce and deadline. Only BUSY
//! COMMIT on the same active transaction is retried in place; other failures
//! are cleaned up and returned with an authoritative or unknown outcome.
//! The producer-specific retained API keeps one retry episode across rebuilt
//! callbacks and requires outcome reconciliation for unknown commits. Actual
//! SQL row changes and execution time are counted once per transaction.
//! External side effects and producer chunk/coalescing bounds remain the
//! producer's responsibility. Blocking receipts are waited off async workers.
pub(super) mod contain;
pub(super) mod expiry;
pub(super) mod failure;
pub(super) mod figures;
pub(super) mod policy;
pub(super) mod wal;
use super::{ConnectionHandle, ConnectionRole, Result, SqliteError, Synchronous};
use crate::data_dir::DataDir;
#[cfg(test)]
use contain::contain;
use failure::{FailureSource, FailureState, FatalCause};
use policy::{Episode, RetryCode, WriteOutcome};
use rusqlite::{DropBehavior, Transaction, hooks::Wal};
use std::cell::RefCell;
use std::ffi::c_int;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, PoisonError, Weak, mpsc};
use std::time::{Duration, Instant};
use tokio::sync::watch;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lane {
    Claims,
    Entities,
    Events,
    Maintenance,
}

impl Lane {
    fn wait_budget(self) -> Duration {
        match self {
            Self::Claims => Duration::from_millis(50),
            Self::Entities => Duration::from_millis(200),
            Self::Events => Duration::from_secs(1),
            Self::Maintenance => Duration::from_secs(5),
        }
    }
}

struct Entry<T> {
    lane: Lane,
    deadline: Instant,
    work: T,
}

// A bounded vector keeps equal-deadline order stable and permits selecting a
// claim ahead of an overdue maintenance transaction. No separate lane can grow.
struct Schedule<T> {
    entries: Vec<Entry<T>>,
    capacity: usize,
}

impl<T> Schedule<T> {
    fn new(capacity: usize) -> Self {
        Self {
            entries: Vec::with_capacity(capacity),
            capacity,
        }
    }

    fn admits(&self, lane: Lane) -> bool {
        self.entries.len() < self.capacity
            && !(lane == Lane::Events && self.entries.iter().any(|e| e.lane == Lane::Events))
    }

    fn push(&mut self, lane: Lane, arrival: Instant, work: T) -> Result<()> {
        if !self.admits(lane) {
            return Err(SqliteError::Overloaded);
        }
        self.entries.push(Entry {
            lane,
            deadline: arrival + lane.wait_budget(),
            work,
        });
        Ok(())
    }

    fn pop(&mut self) -> Option<T> {
        self.pop_allowed(true)
    }

    fn pop_allowed(&mut self, claims: bool) -> Option<T> {
        let index = self
            .entries
            .iter()
            .position(|e| claims && e.lane == Lane::Claims)
            .or_else(|| {
                self.entries
                    .iter()
                    .enumerate()
                    .filter(|(_, e)| claims || e.lane != Lane::Claims)
                    .min_by_key(|(_, e)| e.deadline)
                    .map(|(i, _)| i)
            })?;
        Some(self.entries.remove(index).work)
    }
}

/// What the hooks on the writer's connection share with the executor, so that
/// only the executor's own COMMIT can make a request durable. The callback gets
/// the transaction itself, and SQLite can end that transaction (a full disk, an
/// I/O error, `RAISE(ROLLBACK)`) while the callback goes on: its later
/// statements, and the release of a savepoint it opened, would then run
/// outside a transaction and commit one by one, whatever the request answers.
/// Hooks run on the worker's thread inside SQLite's own calls.
struct Gate {
    #[cfg(any(test, feature = "test-support"))]
    synthetic_commit: Arc<Mutex<Option<super::test_support::CommitFault>>>,
    #[cfg(any(test, feature = "test-support"))]
    synthetic_expiry: Arc<AtomicBool>,
    #[cfg(any(test, feature = "test-support"))]
    synthetic_sync_failure: Arc<AtomicBool>,
    /// Armed only around the executor's COMMIT. The commit hook turns every
    /// other commit into a rollback and the statement into an error.
    committing: Arc<AtomicBool>,
    /// Odd while the writer may be inside a transaction, whose frames can reach the log,
    /// and start it again, before its commit.
    transactions: Arc<AtomicU64>,
    /// A transaction ended by rollback since the request began. A rollback
    /// hook does not run for `ROLLBACK TO`, so a savepoint's rollback is not one.
    rolled_back: AtomicBool,
    /// The stop's drain deadline (R139), published once by the stopping owner.
    drain: Arc<OnceLock<Instant>>,
    figures: Arc<figures::Collector>,
    #[cfg(test)]
    commit_probe: Mutex<Option<CommitProbe>>,
    #[cfg(test)]
    clock: Mutex<WorkerClock>,
}
#[cfg(test)]
pub(in crate::sqlite) type CommitProbe =
    Box<dyn FnMut(&Transaction<'_>) -> Option<rusqlite::Result<()>> + Send>;

#[cfg(test)]
#[derive(Clone)]
struct WorkerClock {
    now: Arc<dyn Fn() -> Instant + Send + Sync>,
    wait: Arc<dyn Fn(Duration) + Send + Sync>,
}
#[cfg(test)]
impl Default for WorkerClock {
    fn default() -> Self {
        Self {
            now: Arc::new(Instant::now),
            wait: Arc::new(std::thread::sleep),
        }
    }
}

/// A request's commit fence, armed by its own callback on the writer thread.
/// `publish` serializes the publication of `latch` with a COMMIT attempt, and
/// `refused` is the request's marker that its COMMIT was refused by the latch.
struct CommitFence {
    publish: Arc<Mutex<()>>,
    latch: Arc<AtomicBool>,
    refused: Arc<AtomicBool>,
}

thread_local! {
    // The writer thread runs one request at a time. `FenceScope` clears the
    // slot when a request starts and when it leaves, however it leaves.
    static COMMIT_FENCE: RefCell<Option<CommitFence>> = const { RefCell::new(None) };
}

/// Arm the commit fence of the request whose callback is running on this thread.
/// Every COMMIT attempt of that request takes `publish`, re-reads `latch` under
/// it and holds `publish` through COMMIT's return, releasing it between
/// attempts. A publisher stores `latch` only while holding `publish`. If the
/// latch is set when an attempt starts, the attempt is refused, `refused` is
/// set and the request rolls back. Meaningful only inside a writer callback:
/// any other thread's slot is never read.
pub(in crate::sqlite) fn arm_commit_fence(
    publish: Arc<Mutex<()>>,
    latch: Arc<AtomicBool>,
    refused: Arc<AtomicBool>,
) {
    COMMIT_FENCE.with(|slot| {
        *slot.borrow_mut() = Some(CommitFence {
            publish,
            latch,
            refused,
        })
    });
}

/// Clears the armed fence when a request starts and when it ends, on every
/// exit including an unwind, so no fence outlives the request that armed it.
struct FenceScope;
impl FenceScope {
    fn new() -> Self {
        let _ = COMMIT_FENCE.try_with(|slot| slot.borrow_mut().take());
        Self
    }
}
impl Drop for FenceScope {
    fn drop(&mut self) {
        let _ = COMMIT_FENCE.try_with(|slot| slot.borrow_mut().take());
    }
}

impl Gate {
    fn now(&self) -> Instant {
        #[cfg(test)]
        {
            let now = self
                .clock
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .now
                .clone();
            now()
        }
        #[cfg(not(test))]
        Instant::now()
    }
    fn wait(&self, duration: Duration) {
        #[cfg(test)]
        {
            let wait = self
                .clock
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .wait
                .clone();
            wait(duration);
        }
        #[cfg(not(test))]
        std::thread::sleep(duration);
    }

    /// Refuses once the stop's drain deadline has passed (R139): a queued request
    /// is not started and a retried transaction is given up. A statement and a
    /// first COMMIT that are already running are not interrupted.
    fn draining(&self) -> Result<()> {
        match self.drain.get() {
            Some(deadline) if self.now() >= *deadline => Err(SqliteError::WriterClosed),
            _ => Ok(()),
        }
    }

    /// One COMMIT attempt. When the request armed a fence, the attempt holds
    /// its publication lock from the latch read through the return of COMMIT
    /// (and of the test seams below), so a publisher cannot slip between them.
    ///
    /// `spent` gains the time of the COMMIT this attempt ran. The wait for the
    /// fence is not part of it, and a refused attempt runs none.
    fn commit(&self, tx: &Transaction<'_>, spent: &mut Option<Duration>) -> rusqlite::Result<()> {
        #[cfg(test)]
        use accounting_clock::Instant;

        let fence = COMMIT_FENCE.with(|slot| {
            slot.borrow().as_ref().map(|fence| {
                (
                    fence.publish.clone(),
                    fence.latch.clone(),
                    fence.refused.clone(),
                )
            })
        });
        let _held = match &fence {
            Some((publish, latch, refused)) => {
                let held = publish.lock().unwrap_or_else(PoisonError::into_inner);
                if latch.load(Ordering::Acquire) {
                    refused.store(true, Ordering::Release);
                    return Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CONSTRAINT_COMMITHOOK),
                        Some("commit refused: the request's stop latch is set".into()),
                    ));
                }
                Some(held)
            }
            None => None,
        };
        let started = Instant::now();
        let committed = self.commit_attempt(tx);
        *spent = Some(spent.unwrap_or_default() + started.elapsed());
        committed
    }

    fn commit_attempt(&self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(fault) = self
            .synthetic_commit
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            tx.execute_batch(match fault {
                super::test_support::CommitFault::CommittedUnknown => "COMMIT",
                super::test_support::CommitFault::RolledBackUnknown => "ROLLBACK",
            })?;
            self.rolled_back.store(false, Ordering::SeqCst);
            return Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                None,
            ));
        }
        #[cfg(any(test, feature = "test-support"))]
        if self.synthetic_sync_failure.swap(false, Ordering::SeqCst) {
            tx.execute_batch("ROLLBACK")?;
            return Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR_FSYNC),
                None,
            ));
        }
        #[cfg(test)]
        if let Some(result) = self
            .commit_probe
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_mut()
            .and_then(|probe| probe(tx))
        {
            return result;
        }
        tx.execute_batch("COMMIT")
    }
    fn install(connection: &mut ConnectionHandle<'_>) -> Result<Arc<Self>> {
        let gate = Arc::new(Self {
            #[cfg(any(test, feature = "test-support"))]
            synthetic_commit: Arc::new(Mutex::new(None)),
            #[cfg(any(test, feature = "test-support"))]
            synthetic_expiry: Arc::default(),
            #[cfg(any(test, feature = "test-support"))]
            synthetic_sync_failure: Arc::default(),
            committing: Arc::default(),
            transactions: Arc::default(),
            rolled_back: AtomicBool::new(false),
            drain: Arc::default(),
            figures: Arc::default(),
            #[cfg(test)]
            commit_probe: Mutex::new(None),
            #[cfg(test)]
            clock: Mutex::new(WorkerClock::default()),
        });
        let connection = connection.for_migration();
        let commit = Arc::clone(&gate);
        // Returning true turns the commit into a rollback.
        connection.commit_hook(Some(move || !commit.committing.load(Ordering::SeqCst)))?;
        let rollback = Arc::clone(&gate);
        connection.rollback_hook(Some(move || {
            rollback.rolled_back.store(true, Ordering::SeqCst);
        }))?;
        Ok(gate)
    }
}

/// Counts the writer's transaction in and out, whichever way its request ends.
struct OpenTransaction<'a>(&'a AtomicU64);

impl<'a> OpenTransaction<'a> {
    fn enter(transactions: &'a AtomicU64) -> Self {
        transactions.fetch_add(1, Ordering::SeqCst);
        Self(transactions)
    }
}

impl Drop for OpenTransaction<'_> {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// Run one admitted request. The deadline is read twice: before BEGIN, to skip
/// a request that expired in the queue, and again once BEGIN IMMEDIATE holds the
/// write reservation, because that statement can itself wait up to the busy
/// timeout. A request found expired at the second look is rolled back unrun and
/// answers `Overloaded`, so a request already refused at its deadline cannot
/// commit later (R128). The deadline still does not interrupt a body or commit
/// that has started. `now` is a seam so tests can place the deadline between
/// the two reads without timing luck.
///
/// The body's work commits only if the transaction it began with is still the
/// open one when it returns: otherwise whatever is open now is not the
/// request's, and the answer is `TransactionAborted`.
#[cfg(test)]
fn execute<T>(
    connection: &mut ConnectionHandle<'_>,
    gate: &Gate,
    state: &FailureState,
    deadline: Option<Instant>,
    now: impl Fn() -> Instant,
    work: impl FnOnce(&Transaction<'_>) -> Result<T>,
) -> Result<T> {
    let episode = Episode::new(state.clone(), deadline);
    execute_episode(
        connection,
        gate,
        state,
        &episode,
        &now,
        &std::thread::sleep,
        work,
    )
}

// The retry clock governs policy. Tests can separately control the elapsed
// stamps used for work accounting on this thread.
#[cfg(test)]
mod accounting_clock {
    use std::cell::Cell;
    use std::time::{Duration, Instant as StdInstant};

    thread_local! {
        static TIME: Cell<Option<StdInstant>> = const { Cell::new(None) };
    }

    pub(super) struct Instant(StdInstant);

    impl Instant {
        pub(super) fn now() -> Self {
            Self(TIME.get().unwrap_or_else(StdInstant::now))
        }

        pub(super) fn elapsed(&self) -> Duration {
            Self::now().0.saturating_duration_since(self.0)
        }
    }

    pub(super) fn with_time<T>(start: StdInstant, run: impl FnOnce() -> T) -> T {
        struct Restore(Option<StdInstant>);
        impl Drop for Restore {
            fn drop(&mut self) {
                TIME.set(self.0);
            }
        }

        let _restore = Restore(TIME.replace(Some(start)));
        run()
    }

    pub(super) fn advance(duration: Duration) {
        TIME.set(Some(
            TIME.get().expect("accounting clock is active") + duration,
        ));
    }
}

fn execute_episode<T>(
    connection: &mut ConnectionHandle<'_>,
    gate: &Gate,
    state: &FailureState,
    episode: &Episode,
    now: &dyn Fn() -> Instant,
    wait: &dyn Fn(Duration),
    work: impl FnOnce(&Transaction<'_>) -> Result<T>,
) -> Result<T> {
    #[cfg(test)]
    use accounting_clock::Instant;

    let _fence_scope = FenceScope::new();
    episode.outcome(WriteOutcome::NotStarted, None);
    episode.before_attempt(now, wait)?;
    gate.rolled_back.store(false, Ordering::SeqCst);
    state.begin_transaction();
    // A shared borrow lets an unsuccessful BEGIN release its temporary before
    // the next attempt. No statement runs concurrently on the sole writer.
    let mut transaction = loop {
        episode.check(now())?;
        connection.admit_growth()?;
        gate.draining()?;
        match Transaction::new_unchecked(connection, rusqlite::TransactionBehavior::Immediate) {
            Ok(transaction) => break transaction,
            Err(error) => {
                let code = RetryCode::sql(&error);
                let error = observed(state, error.into());
                let Some(code) = code else { return Err(error) };
                episode.outcome(WriteOutcome::NotStarted, Some(code));
                let delay = episode.failed(code, now())?;
                episode.pause(delay, now, wait)?;
            }
        }
    };
    // Entered after BEGIN, which writes no frame, so that waiting to begin does not count.
    let _open = OpenTransaction::enter(&gate.transactions);
    state.begin_transaction();
    episode.outcome(WriteOutcome::Unknown, None);
    transaction.set_drop_behavior(DropBehavior::Ignore);
    // SQLite may have waited past the Stop cutoff while acquiring the reservation.
    let admitted = episode.check(now()).and_then(|()| gate.draining());
    #[cfg(any(test, feature = "test-support"))]
    let admitted = admitted.and_then(|()| {
        if gate.synthetic_expiry.swap(false, Ordering::SeqCst) {
            return Err(SqliteError::Overloaded);
        }
        Ok(())
    });
    if let Err(error) = admitted {
        let error = finish_abandoned(connection, gate, state, episode, transaction, error, now);
        // The callback was never entered. A failed rollback replaces the
        // refusal, and an unproven one leaves the outcome Unknown.
        if matches!(error, SqliteError::Overloaded | SqliteError::WriterClosed)
            && episode.snapshot().0 == WriteOutcome::RolledBack
        {
            episode.mark_refused_unentered();
        }
        return Err(error);
    }
    // The guard accounts actual SQL changes even if adapter code unwinds. It
    // outlives transaction cleanup and counts a COMMIT retry only once.
    struct Accounting<'a> {
        connection: &'a rusqlite::Connection,
        episode: &'a Episode,
        rows: u64,
        started: Instant,
        waiting: Duration,
        figures: &'a figures::Collector,
        commit: Option<Duration>,
    }
    impl Drop for Accounting<'_> {
        fn drop(&mut self) {
            if let Some(commit) = self.commit {
                self.figures.sampled(commit);
            }
            self.episode.accounting(
                self.connection.total_changes().saturating_sub(self.rows),
                self.started.elapsed().saturating_sub(self.waiting),
            );
        }
    }
    let mut accounting = Accounting {
        connection,
        episode,
        rows: connection.total_changes(),
        started: Instant::now(),
        waiting: Duration::ZERO,
        figures: &gate.figures,
        commit: None,
    };
    // Ignore was set only to avoid a second rollback after a failed explicit
    // cleanup. Restore rollback while arbitrary adapter/callback code runs.
    transaction.set_drop_behavior(DropBehavior::Rollback);
    let value = match work(&transaction) {
        Ok(value) => value,
        Err(error) => {
            state.observe(FailureSource::Writer, &error);
            let error = finish_abandoned(connection, gate, state, episode, transaction, error, now);
            // A failed callback is never replayed. Only a producer retaining its
            // input may reconstruct after this confirmed rollback.
            if let Some(code) = state.writer_retry() {
                // Count the failed physical attempt even without rollback-hook
                // evidence. Reconciliation settles durability, never recounts
                // the SQL failure. Unknown work takes its delay only on rebuild.
                let delay = episode.failed(code, now())?;
                if episode.snapshot().0 == WriteOutcome::RolledBack {
                    let waiting = Instant::now();
                    let paused = episode.pause(delay, now, wait);
                    accounting.waiting += waiting.elapsed();
                    paused?;
                }
            }
            return Err(error);
        }
    };
    let must_abort = state.transaction_must_abort().or_else(|| {
        gate.rolled_back
            .load(Ordering::SeqCst)
            .then_some(SqliteError::TransactionAborted)
    });
    if let Some(error) = must_abort {
        let error = finish_abandoned(connection, gate, state, episode, transaction, error, now);
        if let Some(code) = state.writer_retry() {
            let delay = episode.failed(code, now())?;
            if episode.snapshot().0 == WriteOutcome::RolledBack {
                let waiting = Instant::now();
                let paused = episode.pause(delay, now, wait);
                accounting.waiting += waiting.elapsed();
                paused?;
            }
        }
        return Err(error);
    }
    transaction.set_drop_behavior(DropBehavior::Ignore);
    loop {
        if let Err(error) = connection.admit_commit_growth() {
            return Err(finish_abandoned(
                connection,
                gate,
                state,
                episode,
                transaction,
                error,
                now,
            ));
        }
        episode.mark_commit_attempted();
        gate.committing.store(true, Ordering::SeqCst);
        // Do not consume Transaction: a documented BUSY keeps exactly this
        // transaction active (sqlite.org/lang_transaction.html section 2.3).
        let committed = gate.commit(&transaction, &mut accounting.commit);
        gate.committing.store(false, Ordering::SeqCst);
        match committed {
            Ok(()) => {
                if let Some(spent) = accounting.commit {
                    gate.figures.committed(spent);
                }
                episode.outcome(WriteOutcome::Committed, None);
                state.writer_committed();
                episode.finish();
                return Ok(value);
            }
            Err(error) => {
                let code = RetryCode::sql(&error);
                let error = observed(state, error.into());
                let safe = !episode.no_commit_retry
                    && code == Some(RetryCode::Busy)
                    && !transaction.is_autocommit()
                    && !gate.rolled_back.load(Ordering::SeqCst);
                if safe {
                    let delay = episode.failed(RetryCode::Busy, now());
                    let waiting = Instant::now();
                    let paused = delay
                        .and_then(|delay| episode.pause(delay, now, wait))
                        .and_then(|()| gate.draining());
                    accounting.waiting += waiting.elapsed();
                    if let Err(error) = paused {
                        return Err(finish_abandoned(
                            connection,
                            gate,
                            state,
                            episode,
                            transaction,
                            error,
                            now,
                        ));
                    }
                } else {
                    // A sync can fail with the whole transaction already in the
                    // log, where a recovery after a restart finds it. SQLite's
                    // rollback is then no proof of a noncommit. Read the level
                    // before the rollback: after a failed one, no statement runs.
                    let unproven = code == Some(RetryCode::Io) && commit_syncs(&transaction);
                    let error =
                        finish_abandoned(connection, gate, state, episode, transaction, error, now);
                    if unproven {
                        episode.outcome(WriteOutcome::Unknown, code);
                    }
                    if let Some(code) = code {
                        // Count once after cleanup, even when the outcome needs
                        // reconciliation; never resubmit an unknown commit.
                        episode.failed(code, now())?;
                    }
                    return Err(error);
                }
            }
        }
    }
}

fn run_transaction<T>(
    connection: &mut ConnectionHandle<'_>,
    gate: &Gate,
    state: &FailureState,
    episode: &Episode,
    work: impl FnOnce(&Transaction<'_>) -> Result<T>,
) -> Result<T> {
    let execute = |connection: &mut ConnectionHandle<'_>| {
        execute_episode(
            connection,
            gate,
            state,
            episode,
            &|| gate.now(),
            &|duration| gate.wait(duration),
            work,
        )
    };
    if episode.sync_commit {
        execute_synced(connection, state, execute)
    } else {
        execute(connection)
    }
}

fn run_blob_settlement<T>(
    connection: &mut ConnectionHandle<'_>,
    gate: &Gate,
    state: &FailureState,
    episode: &Episode,
    uncertain: &AtomicBool,
    work: impl FnOnce(&Transaction<'_>) -> Result<T>,
) -> Result<T> {
    let result = run_transaction(connection, gate, state, episode, work);
    if episode.snapshot().0 == WriteOutcome::Unknown {
        uncertain.store(true, Ordering::Relaxed);
    }
    result
}

/// Whether a COMMIT on this connection syncs the log: its level, whoever set it,
/// is `FULL` or stricter. A level that cannot be read counts as one that does.
fn commit_syncs(connection: &rusqlite::Connection) -> bool {
    !connection
        .pragma_query_value(None, "synchronous", |row| row.get::<_, i64>(0))
        .is_ok_and(|level| level < FULL_SYNCHRONOUS)
}

/// Run one request with `synchronous=FULL`, so that its COMMIT syncs the log
/// (sqlite.org/pragma.html#pragma_synchronous) whatever readers are open. The
/// level cannot change inside a transaction: it is raised before BEGIN, and the
/// level found there is set again and read back after the request. A writer that
/// cannot show that is failed.
fn execute_synced<T>(
    connection: &mut ConnectionHandle<'_>,
    state: &FailureState,
    execute: impl FnOnce(&mut ConnectionHandle<'_>) -> Result<T>,
) -> Result<T> {
    // A failed writer runs no further statement; `execute` answers the refusal.
    if state.ensure_available().is_err() {
        return execute(connection);
    }
    let configured: i64 = connection
        .pragma_query_value(None, "synchronous", |row| row.get(0))
        .map_err(|error| observed(state, error.into()))?;
    let result = super::connection::set_and_check(connection, "synchronous", FULL_SYNCHRONOUS)
        .map_err(|error| observed(state, error))
        .and_then(|()| execute(connection));
    // A connection left inside a transaction takes no further statement (R128):
    // the worker ends and closes it.
    if connection.is_autocommit()
        && let Err(error) = super::connection::set_and_check(connection, "synchronous", configured)
    {
        observed(state, error);
        state.latch(FailureSource::Writer, FatalCause::SynchronousNotRestored);
        state.ensure_available()?;
    }
    result
}

fn finish_abandoned(
    connection: &ConnectionHandle<'_>,
    gate: &Gate,
    state: &FailureState,
    episode: &Episode,
    transaction: Transaction<'_>,
    error: SqliteError,
    now: &dyn Fn() -> Instant,
) -> SqliteError {
    let active = !transaction.is_autocommit();
    let abandoned = abandon(state, transaction, error);
    let known = gate.rolled_back.load(Ordering::SeqCst) || (active && !abandoned.rollback_failed);
    episode.outcome(
        if known {
            WriteOutcome::RolledBack
        } else {
            WriteOutcome::Unknown
        },
        state.writer_retry(),
    );
    // Register on the writer thread before its receipt can expose uncertainty.
    // This grants no retry code or rebuild right, even for a codeless COMMIT.
    if !known {
        episode.register(now());
    }
    abandoned.settle(connection, state)
}

fn observed(state: &FailureState, error: SqliteError) -> SqliteError {
    state.observe(FailureSource::Writer, &error);
    error
}

/// The end of an abandoned request: its error, and whether its explicit rollback failed.
struct Abandoned {
    error: SqliteError,
    rollback_failed: bool,
}

impl Abandoned {
    /// The request's `error` and the result of the rollback made for it. A failed
    /// rollback keeps both causes in one `OperationRollback`.
    fn after_rollback(
        state: &FailureState,
        error: SqliteError,
        rollback: rusqlite::Result<()>,
    ) -> Self {
        match rollback {
            Ok(()) => Self {
                error,
                rollback_failed: false,
            },
            Err(rollback) => Self {
                error: observed(
                    state,
                    SqliteError::OperationRollback {
                        operation: Box::new(error),
                        rollback,
                    },
                ),
                rollback_failed: true,
            },
        }
    }

    /// A failed rollback that leaves the connection inside a transaction fails
    /// the writer in the shared state before the request is answered (R128). A
    /// rollback error that leaves the connection outside a transaction does not
    /// latch. `Transaction` borrows the connection, so this check follows its
    /// consumption in `abandon`.
    fn settle(self, connection: &ConnectionHandle<'_>, state: &FailureState) -> SqliteError {
        if self.rollback_failed && !connection.is_autocommit() {
            state.latch(
                FailureSource::Writer,
                FatalCause::RollbackLeftTransactionOpen,
            );
        }
        self.error
    }
}

/// Roll back, classifying the rollback's own result independently of `error`.
fn abandon(
    state: &FailureState,
    mut transaction: Transaction<'_>,
    error: SqliteError,
) -> Abandoned {
    // SQLite can end the transaction itself (RAISE(ROLLBACK), a failed statement
    // under some conflict clauses): there is then nothing left to roll back.
    if transaction.is_autocommit() {
        return Abandoned {
            error,
            rollback_failed: false,
        };
    }
    // `Drop` would retry a failed rollback once and ignore its result: R128 allows
    // no further statement on a connection whose rollback failed, so it must not.
    transaction.set_drop_behavior(DropBehavior::Ignore);
    Abandoned::after_rollback(state, error, transaction.rollback())
}

/// Proof that the writer has ended its last transaction and closed its
/// connection: nothing admitted to it can commit any more.
pub(in crate::sqlite) struct WriterEnded(());

/// Raised when the worker is dropped. It is `Writer`'s last field, so that the
/// connection is closed before anyone is told.
struct EndSignal(Arc<Shared>);

impl Drop for EndSignal {
    fn drop(&mut self) {
        self.0.ended.send_replace(true);
    }
}

type Job = Box<dyn FnOnce(&mut ConnectionHandle<'_>, &Gate) + Send>;
type Settlement = Box<dyn FnOnce(WriteOutcome) + Send>;

#[derive(Clone, Copy)]
enum AdmissionKind {
    Ordinary,
    Custody,
    Retained,
}

/// Only the writer or the deadline waiter can take the queued job. The queue
/// owns it so closing the writer drops the job and disconnects the receipt.
pub(in crate::sqlite) struct Withdrawal(Weak<Mutex<Option<Job>>>);

impl Withdrawal {
    pub(in crate::sqlite) fn withdraw(&self) -> bool {
        self.0.upgrade().and_then(|job| take_job(&job)).is_some()
    }
}

fn take_job(job: &Mutex<Option<Job>>) -> Option<Job> {
    job.lock().unwrap_or_else(PoisonError::into_inner).take()
}
#[cfg(feature = "test-support")]
type BlobTurnObserver = mpsc::SyncSender<(&'static str, Duration)>;

#[cfg(feature = "test-support")]
struct ObservedBlobTurn(BlobTurnObserver, &'static str, Instant);

#[cfg(feature = "test-support")]
impl Drop for ObservedBlobTurn {
    fn drop(&mut self) {
        let _ = self.0.try_send((self.1, self.2.elapsed()));
    }
}

type AdoptionHold = Mutex<Option<super::blob_delete::ObjectHold>>;
type BlobNote = Arc<Mutex<std::sync::Weak<super::blob_delete::names::Note>>>;

/// `PRAGMA synchronous` reads `FULL` as this.
const FULL_SYNCHRONOUS: i64 = 2;

struct State {
    #[cfg(test)]
    park_generation: u64,
    accepting: bool,
    queue: Schedule<Job>,
    // A retained logical operation still owns the executor's in-progress slot
    // between producer reconstructions. Its continuation cannot be trapped
    // behind a full queue of claims that this retry must suppress.
    continuation: Option<Job>,
    // One fresh custody unit can own the next vacancy. It cannot use the
    // retained attempt's continuation or increase the scheduled queue size.
    custody: Option<(Instant, Job)>,
}

struct Shared {
    state: Mutex<State>,
    available: Condvar,
    /// Turns true once the worker and its connection are gone.
    ended: watch::Sender<bool>,
    /// The gate's drain deadline, set from a handle.
    drain: Arc<OnceLock<Instant>>,
    /// The gate's figures, read from a handle.
    figures: Arc<figures::Collector>,
}

/// Owns the sole writing connection of this executor. Run it on a dedicated,
/// scoped thread: its borrow keeps the data directory lock alive through exit.
/// Close admission or drop every client handle before joining that thread. Construct one
/// executor per adapter after migrations, never one per request.
pub struct Writer<'a> {
    connection: ConnectionHandle<'a>,
    gate: Arc<Gate>,
    shared: Arc<Shared>,
    state: FailureState,
    _queue_reservation: crate::import::memory::Reservation,
    #[cfg(test)]
    admission: std::sync::Weak<Admission>,
    // Dropped after the SQLite connection and before signalling writer exit.
    _unknown_adoption_hold: Arc<AdoptionHold>,
    _end: EndSignal,
}

#[derive(Clone)]
pub struct WriterHandle {
    admission: Arc<Admission>,
    state: FailureState,
}

// Only client handles own Admission. The worker owns Shared separately, so
// dropping the final client closes admission even on an early return/unwind.
struct Admission {
    shared: Arc<Shared>,
    /// The exclusion and initial object-tree identity of the locked data directory.
    objects: Arc<super::blob_delete::ObjectLock>,
    /// An unknown FULL commit disables blob retirement and unlink until reopen.
    blob_settlement_unknown: Arc<AtomicBool>,
    blob_note: BlobNote,
    #[cfg(feature = "test-support")]
    blob_turn_observer: Mutex<Option<BlobTurnObserver>>,
    unknown_adoption_hold: std::sync::Weak<AdoptionHold>,
}

impl Admission {
    fn close(&self) {
        // Runs from Drop, possibly during an unwind: a poisoned lock must not
        // become a second panic. No callback ever runs under this lock.
        let custody = {
            let mut state = self
                .shared
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            state.accepting = false;
            state.custody.take()
        };
        drop(custody);
        self.shared.available.notify_all();
    }
}

impl Drop for Admission {
    fn drop(&mut self) {
        self.close();
    }
}

/// Dropping a receipt does not cancel an accepted mutation. Request deadlines
/// are checked by the worker before BEGIN and again once BEGIN IMMEDIATE holds
/// the write reservation, so an expired request cannot later commit, even one
/// that waited on another connection's write lock. A deadline does not
/// interrupt a body or commit that has already started.
pub struct WriteReceipt<T> {
    response: mpsc::Receiver<Result<T>>,
    state: FailureState,
    withdrawal: Option<Withdrawal>,
}

impl<T> WriteReceipt<T> {
    pub(in crate::sqlite) fn take_withdrawal(&mut self) -> Option<Withdrawal> {
        self.withdrawal.take()
    }

    pub fn wait(self) -> Result<T> {
        self.response.recv().unwrap_or_else(|_| Err(self.dropped()))
    }

    /// The answer of a request whose job was dropped unanswered, because the worker
    /// is gone. A worker that failed latched the state first, so the latched failure
    /// wins over the ordinary-shutdown answer.
    fn dropped(&self) -> SqliteError {
        self.state
            .ensure_available()
            .err()
            .unwrap_or(SqliteError::WriterClosed)
    }
}

impl<'a> Writer<'a> {
    /// A writer with a failure state of its own. Share one state with the read
    /// pool and the checkpoint job through `open_with_state`.
    pub fn open(
        data: &'a DataDir,
        sync: Synchronous,
        capacity: usize,
    ) -> Result<(Self, WriterHandle)> {
        Self::open_with_state(data, sync, capacity, FailureState::new())
    }

    pub fn open_with_state(
        data: &'a DataDir,
        sync: Synchronous,
        capacity: usize,
        state: FailureState,
    ) -> Result<(Self, WriterHandle)> {
        let memory = super::SqliteMemory::compatibility()?;
        Self::open_with_state_and_memory(data, sync, capacity, state, &memory)
    }
    pub fn open_with_state_and_memory(
        data: &'a DataDir,
        sync: Synchronous,
        capacity: usize,
        state: FailureState,
        memory: &super::SqliteMemory,
    ) -> Result<(Self, WriterHandle)> {
        Self::open_bound(data, sync, capacity, state, memory, None)
    }

    pub(super) fn open_bound(
        data: &'a DataDir,
        sync: Synchronous,
        capacity: usize,
        state: FailureState,
        memory: &super::SqliteMemory,
        disk: Option<&crate::blob::DiskBlobStore>,
    ) -> Result<(Self, WriterHandle)> {
        if capacity == 0 {
            return Err(SqliteError::InvalidCapacity);
        }
        let bytes = capacity
            .checked_mul(std::mem::size_of::<Entry<Job>>())
            .and_then(|n| n.checked_add(std::mem::size_of::<Shared>()))
            .ok_or_else(|| {
                memory
                    .budget()
                    .overflow(crate::import::memory::Mechanism::Orch)
            })?;
        let queue_reservation = memory
            .budget()
            .reserve(crate::import::memory::Mechanism::Orch, bytes as u64)?;
        let mut connection =
            super::open_connection_with_memory(data, ConnectionRole::Writer, sync, memory)?;
        let objects = Arc::new(super::blob_delete::ObjectLock::of(data, disk)?);
        let gate = Gate::install(&mut connection)?;
        let blob_note: BlobNote = Arc::default();
        let note = Arc::clone(&blob_note);
        connection.for_migration().update_hook(Some(
            move |_: rusqlite::hooks::Action, database: &str, table: &str, id| {
                if database == "main"
                    && table == "blobs"
                    && let Some(active) = note
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .upgrade()
                {
                    active.observe(id);
                }
            },
        ))?;
        let unknown_adoption_hold = Arc::new(AdoptionHold::default());
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                #[cfg(test)]
                park_generation: 0,
                accepting: true,
                queue: Schedule::new(capacity),
                continuation: None,
                custody: None,
            }),
            available: Condvar::new(),
            ended: watch::Sender::new(false),
            drain: Arc::clone(&gate.drain),
            figures: Arc::clone(&gate.figures),
        });
        let end = EndSignal(Arc::clone(&shared));
        let handle = WriterHandle {
            admission: Arc::new(Admission {
                shared: Arc::clone(&shared),
                objects,
                blob_settlement_unknown: Arc::default(),
                blob_note,
                #[cfg(feature = "test-support")]
                blob_turn_observer: Mutex::new(None),
                unknown_adoption_hold: Arc::downgrade(&unknown_adoption_hold),
            }),
            state: state.clone(),
        };
        Ok((
            Self {
                connection,
                gate,
                shared,
                state,
                _queue_reservation: queue_reservation,
                #[cfg(test)]
                admission: Arc::downgrade(&handle.admission),
                _unknown_adoption_hold: unknown_adoption_hold,
                _end: end,
            },
            handle,
        ))
    }

    /// Keep the log's counts from this writer's commits (R126). The callback takes the
    /// place of SQLite's automatic checkpoint, which `configure` turned off when the
    /// connection was opened, and runs no checkpoint itself. Setting
    /// `wal_autocheckpoint` again on this connection would remove it.
    pub(in crate::sqlite) fn track_wal(&mut self, wal: &Arc<wal::WalLog>) -> Result<()> {
        let connection = self.connection.for_migration();
        let page_size: i64 = connection.pragma_query_value(None, "page_size", |r| r.get(0))?;
        wal.attach(
            page_size.max(0) as u64,
            Arc::clone(&self.gate.committing),
            Arc::clone(&self.gate.transactions),
        );
        let wal = Arc::clone(wal);
        // It always succeeds: an error here would be reported for a durable commit.
        connection.wal_hook(Some(move |_: &mut Wal, frames: c_int| {
            wal.committed(frames.max(0) as u64);
            Ok(())
        }))?;
        Ok(())
    }

    /// Drain accepted work, then return once admission is closed, either by
    /// `WriterHandle::close` or by dropping the final client handle. A panic of a callback
    /// submitted with `submit`, or the unwind of a leaf's failed savepoint cleanup under
    /// either entry, rolls back its transaction and drops this worker, closing every queued
    /// receipt (`contain` contains the former and observes the latter).
    /// So does a request that leaves the connection inside a transaction (a failed
    /// rollback, latched as `FatalCause::RollbackLeftTransactionOpen` before the
    /// answer): the worker refuses what is queued with `StorageUnavailable`, then
    /// panics, and the connection is dropped, never served again. SQL/body errors go
    /// to that receipt; this foundation does not replay work.
    pub fn run(mut self) {
        #[cfg(test)]
        TEST_WRITER.with(|writer| {
            *writer.borrow_mut() = Some((self.admission.clone(), self.state.clone()))
        });
        loop {
            let job = {
                let mut state = self
                    .shared
                    .state
                    .lock()
                    .expect("writer queue lock poisoned");
                loop {
                    self.state.check_retry_timeout(self.gate.now());
                    if let Some(job) = state.continuation.take() {
                        break Some(job);
                    }
                    if (!self.state.claims_suppressed() || self.state.failure().is_some())
                        && let Some(job) = state.queue.pop()
                    {
                        // Promote under the same lock as dequeue. A racing ordinary
                        // submitter cannot take this vacancy ahead of its owner.
                        if let Some((arrival, custody)) = state.custody.take() {
                            state
                                .queue
                                .push(Lane::Entities, arrival, custody)
                                .expect("dequeue freed a slot for custody");
                        }
                        break Some(job);
                    }
                    if !state.accepting {
                        // No running SQL remains: a retained producer can no
                        // longer submit. Close queued receipts on worker drop.
                        break None;
                    }
                    #[cfg(test)]
                    {
                        state.park_generation += 1;
                        self.shared.available.notify_all();
                    }
                    state = self
                        .shared
                        .available
                        .wait_timeout(state, Duration::from_millis(50))
                        .expect("writer queue lock poisoned")
                        .0;
                }
            };
            match job {
                Some(job) => {
                    job(&mut self.connection, &self.gate);
                    if !self.connection.is_autocommit() {
                        self.fail();
                    }
                }
                None => break,
            }
        }
    }

    #[cfg(test)]
    pub(in crate::sqlite) fn set_clock_and_wait(
        &mut self,
        now: impl Fn() -> Instant + Send + Sync + 'static,
        wait: impl Fn(Duration) + Send + Sync + 'static,
    ) {
        *self
            .gate
            .clock
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = WorkerClock {
            now: Arc::new(now),
            wait: Arc::new(wait),
        };
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(in crate::sqlite) fn synthetic_control(&self) -> super::test_support::CommitControl {
        super::test_support::CommitControl::new(
            self.gate.synthetic_commit.clone(),
            self.gate.synthetic_expiry.clone(),
            self.gate.synthetic_sync_failure.clone(),
        )
    }

    #[cfg(test)]
    pub(in crate::sqlite) fn set_commit_probe(&mut self, probe: CommitProbe) {
        *self
            .gate
            .commit_probe
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(probe);
    }

    /// The writer's own connection, for a test that injects a failure into it.
    #[cfg(test)]
    pub(in crate::sqlite) fn connection_for_test(&mut self) -> &mut rusqlite::Connection {
        self.connection.for_migration()
    }

    /// The request has its answer, and a rollback that failed left this connection
    /// inside the transaction: every later request would fail to begin and nothing
    /// could commit. When that failure latched the state, what is queued is
    /// refused first, as a latched writer refuses everything: the gate in `execute`
    /// answers `storage_unavailable` before any statement runs. Then the worker
    /// fails, and dropping it closes the connection and releases the write lock.
    fn fail(&mut self) -> ! {
        if self.state.failure().is_some() {
            loop {
                let job = self
                    .shared
                    .state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .queue
                    .pop();
                match job {
                    Some(job) => job(&mut self.connection, &self.gate),
                    None => break,
                }
            }
        }
        panic!("SQLite writer connection is still inside a transaction after a request");
    }
}

impl Drop for Writer<'_> {
    fn drop(&mut self) {
        // rusqlite 0.41.1 frees a hook's closure when the connection is closed,
        // before SQLite rolls back a transaction that is still open, and that
        // rollback then calls the freed closure (a segfault, reproduced with
        // an in-memory database). A writer dropped inside a transaction is the
        // failed-rollback case, so the hooks go first.
        let connection = self.connection.for_migration();
        let _ = connection.update_hook(None::<fn(rusqlite::hooks::Action, &str, &str, i64)>);
        let _ = connection.rollback_hook(None::<fn()>);
        let _ = connection.commit_hook(None::<fn() -> bool>);
        let _ = connection.wal_hook(None::<fn(&mut Wal, c_int) -> rusqlite::Result<()>>);
        let abandoned = {
            // Drop runs during the unwind of a panicking callback; see Admission::close.
            let mut state = self
                .shared
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            state.accepting = false;
            (
                std::mem::take(&mut state.queue.entries),
                state.continuation.take(),
                state.custody.take(),
            )
        };
        // A captured value's destructor must never run while holding admission.
        drop(abandoned);
        self.shared.available.notify_all();
    }
}

#[cfg(test)]
thread_local! {
    static TEST_WRITER: RefCell<Option<(std::sync::Weak<Admission>, FailureState)>> =
        const { RefCell::new(None) };
}

impl WriterHandle {
    /// The lock that every unlink of this writer's data directory goes through.
    pub(in crate::sqlite) fn object_lock(&self) -> Arc<super::blob_delete::ObjectLock> {
        self.admission.objects.clone()
    }

    /// Obtain the existing writer from inside a synthetic storage callback.
    #[cfg(test)]
    pub(in crate::sqlite) fn current_for_custody_test() -> Option<Self> {
        TEST_WRITER.with(|writer| {
            let writer = writer.borrow();
            let (admission, state) = writer.as_ref()?;
            Some(Self {
                admission: admission.upgrade()?,
                state: state.clone(),
            })
        })
    }

    #[cfg(test)]
    pub(in crate::sqlite) fn wait_for_custody_for_test(&self, timeout: Duration) -> bool {
        let shared = &self.admission.shared;
        let state = shared.state.lock().unwrap();
        let (state, _) = shared
            .available
            .wait_timeout_while(state, timeout, |state| {
                state.accepting && state.custody.is_none()
            })
            .unwrap();
        state.custody.is_some()
    }

    /// Observe admission while the test holds the worker inside another job.
    #[cfg(all(test, target_os = "linux"))]
    pub(in crate::sqlite) fn wait_for_queued_lane_for_test(
        &self,
        lane: Lane,
        timeout: Duration,
    ) -> bool {
        let shared = &self.admission.shared;
        let queued = |state: &State| state.queue.entries.iter().any(|entry| entry.lane == lane);
        let state = shared.state.lock().expect("lock test writer queue");
        let (state, _) = shared
            .available
            .wait_timeout_while(state, timeout, |state| state.accepting && !queued(state))
            .expect("observe test writer admission");
        queued(&state)
    }

    /// The state this writer shares. A callback captures a clone to report what it catches.
    pub fn failure_state(&self) -> FailureState {
        self.state.clone()
    }

    /// The COMMIT time of the latest transaction known to have committed
    /// (R126), or `None` before the first since this writer opened.
    pub(in crate::sqlite) fn committed_time(&self) -> Option<Duration> {
        self.admission.shared.figures.figures().committed
    }

    #[cfg(test)]
    pub(in crate::sqlite) fn figures(&self) -> figures::Figures {
        self.admission.shared.figures.figures()
    }

    /// Queue one trusted, atomic transaction. The adapter must validate caller
    /// and project before producing this closure. Capacity bounds transactions,
    /// not their captured bytes; bulk row/time bounds and event coalescing are
    /// the producer's responsibility. A second waiting event transaction is
    /// refused so producers retain its batch rather than grow a per-run queue.
    pub fn submit<T, F>(
        &self,
        lane: Lane,
        deadline: Option<Instant>,
        work: F,
    ) -> Result<WriteReceipt<T>>
    where
        T: Send + 'static,
        F: FnOnce(&Transaction<'_>) -> Result<T> + Send + 'static,
    {
        self.submit_after(lane, deadline, work, || {})
    }

    /// `submit`, running `after_first_check` between the unlocked latch check and
    /// the admission lock: a seam so tests can place a failure and a closed door
    /// in that window without timing luck.
    fn submit_after<T, F>(
        &self,
        lane: Lane,
        deadline: Option<Instant>,
        work: F,
        after_first_check: impl FnOnce(),
    ) -> Result<WriteReceipt<T>>
    where
        T: Send + 'static,
        F: FnOnce(&Transaction<'_>) -> Result<T> + Send + 'static,
    {
        self.submit_episode(
            lane,
            Episode::new(self.state.clone(), deadline),
            work,
            after_first_check,
        )
    }

    pub(in crate::sqlite) fn submit_episode<T, F>(
        &self,
        lane: Lane,
        episode: Episode,
        work: F,
        after_first_check: impl FnOnce(),
    ) -> Result<WriteReceipt<T>>
    where
        T: Send + 'static,
        F: FnOnce(&Transaction<'_>) -> Result<T> + Send + 'static,
    {
        self.enqueue_transaction(
            lane,
            episode,
            work,
            after_first_check,
            AdmissionKind::Ordinary,
            None,
        )
    }

    /// A deadline-bound retained write can be withdrawn until the writer takes
    /// its job. Any attachment custody follows the job through settlement.
    pub(in crate::sqlite) fn submit_retained_episode<T, F>(
        &self,
        lane: Lane,
        episode: Episode,
        work: F,
        withdraw_while_queued: bool,
        settle: Option<Settlement>,
    ) -> Result<WriteReceipt<T>>
    where
        T: Send + 'static,
        F: FnOnce(&Transaction<'_>) -> Result<T> + Send + 'static,
    {
        let kind = if withdraw_while_queued && lane != Lane::Claims && episode.deadline.is_some() {
            AdmissionKind::Retained
        } else {
            AdmissionKind::Ordinary
        };
        self.enqueue_transaction(lane, episode, work, || {}, kind, settle)
    }

    /// Submit one claim-owned coverage unit on the cancel lane. The receipt
    /// stays owned through promotion and the transaction's final answer.
    pub(in crate::sqlite) fn submit_custody<T, F>(
        &self,
        work: F,
    ) -> Result<(WriteReceipt<T>, Episode)>
    where
        T: Send + 'static,
        F: FnOnce(&Transaction<'_>) -> Result<T> + Send + 'static,
    {
        let episode = Episode::new(self.state.clone(), None);
        let receipt = self.enqueue_transaction(
            Lane::Entities,
            episode.clone(),
            work,
            || {},
            AdmissionKind::Custody,
            None,
        )?;
        Ok((receipt, episode))
    }

    #[cfg(feature = "test-support")]
    pub(in crate::sqlite) fn observe_blob_turns_for_test(
        &self,
    ) -> mpsc::Receiver<(&'static str, Duration)> {
        // One sample per turn for a generated 100,000-intent replay.
        let (send, receive) = mpsc::sync_channel(131_072);
        *self
            .admission
            .blob_turn_observer
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(send);
        receive
    }

    #[cfg(feature = "test-support")]
    fn blob_turn_observer(&self) -> Option<BlobTurnObserver> {
        self.admission
            .blob_turn_observer
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Fix the naming ends on the single writer, before its first reader.
    pub(in crate::sqlite) fn begin_blob_names(
        &self,
        note: Option<Arc<super::blob_delete::names::Note>>,
    ) -> Result<WriteReceipt<Option<super::blob_delete::names::Ends>>> {
        let active = Arc::clone(&self.admission.blob_note);
        let episode = Episode::new(
            self.state.clone(),
            Some(Instant::now() + Duration::from_secs(5)),
        );
        #[cfg(feature = "test-support")]
        let observer = self.blob_turn_observer();
        self.enqueue_episode(
            Lane::Maintenance,
            episode,
            move |connection, gate, state, episode| {
                #[cfg(feature = "test-support")]
                let _timing = observer.map(|send| ObservedBlobTurn(send, "start", Instant::now()));
                state.ensure_available()?;
                gate.draining()?;
                episode.check(gate.now())?;
                let ends = super::blob_delete::names::Ends::sample(connection)
                    .map_err(|error| observed(state, error))?;
                if ends.is_some()
                    && let Some(note) = note
                {
                    *active.lock().unwrap_or_else(PoisonError::into_inner) = Arc::downgrade(&note);
                }
                Ok(ends)
            },
            || {},
            AdmissionKind::Ordinary,
            None,
        )
    }

    pub(in crate::sqlite) fn blob_settlement_unknown(&self) -> bool {
        self.admission
            .blob_settlement_unknown
            .load(Ordering::Relaxed)
    }

    /// Keep the adoption's custody through settlement, including after a caller
    /// abandons its receipt. An unknown answer blocks further blob actions until reopen.
    pub(in crate::sqlite) fn submit_blob_adoption<T: Send + 'static>(
        &self,
        deadline: Instant,
        hold: super::blob_delete::ObjectHold,
        deferred: T,
        work: impl FnOnce(&Transaction<'_>) -> Result<T> + Send + 'static,
    ) -> Result<WriteReceipt<T>> {
        let episode = Episode::new(self.state.clone(), Some(deadline));
        let uncertain = self.admission.blob_settlement_unknown.clone();
        let custody = self.admission.unknown_adoption_hold.clone();
        self.enqueue_episode(
            Lane::Maintenance,
            episode,
            move |connection, gate, state, episode| {
                if uncertain.load(Ordering::Relaxed) {
                    return Ok(deferred);
                }
                let result =
                    run_blob_settlement(connection, gate, state, episode, &uncertain, work);
                if episode.snapshot().0 == WriteOutcome::Unknown
                    && let Some(custody) = custody.upgrade()
                {
                    *custody.lock().unwrap_or_else(PoisonError::into_inner) = Some(hold);
                }
                result
            },
            || {},
            AdmissionKind::Ordinary,
            None,
        )
    }

    /// Commit a retirement at FULL. Record uncertainty on the writer before
    /// sending the receipt, even when nobody is still waiting for its answer.
    pub(in crate::sqlite) fn submit_blob_retirement<T: Send + 'static>(
        &self,
        deferred: T,
        work: impl FnOnce(&Transaction<'_>) -> Result<T> + Send + 'static,
    ) -> Result<WriteReceipt<T>> {
        let mut episode = Episode::new(
            self.state.clone(),
            Some(Instant::now() + Duration::from_secs(5)),
        );
        episode.sync_commit = true;
        let uncertain = self.admission.blob_settlement_unknown.clone();
        #[cfg(feature = "test-support")]
        let observer = self.blob_turn_observer();
        self.enqueue_episode(
            Lane::Maintenance,
            episode,
            move |connection, gate, state, episode| {
                #[cfg(feature = "test-support")]
                let _timing =
                    observer.map(|send| ObservedBlobTurn(send, "retirement", Instant::now()));
                if uncertain.load(Ordering::Relaxed) {
                    return Ok(deferred);
                }
                run_blob_settlement(connection, gate, state, episode, &uncertain, work)
            },
            || {},
            AdmissionKind::Ordinary,
            None,
        )
    }

    /// Confirm FULL settlement, then take a fresh IMMEDIATE reservation for
    /// the live recheck and unlink. No other job of this writer can intervene.
    pub(in crate::sqlite) fn submit_blob_replay<T: Send + 'static, S>(
        &self,
        deferred: T,
        settle: impl FnOnce(&Transaction<'_>) -> Result<S> + Send + 'static,
        work: impl FnOnce(&Transaction<'_>, S) -> Result<T> + Send + 'static,
    ) -> Result<WriteReceipt<T>> {
        let mut episode = Episode::new(self.state.clone(), None);
        episode.sync_commit = true;
        let uncertain = self.admission.blob_settlement_unknown.clone();
        #[cfg(feature = "test-support")]
        let observer = self.blob_turn_observer();
        self.enqueue_episode(
            Lane::Maintenance,
            episode,
            move |connection, gate, state, episode| {
                #[cfg(feature = "test-support")]
                let _timing = observer.map(|send| ObservedBlobTurn(send, "replay", Instant::now()));
                if uncertain.load(Ordering::Relaxed) {
                    return Ok(deferred);
                }
                let settled =
                    run_blob_settlement(connection, gate, state, episode, &uncertain, settle)?;
                let replay = Episode::new(state.clone(), None);
                run_transaction(connection, gate, state, &replay, |tx| work(tx, settled))
            },
            || {},
            AdmissionKind::Ordinary,
            None,
        )
    }

    fn enqueue_transaction<T, F>(
        &self,
        lane: Lane,
        episode: Episode,
        work: F,
        after_first_check: impl FnOnce(),
        kind: AdmissionKind,
        settle: Option<Settlement>,
    ) -> Result<WriteReceipt<T>>
    where
        T: Send + 'static,
        F: FnOnce(&Transaction<'_>) -> Result<T> + Send + 'static,
    {
        self.enqueue_episode(
            lane,
            episode,
            move |connection, gate, state, episode| {
                run_transaction(connection, gate, state, episode, work)
            },
            after_first_check,
            kind,
            settle,
        )
    }

    fn enqueue_episode<T, F>(
        &self,
        lane: Lane,
        episode: Episode,
        work: F,
        after_first_check: impl FnOnce(),
        kind: AdmissionKind,
        settle: Option<Settlement>,
    ) -> Result<WriteReceipt<T>>
    where
        T: Send + 'static,
        F: FnOnce(&mut ConnectionHandle<'_>, &Gate, &FailureState, &Episode) -> Result<T>
            + Send
            + 'static,
    {
        // Refuse at the door once latched: nothing is queued behind a failed writer.
        self.state.ensure_available()?;
        after_first_check();
        episode.prepare();
        let (response, receiver) = mpsc::sync_channel(1);
        let state = self.state.clone();
        let continuation = episode.retrying();
        let job: Job = Box::new(move |connection, gate| {
            let result = if lane == Lane::Claims
                && state.claims_suppressed()
                && !continuation
                && state.failure().is_none()
            {
                Err(SqliteError::WriterClosed)
            } else {
                work(connection, gate, &state, &episode)
            };
            if let Some(settle) = settle {
                settle(episode.snapshot().0);
            }
            let _ = response.send(result);
        });
        let (job, withdrawal): (Job, _) = if matches!(kind, AdmissionKind::Retained) {
            let slot = Arc::new(Mutex::new(Some(job)));
            let withdrawal = Withdrawal(Arc::downgrade(&slot));
            let job: Job = Box::new(move |connection, gate| {
                if let Some(job) = take_job(&slot) {
                    job(connection, gate);
                }
            });
            (job, Some(withdrawal))
        } else {
            (job, None)
        };
        let mut state = self
            .admission
            .shared
            .state
            .lock()
            .expect("writer queue lock poisoned");
        // The worker latches a failure before it closes admission, so a closed
        // door that raced the check above is read again: a latched writer is
        // never reported as an ordinary shutdown. Captures drop outside the lock.
        if let Err(error) = self.state.ensure_available() {
            drop(state);
            drop(job);
            return Err(error);
        }
        if !state.accepting {
            // Drop user captures outside the queue lock, including on refusal.
            drop(state);
            drop(job);
            return Err(SqliteError::WriterClosed);
        }
        let now = Instant::now();
        if continuation && state.continuation.is_none() {
            state.continuation = Some(job);
        } else if !continuation && state.queue.admits(lane) {
            state.queue.push(lane, now, job)?;
        } else if matches!(kind, AdmissionKind::Custody) && !continuation && state.custody.is_none()
        {
            state.custody = Some((now, job));
            #[cfg(test)]
            self.admission.shared.available.notify_all();
        } else {
            // Refusal must not drop a capture under the lock.
            drop(state);
            drop(job);
            return Err(SqliteError::Overloaded);
        }
        self.admission.shared.available.notify_one();
        Ok(WriteReceipt {
            response: receiver,
            state: self.state.clone(),
            withdrawal,
        })
    }

    /// `submit` for a callback whose own panic must not end the writer (spec
    /// Amendment 3, issue 379; `contain`): the panic rolls the request back and is
    /// answered as `CallbackPanicked`, which the caller resumes, and the writer
    /// serves what follows with no cause latched. The unwind of a leaf whose
    /// savepoint cleanup failed is not contained: it is reported to the failure
    /// state (a fatal cause latches) and raised again, and the worker ends as it
    /// does for any panic outside the callback.
    ///
    /// Supply only the caller's callback here, never adapter setup, a setup
    /// clock read or completion checks. Storage instead uses the SQLite-private
    /// `contain` inside its `submit` job around the user `WriteWork` alone.
    #[cfg(test)]
    pub(in crate::sqlite) fn submit_contained<T, F>(
        &self,
        lane: Lane,
        deadline: Option<Instant>,
        work: F,
    ) -> Result<WriteReceipt<T>>
    where
        T: Send + 'static,
        F: FnOnce(&Transaction<'_>) -> Result<T> + Send + 'static,
    {
        let state = self.state.clone();
        self.submit(lane, deadline, move |tx| contain(&state, || work(tx)))
    }

    /// Close admission and drain previously accepted transactions. Idempotent.
    pub fn close(&self) {
        self.admission.close();
    }

    /// Publish the first drain deadline without closing the writer queue.
    pub(in crate::sqlite) fn set_drain_deadline(&self, drain: Instant) {
        let _ = self.admission.shared.drain.set(drain);
    }

    /// The ordered stop of the writer (R139), first: close admission and give what
    /// is queued until `drain`, after which it is given up. Waits for nothing. The
    /// first drain deadline stands, so a repeated stop can only wait again.
    pub(in crate::sqlite) fn begin_end(&self, drain: Instant) {
        self.set_drain_deadline(drain);
        self.close();
    }

    /// Then wait until `bound` for the worker to end, holding no thread. `None`
    /// is a failed proof: the writer may still commit.
    pub(in crate::sqlite) async fn ended_by(&self, bound: Instant) -> Option<WriterEnded> {
        let mut ended = self.admission.shared.ended.subscribe();
        tokio::time::timeout_at(bound.into(), ended.wait_for(|ended| *ended))
            .await
            .ok()?
            .ok()?;
        Some(WriterEnded(()))
    }
}

#[cfg(test)]
mod figures_tests;
#[cfg(test)]
mod tests;
