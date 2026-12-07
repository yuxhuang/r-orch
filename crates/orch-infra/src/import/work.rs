//! Development counters for deterministic importer work/scaling regressions.
//!
//! Work evidence is a count of orch-code row visits, never elapsed time. The
//! counters are process-global and hold no source data, diagnostics or authority.
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Counter {
    /// Committed Task rows read back and compared with a compiled plan prefix.
    StageRowsRevisited,
    /// Projection rows built while compiling a Task into its physical plan.
    PlanRowsEncoded,
    /// Project-wide Task accounting queries.
    AccountingScans,
    /// Whole-retained-state observations: session entry, and any step that had
    /// to revalidate a committed Task prefix because no trusted plan was held.
    ColdTransitions,
    /// State recovery proof/retry rows observed at a cold fixed point.
    StatePrefixRowsRevisited,
    /// State changes serialized when compiling the immutable plan digest.
    StatePlanRowsEncoded,
    /// Whole state document bytes rehashed at a source fixed point.
    StateSourceBytesHashed,
    /// Remaining unindexed state/native lookup row comparisons.
    StateLookupRowsVisited,
    /// Whole retained-state checks, including direct cold API calls.
    StateColdTransitions,
    /// Borrowed indexed key symbols; trie traversal is bounded by a constant
    /// alphabet per byte, independently of the number of source rows.
    StateIndexKeyBytes,
    /// SQL statements issued by storage connections during scaling checks.
    SqlStatements,
    /// Full logical/physical completion snapshots, including the final transaction.
    CompletionChecks,
}

static COUNTERS: [AtomicU64; 12] = [const { AtomicU64::new(0) }; 12];

pub fn reset() {
    for counter in &COUNTERS {
        counter.store(0, Ordering::Relaxed);
    }
}

pub fn get(counter: Counter) -> u64 {
    COUNTERS[counter as usize].load(Ordering::Relaxed)
}

pub(crate) fn add(counter: Counter, count: u64) {
    COUNTERS[counter as usize].fetch_add(count, Ordering::Relaxed);
}

pub(crate) fn trace(connection: &mut rusqlite::Connection) -> rusqlite::Result<()> {
    connection.trace_v2(
        rusqlite::trace::TraceEventCodes::SQLITE_TRACE_STMT,
        Some(|_: rusqlite::trace::TraceEvent<'_>| add(Counter::SqlStatements, 1)),
    )
}
