//! R61 numbering at collector handover. The counter and the numbered events
//! are in memory. Restart only remembers numbers that were committed or recorded.

use orch_core::store::StoreError;
use orch_core::store::events::{EventRead, SequencedEvent};
use orch_domain::RunEvent;

// Largest sequence accepted by the SQLite event and gap stores.
const MAX_SEQUENCE: u64 = i64::MAX as u64;

fn invalid(reason: &str) -> StoreError {
    StoreError::InvalidEvents(reason.into())
}

/// A single collector-owned counter for one run. Keep the same instance for
/// subsequent handovers and keep the returned rows for persistence retries.
#[derive(Debug)]
pub struct RunEventSequence {
    last: u64,
}

impl RunEventSequence {
    /// Supply the already validated highs for this run and lineage. Use zero
    /// for an absent source. A gap contributes its inclusive end (R61/R139).
    pub fn resume(event_high: u64, gap_end: u64, recorded_stop_high: u64) -> Self {
        Self {
            last: event_high.max(gap_end).max(recorded_stop_high),
        }
    }

    /// Resume `run` above its last stored event, the inclusive end of every
    /// recorded gap and `recorded_stop_high`, all rows read from `snapshot`
    /// (R61). Pass the stop record's high as already validated for this run
    /// and lineage, or zero without one. A failed read, or a number outside
    /// the storable range, returns an error and no counter.
    ///
    /// The tail read is one row. The gap read is not paged: it loads every gap
    /// row of the run. Pruned events are not seen here, so do not resume a run
    /// whose events have been pruned.
    pub async fn restart(
        snapshot: &dyn EventRead,
        run: &str,
        recorded_stop_high: u64,
    ) -> Result<Self, StoreError> {
        if recorded_stop_high > MAX_SEQUENCE {
            return Err(invalid("recorded stop high is out of range"));
        }
        let mut event_high = 0;
        for row in snapshot.read_events_tail(run, 1).await? {
            if row.seq == 0 || row.seq > MAX_SEQUENCE {
                return Err(invalid("last event sequence is out of range"));
            }
            event_high = row.seq;
        }
        let mut gap_end = 0;
        for gap in snapshot.read_event_gaps(run).await? {
            if gap.dropped == 0 {
                return Err(invalid("gap is empty"));
            }
            let end = gap
                .after_seq
                .checked_add(gap.dropped)
                .filter(|&end| end <= MAX_SEQUENCE)
                .ok_or_else(|| invalid("gap end is out of range"))?;
            gap_end = gap_end.max(end);
        }
        Ok(Self::resume(event_high, gap_end, recorded_stop_high))
    }

    /// The greatest number resumed above or handed over.
    pub(crate) fn last(&self) -> u64 {
        self.last
    }

    /// Assign once, before persistence. On exhaustion return the original
    /// event so the caller can account for the refused handover.
    pub fn handover(&mut self, event: RunEvent) -> Result<SequencedEvent, RunEvent> {
        if self.last >= MAX_SEQUENCE {
            return Err(event);
        }
        self.last += 1;
        Ok(SequencedEvent {
            seq: self.last,
            event,
        })
    }
}

#[cfg(test)]
mod tests;
