//! R61 numbering at collector handover. The counter and the numbered events
//! are in memory. Restart only remembers numbers that were committed or recorded.

use orch_core::store::events::SequencedEvent;
use orch_domain::RunEvent;

// Largest sequence accepted by the SQLite event and gap stores.
const MAX_SEQUENCE: u64 = i64::MAX as u64;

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
