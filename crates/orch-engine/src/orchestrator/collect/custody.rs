//! The collector half of claim custody (R61, R63, R129): bounded retention,
//! safe diagnostics, the usage that freezes at stream end and what a loss puts
//! into the finish record. Disabled: nothing outside the tests constructs it,
//! and the live collector beside it is unchanged.
//!
//! # Seam with the custody owner
//!
//! The owner holds the run's one counter, the cut, every submission and every
//! settlement. This half holds only what has not been handed to it:
//!
//! - Each handover of the counter goes to [`CustodyCollector::line`], refusals
//!   at the ceiling included.
//! - [`ClaimBuffer::take_batch`] moves rows out, when the owner asks: at
//!   [`buffer::BATCH_ROWS`] rows or when its 250 ms timer fires (R63). The
//!   owner submits them and
//!   keeps the [`buffer::Held`] until the receipt resolves; on `Full` it offers
//!   the same rows again, and on `Closed` they are its gap.
//! - [`ClaimBuffer::take_losses`] moves out intervals that cannot grow. The
//!   owner writes each as the port's gap ([`buffer::Loss::gap`]) and drops it
//!   only on proof. It does so during the run too: at the interval cap no batch
//!   leaves until one is dropped.
//! - At the cut the owner calls [`ClaimBuffer::seal`], then takes losses and
//!   batches until both are empty. After a release that did not commit it
//!   records the numbers above the cut itself and calls
//!   [`ClaimBuffer::reopen`].
//!
//! Both halves speak `SequencedEvent` and `EventGap`, so joining them changes
//! no port. Where the engine's handle to the owner comes from is the boundary
//! that T16 still has to sign; the engine names no SQLite type.

#![allow(
    dead_code,
    reason = "disabled slice; wiring needs the signed collector-to-producer boundary"
)]

mod buffer;
mod diagnostics;
#[cfg(test)]
mod tests;

use orch_core::adapter::{AdapterTestResult, AgentEvent};
use orch_core::store::events::SequencedEvent;
use orch_core::usage::RunUsage;
use orch_domain::RunEvent;

use self::buffer::{ClaimBuffer, Offered, OutOfOrder};
use super::{ObservedUsage, UsageSeed};
use crate::container::finish_spool::port::FinishRecord;

/// One claim's collector: its buffer and the usage of its stream.
struct CustodyCollector {
    buffer: ClaimBuffer,
    observed: ObservedUsage,
    /// The high the run was resumed at; nothing at or below it is this run's.
    resumed: u64,
    ended: bool,
}

impl CustodyCollector {
    fn new(buffer: ClaimBuffer, seed: UsageSeed) -> Self {
        Self {
            resumed: buffer.last(),
            buffer,
            observed: ObservedUsage {
                adapter: seed.adapter,
                usage: RunUsage::new(seed.requested_model.as_deref(), None),
                feed: seed.feed,
            },
            ended: false,
        }
    }

    fn buffer_mut(&mut self) -> &mut ClaimBuffer {
        &mut self.buffer
    }

    /// One adapter event and the counter's handover of its run event. Usage is
    /// read from the whole event first, so neither a dropped row nor the cut
    /// loses it.
    fn line(
        &mut self,
        event: &AgentEvent,
        numbered: Result<SequencedEvent, RunEvent>,
    ) -> Result<Offered, OutOfOrder> {
        if !self.ended {
            let observed = &mut self.observed;
            observed.feed.drain_into(&mut observed.usage);
            observed.usage.observe_event(observed.adapter, event);
        }
        self.buffer.offer(numbered)
    }

    /// The stream ended: the usage freezes, and the finish record takes it and
    /// the final high. The record gets no `(after, dropped)` tuple (R129):
    /// lost numbers are settled from the buffer's intervals.
    fn end_stream(&mut self, probe: Option<&AdapterTestResult>, record: &mut FinishRecord) {
        if !self.ended {
            self.ended = true;
            self.observed.feed.drain_into(&mut self.observed.usage);
            self.observed.usage.fill_adapter_version(probe);
        }
        record.usage = self.observed.usage.clone();
        let high = self.buffer.last();
        if high > self.resumed {
            record.last_event_number = Some(high);
        }
    }
}
