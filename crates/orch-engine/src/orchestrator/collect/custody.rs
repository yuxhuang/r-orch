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
//! - [`ClaimBuffer::take_handover`] gives the owner the next contiguous row
//!   fragment or closed loss in sequence order. The owner asks at
//!   [`buffer::BATCH_ROWS`] rows, when its 250 ms timer fires (R63), or under
//!   range pressure. A row fragment reserves a range before the
//!   first offer. It keeps the range and byte charge through all physical
//!   offers and until the final outcome has durable coverage.
//! - The owner tracks physical offers per number. Open claims may retry
//!   refused rows. Once sealed, a refusal before or after the cutoff goes
//!   directly to settlement. An admitted receipt still runs to completion.
//! - At the cut the owner calls [`ClaimBuffer::seal`] and drains the ordered
//!   prefixes. After a release that did not commit it records the numbers
//!   above the cut itself and calls [`ClaimBuffer::reopen`].
//!
//! Both halves speak `SequencedEvent` and `EventGap`, so joining them changes
//! no port. The engine reaches the owner through [`handle::ClaimCustody`] and
//! names no SQLite type.

#![allow(
    dead_code,
    reason = "disabled slice; assembly and the release routes are not admitted"
)]

mod buffer;
mod diagnostics;
mod handle;
#[cfg(all(test, target_os = "linux"))]
mod replay;
#[cfg(test)]
mod tests;

use orch_core::adapter::{AdapterTestResult, AgentEvent};
use orch_core::store::events::SequencedEvent;
use orch_core::usage::RunUsage;
use orch_domain::RunEvent;

use self::buffer::{ClaimBuffer, Offered, OutOfOrder};
use self::handle::{ClaimCustody, Handover, Outstanding};
use super::{ObservedUsage, UsageSeed};
use crate::container::finish_spool::port::FinishRecord;

/// One claim's collector: its buffer and the usage of its stream.
struct CustodyCollector {
    buffer: ClaimBuffer,
    observed: ObservedUsage,
    /// The high the run was resumed at; nothing at or below it is this run's.
    resumed: u64,
    ended: bool,
    /// The fragment that the owner has and has not settled.
    outstanding: Outstanding,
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
            outstanding: Outstanding::default(),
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

    /// Number one line through the owner and keep it.
    fn receive(
        &mut self,
        custody: &mut dyn ClaimCustody,
        event: &AgentEvent,
        run_event: RunEvent,
    ) -> Result<Offered, OutOfOrder> {
        let numbered = match custody.number() {
            Some(seq) => Ok(SequencedEvent {
                seq,
                event: run_event,
            }),
            None => Err(run_event),
        };
        self.line(event, numbered)
    }

    /// Hand what the buffer holds to the owner. Dropping the wait loses nothing.
    async fn drain(&mut self, custody: &mut dyn ClaimCustody) -> orch_core::store::Result<()> {
        self.outstanding.drain(&mut self.buffer, custody).await
    }

    /// The cut, on both sides of the seam with nothing between them.
    fn cut(&mut self, custody: &mut dyn ClaimCustody) -> orch_core::store::Result<()> {
        custody.seal()?;
        self.buffer.seal();
        Ok(())
    }
}
