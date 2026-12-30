//! The collector half of claim custody (R61, R63, R129): bounded retention,
//! safe diagnostics, the usage that freezes at stream end and what a loss puts
//! into the finish record. Disabled: nothing outside the tests constructs it,
//! and the live collector beside it is unchanged. R37's inactive route reaches
//! the seam through [`CustodyInventory`], which leaves the usage to the run.
//!
//! # Seam with the custody owner
//!
//! The owner holds the run's one counter, the cut, every submission and every
//! settlement. This half holds only what has not been handed to it:
//!
//! - Each handover of the counter goes to [`CustodyCollector::line`], refusals
//!   at the ceiling included.
//! - [`ClaimBuffer::take_handover`] gives the owner the next contiguous row
//!   fragment or closed loss in sequence order. The inventory offers at
//!   [`buffer::BATCH_ROWS`] rows or at the oldest row's 250 ms deadline (R63).
//!   A loss at the head goes first. A row fragment reserves a range before the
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

use std::{
    future::Future,
    sync::Arc,
    task::{Context, Poll, ready},
    time::Duration,
};

use orch_core::adapter::AgentEvent;
use orch_core::store::events::SequencedEvent;
use orch_core::store::leases::Lease;
use orch_core::store::{Caller, StoreError};
use orch_core::usage::RunUsage;
use orch_domain::RunEvent;
use tokio::time::Instant;

use self::buffer::{AGGREGATE_BYTES, Budget, Claim, ClaimBuffer, Offered, OutOfOrder};
use self::handle::Outstanding;
pub(in crate::orchestrator) use self::handle::{ClaimCustody, Handover, Refused};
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
    fn end_stream(&mut self, record: &mut FinishRecord) {
        if !self.ended {
            self.ended = true;
            self.observed.feed.drain_into(&mut self.observed.usage);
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

/// The aggregate that the claims of one runtime share (R63).
#[derive(Clone)]
pub(in crate::orchestrator) struct CustodyBudget(Arc<Budget>);

impl Default for CustodyBudget {
    fn default() -> Self {
        Self(Budget::new(AGGREGATE_BYTES))
    }
}

const BATCH_AGE: Duration = Duration::from_millis(250);
const HANDOVER_RETRY: Duration = Duration::from_millis(25);

/// One claim's bounded inventory and the handle that settles it.
pub(in crate::orchestrator) struct CustodyInventory {
    buffer: ClaimBuffer,
    custody: Box<dyn ClaimCustody>,
    outstanding: Outstanding,
    retry_at: Option<Instant>,
}

impl CustodyInventory {
    /// `lease` is the stored one and `high` is what the owner took it at.
    pub(in crate::orchestrator) fn new(
        caller: &Caller,
        lease: &Lease,
        budget: &CustodyBudget,
        high: u64,
        custody: Box<dyn ClaimCustody>,
    ) -> Self {
        Self {
            buffer: ClaimBuffer::new(Claim::new(caller, lease), budget.0.clone(), high),
            custody,
            outstanding: Outstanding::default(),
            retry_at: None,
        }
    }

    /// Rows and loss intervals that are still in memory.
    #[cfg(test)]
    pub(in crate::orchestrator) fn held(&self) -> usize {
        self.buffer.len() + self.buffer.pending_losses()
    }

    /// Number one line through the owner and keep it.
    pub(in crate::orchestrator) fn keep(
        &mut self,
        event: RunEvent,
    ) -> orch_core::store::Result<u64> {
        let seq = self.custody.number().ok_or(StoreError::CounterExhausted)?;
        self.buffer
            .offer(Ok(SequencedEvent { seq, event }))
            .map_err(|OutOfOrder| StoreError::Unrepresentable)?;
        self.submit_due();
        Ok(seq)
    }

    /// The next open-claim action. Empty inventory has no deadline.
    pub(in crate::orchestrator) fn handover_at(&self) -> Option<Instant> {
        let now = Instant::now();
        if self.outstanding.awaiting_receipt() || self.outstanding.has_refusal() {
            return Some(self.retry_at.unwrap_or(now));
        }
        self.buffer.handover_at(now, BATCH_AGE)
    }

    pub(in crate::orchestrator) fn awaiting_receipt(&self) -> bool {
        self.outstanding.awaiting_receipt()
    }

    pub(in crate::orchestrator) fn submit_due(&mut self) {
        if !self.awaiting_receipt() && self.handover_at().is_some_and(|at| at <= Instant::now()) {
            let result = self
                .outstanding
                .submit(&mut self.buffer, self.custody.as_mut());
            self.retry_after_error(result);
        }
    }

    /// Poll once, releasing the borrow before the next line can arrive. The
    /// owner retains the fragment and its receipt across dropped waits.
    pub(in crate::orchestrator) fn poll_receipt(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<u64>> {
        let result = {
            let receipt = self.outstanding.receipt(self.custody.as_mut());
            ready!(std::pin::pin!(receipt).poll(cx))
        };
        Poll::Ready(match result {
            Ok(through) => {
                self.retry_at = None;
                through
            }
            Err(error) => {
                self.retry_after_error(Err(error));
                None
            }
        })
    }

    fn retry_after_error(&mut self, result: orch_core::store::Result<()>) {
        self.retry_at = result.is_err().then(|| Instant::now() + HANDOVER_RETRY);
    }

    /// The cut, then a row or a gap for every number up to it. After an error
    /// or a dropped wait the inventory is still here and the next call goes on.
    pub(in crate::orchestrator) async fn settle(&mut self) -> orch_core::store::Result<()> {
        self.custody.seal()?;
        self.buffer.seal();
        self.outstanding
            .drain(&mut self.buffer, self.custody.as_mut())
            .await
    }
}
