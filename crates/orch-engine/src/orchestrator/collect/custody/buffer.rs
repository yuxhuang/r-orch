//! What one claim may hold in memory (R63): one batch filling and one
//! in flight, under an aggregate over all claims, with every number it cannot
//! keep folded into at most [`MAX_RANGES`] inclusive intervals.
//!
//! The caps are below the producer's default queue limits, so a batch from here is
//! never one that could not fit; the owner still settles a `TooLarge` answer.

use std::collections::VecDeque;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use orch_core::store::Caller;
use orch_core::store::events::{EventGap, SequencedEvent};
use orch_core::store::leases::Lease;
use orch_domain::RunEvent;
use serde_json::Value;
use tokio::time::Instant;

/// Rows in one batch.
pub(super) const BATCH_ROWS: usize = 256;
/// Accounted bytes in one batch, and so the largest event that is kept.
pub(super) const BATCH_BYTES: usize = 4 * 1024 * 1024;
/// Accounted bytes over every claim that shares a [`Budget`].
pub(super) const AGGREGATE_BYTES: usize = 64 * 1024 * 1024;
/// Intervals of one claim that are not yet settled.
pub(super) const MAX_RANGES: usize = 64;

/// The claim that the numbers belong to, taken from the stored lease and the
/// caller it was granted to. Adapter data supplies no part of it.
#[derive(Clone)]
pub(super) struct Claim {
    project: String,
    lease: Lease,
}

impl Claim {
    pub(super) fn new(caller: &Caller, lease: &Lease) -> Self {
        Self {
            project: caller.project.clone(),
            lease: lease.clone(),
        }
    }

    pub(super) fn project(&self) -> &str {
        &self.project
    }

    pub(super) fn lease(&self) -> &Lease {
        &self.lease
    }
}

/// The aggregate over all claims.
pub(super) struct Budget {
    limit: usize,
    used: AtomicUsize,
}

impl Budget {
    pub(super) fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            used: AtomicUsize::new(0),
        })
    }

    pub(super) fn used(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }

    fn free(&self) -> usize {
        self.limit.saturating_sub(self.used())
    }

    fn reserve(self: &Arc<Self>, bytes: usize) -> Option<Reservation> {
        self.used
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(bytes).filter(|used| *used <= self.limit)
            })
            .ok()?;
        Some(Reservation {
            budget: Arc::clone(self),
            bytes,
        })
    }
}

struct Reservation {
    budget: Arc<Budget>,
    bytes: usize,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

/// What a batch in flight still holds against the aggregate. The owner keeps it
/// until the batch's receipt resolves; dropping it frees the bytes and lets the
/// claim hand out its next batch.
pub(super) struct Held {
    _reserved: Arc<Vec<Reservation>>,
    _outcome: Option<Arc<()>>,
}

/// One batch, moved to the owner. It holds no copy in the buffer.
pub(super) struct Batch {
    claim: Arc<Claim>,
    rows: Vec<SequencedEvent>,
    held: Held,
}

impl Batch {
    pub(super) fn claim(&self) -> &Claim {
        &self.claim
    }

    pub(super) fn rows(&self) -> &[SequencedEvent] {
        &self.rows
    }

    pub(super) fn into_parts(self) -> (Vec<SequencedEvent>, Held) {
        (self.rows, self.held)
    }
}

/// An interval of numbers, both ends included, that will get no row from this
/// collector. Moved to the owner for settlement; it counts against the claim's
/// cap until it is dropped, so it is kept until the gap is proven.
pub(super) struct Loss {
    claim: Arc<Claim>,
    first: u64,
    last: u64,
    _slot: Arc<()>,
}

impl Loss {
    pub(super) fn claim(&self) -> &Claim {
        &self.claim
    }

    pub(super) fn range(&self) -> (u64, u64) {
        (self.first, self.last)
    }

    /// The same interval in the port's terms.
    pub(super) fn gap(&self) -> EventGap {
        EventGap {
            after_seq: self.first - 1,
            dropped: self.last - self.first + 1,
        }
    }
}

/// The only fragment outside the filling inventory. A row fragment reserves
/// a range before offer, including when the outcome later needs a gap.
pub(super) enum Piece {
    Rows(Batch),
    Loss(Loss),
}

/// What became of one offered line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Offered {
    Retained,
    /// Its number is in a pending interval.
    Lost,
    /// The counter is at its ceiling; the line is only counted.
    Unnumbered,
    /// The claim is sealed; the line keeps no bytes and the owner accounts for
    /// its number.
    AfterCut,
}

/// A number that does not follow the last one. Nothing was kept or changed.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct OutOfOrder;

/// A reopen while something of the sealed claim is still here or in flight, or
/// below a number already given. Nothing was changed.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Unsettled;

struct Row {
    event: SequencedEvent,
    reserved: Reservation,
    arrived: Instant,
}

pub(super) struct ClaimBuffer {
    claim: Arc<Claim>,
    budget: Arc<Budget>,
    /// The batch that is filling, in number order.
    rows: VecDeque<Row>,
    bytes: usize,
    in_flight: Weak<Vec<Reservation>>,
    /// Pending intervals, ascending, disjoint and inclusive.
    ranges: Vec<(u64, u64)>,
    /// One clone for each [`Loss`] that the owner still holds.
    slots: Arc<()>,
    /// Numbers up to here are handed out or behind a cut: no interval at or
    /// below it grows again, and one above it can.
    closed: u64,
    last: u64,
    sealed: bool,
    unnumbered: u64,
}

impl ClaimBuffer {
    /// `after` is the high that the owner resumed the run's counter at.
    pub(super) fn new(claim: Claim, budget: Arc<Budget>, after: u64) -> Self {
        Self {
            claim: Arc::new(claim),
            budget,
            rows: VecDeque::new(),
            bytes: 0,
            in_flight: Weak::new(),
            ranges: Vec::new(),
            slots: Arc::new(()),
            closed: after,
            last: after,
            sealed: false,
            unnumbered: 0,
        }
    }

    pub(super) fn claim(&self) -> &Claim {
        &self.claim
    }

    pub(super) fn len(&self) -> usize {
        self.rows.len()
    }

    /// A leading loss can go immediately. Otherwise the deadline follows the
    /// oldest retained row, including when eviction or a handover removes it.
    pub(super) fn handover_at(
        &self,
        now: Instant,
        max_age: std::time::Duration,
    ) -> Option<Instant> {
        let oldest = self.rows.front();
        if self.rows.len() == BATCH_ROWS
            || self
                .ranges
                .first()
                .is_some_and(|&(first, _)| oldest.is_none_or(|row| first < row.event.seq))
        {
            return Some(now);
        }
        oldest.map(|row| row.arrived + max_age)
    }

    pub(super) fn retained_bytes(&self) -> usize {
        self.bytes
    }

    /// The greatest number offered.
    pub(super) fn last(&self) -> u64 {
        self.last
    }

    pub(super) fn unnumbered(&self) -> u64 {
        self.unnumbered
    }

    /// Intervals not yet settled, here and with the owner.
    pub(super) fn pending_losses(&self) -> usize {
        self.ranges.len() + Arc::strong_count(&self.slots) - 1
    }

    /// Take the outcome of the counter's handover of one line: every number it
    /// gives is offered here, in order, or covered by a [`Self::reopen`].
    pub(super) fn offer(
        &mut self,
        numbered: Result<SequencedEvent, RunEvent>,
    ) -> Result<Offered, OutOfOrder> {
        let Ok(event) = numbered else {
            self.unnumbered = self.unnumbered.saturating_add(1);
            return Ok(Offered::Unnumbered);
        };
        if self.last.checked_add(1) != Some(event.seq) {
            return Err(OutOfOrder);
        }
        self.last = event.seq;
        if self.sealed {
            return Ok(Offered::AfterCut);
        }
        Ok(match self.retain(event) {
            Ok(()) => Offered::Retained,
            Err(seq) => {
                self.lose(seq);
                Offered::Lost
            }
        })
    }

    /// Reserve, evicting this claim's oldest rows as needed, then keep. The
    /// error is the number of a line that cannot be kept.
    fn retain(&mut self, event: SequencedEvent) -> Result<(), u64> {
        let arrived = Instant::now();
        let seq = event.seq;
        let bytes = charge(&event.event).ok_or(seq)?;
        // What other claims hold is not this claim's to evict. If its own rows
        // would not make room either, they stay.
        if bytes > self.budget.free() + self.bytes {
            return Err(seq);
        }
        while self.rows.len() >= BATCH_ROWS || self.bytes + bytes > BATCH_BYTES {
            self.evict();
        }
        loop {
            if let Some(reserved) = self.budget.reserve(bytes) {
                self.bytes += bytes;
                self.rows.push_back(Row {
                    event,
                    reserved,
                    arrived,
                });
                return Ok(());
            }
            if !self.evict() {
                return Err(seq);
            }
        }
    }

    fn evict(&mut self) -> bool {
        let Some(row) = self.rows.pop_front() else {
            return false;
        };
        self.bytes -= row.reserved.bytes;
        self.lose(row.event.seq);
        true
    }

    /// Put one number into the pending intervals. Where that would open one
    /// more than the cap, the newest is widened to reach it instead, over the
    /// rows that lie between.
    fn lose(&mut self, seq: u64) {
        let touches = self
            .ranges
            .iter()
            .any(|&(first, last)| first > self.closed && first <= seq + 1 && seq <= last + 1);
        // Keep room for the leading retained fragment's outcome when no
        // fragment has taken a slot yet. Once a fragment is handed out, its
        // real slot already counts against the limit. Do this at intake so a
        // later cut never needs to discard retained rows to make room.
        let leading_row = self.rows.front().is_some_and(|row| {
            row.event.seq < seq
                && self
                    .ranges
                    .first()
                    .is_none_or(|&(first, _)| row.event.seq < first)
        });
        let reserve = usize::from(Arc::strong_count(&self.slots) == 1 && leading_row);
        let mut span = (seq, seq);
        if !touches
            && self.pending_losses() >= MAX_RANGES - reserve
            && let Some(&(first, last)) = self.ranges.last()
            && first > self.closed
        {
            span = (first.min(seq), last.max(seq));
        }
        self.cover(span.0, span.1);
    }

    /// Make `first..=last`, all above `closed`, one interval with every open
    /// interval it overlaps or touches, and release the rows inside it.
    fn cover(&mut self, mut first: u64, mut last: u64) {
        while let Some(at) = self
            .ranges
            .iter()
            .position(|&(a, b)| a > self.closed && a <= last + 1 && first <= b + 1)
        {
            let (a, b) = self.ranges.remove(at);
            first = first.min(a);
            last = last.max(b);
        }
        let bytes = &mut self.bytes;
        self.rows.retain(|row| {
            let kept = row.event.seq < first || row.event.seq > last;
            if !kept {
                *bytes -= row.reserved.bytes;
            }
            kept
        });
        let at = self.ranges.partition_point(|&(a, _)| a < first);
        self.ranges.insert(at, (first, last));
    }

    /// Move one contiguous fragment. Keep the remaining ordered inventory
    /// here until the transferred fragment has a durable outcome.
    pub(super) fn take_handover(&mut self) -> Option<Piece> {
        if self.in_flight.strong_count() > 0 || Arc::strong_count(&self.slots) > 1 {
            return None;
        }
        let first_row = self.rows.front().map(|row| row.event.seq);
        if let Some(&(first, last)) = self.ranges.first()
            && first_row.is_none_or(|seq| first < seq)
        {
            self.ranges.remove(0);
            self.closed = self.closed.max(last);
            return Some(Piece::Loss(Loss {
                claim: self.claim.clone(),
                first,
                last,
                _slot: self.slots.clone(),
            }));
        }
        first_row?;
        debug_assert!(self.pending_losses() < MAX_RANGES);
        let next_loss = self.ranges.first().map(|&(first, _)| first);
        let count = self
            .rows
            .iter()
            .take_while(|row| next_loss.is_none_or(|loss| row.event.seq < loss))
            .count();
        Some(Piece::Rows(
            self.drain_rows(count, Some(self.slots.clone()))?,
        ))
    }

    #[cfg(test)]
    /// The filling batch, unless one is still in flight or offers are paused:
    /// at the cap, while the owner has something it can settle, no number is
    /// handed out, so that later losses stay inside the open intervals.
    pub(super) fn take_batch(&mut self) -> Option<Batch> {
        if self.in_flight.strong_count() > 0 || self.rows.is_empty() {
            return None;
        }
        if !self.sealed && self.pending_losses() >= MAX_RANGES {
            let settleable = Arc::strong_count(&self.slots) > 1
                || self.ranges.iter().any(|&(_, last)| last <= self.closed);
            if settleable {
                return None;
            }
            // Every interval can still grow, so none can be settled and a pause
            // would last to the cut. Join the two newest to keep one free.
            if let [.., (first, _), (_, last)] = self.ranges[..] {
                self.cover(first, last);
            }
        }
        self.drain_rows(self.rows.len(), None)
    }

    fn drain_rows(&mut self, count: usize, outcome: Option<Arc<()>>) -> Option<Batch> {
        self.closed = self
            .closed
            .max(self.rows.get(count.checked_sub(1)?)?.event.seq);
        let mut rows = Vec::with_capacity(count);
        let mut reserved = Vec::with_capacity(count);
        for row in self.rows.drain(..count) {
            self.bytes -= row.reserved.bytes;
            rows.push(row.event);
            reserved.push(row.reserved);
        }
        let reserved = Arc::new(reserved);
        self.in_flight = Arc::downgrade(&reserved);
        Some(Batch {
            claim: Arc::clone(&self.claim),
            rows,
            held: Held {
                _reserved: reserved,
                _outcome: outcome,
            },
        })
    }

    #[cfg(test)]
    pub(super) fn take_losses(&mut self) -> Vec<Loss> {
        self.take_losses_through(self.closed).into()
    }

    #[cfg(test)]
    fn take_losses_through(&mut self, through: u64) -> VecDeque<Loss> {
        let done = self.ranges.partition_point(|&(_, last)| last <= through);
        self.ranges
            .drain(..done)
            .map(|(first, last)| Loss {
                claim: Arc::clone(&self.claim),
                first,
                last,
                _slot: Arc::clone(&self.slots),
            })
            .collect()
    }

    /// The owner's cut: nothing offered later is kept, and every interval so
    /// far is final. What is filling still goes out as the last batch.
    pub(super) fn seal(&mut self) {
        self.sealed = true;
        self.closed = self.last;
    }

    /// The release did not commit and everything up to `after`, which the
    /// owner numbered and records itself, is settled.
    pub(super) fn reopen(&mut self, after: u64) -> Result<(), Unsettled> {
        if !self.rows.is_empty()
            || self.in_flight.strong_count() > 0
            || self.pending_losses() > 0
            || after < self.last
        {
            return Err(Unsettled);
        }
        self.sealed = false;
        self.last = after;
        self.closed = after;
        Ok(())
    }
}

/// The bytes to reserve for one event, measured by serializing it into a
/// counter that stops at the batch cap: its JSON, and the slot of each nested
/// value, which a structured payload holds beside its text. `None` is over the
/// cap.
fn charge(event: &RunEvent) -> Option<usize> {
    struct Meter(usize);
    impl io::Write for Meter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0 = self
                .0
                .checked_add(bytes.len())
                .filter(|total| *total <= BATCH_BYTES)
                .ok_or(io::ErrorKind::WriteZero)?;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    fn nested(value: &Value) -> usize {
        match value {
            Value::Array(items) => items.iter().map(|item| 1 + nested(item)).sum(),
            Value::Object(fields) => fields.values().map(|field| 1 + nested(field)).sum(),
            _ => 0,
        }
    }
    let mut meter = Meter(0);
    serde_json::to_writer(&mut meter, event).ok()?;
    nested(&event.data)
        .checked_mul(size_of::<Value>())
        .and_then(|slots| slots.checked_add(meter.0))
        .filter(|total| *total <= BATCH_BYTES)
}
