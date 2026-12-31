//! Final collector drain. Raw output is bounded; the terminal observation is not.
//!
//! R37 reaches the same inventory through [`Collector::share`] and keeps the
//! order seal, confirmed settlement, release (E534). One flush runs at a time,
//! and the next one starts at what it confirmed. What the followers are sent
//! has a position of its own, which moves only as stored rows are read back.
use super::*;
use crate::events::{EventBus, IncompleteOutput};
use crate::orchestrator::lifecycle_v2::start::same_lease;
use crate::orchestrator::{
    MAX_BUS_DATA_LEN,
    collect::{custody::CustodyInventory, serialize_event_data},
};
use crate::run_events::RunEventSequence;
use orch_core::store::{
    CommitEvidence, ReadSnapshot, StorageExt, events::SequencedEvent, leases::Lease,
};
use orch_domain::RunEventType;
use std::{
    collections::VecDeque,
    convert::Infallible,
    future::{Future, pending, poll_fn},
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    task::Poll,
    time::Duration,
};

const CAPACITY: usize = 256;
/// The longest that one attempt to send output to the followers may take, its
/// wait for a reader included. It runs under the flush turn, and a finish's
/// drain under the finish owner's serial lock.
const PUBLISH_BUDGET: Duration = Duration::from_secs(1);
/// The greatest number that storage holds.
const MAX_SEQUENCE: u64 = i64::MAX as u64;

pub(in crate::orchestrator::lifecycle_v2) struct Collector {
    held: Arc<Mutex<Held>>,
    /// Held by a flush from its first read of `held` to its confirmation and
    /// its attempt to send.
    turn: Arc<tokio::sync::Mutex<()>>,
    #[cfg(test)]
    sample_hook: Arc<Mutex<Option<SampleHook>>>,
}
#[cfg(test)]
type SampleHook = Box<dyn FnMut(&Collector, bool) -> Result<()> + Send>;

/// Coordinates an abandoned-release tail with the SQLite custody owner's
/// single cutoff and prune exclusion without holding any lock across an `.await`.
pub(in crate::orchestrator::lifecycle_v2) trait TailExclusion:
    Send + Sync
{
    /// Admit entering the abandoned-release tail path. Returns `false` once
    /// Stop cutoff has run.
    fn enter_tail(&self, high: u64, confirmed_through: u64) -> bool;
    /// Admit advancing `Held.numbers` to `next`. Returns `false` once Stop
    /// cutoff has run.
    fn admit_number(&self, next: u64) -> bool;
    /// Advance durable confirmation of tail numbers through `end`.
    fn confirm_through(&self, end: u64);
}

struct Held {
    /// The run's high when this collector began. Every number it holds or
    /// drops is above it.
    began: u64,
    /// Every number up to here has its row or its gap in storage.
    settled: u64,
    /// Every number up to here was read back and sent to the followers, or
    /// left them nothing to read. Never above `settled`.
    published: u64,
    /// The followers' bus.
    output: Option<Arc<EventBus>>,
    /// What the followers know this run by, from its first settlement or drain.
    run: Option<IncompleteOutput>,
    intake: Intake,
    /// SQLite's initial inventory, kept through any unconfirmed settlement.
    claim: Option<Claim>,
    /// Shared cutoff and prune exclusion for the post-release tail, when backed
    /// by retained SQLite custody.
    tail: Option<Arc<dyn TailExclusion>>,
    /// Stop cutoff ran and froze abandoned-release tail entry and advancement.
    tail_stopped: bool,
    /// The coordinator has handed off the last producer of this run's output.
    collection_ended: bool,
    /// At least one line arrived after custody cutoff and received no number.
    refused_after_cutoff: bool,
    /// Native file output, or the numbered tail once the SQLite claim is cut.
    rows: VecDeque<SequencedEvent>,
    numbers: RunEventSequence,
    /// A gap `(after_seq, dropped)` for counted lines that a settlement has
    /// offered to storage and not seen confirmed. A repeat offers these very
    /// numbers, since storage refuses a second count for one start; lines
    /// counted since form the next gap.
    offered: Option<(u64, u64)>,
}
#[derive(Clone, Copy)]
enum Intake {
    Open,
    /// The cut (E481): lines are counted and get no number.
    Cut(u64),
    /// The running release unit fixed the gap. Later lines count only if the
    /// exact lease proves that unit did not release this run.
    Sampled {
        counted: u64,
        later: u64,
    },
    /// The release committed: what follows is not this run's record.
    Released,
}
struct Claim {
    inventory: Arc<tokio::sync::Mutex<CustodyInventory>>,
    changed: Arc<tokio::sync::Notify>,
    last: u64,
    accepts_output: bool,
    drained: bool,
}

impl Intake {
    fn counted(self) -> u64 {
        match self {
            Self::Cut(counted) => counted,
            Self::Sampled { counted, later } => counted.saturating_add(later),
            Self::Open | Self::Released => 0,
        }
    }
}

impl Held {
    fn open_claim(&mut self) -> Option<&mut Claim> {
        if matches!(self.intake, Intake::Open) {
            self.claim.as_mut().filter(|claim| claim.accepts_output)
        } else {
            None
        }
    }

    fn last(&self) -> u64 {
        self.claim.as_ref().map_or(self.numbers.last(), |claim| {
            claim.last.max(self.numbers.last())
        })
    }
    /// The run's greatest number, counting the lines behind a cut.
    fn high(&self) -> u64 {
        self.last()
            .saturating_add(self.intake.counted())
            .min(MAX_SEQUENCE)
    }
    /// Whether a line of this run lacks a confirmed row or gap, one counted
    /// behind a cut included.
    fn unsettled(&self) -> bool {
        !matches!(self.intake, Intake::Released) && self.high() > self.settled
    }
    /// The gap the next settlement offers for the lines behind the cut.
    fn offer(&mut self) -> Option<(u64, u64)> {
        if self.offered.is_none() && matches!(self.intake, Intake::Cut(1..)) {
            let (after, high) = (self.last(), self.high());
            self.offered = (high > after).then(|| (after, high - after));
        }
        self.offered
    }
    /// Storage holds a row or a gap for every number up to `end`, so no later
    /// line may take one of them.
    fn confirm(&mut self, end: u64) {
        let taken = end.saturating_sub(self.last());
        if let Intake::Cut(counted) = &mut self.intake {
            *counted = counted.saturating_sub(taken);
        }
        if self.numbers.last() < end {
            self.numbers = RunEventSequence::resume(end, 0, 0);
        }
        self.settled = end;
        if let Some(tail) = &self.tail {
            tail.confirm_through(end);
        }
        if self
            .offered
            .is_some_and(|(after, dropped)| after.saturating_add(dropped) <= end)
        {
            self.offered = None;
        }
        self.rows.retain(|row| row.seq > end);
    }
    /// [`Self::confirm`] for a gap alone, which no follower is ever sent.
    fn confirm_gap(&mut self, end: u64) {
        let sent = self.published == self.settled;
        self.confirm(end);
        if sent {
            self.published = end;
        }
    }
    /// No attempt follows for the lines not sent yet, so the followers are told
    /// to read storage themselves: log followers by run, the rest by the marker.
    fn hand_over(&mut self) {
        if let Some(bus) = &self.output
            && self.published < self.settled
        {
            if let Some(run) = &self.run {
                bus.report_incomplete_output(run.clone());
            }
            read_again(bus);
        }
        self.published = self.settled;
    }
    fn name(&mut self, lease: &Lease) {
        self.run.get_or_insert_with(|| IncompleteOutput {
            run_id: lease.run.clone(),
            task_id: lease.task.clone(),
            agent_id: lease.agent.clone(),
        });
    }
}
/// A release route ends with a settlement and no drain: the last handle that
/// goes is the last that could have sent.
impl Drop for Held {
    fn drop(&mut self) {
        self.hand_over();
    }
}
/// Tell followers that live output is incomplete, with the marker they already
/// act on: the daemon answers a commit whose stores are unknown with a
/// resynchronisation, and its subscribers read again from storage.
fn read_again(bus: &EventBus) {
    let boundary = bus.operation_boundary();
    match tokio::runtime::Handle::try_current() {
        // Not awaited: the caller may hold the project's operation permit,
        // which this waits for.
        Ok(runtime) => {
            runtime.spawn(async move {
                boundary.run(true, async {}).await;
            });
        }
        Err(_) => tracing::warn!("followers could not be told to read run output again"),
    }
}
/// The cut of one release attempt, ended by what storage holds. Dropped
/// without either end, the run stays cut.
pub(in crate::orchestrator::lifecycle_v2) struct Cut(Collector);
impl Cut {
    /// The lease is gone.
    pub(in crate::orchestrator::lifecycle_v2) fn release(self) {
        self.mark_released();
    }
    pub(in crate::orchestrator::lifecycle_v2) fn mark_released(&self) {
        self.0.held().intake = Intake::Released;
    }
    /// The lease still stands, so number new output. Counted lines take numbers
    /// before the next row. A SQLite claim stays sealed: only the port tail
    /// accepts new rows, and the claim's own rows must still settle first.
    pub(in crate::orchestrator::lifecycle_v2) fn give_up(self) {
        let mut held = self.0.held();
        if matches!(held.intake, Intake::Cut(_) | Intake::Sampled { .. }) {
            let high = held.high();
            let settled = held.settled;
            if let Some(tail) = &held.tail
                && !tail.enter_tail(high, settled)
            {
                held.tail_stopped = true;
                if let Some(claim) = &mut held.claim {
                    claim.accepts_output = false;
                }
                return;
            }
            held.numbers = RunEventSequence::resume(high, 0, 0);
            if let Some(claim) = &mut held.claim {
                claim.accepts_output = false;
            }
            held.intake = Intake::Open;
        }
    }
}
/// `(after, high]` as `(after_seq, dropped)` gaps, divided at the bounds of the
/// offered one.
fn divide(offered: Option<(u64, u64)>, after: u64, high: u64) -> Vec<(u64, u64)> {
    let mut bounds = vec![after];
    if let Some((start, dropped)) = offered {
        let both = [start, start.saturating_add(dropped)];
        bounds.extend(both.into_iter().filter(|&at| after < at && at < high));
    }
    bounds.push(high);
    bounds
        .windows(2)
        .filter(|pair| pair[1] > pair[0])
        .map(|pair| (pair[0], pair[1] - pair[0]))
        .collect()
}
/// The numbers in `(after, last]` that no row holds, as `(after_seq, dropped)`.
fn holes(mut after: u64, last: u64, rows: &[SequencedEvent]) -> Vec<(u64, u64)> {
    let mut holes = Vec::new();
    for row in rows {
        if row.seq - after > 1 {
            holes.push((after, row.seq - after - 1));
        }
        after = row.seq;
    }
    if last > after {
        holes.push((after, last - after));
    }
    holes
}

/// Subtract durable coverage from the collector's offered losses. The caller
/// holds the coordinator gate across this snapshot and the ensuing submission.
pub(super) async fn uncovered_gaps(
    storage: &dyn Storage,
    caller: &Caller,
    run: &str,
    offered: &[(u64, u64)],
) -> Result<Vec<(u64, u64)>> {
    let view = storage
        .read(caller.clone())
        .await
        .map_err(inventory_error)?;
    let stored = view.read_event_gaps(run).await.map_err(inventory_error)?;
    let mut missing = Vec::new();
    for &(mut after, dropped) in offered {
        let last = after
            .checked_add(dropped)
            .ok_or(StoreError::Unrepresentable)?;
        for gap in &stored {
            if after >= last || gap.after_seq >= last {
                break;
            }
            let end = gap
                .after_seq
                .checked_add(gap.dropped)
                .ok_or_else(|| inventory_error(StoreError::Unrepresentable))?;
            if end <= after {
                continue;
            }
            append_row_holes(view.as_ref(), run, after, gap.after_seq, &mut missing).await?;
            after = end;
        }
        append_row_holes(view.as_ref(), run, after, last, &mut missing).await?;
    }
    Ok(missing)
}

async fn append_row_holes(
    view: &dyn orch_core::store::ReadSnapshot,
    run: &str,
    mut after: u64,
    last: u64,
    missing: &mut Vec<(u64, u64)>,
) -> Result<()> {
    const PAGE: usize = 256;
    while after < last {
        let mut rows = view
            .read_events(run, after, PAGE)
            .await
            .map_err(inventory_error)?;
        let short = rows.len() < PAGE;
        rows.truncate(rows.partition_point(|row| row.seq <= last));
        let through = if short || rows.len() < PAGE {
            last
        } else {
            rows[PAGE - 1].seq
        };
        missing.extend(holes(after, through, &rows));
        after = through;
    }
    Ok(())
}

fn inventory_error(error: StoreError) -> StoreError {
    // No uncertainty about inventory may fall back to submitting the offer.
    // Retry all inventory failures through the existing storage budget.
    StoreError::Backend(orch_core::Error::other(error.to_string()))
}

impl Default for Collector {
    fn default() -> Self {
        Self::new(RunEventSequence::resume(0, 0, 0))
    }
}
impl Collector {
    /// `numbers` is the run's one counter (R61), resumed by the caller above
    /// what the store and the stop record already hold.
    pub(in crate::orchestrator::lifecycle_v2) fn new(numbers: RunEventSequence) -> Self {
        Self::with_claim(numbers, None, None)
    }
    /// The same run over the retained writer; `high` is what it was claimed at.
    #[cfg_attr(
        not(test),
        allow(
            dead_code,
            reason = "retained assembly uses retaining_with_tail; unit tests construct bare claims"
        )
    )]
    pub(in crate::orchestrator::lifecycle_v2) fn retaining(
        inventory: CustodyInventory,
        high: u64,
    ) -> Self {
        Self::with_claim(
            RunEventSequence::resume(high, 0, 0),
            Some(Claim {
                inventory: Arc::new(tokio::sync::Mutex::new(inventory)),
                changed: Arc::default(),
                last: high,
                accepts_output: true,
                drained: false,
            }),
            None,
        )
    }
    /// Retained writer claim paired with its owner's tail cutoff and prune
    /// exclusion.
    pub(in crate::orchestrator::lifecycle_v2) fn retaining_with_tail(
        inventory: CustodyInventory,
        high: u64,
        tail: Arc<dyn TailExclusion>,
    ) -> Self {
        Self::with_claim(
            RunEventSequence::resume(high, 0, 0),
            Some(Claim {
                inventory: Arc::new(tokio::sync::Mutex::new(inventory)),
                changed: Arc::default(),
                last: high,
                accepts_output: true,
                drained: false,
            }),
            Some(tail),
        )
    }
    fn with_claim(
        numbers: RunEventSequence,
        claim: Option<Claim>,
        tail: Option<Arc<dyn TailExclusion>>,
    ) -> Self {
        let high = numbers.last();
        Self {
            held: Arc::new(Mutex::new(Held {
                began: high,
                settled: high,
                published: high,
                output: None,
                run: None,
                intake: Intake::Open,
                claim,
                tail,
                tail_stopped: false,
                refused_after_cutoff: false,
                collection_ended: false,
                numbers,
                rows: VecDeque::new(),
                offered: None,
            })),
            turn: Arc::default(),
            #[cfg(test)]
            sample_hook: Arc::default(),
        }
    }
    /// Set before the collector takes its first line.
    pub(in crate::orchestrator::lifecycle_v2) fn publish_to(self, events: Arc<EventBus>) -> Self {
        self.held().output = Some(events);
        self
    }

    /// Another handle on the same inventory, for the release route.
    pub(in crate::orchestrator::lifecycle_v2) fn share(&self) -> Self {
        Self {
            held: self.held.clone(),
            turn: self.turn.clone(),
            #[cfg(test)]
            sample_hook: self.sample_hook.clone(),
        }
    }
    fn held(&self) -> MutexGuard<'_, Held> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }
    pub(in crate::orchestrator::lifecycle_v2) fn last_sequence(&self) -> u64 {
        self.held().last()
    }
    #[cfg(test)]
    pub(in crate::orchestrator::lifecycle_v2) fn after(sequence: u64) -> Self {
        Self::new(RunEventSequence::resume(sequence, 0, 0))
    }
    pub(in crate::orchestrator::lifecycle_v2) fn push(
        &mut self,
        event: orch_domain::RunEvent,
    ) -> Result<()> {
        self.keep(event).map(|_| ())
    }
    /// The line's number, or `None` behind a cut or after custody stops intake.
    pub(in crate::orchestrator::lifecycle_v2) fn keep(
        &mut self,
        event: orch_domain::RunEvent,
    ) -> Result<Option<u64>> {
        let mut held = self.held();
        match &mut held.intake {
            Intake::Open => {}
            Intake::Cut(counted) | Intake::Sampled { later: counted, .. } => {
                *counted = counted.saturating_add(1);
                return Ok(None);
            }
            Intake::Released => return Ok(None),
        }
        if let Some(claim) = &mut held.claim
            && claim.accepts_output
        {
            let mut inventory = claim
                .inventory
                .try_lock()
                .map_err(|_| StoreError::Unrepresentable)?;
            claim.last = match inventory.keep(event) {
                // A stopped owner refuses numbering even below the ceiling.
                // Keep reading the child so supervision can reap it normally.
                Err(StoreError::CounterExhausted) if claim.last < MAX_SEQUENCE => {
                    drop(inventory);
                    held.refused_after_cutoff = true;
                    return Ok(None);
                }
                result => result?,
            };
            claim.changed.notify_one();
            return Ok(Some(claim.last));
        }
        if held.numbers.last() == MAX_SEQUENCE {
            return Err(StoreError::CounterExhausted);
        }
        if held.tail_stopped {
            held.refused_after_cutoff = true;
            return Ok(None);
        }
        if let Some(tail) = &held.tail {
            let next = held.numbers.last() + 1;
            if !tail.admit_number(next) {
                held.tail_stopped = true;
                held.refused_after_cutoff = true;
                return Ok(None);
            }
        }
        let row = held
            .numbers
            .handover(event)
            .map_err(|_| StoreError::CounterExhausted)?;
        let seq = row.seq;
        held.rows.push_back(row);
        if held.rows.len() > CAPACITY {
            held.rows.pop_front();
        }
        Ok(Some(seq))
    }
    /// Keep one handover driver with the collector until the coordinator
    /// returns it for settlement, including when the adapter has reached EOF.
    pub(in crate::orchestrator::lifecycle_v2) async fn while_collecting<T>(
        &self,
        work: impl Future<Output = T>,
    ) -> T {
        tokio::select! {
            biased;
            never = self.run_handovers() => match never {},
            completed = work => completed,
        }
    }

    /// An inactive timer is woken by the next retained line.
    pub(in crate::orchestrator::lifecycle_v2) async fn run_handovers(&self) -> Infallible {
        let changed = self
            .held()
            .claim
            .as_ref()
            .map(|claim| claim.changed.clone());
        let Some(changed) = changed else {
            return pending().await;
        };
        loop {
            tokio::select! {
                _ = self.drive_handover() => {},
                _ = changed.notified() => {},
            }
        }
    }

    /// Drive one open-claim handover or observe its receipt alongside the
    /// stream. Neither the clock nor the receipt wait holds the intake lock.
    pub(in crate::orchestrator::lifecycle_v2) async fn drive_handover(&self) {
        let next = self
            .with_open_claim(|inventory| {
                inventory
                    .handover_at()
                    .map(|at| (at, inventory.awaiting_receipt()))
            })
            .flatten();
        let Some((at, receipt)) = next else {
            return pending().await;
        };
        if at > tokio::time::Instant::now() {
            tokio::time::sleep_until(at).await;
        }
        if receipt {
            poll_fn(|cx| {
                let mut held = self.held();
                let Some(claim) = held.open_claim() else {
                    return Poll::Ready(());
                };
                let confirmed = claim
                    .inventory
                    .try_lock()
                    .expect("an open claim has no final settlement")
                    .poll_receipt(cx);
                confirmed.map(|through| {
                    if let Some(through) = through {
                        held.confirm(through);
                    }
                })
            })
            .await;
        } else {
            self.with_open_claim(CustodyInventory::submit_due);
        }
    }

    #[cfg(test)]
    pub(in crate::orchestrator::lifecycle_v2) fn handover_in_flight(&self) -> Option<bool> {
        self.with_open_claim(|inventory| inventory.awaiting_receipt())
    }

    fn with_open_claim<T>(&self, f: impl FnOnce(&mut CustodyInventory) -> T) -> Option<T> {
        let mut held = self.held();
        let claim = held.open_claim()?;
        let mut inventory = claim
            .inventory
            .try_lock()
            .expect("an open claim has no final settlement");
        Some(f(&mut inventory))
    }

    /// Rows and loss intervals that are still in memory.
    #[cfg(test)]
    pub(in crate::orchestrator::lifecycle_v2) fn inventory(&self) -> usize {
        let held = self.held();
        let claim = held.claim.as_ref().map_or(0, |claim| {
            claim
                .inventory
                .try_lock()
                .map_or(usize::MAX, |inventory| inventory.held())
        });
        claim.saturating_add(held.rows.len())
    }
    /// Stop numbering until the release commits or is given up.
    pub(in crate::orchestrator::lifecycle_v2) fn cut(&self) -> Cut {
        let mut held = self.held();
        if matches!(held.intake, Intake::Open) {
            held.intake = Intake::Cut(0);
        }
        drop(held);
        Cut(self.share())
    }
    #[cfg(test)]
    pub(in crate::orchestrator::lifecycle_v2) fn on_sample(&self, hook: SampleHook) {
        *self.sample_hook.lock().unwrap() = Some(hook);
    }

    /// Fix the count only in the writer unit, after it fenced the exact
    /// lease. The unit owns the gap and rolls it back with the release.
    pub(in crate::orchestrator::lifecycle_v2) fn sample_release(
        &self,
        unit: &mut dyn UnitOfWork,
        run: &str,
    ) -> Result<()> {
        #[cfg(test)]
        let mut hook = self.sample_hook.lock().unwrap().take();
        #[cfg(test)]
        if let Some(hook) = &mut hook {
            hook(self, false)?;
        }
        let (after, dropped) = {
            let mut held = self.held();
            let Intake::Cut(counted) = held.intake else {
                return Err(StoreError::Unrepresentable);
            };
            let after = held.last();
            if held.settled != after || held.offered.is_some() {
                return Err(StoreError::Unrepresentable);
            }
            let dropped = held.high() - after;
            held.intake = Intake::Sampled { counted, later: 0 };
            (after, dropped)
        };
        if dropped > 0 {
            unit.record_event_gap(run, after, dropped)?;
        }
        #[cfg(test)]
        if let Some(hook) = &mut hook {
            hook(self, true)?;
        }
        Ok(())
    }

    /// A previous owner left the cut pending a readback. Finding it takes
    /// no new cut, including when the current request is a replay.
    pub(in crate::orchestrator::lifecycle_v2) fn pending_cut(&self) -> Option<Cut> {
        matches!(self.held().intake, Intake::Cut(_) | Intake::Sampled { .. })
            .then(|| Cut(self.share()))
    }

    /// Whether a release ended the cut: its lease was confirmed ended, or read
    /// as gone.
    pub(in crate::orchestrator::lifecycle_v2) fn released(&self) -> bool {
        matches!(self.held().intake, Intake::Released)
    }
    /// Collection can end while the finish still holds the run's lease.
    pub(in crate::orchestrator::lifecycle_v2) fn end_collection(&self) {
        self.held().collection_ended = true;
    }

    /// Numbered output is accounted for separately by ordered custody.
    pub(in crate::orchestrator::lifecycle_v2) fn output_may_be_lost_at_cutoff(&self) -> bool {
        let held = self.held();
        !held.collection_ended || held.refused_after_cutoff
    }

    /// Whether a retained claim still lacks a confirmed row or gap for a line
    /// of this run. A finish may not release the run before it has one.
    pub(in crate::orchestrator::lifecycle_v2) fn owes_settlement(&self) -> bool {
        let held = self.held();
        held.claim
            .as_ref()
            .is_some_and(|claim| claim.last > held.settled)
            && !matches!(held.intake, Intake::Released)
    }
    /// [`Self::owes_settlement`] for either source.
    pub(in crate::orchestrator::lifecycle_v2) fn unsettled(&self) -> bool {
        self.held().unsettled()
    }
    /// Waits for a flush whose caller stopped waiting, so that what is read
    /// next starts at what it confirmed.
    pub(in crate::orchestrator::lifecycle_v2) async fn flushed(&self) {
        drop(self.turn.lock().await);
    }
    /// A refused queue cannot retain unbounded raw output, but it must retain
    /// the exact loss facts with the finish before dropping that output.
    pub(in crate::orchestrator::lifecycle_v2) fn capture_loss(&self, record: &mut FinishRecord) {
        let held = self.held();
        let high = held.high();
        if high > held.began {
            record.last_event_number = Some(high);
        }
        if !matches!(held.intake, Intake::Released) {
            record
                .event_gaps
                .extend(divide(held.offered, held.settled, high));
        }
    }

    /// Put a row or a gap in storage for every number given so far and for every
    /// line counted behind a cut, while `lease` still stands. `StaleEpoch` says
    /// that the lease was read as gone. Nothing is consumed before storage has
    /// confirmed it. The flush applies its own confirmation in a task of its
    /// own: a caller that stops waiting withdraws nothing.
    pub(in crate::orchestrator::lifecycle_v2) async fn settle(
        &self,
        storage: Arc<dyn Storage>,
        caller: &Caller,
        lease: &Lease,
    ) -> Result<()> {
        self.held().name(lease);
        let (collector, caller, lease) = (self.share(), caller.clone(), lease.clone());
        joined(tokio::spawn(async move {
            let _turn = collector.turn.lock().await;
            let settled = async {
                if !collector
                    .resolve_sample(storage.as_ref(), &caller, &lease)
                    .await?
                {
                    return Err(StoreError::StaleEpoch);
                }
                match collector.account(storage.as_ref(), &caller, &lease).await {
                    Err(StoreError::StaleEpoch) => {
                        Err(refused(storage.as_ref(), caller.clone(), lease.clone()).await)
                    }
                    settled => settled,
                }
            }
            .await;
            // Also after a failure or a release: earlier rows may still wait.
            collector.publish(storage.as_ref(), &caller, &lease).await;
            settled
        }))
        .await
    }

    /// The rows first, then the lines counted behind a cut. A sealed claim
    /// takes nothing more, so their gaps go through the port: an unconfirmed
    /// one, then what was counted since.
    async fn account(&self, storage: &dyn Storage, caller: &Caller, lease: &Lease) -> Result<()> {
        let (run, lineage, epoch) = (&lease.run, &lease.lineage, lease.epoch);
        self.write_claim().await?;
        self.write_port(storage, caller, run, lineage, epoch)
            .await?;
        for _ in 0..2 {
            let Some((after, dropped)) = self.held().offer() else {
                break;
            };
            let gap = vec![(after, dropped)];
            put(storage, caller, run, lineage, epoch, Vec::new(), gap).await?;
            self.held().confirm_gap(after + dropped);
        }
        Ok(())
    }

    /// Only a failed claim settlement leaves the original inventory unsettled.
    /// The port tail starts where the claim ends.
    async fn write_claim(&self) -> Result<()> {
        let pending = {
            let mut held = self.held();
            let began = held.began;
            held.claim.as_mut().and_then(|claim| {
                claim.accepts_output = false;
                (!claim.drained && claim.last > began)
                    .then(|| (claim.inventory.clone(), claim.last))
            })
        };
        if let Some((inventory, last)) = pending {
            inventory.lock().await.settle().await?;
            let mut held = self.held();
            held.claim
                .as_mut()
                .expect("the retained claim stays here")
                .drained = true;
            if last > held.settled {
                held.confirm(last);
            }
        }
        Ok(())
    }

    /// The rows and holes of the native file collector or the SQLite tail.
    /// The caller holds `turn` and has settled the initial claim, if any.
    async fn write_port(
        &self,
        storage: &dyn Storage,
        caller: &Caller,
        run: &str,
        lineage: &str,
        epoch: u64,
    ) -> Result<Vec<(u64, u64)>> {
        let (rows, after, last, offered) = {
            let held = self.held();
            let (after, last) = (held.settled, held.numbers.last());
            if last == after {
                return Ok(Vec::new());
            }
            (
                held.rows.iter().cloned().collect::<Vec<_>>(),
                after,
                last,
                held.offered,
            )
        };
        let gaps: Vec<_> = holes(after, last, &rows)
            .into_iter()
            .flat_map(|(after, dropped)| divide(offered, after, after + dropped))
            .collect();
        put(storage, caller, run, lineage, epoch, rows, gaps.clone()).await?;
        self.held().confirm(last);
        Ok(gaps)
    }

    /// Send the followers what storage holds and they have not had. The caller
    /// holds `turn`, so shared handles send each line once and in order. A
    /// refused read or a spent budget leaves the rest for the next attempt, and
    /// a line is only ever taken from its stored row, never from memory.
    async fn publish(&self, storage: &dyn Storage, caller: &Caller, lease: &Lease) {
        let bus = {
            let held = self.held();
            if held.published >= held.settled {
                return;
            }
            held.output.clone()
        };
        let Some(bus) = bus else {
            return;
        };
        let deadline = tokio::time::Instant::now() + PUBLISH_BUDGET;
        // How far it got says what it did, so its own answer adds nothing.
        let _ =
            tokio::time::timeout_at(deadline, self.send(&bus, storage, caller, lease, deadline))
                .await;
        let held = self.held();
        if held.published < held.settled {
            tracing::warn!(run = %lease.run, after = held.published, last = held.settled, "committed run output has not all been read for followers");
        }
    }

    /// Storage masks on append and the first stored bytes win. Gaps have no row
    /// and are never output. Nothing is awaited between sending a line and
    /// recording it as sent, so a dropped attempt repeats none.
    async fn send(
        &self,
        bus: &EventBus,
        storage: &dyn Storage,
        caller: &Caller,
        lease: &Lease,
        deadline: tokio::time::Instant,
    ) -> Result<()> {
        let view = storage.read(caller.clone()).await?;
        // A read that answers at once never yields to the timer above.
        while tokio::time::Instant::now() < deadline {
            let (after, last) = {
                let held = self.held();
                (held.published, held.settled)
            };
            if after >= last {
                break;
            }
            // Materialize one payload at a time, including when it lives in a blob.
            let row = view.read_events(&lease.run, after, 1).await?.pop();
            let Some(row) = row.filter(|row| row.seq <= last) else {
                self.held().published = last;
                break;
            };
            if let Some(data) = output_text(&row.event) {
                bus.emit(OrchestratorEvent::AgentOutput {
                    run_id: lease.run.clone(),
                    agent_id: lease.agent.clone(),
                    data,
                });
            }
            self.held().published = row.seq;
        }
        Ok(())
    }

    /// An earlier release lost its answer. Before another owner accounts for
    /// these lines, find out whether its sample went to storage with the lease.
    async fn resolve_sample(
        &self,
        storage: &dyn Storage,
        caller: &Caller,
        lease: &Lease,
    ) -> Result<bool> {
        match self.held().intake {
            Intake::Released => return Ok(false),
            Intake::Sampled { .. } => {}
            _ => return Ok(true),
        }
        let stands = standing_leases(storage, caller.clone(), vec![lease.clone()]).await?[0];
        let mut held = self.held();
        if matches!(held.intake, Intake::Sampled { .. }) {
            held.intake = if stands {
                Intake::Cut(held.intake.counted())
            } else {
                Intake::Released
            };
        }
        Ok(stands)
    }

    /// A failed port flush falls back to the finish's gap. Only an unsettled
    /// initial claim requires recovery instead of the finish.
    pub(in crate::orchestrator::lifecycle_v2) async fn drain(
        self,
        storage: &dyn Storage,
        caller: Caller,
        record: &mut FinishRecord,
    ) -> bool {
        let _turn = self.turn.lock().await;
        let lease = Lease {
            task: record.task.clone(),
            agent: record.agent.clone(),
            run: record.run.clone(),
            lineage: record.lineage.clone(),
            epoch: record.epoch,
            expires_at: 0, // Only the identity participates in readback.
        };
        self.held().name(&lease);
        let drained = self.account_finish(storage, &caller, &lease, record).await;
        // The final drain is the last attempt to send.
        self.publish(storage, &caller, &lease).await;
        self.held().hand_over();
        drained
    }

    /// The accounting of [`Self::drain`], whose caller holds `turn`.
    async fn account_finish(
        &self,
        storage: &dyn Storage,
        caller: &Caller,
        lease: &Lease,
        record: &mut FinishRecord,
    ) -> bool {
        let answer = self.resolve_sample(storage, caller, lease).await;
        let (began, last, high, has_tail) = {
            let held = self.held();
            (held.began, held.last(), held.high(), held.claim.is_some())
        };
        if high == began {
            return true;
        }
        record.last_event_number = Some(high);
        match answer {
            Ok(true) => {}
            Ok(false) => return true,
            Err(_) => {
                // The finish unit only accepts gaps while it holds the exact
                // lease. Keep the whole count available if the readback failed.
                self.capture_loss(record);
                return true;
            }
        }
        if let Err(error) = self.write_claim().await {
            return matches!(error, StoreError::StaleEpoch)
                && matches!(
                    refused(storage, caller.clone(), lease.clone()).await,
                    StoreError::StaleEpoch
                );
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        let mut delay = Duration::from_millis(25);
        let written = loop {
            let result = self
                .write_port(storage, caller, &lease.run, &lease.lineage, lease.epoch)
                .await;
            if !has_tail
                || !result.as_ref().is_err_and(|error| {
                    matches!(
                        error,
                        StoreError::Backend(cause) if cause.to_string() == "overloaded"
                    )
                })
            {
                break result;
            }
            let now = tokio::time::Instant::now();
            if now + delay >= deadline {
                break result;
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_millis(250));
            if tokio::time::Instant::now() >= deadline {
                break result;
            }
        };
        match written {
            Ok(gaps) => {
                record.event_gaps.extend(gaps);
                record
                    .event_gaps
                    .extend(divide(self.held().offered, last, high));
            }
            Err(_) => self.capture_loss(record),
        }
        true
    }
}
fn output_text(event: &orch_domain::RunEvent) -> Option<String> {
    matches!(
        event.event_type,
        RunEventType::AgentOutput | RunEventType::ToolCall
    )
    .then(|| serialize_event_data(&event.data, MAX_BUS_DATA_LEN))
}

/// The answer of a task that owns a write.
pub(in crate::orchestrator::lifecycle_v2) async fn joined<T>(
    task: tokio::task::JoinHandle<Result<T>>,
) -> Result<T> {
    match task.await {
        Ok(result) => result,
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => Err(StoreError::Backend(orch_core::Error::other(
            error.to_string(),
        ))),
    }
}
/// Rows and gaps in one unit, refused unless the lease still stands.
async fn put(
    storage: &dyn Storage,
    caller: &Caller,
    run: &str,
    lineage: &str,
    epoch: u64,
    rows: Vec<SequencedEvent>,
    gaps: Vec<(u64, u64)>,
) -> Result<()> {
    let evidence = Arc::new(CollectorEvidence {
        caller: caller.clone(),
        run: run.to_owned(),
        sequences: rows.iter().map(|r| r.seq).collect(),
        gaps: gaps.clone(),
        staged: AtomicBool::new(false),
    });
    let proof = evidence.clone();
    let run = run.to_owned();
    let lineage = lineage.to_owned();
    storage
        .write_daemon_owned(
            caller.clone(),
            Lane::Events,
            Box::new(move |unit| {
                // Also for gaps alone: the append is what checks the lease.
                unit.append_events(&run, &lineage, epoch, &rows)?;
                for (after, dropped) in gaps {
                    unit.record_event_gap(&run, after, dropped)?;
                }
                proof.staged.store(true, Ordering::Release);
                Ok(())
            }),
            evidence,
        )
        .await
}
/// What a settlement answers after a stale refusal. `StaleEpoch` says that these
/// lines have no lease left to be stored under, so it is given only once a
/// writer unit has read that exactly this lease is gone.
async fn refused(storage: &dyn Storage, caller: Caller, lease: Lease) -> StoreError {
    let task = lease.task.clone();
    let held = storage
        .transaction(caller, Lane::Entities, move |unit| unit.get_lease(&task))
        .await;
    match held {
        Ok(held) if !held.as_ref().is_some_and(|held| same_lease(held, &lease)) => {
            StoreError::StaleEpoch
        }
        _ => StoreError::Backend(orch_core::Error::other(
            "a settlement was refused as stale and its lease is not known to be gone",
        )),
    }
}

/// Read all cut leases at one writer boundary. Readback is daemon-owned so
/// an overloaded request lane has no authority to reopen or discard a cut.
pub(in crate::orchestrator::lifecycle_v2) async fn standing_leases(
    storage: &dyn Storage,
    caller: Caller,
    leases: Vec<Lease>,
) -> Result<Vec<bool>> {
    let (send, receive) = tokio::sync::oneshot::channel();
    storage
        .write_daemon_owned(
            caller,
            Lane::Entities,
            Box::new(move |unit| {
                let stands = leases
                    .iter()
                    .map(|lease| {
                        Ok(unit
                            .get_lease(&lease.task)?
                            .is_some_and(|current| same_lease(&current, lease)))
                    })
                    .collect::<Result<Vec<_>>>()?;
                let _ = send.send(stands);
                Ok(())
            }),
            Arc::new(ReadOnly),
        )
        .await?;
    receive.await.map_err(|_| StoreError::Unrepresentable)
}

struct ReadOnly;

#[async_trait::async_trait]
impl CommitEvidence for ReadOnly {
    async fn committed(&self, _: &dyn ReadSnapshot) -> Result<bool> {
        // The callback never stages a write. Its own answer still has to be
        // present in the channel, even if the transaction reply was lost.
        Ok(true)
    }
}

struct CollectorEvidence {
    caller: Caller,
    run: String,
    sequences: Vec<u64>,
    gaps: Vec<(u64, u64)>,
    staged: AtomicBool,
}
#[async_trait::async_trait]
impl CommitEvidence for CollectorEvidence {
    async fn committed(&self, snapshot: &dyn ReadSnapshot) -> Result<bool> {
        if snapshot.caller() != &self.caller {
            return Err(StoreError::Unrepresentable);
        }
        if !self.staged.load(Ordering::Acquire) {
            return Ok(false);
        }
        let after = self.sequences.first().copied().unwrap_or(1) - 1;
        let rows = snapshot.read_events(&self.run, after, CAPACITY).await?;
        // Events are first-writer-wins. Presence proves every append's effect,
        // including duplicates whose earlier bytes must not be overwritten.
        if !self
            .sequences
            .iter()
            .all(|seq| rows.iter().any(|row| row.seq == *seq))
        {
            return Ok(false);
        }
        if !self.gaps.is_empty() {
            let stored = snapshot.read_event_gaps(&self.run).await?;
            for &(after, dropped) in &self.gaps {
                if let Some(actual) = stored.iter().find(|g| g.after_seq == after) {
                    if actual.dropped != dropped {
                        return Err(StoreError::Unrepresentable);
                    }
                } else {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod output_tests {
    use super::super::{owner_tests::synthetic_sqlite, tests::seed};
    use super::*;
    use crate::container::commit::Publication;
    use crate::events::{EventSubscription, IncompleteOutput, follow_output};

    fn output(data: serde_json::Value) -> orch_domain::RunEvent {
        orch_domain::RunEvent {
            timestamp: "2026-01-01T00:00:00.000Z".into(),
            event_type: RunEventType::AgentOutput,
            data,
        }
    }

    fn fixture_lease(record: &FinishRecord) -> (Caller, Lease) {
        (
            Caller {
                project: record.project.clone(),
                principal: Principal::Owner {
                    identity: "daemon".into(),
                },
            },
            Lease {
                task: record.task.clone(),
                agent: record.agent.clone(),
                run: record.run.clone(),
                lineage: record.lineage.clone(),
                epoch: record.epoch,
                expires_at: 0,
            },
        )
    }

    #[test]
    fn committed_output_uses_the_existing_character_limit() {
        let exact = "é".repeat(MAX_BUS_DATA_LEN);
        let longer = format!("{exact}界");
        assert_eq!(
            output_text(&output(serde_json::json!(exact))),
            Some(exact.clone())
        );
        assert_eq!(
            output_text(&output(serde_json::json!(longer))),
            Some(format!("{exact}…"))
        );
        let mut other = output(serde_json::json!("terminal event"));
        other.event_type = RunEventType::Done;
        assert_eq!(output_text(&other), None);
    }

    /// Take every reader, as a busy daemon would. A test build waits longer
    /// than production for one, so stop at the first read that does not answer.
    async fn occupy_readers(storage: &dyn Storage, caller: &Caller) -> Vec<Box<dyn ReadSnapshot>> {
        let mut held = Vec::new();
        while let Ok(Ok(view)) =
            tokio::time::timeout(Duration::from_millis(300), storage.read(caller.clone())).await
        {
            held.push(view);
            assert!(held.len() < 64, "the read pool must fill at some point");
        }
        held
    }

    /// Every commit the bus publishes, as "the changed stores are unknown".
    /// The daemon answers `true` with its resynchronisation marker.
    fn commits(bus: &EventBus) -> Arc<Mutex<Vec<bool>>> {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let sink = seen.clone();
        bus.operation_boundary()
            .set_publisher(Some(Arc::new(move |publication| {
                if let Publication::Commit(record) = publication {
                    sink.lock()
                        .expect("record a commit")
                        .push(record.store_set_uncertain);
                }
            })));
        seen
    }

    /// The signal is not awaited by its sender, so give its task a turn.
    async fn published_commits(seen: &Mutex<Vec<bool>>) -> Vec<bool> {
        tokio::time::sleep(Duration::from_millis(100)).await;
        seen.lock().expect("read the commits").clone()
    }

    fn texts(events: &[Arc<OrchestratorEvent>]) -> Vec<String> {
        events
            .iter()
            .map(|event| match event.as_ref() {
                OrchestratorEvent::AgentOutput { data, .. } => data.clone(),
                other => panic!("only output may follow: {other:?}"),
            })
            .collect()
    }

    /// The runs a log follower is told are incomplete, with no line waiting.
    async fn reported(follower: &mut EventSubscription) -> Vec<IncompleteOutput> {
        let mut runs = Vec::new();
        while let Ok((event, run)) =
            tokio::time::timeout(Duration::from_millis(100), follow_output(follower.recv())).await
        {
            assert!(event.is_none(), "no line may wait: {event:?}");
            let Some(run) = run else { break };
            runs.push(run);
        }
        runs
    }

    fn incomplete(lease: &Lease) -> IncompleteOutput {
        IncompleteOutput {
            run_id: lease.run.clone(),
            task_id: lease.task.clone(),
            agent_id: lease.agent.clone(),
        }
    }

    async fn stored_texts(storage: &dyn Storage, caller: &Caller, run: &str) -> Vec<String> {
        let view = storage.read(caller.clone()).await.expect("open a snapshot");
        view.read_events(run, 0, 16)
            .await
            .expect("read the stored rows")
            .iter()
            .filter_map(|row| output_text(&row.event))
            .collect()
    }

    #[tokio::test]
    async fn a_refused_read_leaves_the_interval_for_the_next_settlement() {
        let (_root, _data, sql, _) = synthetic_sqlite();
        let record = seed(&sql).await;
        let (caller, lease) = fixture_lease(&record);
        let bus = Arc::new(EventBus::new());
        let resyncs = commits(&bus);
        let mut follower = bus.subscribe();
        let mut collector = Collector::default().publish_to(bus);
        let shared = collector.share();
        let storage: Arc<dyn Storage> = Arc::new(sql.clone());

        collector
            .push(output(
                serde_json::json!({"api_token": "invented", "text": "first"}),
            ))
            .expect("number the first line");
        sql.fail_next_read();
        shared
            .settle(storage.clone(), &caller, &lease)
            .await
            .expect("the write does not depend on a reader");
        assert!(!sql.read_fault_pending(), "the readback was refused");
        assert!(
            follower.try_drain().is_empty(),
            "a line that was not read back is not shown, from memory either"
        );
        assert_eq!(stored_texts(&sql, &caller, &lease.run).await.len(), 1);

        collector
            .push(output(serde_json::json!("second")))
            .expect("number the second line");
        collector
            .settle(storage.clone(), &caller, &lease)
            .await
            .expect("settle the second line");
        let sent = texts(&follower.try_drain());
        assert_eq!(sent, stored_texts(&sql, &caller, &lease.run).await);
        assert_eq!(sent.len(), 2);
        assert!(sent[0].contains("[redacted]") && !sent[0].contains("invented"));
        assert_eq!(sent[1], "second");

        shared
            .settle(storage, &caller, &lease)
            .await
            .expect("repeat the settlement");
        assert!(follower.try_drain().is_empty());
        drop((collector, shared));
        assert_eq!(reported(&mut follower).await, []);
        assert!(
            published_commits(&resyncs).await.is_empty(),
            "everything was sent, so nobody has to read again"
        );
        sql.close().await.expect("close synthetic SQLite");
    }

    #[tokio::test]
    async fn the_final_drain_sends_from_the_refused_position_across_a_gap() {
        let (_root, _data, sql, _) = synthetic_sqlite();
        let mut record = seed(&sql).await;
        let (caller, lease) = fixture_lease(&record);
        let bus = Arc::new(EventBus::new());
        let resyncs = commits(&bus);
        let mut follower = bus.subscribe();
        let mut collector = Collector::default().publish_to(bus);
        let storage: Arc<dyn Storage> = Arc::new(sql.clone());

        collector
            .push(output(serde_json::json!("before the cut")))
            .expect("number the first line");
        sql.fail_next_read();
        collector
            .settle(storage.clone(), &caller, &lease)
            .await
            .expect("settle the first line");
        assert!(!sql.read_fault_pending(), "the readback was refused");
        let cut = collector.cut();
        assert_eq!(
            collector
                .keep(output(serde_json::json!("behind the cut")))
                .expect("count the line behind the cut"),
            None
        );
        sql.fail_next_read();
        collector
            .settle(storage, &caller, &lease)
            .await
            .expect("settle the counted gap");
        assert!(!sql.read_fault_pending(), "the readback was refused again");
        cut.give_up();
        collector
            .push(output(serde_json::json!("after the gap")))
            .expect("number the third line");
        assert!(follower.try_drain().is_empty());

        assert!(collector.drain(&sql, caller.clone(), &mut record).await);
        assert_eq!(
            texts(&follower.try_drain()),
            ["before the cut", "after the gap"]
        );
        assert!(published_commits(&resyncs).await.is_empty());
        assert_eq!(reported(&mut follower).await, []);
        sql.close().await.expect("close synthetic SQLite");
    }

    #[tokio::test]
    async fn an_interrupted_publication_resumes_with_the_unsent_suffix() {
        let (_root, _data, sql, _) = synthetic_sqlite();
        let record = seed(&sql).await;
        let (caller, lease) = fixture_lease(&record);
        let bus = Arc::new(EventBus::new());
        let mut follower = bus.subscribe();
        // The first line's handler outlasts what one attempt may take.
        let slow = AtomicBool::new(true);
        let _listener = bus.on_any(move |_| {
            if slow.swap(false, Ordering::SeqCst) {
                std::thread::sleep(PUBLISH_BUDGET + Duration::from_millis(100));
            }
        });
        let mut collector = Collector::default().publish_to(bus);
        let storage: Arc<dyn Storage> = Arc::new(sql.clone());
        for line in ["one", "two", "three"] {
            collector
                .push(output(serde_json::json!(line)))
                .expect("number a line");
        }

        collector
            .settle(storage.clone(), &caller, &lease)
            .await
            .expect("settle the three lines");
        assert_eq!(texts(&follower.try_drain()), ["one"]);
        collector
            .settle(storage.clone(), &caller, &lease)
            .await
            .expect("settle again with nothing new");
        assert_eq!(texts(&follower.try_drain()), ["two", "three"]);
        collector
            .settle(storage, &caller, &lease)
            .await
            .expect("repeat the settlement");
        assert!(follower.try_drain().is_empty());
        assert_eq!(reported(&mut follower).await, []);
        sql.close().await.expect("close synthetic SQLite");
    }

    /// The first line's handler outlasts the drain's one attempt.
    #[tokio::test]
    async fn the_incomplete_run_follows_the_lines_that_did_go_out() {
        let (_root, _data, sql, _) = synthetic_sqlite();
        let mut record = seed(&sql).await;
        let (caller, lease) = fixture_lease(&record);
        let bus = Arc::new(EventBus::new());
        let mut follower = bus.subscribe();
        let _listener = bus.on_any(|_| {
            std::thread::sleep(PUBLISH_BUDGET + Duration::from_millis(100));
        });
        let mut collector = Collector::default().publish_to(bus);
        for line in ["one", "two"] {
            collector
                .push(output(serde_json::json!(line)))
                .expect("number a line");
        }

        assert!(collector.drain(&sql, caller.clone(), &mut record).await);
        let (first, report) = follow_output(follower.recv()).await;
        assert_eq!(report, None, "the line that went out comes first");
        assert_eq!(texts(&first.into_iter().collect::<Vec<_>>()), ["one"]);
        assert_eq!(reported(&mut follower).await, [incomplete(&lease)]);
        sql.close().await.expect("close synthetic SQLite");
    }

    #[tokio::test]
    async fn a_refused_final_drain_tells_followers_to_read_again() {
        let (_root, _data, sql, _) = synthetic_sqlite();
        let mut record = seed(&sql).await;
        let (caller, lease) = fixture_lease(&record);
        let bus = Arc::new(EventBus::new());
        let resyncs = commits(&bus);
        let mut follower = bus.subscribe();
        let mut collector = Collector::default().publish_to(bus);
        let shared = collector.share();
        collector
            .push(output(serde_json::json!("never read back")))
            .expect("number the line");

        // Every attempt is refused: the settlement's and then the drain's.
        sql.fail_next_read();
        shared
            .settle(Arc::new(sql.clone()), &caller, &lease)
            .await
            .expect("settle the line");
        assert!(!sql.read_fault_pending(), "the readback was refused");
        assert_eq!(
            reported(&mut follower).await,
            [],
            "an attempt still follows"
        );
        sql.fail_next_read();
        assert!(collector.drain(&sql, caller.clone(), &mut record).await);
        assert!(!sql.read_fault_pending(), "the readback was refused again");
        assert_eq!(reported(&mut follower).await, [incomplete(&lease)]);
        assert_eq!(published_commits(&resyncs).await, [true]);
        drop(shared);
        assert_eq!(
            published_commits(&resyncs).await,
            [true],
            "the followers are told once"
        );
        assert_eq!(reported(&mut follower).await, []);
        assert_eq!(
            stored_texts(&sql, &caller, &lease.run).await,
            ["never read back"]
        );
        sql.close().await.expect("close synthetic SQLite");
    }

    #[tokio::test]
    async fn a_gap_with_nothing_unsent_before_it_asks_for_no_read() {
        let (_root, _data, sql, _) = synthetic_sqlite();
        let record = seed(&sql).await;
        let (caller, lease) = fixture_lease(&record);
        let bus = Arc::new(EventBus::new());
        let resyncs = commits(&bus);
        let mut follower = bus.subscribe();
        let mut collector = Collector::default().publish_to(bus);

        let cut = collector.cut();
        assert_eq!(
            collector
                .keep(output(serde_json::json!("behind the cut")))
                .expect("count the line behind the cut"),
            None
        );
        sql.fail_next_read();
        collector
            .settle(Arc::new(sql.clone()), &caller, &lease)
            .await
            .expect("settle the counted gap");
        assert!(sql.read_fault_pending(), "no reader was asked for");
        cut.release();
        drop(collector);
        assert!(published_commits(&resyncs).await.is_empty());
        assert_eq!(reported(&mut follower).await, []);
        sql.close().await.expect("close synthetic SQLite");
    }

    /// A release route ends with a settlement and no drain.
    #[tokio::test]
    async fn a_released_run_with_unsent_lines_tells_followers_when_its_last_handle_goes() {
        let (_root, _data, sql, _) = synthetic_sqlite();
        let record = seed(&sql).await;
        let (caller, lease) = fixture_lease(&record);
        let bus = Arc::new(EventBus::new());
        let resyncs = commits(&bus);
        let mut follower = bus.subscribe();
        let mut collector = Collector::default().publish_to(bus);
        collector
            .push(output(serde_json::json!("never read back")))
            .expect("number the line");

        sql.fail_next_read();
        let cut = collector.cut();
        collector
            .settle(Arc::new(sql.clone()), &caller, &lease)
            .await
            .expect("settle before the release");
        assert!(!sql.read_fault_pending(), "the readback was refused");
        cut.release();
        assert!(
            published_commits(&resyncs).await.is_empty(),
            "a handle still stands, so a later attempt may send the line"
        );
        assert_eq!(reported(&mut follower).await, []);
        drop(collector);
        assert_eq!(reported(&mut follower).await, [incomplete(&lease)]);
        assert_eq!(published_commits(&resyncs).await, [true]);
        sql.close().await.expect("close synthetic SQLite");
    }

    #[tokio::test]
    async fn a_released_run_is_still_read_back_by_its_drain() {
        let (_root, _data, sql, _) = synthetic_sqlite();
        let mut record = seed(&sql).await;
        let (caller, lease) = fixture_lease(&record);
        let bus = Arc::new(EventBus::new());
        let resyncs = commits(&bus);
        let mut follower = bus.subscribe();
        let mut collector = Collector::default().publish_to(bus);
        collector
            .push(output(serde_json::json!("sent after the release")))
            .expect("number the line");

        sql.fail_next_read();
        let cut = collector.cut();
        collector
            .settle(Arc::new(sql.clone()), &caller, &lease)
            .await
            .expect("settle before the release");
        assert!(!sql.read_fault_pending(), "the readback was refused");
        cut.release();
        assert!(collector.drain(&sql, caller.clone(), &mut record).await);
        assert_eq!(texts(&follower.try_drain()), ["sent after the release"]);
        assert!(published_commits(&resyncs).await.is_empty());
        assert_eq!(reported(&mut follower).await, []);
        sql.close().await.expect("close synthetic SQLite");
    }

    /// Real admission: every reader is taken. A row above the inline text
    /// limit, over the retained writer.
    #[tokio::test]
    async fn a_large_row_is_still_masked_and_clipped_after_a_refused_read() {
        let (_root, _data, sql, _) = synthetic_sqlite();
        let record = seed(&sql).await;
        let (caller, lease) = fixture_lease(&record);
        let bus = Arc::new(EventBus::new());
        let mut follower = bus.subscribe();
        let make_collector = crate::orchestrator::lifecycle_v2::assembly::retainer(sql.clone());
        let mut collector = make_collector(&caller, &lease, 0)
            .expect("claim retained output")
            .publish_to(bus);
        let storage: Arc<dyn Storage> = Arc::new(sql.clone());
        collector
            .push(output(serde_json::json!({
                "api_token": "invented",
                "text": "é".repeat(70_000),
            })))
            .expect("number retained output");

        let readers = occupy_readers(&sql, &caller).await;
        // The attempt gives up after its budget, whatever the pool would wait.
        tokio::time::timeout(
            PUBLISH_BUDGET * 3,
            collector.settle(storage.clone(), &caller, &lease),
        )
        .await
        .expect("a busy read pool does not hold the settlement")
        .expect("settle retained output");
        assert!(follower.try_drain().is_empty());
        drop(readers);
        collector
            .settle(storage, &caller, &lease)
            .await
            .expect("settle again with nothing new");

        let sent = texts(&follower.try_drain());
        assert_eq!(sent, stored_texts(&sql, &caller, &lease.run).await);
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].chars().count(), MAX_BUS_DATA_LEN + 1);
        assert!(sent[0].contains("[redacted]") && !sent[0].contains("invented"));
        sql.close().await.expect("close synthetic SQLite");
    }

    #[tokio::test]
    async fn hosted_retained_output_follows_the_confirmed_rows_once() {
        let (_root, _data, sql, _) = synthetic_sqlite();
        let mut record = seed(&sql).await;
        let (caller, lease) = fixture_lease(&record);
        let bus = Arc::new(EventBus::new());
        let mut follower = bus.subscribe();
        let make_collector = crate::orchestrator::lifecycle_v2::assembly::retainer(sql.clone());
        let mut collector = make_collector(&caller, &lease, 0)
            .expect("claim retained output")
            .publish_to(bus);
        let shared = collector.share();
        let invented = "synthetic".repeat(2);
        collector
            .push(output(
                serde_json::json!({"api_token": invented, "text": "first"}),
            ))
            .expect("number retained output");
        assert!(follower.try_drain().is_empty());
        shared
            .settle(Arc::new(sql.clone()), &caller, &lease)
            .await
            .expect("settle retained output from the release route");
        let initial = follower.try_drain();
        let [event] = &initial[..] else {
            panic!("the follower must see the retained row once");
        };
        let view = sql
            .read(caller.clone())
            .await
            .expect("open committed snapshot");
        let rows = view
            .read_events(&lease.run, 0, 2)
            .await
            .expect("read the committed row");
        let [row] = &rows[..] else {
            panic!("one retained row must be committed");
        };
        assert_eq!(row.event.data["api_token"], "[redacted]");
        assert!(matches!(
            event.as_ref(),
            OrchestratorEvent::AgentOutput { run_id, agent_id, data }
                if run_id == &lease.run && agent_id == &lease.agent
                    && data == &row.event.data.to_string()
        ));
        drop(view);

        let cut = shared.cut();
        assert_eq!(
            collector
                .keep(output(serde_json::json!("behind the cut")))
                .expect("count the line behind the cut"),
            None
        );
        shared
            .settle(Arc::new(sql.clone()), &caller, &lease)
            .await
            .expect("settle the counted gap");
        cut.give_up();
        let exact = "é".repeat(MAX_BUS_DATA_LEN);
        collector
            .push(output(serde_json::json!(format!("{exact}界"))))
            .expect("number port tail output");
        assert!(follower.try_drain().is_empty());
        assert!(collector.drain(&sql, caller.clone(), &mut record).await);
        let tail = follower.try_drain();
        let [event] = &tail[..] else {
            panic!("the follower must see just the new output row");
        };
        let view = sql.read(caller.clone()).await.expect("open tail snapshot");
        let rows = view.read_events(&lease.run, 1, 2).await.expect("read tail");
        let [row] = &rows[..] else {
            panic!("the cut must leave a gap and one later row");
        };
        assert_eq!(row.seq, 3);
        assert_eq!(row.event.data, format!("{exact}界"));
        assert!(matches!(
            event.as_ref(),
            OrchestratorEvent::AgentOutput { data, .. } if data == &format!("{exact}…")
        ));
        drop(view);
        shared
            .settle(Arc::new(sql.clone()), &caller, &lease)
            .await
            .expect("repeat the settlement after final drain");
        assert!(follower.try_drain().is_empty());
        sql.close().await.expect("close synthetic SQLite");
    }

    #[tokio::test]
    async fn hosted_port_publication_distinguishes_unknown_commit_from_rollback() {
        use super::super::CommitFault;

        for fault in [
            CommitFault::RolledBackUnknown,
            CommitFault::CommittedUnknown,
        ] {
            let (_root, _data, sql, control) = synthetic_sqlite();
            let record = seed(&sql).await;
            let (caller, lease) = fixture_lease(&record);
            let bus = Arc::new(EventBus::new());
            let mut follower = bus.subscribe();
            let mut collector = Collector::default().publish_to(bus);
            collector
                .push(output(serde_json::json!("synthetic output")))
                .expect("number output");
            control.arm(fault).expect("arm the next writer commit");
            let settled = collector
                .settle(Arc::new(sql.clone()), &caller, &lease)
                .await;
            let view = sql
                .read(caller.clone())
                .await
                .expect("open committed snapshot");
            let rows = view
                .read_events(&lease.run, 0, 1)
                .await
                .expect("read output");
            let observed = follower.try_drain();
            if fault == CommitFault::RolledBackUnknown {
                settled.expect_err("the attempted event commit rolled back");
                assert!(rows.is_empty());
                assert!(observed.is_empty());
                drop(view);
                collector
                    .settle(Arc::new(sql.clone()), &caller, &lease)
                    .await
                    .expect("retry the rolled back event");
                assert_eq!(follower.try_drain().len(), 1);
            } else {
                settled.expect("commit evidence confirms the stored event");
                assert_eq!(rows.len(), 1);
                assert_eq!(observed.len(), 1);
                drop(view);
            }
            collector
                .settle(Arc::new(sql.clone()), &caller, &lease)
                .await
                .expect("confirm the already settled interval");
            assert!(follower.try_drain().is_empty());
            sql.close().await.expect("close synthetic SQLite");
        }
    }
}
