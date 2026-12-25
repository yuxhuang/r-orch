//! Final collector drain. Raw output is bounded; the terminal observation is not.
//!
//! R37 reaches the same inventory through [`Collector::share`] and keeps the
//! order seal, confirmed settlement, release (E534). One flush runs at a time,
//! and the next one starts at what it confirmed.
use super::*;
use crate::orchestrator::collect::custody::CustodyInventory;
use crate::run_events::RunEventSequence;
use orch_core::store::{CommitEvidence, ReadSnapshot, events::SequencedEvent, leases::Lease};
use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
};

const CAPACITY: usize = 256;
/// The greatest number that storage holds.
const MAX_SEQUENCE: u64 = i64::MAX as u64;

pub(in crate::orchestrator::lifecycle_v2) struct Collector {
    held: Arc<Mutex<Held>>,
    /// Held by a flush from its first read of `held` to its confirmation.
    turn: Arc<tokio::sync::Mutex<()>>,
}
struct Held {
    /// The run's high when this collector began. Every number it holds or
    /// drops is above it.
    began: u64,
    /// Every number up to here has its row or its gap in storage.
    settled: u64,
    intake: Intake,
    source: Source,
}
#[derive(Clone, Copy)]
enum Intake {
    Open,
    /// The cut (E481): lines are counted and get no number.
    Cut(u64),
    /// The release committed: what follows is not this run's record.
    Released,
}
enum Source {
    /// Rows kept here and written through the port.
    Port {
        rows: VecDeque<SequencedEvent>,
        numbers: RunEventSequence,
    },
    /// The retained writer's claim, which holds the counter and the rows.
    Claim {
        inventory: Arc<tokio::sync::Mutex<CustodyInventory>>,
        last: u64,
    },
}
impl Held {
    fn last(&self) -> u64 {
        match &self.source {
            Source::Port { numbers, .. } => numbers.last(),
            Source::Claim { last, .. } => *last,
        }
    }
    /// The run's greatest number, counting the lines behind a cut.
    fn high(&self) -> u64 {
        let counted = match self.intake {
            Intake::Cut(counted) => counted,
            _ => 0,
        };
        self.last().saturating_add(counted).min(MAX_SEQUENCE)
    }
}
/// The cut of one release attempt, ended by what storage holds. Dropped
/// without either end, the run stays cut.
pub(in crate::orchestrator::lifecycle_v2) struct Cut(Collector);
impl Cut {
    /// The lease is gone.
    pub(in crate::orchestrator::lifecycle_v2) fn release(self) {
        self.0.held().intake = Intake::Released;
    }
    /// The lease still stands, so the run goes on.
    pub(in crate::orchestrator::lifecycle_v2) fn give_up(self) {
        let mut held = self.0.held();
        let Intake::Cut(counted) = held.intake else {
            return;
        };
        // The counted lines take numbers that no row holds, so the next
        // settlement names them in a gap. A sealed claim accepts no further
        // row: on that side the run stays cut until its finish.
        if let Source::Port { numbers, .. } = &mut held.source {
            let high = numbers.last().saturating_add(counted).min(MAX_SEQUENCE);
            *numbers = RunEventSequence::resume(high, 0, 0);
            held.intake = Intake::Open;
        }
    }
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
impl Default for Collector {
    fn default() -> Self {
        Self::new(RunEventSequence::resume(0, 0, 0))
    }
}
impl Collector {
    /// `numbers` is the run's one counter (R61), resumed by the caller above
    /// what the store and the stop record already hold.
    pub(in crate::orchestrator::lifecycle_v2) fn new(numbers: RunEventSequence) -> Self {
        let high = numbers.last();
        Self::from_source(
            high,
            Source::Port {
                rows: VecDeque::new(),
                numbers,
            },
        )
    }
    /// The same run over the retained writer; `high` is what it was claimed at.
    pub(in crate::orchestrator::lifecycle_v2) fn retaining(
        inventory: CustodyInventory,
        high: u64,
    ) -> Self {
        Self::from_source(
            high,
            Source::Claim {
                inventory: Arc::new(tokio::sync::Mutex::new(inventory)),
                last: high,
            },
        )
    }
    fn from_source(high: u64, source: Source) -> Self {
        Self {
            held: Arc::new(Mutex::new(Held {
                began: high,
                settled: high,
                intake: Intake::Open,
                source,
            })),
            turn: Arc::default(),
        }
    }
    /// Another handle on the same inventory, for the release route.
    pub(in crate::orchestrator::lifecycle_v2) fn share(&self) -> Self {
        Self {
            held: self.held.clone(),
            turn: self.turn.clone(),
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
    /// The line's number, or `None` behind the cut.
    pub(in crate::orchestrator::lifecycle_v2) fn keep(
        &mut self,
        event: orch_domain::RunEvent,
    ) -> Result<Option<u64>> {
        let mut held = self.held();
        match &mut held.intake {
            Intake::Open => {}
            Intake::Cut(counted) => {
                *counted = counted.saturating_add(1);
                return Ok(None);
            }
            Intake::Released => return Ok(None),
        }
        match &mut held.source {
            Source::Port { rows, numbers } => {
                let row = numbers
                    .handover(event)
                    .map_err(|_| StoreError::CounterExhausted)?;
                let seq = row.seq;
                rows.push_back(row);
                if rows.len() > CAPACITY {
                    rows.pop_front();
                }
                Ok(Some(seq))
            }
            Source::Claim { inventory, last } => {
                // Only a settlement holds this lock, and only behind the cut.
                let mut inventory = inventory
                    .try_lock()
                    .map_err(|_| StoreError::Unrepresentable)?;
                *last = inventory.keep(event)?;
                Ok(Some(*last))
            }
        }
    }
    /// Rows and loss intervals that are still in memory.
    #[cfg(test)]
    pub(in crate::orchestrator::lifecycle_v2) fn inventory(&self) -> usize {
        let held = self.held();
        match &held.source {
            Source::Port { rows, .. } => rows.iter().filter(|row| row.seq > held.settled).count(),
            Source::Claim { inventory, .. } => inventory
                .try_lock()
                .map_or(usize::MAX, |inventory| inventory.held()),
        }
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
    /// Whether a retained claim still lacks a confirmed row or gap for a line
    /// of this run. A finish may not release the run before it has one.
    pub(in crate::orchestrator::lifecycle_v2) fn owes_settlement(&self) -> bool {
        let held = self.held();
        matches!(held.source, Source::Claim { .. })
            && (held.last() > held.settled || matches!(held.intake, Intake::Cut(1..)))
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
        if high > held.settled {
            record.event_gaps.push((held.settled, high - held.settled));
        }
    }

    /// Put a row or a gap in storage for every number given so far, while
    /// `lease` still stands. Nothing is consumed before storage has confirmed
    /// it. The flush applies its own confirmation in a task of its own: a
    /// caller that stops waiting withdraws nothing.
    pub(in crate::orchestrator::lifecycle_v2) async fn settle(
        &self,
        storage: Arc<dyn Storage>,
        caller: &Caller,
        lease: &Lease,
    ) -> Result<()> {
        let (collector, caller, lease) = (self.share(), caller.clone(), lease.clone());
        joined(tokio::spawn(async move {
            collector
                .write(
                    storage.as_ref(),
                    &caller,
                    &lease.run,
                    &lease.lineage,
                    lease.epoch,
                )
                .await
                .map(drop)
        }))
        .await
    }

    async fn write(
        &self,
        storage: &dyn Storage,
        caller: &Caller,
        run: &str,
        lineage: &str,
        epoch: u64,
    ) -> Result<Vec<(u64, u64)>> {
        let _turn = self.turn.lock().await;
        let (rows, after, last) = {
            let held = self.held();
            let (after, last) = (held.settled, held.last());
            if last == after {
                return Ok(Vec::new());
            }
            match &held.source {
                Source::Port { rows, .. } => {
                    (Ok(rows.iter().cloned().collect::<Vec<_>>()), after, last)
                }
                Source::Claim { inventory, .. } => (Err(inventory.clone()), after, last),
            }
        };
        let rows = match rows {
            Ok(rows) => rows,
            Err(inventory) => {
                inventory.lock().await.settle().await?;
                self.held().settled = last;
                return Ok(Vec::new());
            }
        };
        let gaps = holes(after, last, &rows);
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
        let staged_gaps = gaps.clone();
        storage
            .write_daemon_owned(
                caller.clone(),
                Lane::Events,
                Box::new(move |unit| {
                    // Also for gaps alone: the append is what checks the lease.
                    unit.append_events(&run, &lineage, epoch, &rows)?;
                    for (after, dropped) in staged_gaps {
                        unit.record_event_gap(&run, after, dropped)?;
                    }
                    proof.staged.store(true, Ordering::Release);
                    Ok(())
                }),
                evidence,
            )
            .await?;
        let mut held = self.held();
        held.settled = last;
        if let Source::Port { rows, .. } = &mut held.source {
            rows.retain(|row| row.seq > last);
        }
        Ok(gaps)
    }

    /// Called by the lifecycle's owned worker, never the disposable request wait.
    /// A failed settled flush becomes a captured gap before finish publication.
    /// `false`: the retained writer did not confirm its settlement, so the
    /// finish must not release the lease.
    pub(in crate::orchestrator::lifecycle_v2) async fn drain(
        self,
        storage: &dyn Storage,
        caller: Caller,
        record: &mut FinishRecord,
    ) -> bool {
        let (began, last, high, retained) = {
            let held = self.held();
            let retained = matches!(held.source, Source::Claim { .. });
            (held.began, held.last(), held.high(), retained)
        };
        if high == began {
            return true;
        }
        record.last_event_number = Some(high);
        match self
            .write(storage, &caller, &record.run, &record.lineage, record.epoch)
            .await
        {
            Ok(gaps) => {
                record.event_gaps.extend(gaps);
                if high > last {
                    record.event_gaps.push((last, high - last));
                }
            }
            // The claim is gone with its lease: the finish only fills in the
            // run, as it does over the port.
            Err(error) if retained && !matches!(error, StoreError::StaleEpoch) => return false,
            // The owned entry returned only after settlement. A known failed
            // flush cannot release the lease without its durable loss interval,
            // which starts where the last confirmed flush ended.
            Err(_) => {
                let settled = self.held().settled;
                record.event_gaps.push((settled, high - settled));
            }
        }
        true
    }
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
