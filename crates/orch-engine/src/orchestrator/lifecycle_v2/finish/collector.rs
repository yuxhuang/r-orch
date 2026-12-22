//! Final collector drain. Raw output is bounded; the terminal observation is not.
use super::*;
use crate::run_events::RunEventSequence;
use orch_core::store::{CommitEvidence, ReadSnapshot, events::SequencedEvent};
use std::{
    collections::VecDeque,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

const CAPACITY: usize = 256;
pub(in crate::orchestrator::lifecycle_v2) struct Collector {
    rows: VecDeque<SequencedEvent>,
    /// The run's high when this collector began. Every number it holds or
    /// drops is above it.
    after: u64,
    numbers: RunEventSequence,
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
        Self {
            rows: VecDeque::new(),
            after: numbers.last(),
            numbers,
        }
    }
    pub(in crate::orchestrator::lifecycle_v2) fn last_sequence(&self) -> u64 {
        self.numbers.last()
    }
    #[cfg(test)]
    pub(in crate::orchestrator::lifecycle_v2) fn after(sequence: u64) -> Self {
        Self::new(RunEventSequence::resume(sequence, 0, 0))
    }
    pub(in crate::orchestrator::lifecycle_v2) fn push(
        &mut self,
        event: orch_domain::RunEvent,
    ) -> Result<()> {
        let row = self
            .numbers
            .handover(event)
            .map_err(|_| StoreError::CounterExhausted)?;
        self.rows.push_back(row);
        if self.rows.len() > CAPACITY {
            self.rows.pop_front();
        }
        Ok(())
    }
    /// A refused queue cannot retain unbounded raw output, but it must retain
    /// the exact loss facts with the finish before dropping that output.
    pub(in crate::orchestrator::lifecycle_v2) fn capture_loss(&self, record: &mut FinishRecord) {
        let last = self.last_sequence();
        if last > self.after {
            record.last_event_number = Some(last);
            record.event_gaps.push((self.after, last - self.after));
        }
    }

    /// Called by the lifecycle's owned worker, never the disposable request wait.
    /// A failed settled flush becomes a captured gap before finish publication.
    pub(in crate::orchestrator::lifecycle_v2) async fn drain(
        self,
        storage: &dyn Storage,
        caller: Caller,
        record: &mut FinishRecord,
    ) {
        let last = self.last_sequence();
        if last == self.after {
            return;
        }
        record.last_event_number = Some(last);
        let rows: Vec<_> = self.rows.into_iter().collect();
        let first = rows.first().expect("nonempty final collector").seq;
        let gap = (first > self.after + 1).then_some((self.after, first - self.after - 1));
        let evidence = Arc::new(CollectorEvidence {
            caller: caller.clone(),
            run: record.run.clone(),
            sequences: rows.iter().map(|r| r.seq).collect(),
            gap,
            staged: AtomicBool::new(false),
        });
        let proof = evidence.clone();
        let run = record.run.clone();
        let lineage = record.lineage.clone();
        let epoch = record.epoch;
        let result = storage
            .write_daemon_owned(
                caller,
                Lane::Events,
                Box::new(move |unit| {
                    unit.append_events(&run, &lineage, epoch, &rows)?;
                    if let Some((after, dropped)) = gap {
                        unit.record_event_gap(&run, after, dropped)?;
                    }
                    proof.staged.store(true, Ordering::Release);
                    Ok(())
                }),
                evidence,
            )
            .await;
        if result.is_err() {
            // The owned entry returned only after settlement. A known failed
            // flush cannot release the lease without its durable loss interval.
            record.event_gaps.push((self.after, last - self.after));
        } else if let Some(gap) = gap {
            record.event_gaps.push(gap);
        }
    }
}
struct CollectorEvidence {
    caller: Caller,
    run: String,
    sequences: Vec<u64>,
    gap: Option<(u64, u64)>,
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
        if let Some((after, dropped)) = self.gap {
            let gaps = snapshot.read_event_gaps(&self.run).await?;
            if let Some(actual) = gaps.iter().find(|g| g.after_seq == after) {
                if actual.dropped != dropped {
                    return Err(StoreError::Unrepresentable);
                }
            } else {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
