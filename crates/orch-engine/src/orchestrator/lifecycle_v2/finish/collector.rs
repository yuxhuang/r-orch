//! Final collector drain. Raw output is bounded; the terminal observation is not.
//!
//! R37 reaches the same inventory through [`Collector::share`] and keeps the
//! order seal, confirmed settlement, release (E534). One flush runs at a time,
//! and the next one starts at what it confirmed.
use super::*;
use crate::orchestrator::collect::custody::CustodyInventory;
use crate::orchestrator::lifecycle_v2::start::same_lease;
use crate::run_events::RunEventSequence;
use orch_core::store::{
    CommitEvidence, ReadSnapshot, StorageExt, events::SequencedEvent, leases::Lease,
};
use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

const CAPACITY: usize = 256;
/// The greatest number that storage holds.
const MAX_SEQUENCE: u64 = i64::MAX as u64;

pub(in crate::orchestrator::lifecycle_v2) struct Collector {
    held: Arc<Mutex<Held>>,
    /// Held by a flush from its first read of `held` to its confirmation.
    turn: Arc<tokio::sync::Mutex<()>>,
    #[cfg(test)]
    sample_hook: Arc<Mutex<Option<SampleHook>>>,
}
#[cfg(test)]
type SampleHook = Box<dyn FnMut(&Collector, bool) -> Result<()> + Send>;

struct Held {
    /// The run's high when this collector began. Every number it holds or
    /// drops is above it.
    began: u64,
    /// Every number up to here has its row or its gap in storage.
    settled: u64,
    intake: Intake,
    /// SQLite's initial inventory, kept through any unconfirmed settlement.
    claim: Option<Claim>,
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
    last: u64,
    accepts_output: bool,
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
        if self
            .offered
            .is_some_and(|(after, dropped)| after.saturating_add(dropped) <= end)
        {
            self.offered = None;
        }
        self.rows.retain(|row| row.seq > end);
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
            held.numbers = RunEventSequence::resume(held.high(), 0, 0);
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
        Self::with_claim(numbers, None)
    }
    /// The same run over the retained writer; `high` is what it was claimed at.
    pub(in crate::orchestrator::lifecycle_v2) fn retaining(
        inventory: CustodyInventory,
        high: u64,
    ) -> Self {
        Self::with_claim(
            RunEventSequence::resume(high, 0, 0),
            Some(Claim {
                inventory: Arc::new(tokio::sync::Mutex::new(inventory)),
                last: high,
                accepts_output: true,
            }),
        )
    }
    fn with_claim(numbers: RunEventSequence, claim: Option<Claim>) -> Self {
        let high = numbers.last();
        Self {
            held: Arc::new(Mutex::new(Held {
                began: high,
                settled: high,
                intake: Intake::Open,
                claim,
                numbers,
                rows: VecDeque::new(),
                offered: None,
            })),
            turn: Arc::default(),
            #[cfg(test)]
            sample_hook: Arc::default(),
        }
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
    /// The line's number, or `None` behind the cut.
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
            claim.last = inventory.keep(event)?;
            return Ok(Some(claim.last));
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
        let (collector, caller, lease) = (self.share(), caller.clone(), lease.clone());
        joined(tokio::spawn(async move {
            let _turn = collector.turn.lock().await;
            if !collector
                .resolve_sample(storage.as_ref(), &caller, &lease)
                .await?
            {
                return Err(StoreError::StaleEpoch);
            }
            match collector.account(storage.as_ref(), &caller, &lease).await {
                Err(StoreError::StaleEpoch) => Err(refused(storage.as_ref(), caller, lease).await),
                settled => settled,
            }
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
            self.held().confirm(after + dropped);
        }
        Ok(())
    }

    /// Only a failed claim settlement leaves the original inventory unsettled.
    /// The port tail starts where the claim ends.
    async fn write_claim(&self) -> Result<()> {
        let pending = {
            let mut held = self.held();
            let settled = held.settled;
            held.claim.as_mut().and_then(|claim| {
                claim.accepts_output = false;
                (claim.last > settled).then(|| (claim.inventory.clone(), claim.last))
            })
        };
        if let Some((inventory, last)) = pending {
            inventory.lock().await.settle().await?;
            self.held().confirm(last);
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
        let answer = self.resolve_sample(storage, &caller, &lease).await;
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
                    refused(storage, caller, lease).await,
                    StoreError::StaleEpoch
                );
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        let mut delay = Duration::from_millis(25);
        let written = loop {
            let result = self
                .write_port(storage, &caller, &lease.run, &lease.lineage, lease.epoch)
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
