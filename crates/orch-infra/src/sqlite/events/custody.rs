//! Disabled claim-local custody. The daemon owner serializes these transitions,
//! retains each admitted receipt, and polls it independently of release waiters.
//! The collector receives sequence numbers from this owner and gives them back
//! in order, as existing events or inclusive loss intervals. It never receives
//! a writer, a producer, or a caller capability. The same writer handle must
//! serve that producer and all custody plans. Release waiters carry a holder,
//! never the inventory or a receipt; neither caller withdrawal nor parking
//! drops a submitted job. Composition must bind the precheck and route unit
//! to the same trusted session and claim before calling these entry points.
use std::collections::{BTreeSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use orch_core::store::events::{AppendResult, SequencedEvent};
use orch_core::store::leases::Lease;
use orch_core::store::{Caller, StoreError};
use orch_domain::RunEvent;
use rusqlite::{Transaction, params};

use super::{
    EventBatch, EventProducer, EventProducerOptions, MAX_STORED, MaskedEvent, Rejected, Submission,
    SubmitFailure,
};
use crate::sqlite::{Result, SqliteError};

mod owner;
mod settlement;
mod stop;

pub use owner::{CustodyClaim, CustodyOwner, CustodyTail, RefusedRows};
pub use stop::StopReport;

const BATCH_ROWS: usize = 256;
const BATCH_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Span {
    first: u64,
    last: u64,
}

impl Span {
    fn new(first: u64, last: u64) -> Result<Self> {
        if first == 0 || first > last || last > MAX_STORED {
            return Err(damaged("invalid custody interval"));
        }
        Ok(Self { first, last })
    }

    fn len(self) -> u64 {
        self.last - self.first + 1
    }
}

fn damaged(reason: &'static str) -> SqliteError {
    SqliteError::EventCorrupt(reason.into())
}

fn stale() -> SqliteError {
    StoreError::StaleEpoch.into()
}

/// Construct only from the dispatcher-approved caller and the stored lease.
/// A snapshot precheck also verifies the session, key, revision and route.
#[derive(Clone)]
struct Claim {
    caller: Caller,
    lease: Lease,
}

impl Claim {
    fn held(&self, tx: &Transaction<'_>) -> Result<bool> {
        let lease = &self.lease;
        Ok(tx.query_row(
            "SELECT EXISTS (
                 SELECT 1 FROM leases
                 WHERE project_id=?1 AND task_id=?2 AND run_id=?3 AND agent_id=?4
                 AND lineage=?5 AND epoch=?6
             )",
            params![
                self.caller.project,
                lease.task,
                lease.run,
                lease.agent,
                lease.lineage,
                i64::try_from(lease.epoch).map_err(|_| stale())?
            ],
            |row| row.get(0),
        )?)
    }

    fn matches(&self, project: &str, lease: &Lease) -> bool {
        let held = &self.lease;
        project == self.caller.project
            && lease.task == held.task
            && lease.run == held.run
            && lease.agent == held.agent
            && lease.lineage == held.lineage
            && lease.epoch == held.epoch
    }

    fn check(&self, tx: &Transaction<'_>) -> Result<()> {
        if !self.held(tx)? {
            return Err(stale());
        }
        super::check_lease(
            tx,
            &self.caller,
            &self.lease.run,
            &self.lease.lineage,
            self.lease.epoch,
        )
        .map_err(super::execution)
    }

    fn batch(&self, events: Vec<MaskedEvent>) -> EventBatch {
        EventBatch {
            caller: self.caller.clone(),
            run: self.lease.run.clone(),
            lineage: self.lease.lineage.clone(),
            epoch: self.lease.epoch,
            events,
        }
    }
}

/// Immutable limits from the sole producer's construction. The fixed cost
/// depends on the claim as well as the row count.
struct Envelope {
    rows: usize,
    bytes: usize,
}

impl Envelope {
    fn for_producer(options: &EventProducerOptions) -> Self {
        Self {
            rows: options.queue_limit.min(BATCH_ROWS),
            bytes: options.byte_limit,
        }
    }

    fn partition(&self, claim: &Claim, events: Vec<SequencedEvent>) -> VecDeque<Piece> {
        let mut parts = VecDeque::new();
        let mut batch = claim.batch(Vec::new());
        let mut bytes = 0;
        // fixed_bytes includes the per-row term and the claim strings.
        for event in events {
            // Storage owns the row from here: it is masked once, and sizing,
            // splits, retries and the producer all take this form.
            let event = MaskedEvent::mask(event);
            let seq = event.seq;
            let size = event.encoded_len();
            batch.events.push(event);
            if batch.events.len() <= self.rows
                && size <= BATCH_BYTES - bytes
                && batch.fixed_bytes().saturating_add(bytes + size) <= self.bytes
            {
                bytes += size;
                continue;
            }
            let event = batch.events.pop().expect("just pushed");
            if !batch.events.is_empty() {
                parts.push_back(Piece::Offer(batch, false));
            }
            batch = claim.batch(vec![event]);
            bytes = size;
            if size > BATCH_BYTES
                || self.rows == 0
                || batch.fixed_bytes().saturating_add(bytes) > self.bytes
            {
                parts.push_back(Piece::Missing(Span {
                    first: seq,
                    last: seq,
                }));
                batch = claim.batch(Vec::new());
                bytes = 0;
            }
        }
        if !batch.events.is_empty() {
            parts.push_back(Piece::Offer(batch, false));
        }
        parts
    }
}

enum Piece {
    Offer(EventBatch, bool),
    Missing(Span),
}

struct Admitted {
    span: Span,
    receipt: Submission,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Intake {
    Open,
    Sealed,
    Degraded,
    Counted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Holder(u64);

struct Seal {
    high: u64,
    holders: BTreeSet<Holder>,
    settled: bool,
    releasing: Option<Holder>,
    after_sample: u64,
}

struct Custody {
    claim: Arc<Claim>,
    high: u64,
    handed: u64,
    seal: Option<Seal>,
    next_holder: u64,
    ended: bool,
    degraded: bool,
    pending: VecDeque<Piece>,
    admitted: Option<Admitted>,
    coverage: Option<settlement::Coverage>,
    reopening: Option<Span>,
    defect: bool,
    /// The stored high at admission, extended only by consecutive proofs.
    covered_through: u64,
    /// The ordered stop has begun; no number is given any more.
    stopped: bool,
    /// A captured interval still depends on the rows until the writer ends
    /// and Stop can publish. A late answer may advance the live floor.
    stop_captured: bool,
}

impl Custody {
    fn from_stored(claim: Claim, high: u64) -> Self {
        Self {
            claim: Arc::new(claim),
            high,
            handed: high,
            seal: None,
            next_holder: 0,
            ended: false,
            degraded: false,
            pending: VecDeque::new(),
            admitted: None,
            coverage: None,
            reopening: None,
            defect: false,
            covered_through: high,
            stopped: false,
            stop_captured: false,
        }
    }

    /// A sealed number carries no bytes. Once the release samples N, output
    /// is counted until commit or reopen. Returning None also covers exhaustion.
    fn number(&mut self) -> (Intake, Option<u64>) {
        if self.stopped || self.ended || self.high == MAX_STORED {
            return (Intake::Counted, None);
        }
        if let Some(seal) = &mut self.seal
            && seal.releasing.is_some()
        {
            seal.after_sample = seal.after_sample.saturating_add(1);
            return (Intake::Counted, None);
        }
        self.high += 1;
        let mode = if self.seal.is_some() {
            Intake::Sealed
        } else if self.degraded {
            Intake::Degraded
        } else {
            Intake::Open
        };
        (mode, Some(self.high))
    }

    fn handover(&self, span: Span) -> Result<()> {
        let limit = self.seal.as_ref().map_or(self.high, |seal| seal.high);
        if span.first != self.handed + 1
            || span.last > limit
            || !self.pending.is_empty()
            || self.admitted.is_some()
            || self.coverage.is_some()
        {
            return Err(damaged("unordered or concurrent custody handover"));
        }
        Ok(())
    }

    /// Everything that can refuse a row fragment, checked while the caller still
    /// has it. `None`: there is nothing to take.
    fn admits(&self, events: &[SequencedEvent]) -> Result<Option<Span>> {
        let (Some(first), Some(last)) = (events.first(), events.last()) else {
            return Ok(None);
        };
        let span = Span::new(first.seq, last.seq)?;
        self.handover(span)?;
        if events.len() > BATCH_ROWS
            || span.len() != events.len() as u64
            || events
                .iter()
                .enumerate()
                .any(|(offset, event)| event.seq != span.first + offset as u64)
        {
            return Err(damaged("invalid custody batch"));
        }
        Ok(Some(span))
    }

    #[cfg(test)]
    fn collect(&mut self, envelope: &Envelope, events: Vec<SequencedEvent>) -> Result<()> {
        if let Some(span) = self.admits(&events)? {
            self.take(envelope, span, events);
        }
        Ok(())
    }

    /// `span` is what `admits` returned for these events, with nothing between.
    fn take(&mut self, envelope: &Envelope, span: Span, events: Vec<SequencedEvent>) {
        if self.degraded {
            self.pending.push_back(Piece::Missing(span));
        } else {
            self.pending = envelope.partition(&self.claim, events);
        }
        self.handed = span.last;
    }

    fn loss(&mut self, span: Span) -> Result<()> {
        self.handover(span)?;
        self.handed = span.last;
        self.pending.push_back(Piece::Missing(span));
        Ok(())
    }

    fn missing(&mut self, span: Span) {
        self.coverage = Some(settlement::Coverage::Missing(span));
    }

    fn drive(&mut self, producer: &EventProducer) {
        self.offer_next(|batch| producer.submit(batch));
    }

    /// One physical call site. Refused pieces retain their attempt bit through
    /// splitting and retry scheduling. No receipt is moved out across an await.
    fn offer_next(
        &mut self,
        offer: impl FnOnce(EventBatch) -> std::result::Result<Submission, Rejected>,
    ) {
        if self.admitted.is_some()
            || self.defect
            || self.reopening.is_some()
            || self.coverage.is_some()
        {
            return;
        }
        let Some(piece) = self.pending.pop_front() else {
            return;
        };
        let (batch, refused) = match piece {
            Piece::Missing(span) => {
                self.missing(span);
                return;
            }
            Piece::Offer(batch, refused) => (batch, refused),
        };
        let span = Span {
            first: batch.events[0].seq,
            last: batch.events[batch.events.len() - 1].seq,
        };
        let sealed = self.seal.is_some();
        if self.degraded || (sealed && refused) {
            self.missing(span);
            return;
        }
        match offer(batch) {
            Ok(receipt) => self.admitted = Some(Admitted { span, receipt }),
            Err(Rejected::Full(batch)) if !sealed => {
                self.pending.push_front(Piece::Offer(*batch, true));
            }
            Err(Rejected::TooLarge(mut batch)) if !sealed && batch.events.len() > 1 => {
                let tail = batch.events.split_off(batch.events.len() / 2);
                self.pending
                    .push_front(Piece::Offer(self.claim.batch(tail), true));
                self.pending.push_front(Piece::Offer(*batch, true));
            }
            Err(Rejected::Closed(_, _)) => {
                self.degraded = true;
                self.missing(span);
            }
            Err(Rejected::Full(_) | Rejected::TooLarge(_)) => self.missing(span),
        }
    }

    fn poll_receipt(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let Some(admitted) = &mut self.admitted else {
            return Poll::Ready(());
        };
        let Poll::Ready(answer) = Pin::new(&mut admitted.receipt).poll(cx) else {
            return Poll::Pending;
        };
        let span = admitted.span;
        self.admitted = None;
        self.answer(span, answer);
        Poll::Ready(())
    }

    fn answer(&mut self, span: Span, answer: std::result::Result<AppendResult, SubmitFailure>) {
        let (prefix, missing) = match answer {
            Ok(prefix) => (prefix, 0),
            Err(failure) if failure.outcome_unknown => {
                // Once the producer discards the encoded plan, only presence
                // can prove coverage. No further bytes are admitted.
                self.coverage = Some(settlement::Coverage::Unknown(span));
                self.degraded = true;
                return;
            }
            Err(failure) => (failure.committed, failure.not_stored),
        };
        if prefix.skipped != 0 || prefix.stored.checked_add(missing) != Some(span.len() as usize) {
            self.defect = true;
            return;
        }
        // With no skips the producer's ordered commit answers identify the
        // exact prefix. The rest still needs a gap or a presence proof.
        let first_missing = span.first + prefix.stored as u64;
        if prefix.stored != 0 {
            self.confirm(Span {
                first: span.first,
                last: first_missing - 1,
            });
        }
        if missing != 0 {
            self.missing(Span {
                first: first_missing,
                last: span.last,
            });
        }
    }

    fn confirm(&mut self, span: Span) {
        if span.first == self.covered_through + 1 {
            self.covered_through = span.last;
        }
    }

    /// Call only from the successful branch of the authorized precheck. The
    /// precheck passes the exact selected claim, never just a run identifier.
    fn join(&mut self, checked: Option<(&str, &Lease)>) -> Result<Holder> {
        let exact = checked.is_some_and(|(project, lease)| self.claim.matches(project, lease));
        if !exact || self.ended {
            return Err(stale());
        }
        self.next_holder += 1;
        let holder = Holder(self.next_holder);
        let seal = self.seal.get_or_insert_with(|| Seal {
            high: self.high,
            holders: BTreeSet::new(),
            settled: false,
            releasing: None,
            after_sample: 0,
        });
        seal.holders.insert(holder);
        Ok(holder)
    }

    /// The owner settles the active fragment as soon as its outcome requires
    /// coverage. The collector keeps that fragment's slot through the proof.
    fn fragment_plan(&self) -> Option<settlement::Plan> {
        if self.defect || self.admitted.is_some() {
            return None;
        }
        let coverage = self.coverage?;
        Some(settlement::Plan {
            claim: self.claim.clone(),
            cut: settlement::Cut::Fragment(coverage),
            coverage: Some(coverage),
        })
    }

    fn fragment_settled(&mut self, proof: settlement::Proof) -> Result<()> {
        if !Arc::ptr_eq(&self.claim, &proof.claim)
            || Some(proof.cut) != self.coverage.map(settlement::Cut::Fragment)
        {
            return Err(stale());
        }
        self.confirm_coverage();
        self.coverage = None;
        Ok(())
    }

    fn confirm_coverage(&mut self) {
        if let Some(settlement::Coverage::Missing(span) | settlement::Coverage::Unknown(span)) =
            self.coverage
        {
            self.confirm(span);
        }
    }

    fn settlement(&self) -> Result<settlement::Plan> {
        let Some(seal) = &self.seal else {
            return Err(damaged("claim has no cutoff"));
        };
        if self.defect
            || self.admitted.is_some()
            || self.reopening.is_some()
            || !self.pending.is_empty()
            || self.handed != seal.high
        {
            return Err(damaged("custody still has unsettled inventory"));
        }
        Ok(settlement::Plan {
            claim: self.claim.clone(),
            cut: settlement::Cut::Release(seal.high),
            coverage: self.coverage,
        })
    }

    fn settled(&mut self, proof: settlement::Proof) -> Result<()> {
        if !Arc::ptr_eq(&self.claim, &proof.claim) {
            return Err(stale());
        }
        let seal = self.seal.as_mut().ok_or_else(stale)?;
        if proof.cut != settlement::Cut::Release(seal.high) {
            return Err(stale());
        }
        seal.settled = true;
        // A release proof settles the outstanding span, if any. Its high
        // alone is a cutoff and does not prove the preceding numbers.
        self.confirm_coverage();
        self.coverage = None;
        self.reopen_if_unheld();
        Ok(())
    }

    fn release(&mut self, holder: Holder, route: Route) -> Result<Release> {
        let seal = self.seal.as_mut().ok_or_else(stale)?;
        if !seal.settled || !seal.holders.contains(&holder) || seal.releasing.is_some() {
            return Err(damaged("release has no available settled cutoff"));
        }
        seal.releasing = Some(holder);
        Ok(Release {
            holder,
            route,
            claim: self.claim.clone(),
            post_cut: (self.high > seal.high).then_some(Span {
                first: seal.high + 1,
                last: self.high,
            }),
        })
    }

    /// Unknown holds its slot until the unit is final and the route reconciles
    /// it. Lease still held at the exact epoch is proof of noncommit. Otherwise
    /// the route must prove the original outcome using its durable evidence.
    fn resolve(&mut self, holder: Holder, outcome: Outcome) -> Result<()> {
        let seal = self.seal.as_mut().ok_or_else(stale)?;
        if seal.releasing != Some(holder) {
            return Err(stale());
        }
        match outcome {
            Outcome::Unknown => return Ok(()),
            Outcome::Committed => {
                let cutoff = seal.high;
                if self.high > cutoff {
                    // The release unit records exactly this post-cut gap.
                    self.confirm(Span {
                        first: cutoff + 1,
                        last: self.high,
                    });
                }
                self.ended = true;
                self.seal = None;
                return Ok(());
            }
            Outcome::Noncommit => {
                self.high = self.high.saturating_add(seal.after_sample).min(MAX_STORED);
                seal.after_sample = 0;
                seal.releasing = None;
                seal.holders.remove(&holder);
            }
        }
        self.reopen_if_unheld();
        Ok(())
    }

    /// A pause found another selected claim before it could make any change.
    /// Keep this holder and its cutoff for the next selection attempt.
    fn retry_pause_selection(&mut self, holder: Holder) -> Result<()> {
        let seal = self.seal.as_mut().ok_or_else(stale)?;
        if seal.releasing != Some(holder) {
            return Err(stale());
        }
        self.high = self.high.saturating_add(seal.after_sample).min(MAX_STORED);
        seal.after_sample = 0;
        seal.releasing = None;
        Ok(())
    }

    /// Inspect a fresh snapshot only after the release writer reached finality.
    /// The route supplies scoped durable proof for its original key and run.
    /// Missing or unreadable evidence never proves a noncommit.
    fn reconcile_release(
        &self,
        holder: Holder,
        tx: &Transaction<'_>,
        committed: impl FnOnce(&Transaction<'_>) -> Result<bool>,
    ) -> Result<Outcome> {
        if self.seal.as_ref().and_then(|seal| seal.releasing) != Some(holder) {
            return Err(stale());
        }
        let lineage: String = tx.query_row(
            "SELECT value FROM daemon_config WHERE key='lineage'",
            [],
            |row| row.get(0),
        )?;
        if lineage == self.claim.lease.lineage && self.claim.held(tx)? {
            Ok(Outcome::Noncommit)
        } else if committed(tx)? {
            Ok(Outcome::Committed)
        } else {
            Ok(Outcome::Unknown)
        }
    }

    /// Withdrawal is allowed only before that holder has submitted.
    fn withdraw(&mut self, holder: Holder) -> Result<()> {
        let seal = self.seal.as_mut().ok_or_else(stale)?;
        if seal.releasing == Some(holder) || !seal.holders.remove(&holder) {
            return Err(stale());
        }
        self.reopen_if_unheld();
        Ok(())
    }

    fn reopen_if_unheld(&mut self) {
        let Some(seal) = self
            .seal
            .as_ref()
            .filter(|seal| seal.settled && seal.holders.is_empty())
        else {
            return;
        };
        let cutoff = seal.high;
        self.seal = None;
        if self.high > cutoff {
            let span = Span {
                first: cutoff + 1,
                last: self.high,
            };
            self.reopening = Some(span);
            self.handed = self.high;
        }
    }

    /// Seal loss from a known noncommit is a separate closed interval. The
    /// owner settles it before the resumed collector can offer any bytes.
    fn reopen_plan(&self) -> Option<settlement::Plan> {
        self.reopening.map(|span| settlement::Plan {
            claim: self.claim.clone(),
            cut: settlement::Cut::Reopen(span),
            coverage: Some(settlement::Coverage::Missing(span)),
        })
    }

    fn reopened(&mut self, proof: settlement::Proof) -> Result<()> {
        let settlement::Cut::Reopen(span) = proof.cut else {
            return Err(stale());
        };
        if !Arc::ptr_eq(&self.claim, &proof.claim) || self.reopening != Some(span) {
            return Err(stale());
        }
        self.confirm(span);
        self.reopening = None;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Committed,
    Noncommit,
    Unknown,
}

#[derive(Clone, Copy, Debug)]
enum Route {
    Finish,
    ReleasedOnlyFinish,
    PermanentFailure,
    OwnedClosure,
    UnownedClosure,
    StartupClosure,
    Cancel,
    Pause,
    Expiry,
    Restore,
}

struct Release {
    holder: Holder,
    route: Route,
    claim: Arc<Claim>,
    post_cut: Option<Span>,
}

impl Release {
    /// Consume inside the route's own writer unit. The caller returns any
    /// noncommit as an error so all staged changes roll back together. The
    /// route rechecks its session, key, revision, and selection in that unit.
    fn apply(
        self,
        tx: &Transaction<'_>,
        change: impl FnOnce(&Transaction<'_>, Route) -> Result<()>,
    ) -> Result<Holder> {
        self.claim.check(tx)?;
        change(tx, self.route)?;
        self.record_release(tx)?;
        Ok(self.holder)
    }

    fn record_release(&self, tx: &Transaction<'_>) -> Result<()> {
        if self.claim.held(tx)? {
            return Err(damaged("release unit retained the claim"));
        }
        if let Some(span) = self.post_cut {
            settlement::record(tx, &self.claim, span)?;
        }
        Ok(())
    }
}

enum Pause {
    Applied,
    Collect(Vec<Claim>),
}

/// The route reselects inside the writer unit. The trusted selector gives the
/// subset with inventory in this daemon generation. Any new claim is sealed
/// only after this unit proves it wrote nothing, outside the gate.
fn pause(
    tx: &Transaction<'_>,
    releases: &[Release],
    select: impl FnOnce(&Transaction<'_>) -> Result<Vec<Claim>>,
    change: impl FnOnce(&Transaction<'_>) -> Result<()>,
) -> Result<Pause> {
    let selected = select(tx)?;
    let missing: Vec<_> = selected
        .iter()
        .filter(|claim| {
            !releases
                .iter()
                .any(|release| release.claim.matches(&claim.caller.project, &claim.lease))
        })
        .cloned()
        .collect();
    if !missing.is_empty() {
        return Ok(Pause::Collect(missing));
    }
    for release in releases {
        if !matches!(release.route, Route::Pause)
            || !selected
                .iter()
                .any(|claim| release.claim.matches(&claim.caller.project, &claim.lease))
        {
            return Err(stale());
        }
        release.claim.check(tx)?;
    }
    change(tx)?;
    for release in releases {
        release.record_release(tx)?;
    }
    Ok(Pause::Applied)
}

/// Call from all three deleting units, beside the actual delete. A lease in
/// any state protects the run, including when another claim shares its run id.
fn prune(
    tx: &Transaction<'_>,
    project: &str,
    run: &str,
    delete: impl FnOnce() -> Result<usize>,
) -> Result<usize> {
    let leased: bool = tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM leases WHERE project_id=?1 AND run_id=?2)",
        params![project, run],
        |row| row.get(0),
    )?;
    if leased { Ok(0) } else { delete() }
}

/// Collector entry: construct the original sequence exactly once.
fn numbered(seq: u64, event: RunEvent) -> SequencedEvent {
    SequencedEvent { seq, event }
}

#[cfg(test)]
mod tests;
