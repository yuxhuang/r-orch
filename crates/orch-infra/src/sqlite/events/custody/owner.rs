//! The custody owner (T16): the one retained producer of a writer, each claim's
//! inventory, and a task per handed-over fragment that carries it to rows or
//! gaps whether or not anyone waits.
//!
//! Disabled: a storage hands out its one owner
//! ([`SqliteStorage::custody_owner`]) and nothing in production asks for it. The
//! release entry points of custody are not reachable through it.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::future::poll_fn;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use orch_core::store::events::{EventGap, SequencedEvent};
use orch_core::store::leases::Lease;
use orch_core::store::{Caller, Result, StoreError};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use super::{Claim, Custody, Envelope, MAX_STORED, Span, settlement, stop};
use crate::data_dir::{DataDir, stop_record::StopRange};
use crate::sqlite::events::{EventProducer, EventProducerOptions, ProducerHeld};
use crate::sqlite::{SqliteError, SqliteStorage, WriterHandle};

/// The pause before a refused submission is made again.
const FIRST_WAIT: Duration = Duration::from_millis(5);
const LONGEST_WAIT: Duration = Duration::from_millis(100);

fn backend(message: &str) -> StoreError {
    StoreError::Backend(orch_core::Error::other(message.to_owned()))
}

/// Backend text goes no further.
fn port(error: SqliteError) -> StoreError {
    match error {
        SqliteError::Store(error) => error,
        _ => backend("SQLite custody failed"),
    }
}

/// Rows refused before anything was taken, as they were handed over.
#[derive(Debug)]
pub struct RefusedRows {
    pub error: StoreError,
    pub rows: Vec<SequencedEvent>,
}

type Inventory = Arc<Mutex<Custody>>;

#[derive(Default)]
struct TailState {
    /// Highest tail sequence number given out by the engine for this run.
    high: u64,
    /// Highest sequence number durably confirmed in storage for this tail.
    confirmed_through: u64,
    /// Set atomically under the registry lock when Stop captures an unconfirmed
    /// tail interval, pinning prune protection until reopen even if a late
    /// confirmation arrives before Stop's final read.
    stop_captured: bool,
}

#[derive(Default)]
struct Registry {
    stopped: bool,
    /// By project and run. An inventory stays here when its handle is dropped,
    /// so no second counter can start for the run.
    claims: HashMap<(String, String), Inventory>,
    /// Retained engine tails allocated after an abandoned release, fenced under
    /// the same exclusion as `stopped` and prune protection.
    tails: HashMap<(String, String), TailState>,
}

/// Handle binding one run's post-release engine tail to the custody owner's
/// cutoff and prune exclusion without holding any lock across an `.await`.
#[derive(Clone)]
pub struct CustodyTail {
    registry: Arc<Mutex<Registry>>,
    project: String,
    run: String,
}

impl CustodyTail {
    /// Admit entry into the abandoned-release tail path under the same
    /// exclusion as Stop cutoff. Returns `false` once Stop cutoff has run.
    pub fn enter_tail(&self, high: u64, confirmed_through: u64) -> bool {
        let mut registry = lock(&self.registry);
        if registry.stopped {
            return false;
        }
        let state = registry
            .tails
            .entry((self.project.clone(), self.run.clone()))
            .or_default();
        state.confirmed_through = state.confirmed_through.max(confirmed_through);
        state.high = state.high.max(high).max(state.confirmed_through);
        true
    }

    /// Admit one new tail sequence number under the same exclusion as Stop
    /// cutoff. Returns `false` once Stop cutoff has run.
    pub fn admit_number(&self, next: u64) -> bool {
        let mut registry = lock(&self.registry);
        if registry.stopped {
            return false;
        }
        let state = registry
            .tails
            .entry((self.project.clone(), self.run.clone()))
            .or_default();
        state.high = state.high.max(next);
        true
    }

    /// Advance durable confirmation of the tail after a confirmed storage write
    /// or gap. Preserves `stop_captured` if Stop has already captured this tail.
    pub fn confirm_through(&self, end: u64) {
        let mut registry = lock(&self.registry);
        if let Some(state) = registry
            .tails
            .get_mut(&(self.project.clone(), self.run.clone()))
        {
            state.confirmed_through = state.confirmed_through.max(end);
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One for each storage. The storage, its writer and the producer built here
/// serve every claim.
pub struct CustodyOwner {
    storage: SqliteStorage,
    producer: Arc<EventProducer>,
    writer: WriterHandle,
    options: EventProducerOptions,
    registry: Arc<Mutex<Registry>>,
    stop_started: AtomicBool,
}

impl CustodyOwner {
    /// `writer` must be the writer of `storage`. Needs a Tokio runtime. Outside
    /// tests only the storage's accessor calls this. Refused once the writer
    /// has had another producer.
    pub(in crate::sqlite) fn new(
        storage: SqliteStorage,
        writer: WriterHandle,
        options: EventProducerOptions,
    ) -> std::result::Result<Self, ProducerHeld> {
        Ok(Self {
            producer: Arc::new(EventProducer::try_new(storage.clone(), options.clone())?),
            storage,
            writer,
            options,
            registry: Arc::default(),
            stop_started: AtomicBool::new(false),
        })
    }

    /// Take custody of one run. The caller was approved by the dispatcher,
    /// `lease` is the stored one and `high` is the run's stored high. A run that
    /// this owner already holds is refused.
    pub fn claim(&self, caller: &Caller, lease: &Lease, high: u64) -> Result<CustodyClaim> {
        if high > MAX_STORED {
            return Err(StoreError::Unrepresentable);
        }
        let mut registry = lock(&self.registry);
        if registry.stopped {
            return Err(backend("custody has stopped"));
        }
        let key = (caller.project.clone(), lease.run.clone());
        let Entry::Vacant(slot) = registry.claims.entry(key) else {
            return Err(backend("custody already holds this run"));
        };
        let claim = Claim {
            caller: caller.clone(),
            lease: lease.clone(),
        };
        let state = Arc::new(Mutex::new(Custody::from_stored(claim, high)));
        slot.insert(state.clone());
        Ok(CustodyClaim {
            state,
            registry: self.registry.clone(),
            project: caller.project.clone(),
            run: lease.run.clone(),
            producer: self.producer.clone(),
            writer: self.writer.clone(),
            envelope: Envelope::for_producer(&self.options),
            driving: None,
        })
    }

    /// Checked by retention on the writer. Neither lookup nor inventory
    /// inspection waits for a writer receipt, and the locks do not nest.
    pub(in crate::sqlite) fn protects_from_prune(&self, project: &str, run: &str) -> bool {
        let key = (project.to_owned(), run.to_owned());
        let (inventory, tail_protected) = {
            let registry = lock(&self.registry);
            let tail_protected = registry
                .tails
                .get(&key)
                .is_some_and(|tail| tail.stop_captured || tail.confirmed_through < tail.high);
            (registry.claims.get(&key).cloned(), tail_protected)
        };
        if tail_protected {
            return true;
        }
        inventory.is_some_and(|inventory| {
            let claim = lock(&inventory);
            claim.stop_captured || claim.covered_through < claim.high
        })
    }

    /// Submit through this owner's producer without starting the receipt poller.
    #[cfg(test)]
    pub(super) fn submit_fragment_for_test(&self, claim: &CustodyClaim) {
        lock(&claim.state).drive(&self.producer);
    }

    /// Stop intake and end the producer by `deadline`. What claims hand over
    /// afterwards is covered by gaps. `true`: this call saw the drain complete
    /// no later than `deadline`. `false`: it did not: the producer had to be
    /// ended, had stopped on a failure, was seen too late, or an earlier call
    /// had taken it. After either answer the writer admits no other producer.
    pub async fn close(&self, deadline: Instant) -> bool {
        self.producer.close_by(deadline).await
    }

    /// Stop this owner's storage in order, recording missing event numbers
    /// before giving up the storage. `data` is the directory of this storage.
    /// The caller keeps it alive for publication and starts retries after the
    /// previous stop answers.
    /// Tail ranges must name numbers given by the engine after custody.
    /// On the first stop, wait after answered publication for the reads and
    /// owners to finish, up to their deadline and the stop bound. Pass `None`
    /// when they are already done. A dropped signal waits for the deadline.
    pub async fn stop(
        &self,
        data: Arc<DataDir>,
        tails: &[StopRange],
        drain: Instant,
        bound: Instant,
        reads_done: Option<(Instant, oneshot::Receiver<()>)>,
    ) -> stop::StopReport {
        let first_stop = !self.stop_started.swap(true, Ordering::Relaxed);
        stop::stop(
            &self.storage,
            &self.producer,
            |report| self.cutoff(tails, report),
            data,
            stop::StopTiming {
                drain,
                bound,
                reads_done: reads_done.filter(|_| first_stop),
            },
        )
        .await
    }

    pub(super) fn cutoff(
        &self,
        tails: &[StopRange],
        report: &mut stop::StopReport,
    ) -> Vec<stop::Given> {
        let (claims, tracked_tails, tail_claims) = {
            let mut registry = lock(&self.registry);
            registry.stopped = true;
            let mut tracked_tails = Vec::new();
            let tail_keys: Vec<(String, String)> = registry.tails.keys().cloned().collect();
            for key in tail_keys {
                let captured = registry.tails.get_mut(&key).and_then(|tail| {
                    if tail.confirmed_through < tail.high {
                        tail.stop_captured = true;
                        Some((tail.confirmed_through + 1, tail.high))
                    } else {
                        None
                    }
                });
                if let Some((first, last)) = captured {
                    let claim = registry.claims.get(&key).cloned();
                    tracked_tails.push((key, claim, first, last));
                }
            }
            let tail_claims: Vec<_> = tails
                .iter()
                .map(|tail| {
                    registry
                        .claims
                        .get(&(tail.project.clone(), tail.run.clone()))
                        .cloned()
                })
                .collect();
            (
                registry.claims.values().cloned().collect::<Vec<_>>(),
                tracked_tails,
                tail_claims,
            )
        };
        let mut given: Vec<_> = claims
            .iter()
            .filter_map(|claim| lock(claim).stop_numbering())
            .collect();
        for (key, claim, first, last) in tracked_tails {
            if let Some(claim) = claim {
                given.extend(lock(&claim).capture_unconfirmed(first, last));
            } else {
                report.lose(key, &"unknown event tail run");
            }
        }
        for (tail, claim) in tails.iter().zip(tail_claims) {
            if !tail.valid() {
                report.lose(
                    (tail.project.clone(), tail.run.clone()),
                    &"invalid event tail",
                );
            } else if let Some(claim) = claim {
                given.extend(lock(&claim).capture_unconfirmed(tail.first, tail.last));
            } else {
                report.lose(
                    (tail.project.clone(), tail.run.clone()),
                    &"unknown event tail run",
                );
            }
        }
        given
    }
}

#[cfg(feature = "test-support")]
impl SqliteStorage {
    /// Observe the original claim while its fragment is waiting for a receipt.
    pub fn custody_fragment_admitted_for_test(&self, caller: &Caller, lease: &Lease) -> bool {
        let owner = self
            .custody_owner()
            .expect("the fixture has a custody owner");
        let inventory = lock(&owner.registry)
            .claims
            .get(&(caller.project.clone(), lease.run.clone()))
            .expect("the fixture registered the original claim")
            .clone();
        lock(&inventory).admitted.is_some()
    }
}

/// One claim's side of the owner. It holds at most one fragment at a time.
pub struct CustodyClaim {
    pub(super) state: Inventory,
    registry: Arc<Mutex<Registry>>,
    project: String,
    run: String,
    producer: Arc<EventProducer>,
    writer: WriterHandle,
    envelope: Envelope,
    /// The task that carries the outstanding fragment, until its answer is read.
    driving: Option<JoinHandle<Result<()>>>,
}

impl CustodyClaim {
    /// Tail handle sharing this owner's cutoff and prune exclusion for this run.
    pub fn tail(&self) -> CustodyTail {
        CustodyTail {
            registry: self.registry.clone(),
            project: self.project.clone(),
            run: self.run.clone(),
        }
    }

    /// The run's next number. `None` once no further number is given.
    pub fn number(&mut self) -> Option<u64> {
        lock(&self.state).number().1
    }

    /// Hand over the next rows in number order. A refusal means that nothing
    /// was taken, and gives the rows back.
    pub fn rows(&mut self, rows: Vec<SequencedEvent>) -> std::result::Result<(), Box<RefusedRows>> {
        if let Err(error) = self.free() {
            return Err(Box::new(RefusedRows { error, rows }));
        }
        {
            let mut claim = lock(&self.state);
            match claim.admits(&rows) {
                Ok(Some(span)) => claim.take(&self.envelope, span, rows),
                Ok(None) => {}
                Err(error) => {
                    let error = port(error);
                    return Err(Box::new(RefusedRows { error, rows }));
                }
            }
        }
        self.drive();
        Ok(())
    }

    /// Hand over the next interval that gets no row. An error means that nothing
    /// was taken.
    pub fn lost(&mut self, gap: EventGap) -> Result<()> {
        self.free()?;
        let first = gap.after_seq.saturating_add(1);
        Span::new(first, gap.after_seq.saturating_add(gap.dropped))
            .and_then(|span| lock(&self.state).loss(span))
            .map_err(port)?;
        self.drive();
        Ok(())
    }

    fn free(&self) -> Result<()> {
        if self.driving.is_some() {
            return Err(backend("a custody fragment is still outstanding"));
        }
        Ok(())
    }

    /// For a test that must know the producer has admitted a piece and not yet
    /// answered for it, while the claim's wait is borrowed elsewhere.
    #[cfg(any(test, feature = "test-support"))]
    pub fn admission_witness(&self) -> Box<dyn Fn() -> bool + Send> {
        let state = self.state.clone();
        Box::new(move || lock(&state).admitted.is_some())
    }

    /// The cut (E481), for the exact claim the release's precheck selected: a
    /// number that the producer refused is not offered again.
    pub fn seal(&mut self, project: &str, lease: &Lease) -> Result<()> {
        lock(&self.state)
            .join(Some((project, lease)))
            .map(|_| ())
            .map_err(port)
    }

    fn drive(&mut self) {
        self.driving = Some(tokio::spawn(carry(
            self.state.clone(),
            self.producer.clone(),
            self.writer.clone(),
        )));
    }

    /// Wait until every number handed over has a row or a gap. Dropping the wait
    /// withdraws nothing. After an error the inventory is still held, and the
    /// next call tries again.
    pub async fn settled(&mut self) -> Result<()> {
        if self.driving.is_none() {
            if lock(&self.state).idle() {
                return Ok(());
            }
            self.drive();
        }
        let Some(driving) = self.driving.as_mut() else {
            return Ok(());
        };
        let answer = driving.await;
        self.driving = None;
        answer.unwrap_or_else(|_| Err(backend("custody task did not finish")))
    }
}

/// What the task of a fragment does next.
enum Step {
    Done,
    Defect,
    Receipt,
    Settle(settlement::Plan),
    /// The producer refused and the piece waits to be offered again.
    Again,
}

impl Custody {
    fn idle(&self) -> bool {
        !self.defect
            && self.admitted.is_none()
            && self.coverage.is_none()
            && self.pending.is_empty()
    }

    fn step(&self) -> Step {
        if self.defect {
            Step::Defect
        } else if self.admitted.is_some() {
            Step::Receipt
        } else if let Some(plan) = self.fragment_plan() {
            Step::Settle(plan)
        } else if self.idle() {
            Step::Done
        } else {
            Step::Again
        }
    }
}

async fn pause(wait: &mut Duration) {
    tokio::time::sleep(*wait).await;
    *wait = (*wait * 2).min(LONGEST_WAIT);
}

/// Carry one fragment to rows or gaps. The receipt and the inventory stay in the
/// claim across every await, so an error here loses neither.
async fn carry(state: Inventory, producer: Arc<EventProducer>, writer: WriterHandle) -> Result<()> {
    let mut wait = FIRST_WAIT;
    loop {
        let step = {
            let mut claim = lock(&state);
            claim.drive(&producer);
            claim.step()
        };
        match step {
            Step::Done => return Ok(()),
            Step::Defect => return Err(backend("custody coverage defect")),
            Step::Receipt => poll_fn(|cx| lock(&state).poll_receipt(cx)).await,
            Step::Settle(plan) => {
                let writer = writer.clone();
                match tokio::task::spawn_blocking(move || plan.settle(&writer)).await {
                    Ok(Ok(proof)) => lock(&state).fragment_settled(proof).map_err(port)?,
                    // Refused at the writer's door: nothing ran.
                    Ok(Err(SqliteError::Overloaded)) => pause(&mut wait).await,
                    Ok(Err(error)) => return Err(port(error)),
                    Err(_) => return Err(backend("custody settlement did not finish")),
                }
            }
            Step::Again => pause(&mut wait).await,
        }
    }
}
