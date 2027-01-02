//! Inactive R37 cancellation of a task, with or without a run lease. It signals
//! nothing: a recorded process is stopped by the `process.stop` intent that the
//! same transaction writes, which R28 replays after the commit.
use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, OnceLock},
};

use orch_core::{
    clock::{Clock, iso_from_epoch_ms},
    store::{
        Caller, Entity, EntityKind, Lane, Principal, Record, Revision, Storage, StorageExt,
        StoreError, UnitOfWork, WriteWork,
        finish::{FinishOutcome, RunFinish, RunOutcome, TaskFinish},
        intents::IntentPayload,
        leases::{
            Lease,
            restart::{
                PeerReservation, PeerReservationRecord, PeerReservationState, ReservationClose,
                RestartSession,
            },
        },
        request_keys::{KeyCheck, MAX_RESULT_BYTES, RequestScope},
    },
};
use orch_domain::{AgentStatus, RunStatus, Task, TaskStatus, can_transition};

use super::super::claim_v2;
use super::{
    finish::collector::{Collector, Cut, joined, standing_leases},
    start::same_lease,
};
use crate::container::{held_launch::request_hash, restart_authority::Authority};

const OP: &str = "task.cancel";

#[derive(Debug, Clone)]
pub(crate) struct Request {
    pub(crate) task: String,
    pub(crate) revision: Revision,
    pub(crate) key: String,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Cancelled,
    Replay,
    KeyConflict,
    ActiveExecution,
    NotCancellable,
    /// Only an order without a revision finds this: with one, a missing row is
    /// stale.
    Missing,
    RecoveryPending,
    MergeConflict(String),
}

/// A cancellation as the transaction applies it. An inactive entry hands over
/// its [`Request`]; the joined route adds what a wire caller brings: maybe no
/// revision, its own key and reply, and a writer that receipts the unit.
pub(crate) struct Order {
    pub(crate) task: String,
    /// `None` applies to the stored revision, as 1.0 did.
    pub(crate) revision: Option<Revision>,
    /// `None` stores no key and replays nothing.
    pub(crate) key: Option<String>,
    /// What the key is bound to; `None` takes it over the task and revision.
    pub(crate) hash: Option<String>,
    /// `None` is the transaction's own caller.
    pub(crate) caller: Option<Caller>,
    /// Words the cancelled task; the key stores it for a replay.
    pub(crate) result: Encode,
    /// Commits the unit; `None` is the authority's storage.
    pub(crate) writer: Option<Writer>,
    pub(crate) seen: Arc<Seen>,
}

pub(crate) type Encode = Box<dyn FnOnce(&Task, Revision) -> Result<String, StoreError> + Send>;

pub(crate) type Writer = Arc<
    dyn Fn(Caller, WriteWork) -> Pin<Box<dyn Future<Output = Result<(), StoreError>> + Send>>
        + Send
        + Sync,
>;

/// What a unit read beside its outcome, for a caller that words a reply.
#[derive(Debug, Default)]
pub(crate) struct Seen {
    /// Behind [`Outcome::NotCancellable`].
    pub(crate) status: OnceLock<TaskStatus>,
    /// Behind [`Outcome::Replay`].
    pub(crate) stored: OnceLock<Option<String>>,
    /// The identified stop committed with this cancellation, if any.
    pub(crate) stop: OnceLock<(u64, String)>,
    /// Exact in-flight run observed before waiting for the transition gate.
    pub(super) waiting_run: OnceLock<String>,
    /// The original peer association selected under the transition gate.
    pub(super) peer: OnceLock<Option<PeerReservation>>,
}

#[cfg(test)]
impl Seen {
    /// What a cancel that saw `run` before it waited records, for an owner
    /// outside this module that dispatches nothing.
    pub(crate) fn observed(&self, run: &str) {
        let _ = self.waiting_run.set(run.into());
    }
}

// Private receipt metadata. The wire reply is still returned verbatim. A
// replay that could not keep its reply must still keep the stop reference.
const STOP_RECEIPT: &str = "\0stop:";
const MERGE_CONFLICT_RECEIPT: &str = "\0merge-conflict:";

fn stop_prefix(id: u64, run: &str) -> String {
    format!("{STOP_RECEIPT}{id}:{run}:")
}

fn reply_budget(prefix_bytes: usize) -> Result<usize, StoreError> {
    (MAX_RESULT_BYTES - 1)
        .checked_sub(prefix_bytes)
        .ok_or(StoreError::Unrepresentable)
}

#[cfg(test)]
#[test]
fn stop_receipt_requires_room_for_its_marker() {
    assert_eq!(reply_budget(MAX_RESULT_BYTES - 1).expect("marker fits"), 0);
    assert!(matches!(
        reply_budget(MAX_RESULT_BYTES),
        Err(StoreError::Unrepresentable)
    ));
}

fn store_reply(
    unit: &mut dyn UnitOfWork,
    scope: &RequestScope,
    hash: &str,
    now: i64,
    reply: &str,
    stop: &(u64, String),
) -> Result<(), StoreError> {
    let prefix = stop_prefix(stop.0, &stop.1);
    let remaining = reply_budget(prefix.len())?;
    let stored = if reply.len() <= remaining {
        format!("{prefix}+{reply}")
    } else {
        format!("{prefix}-")
    };
    unit.store_request_key(scope, OP, hash, &stored, now)
}

impl Seen {
    fn replay(&self, stored: String) -> Result<Outcome, StoreError> {
        if let Some(conflict) = stored.strip_prefix(MERGE_CONFLICT_RECEIPT) {
            return Ok(Outcome::MergeConflict(conflict.to_owned()));
        }
        let reply = if let Some(receipt) = stored.strip_prefix(STOP_RECEIPT) {
            let mut parts = receipt.splitn(3, ':');
            let (Some(id), Some(run), Some(reply)) = (parts.next(), parts.next(), parts.next())
            else {
                return Err(StoreError::Unrepresentable);
            };
            let id = id.parse().map_err(|_| StoreError::Unrepresentable)?;
            let reply = if reply == "-" {
                None
            } else {
                Some(
                    reply
                        .strip_prefix('+')
                        .ok_or(StoreError::Unrepresentable)?
                        .to_owned(),
                )
            };
            let _ = self.stop.set((id, run.to_owned()));
            reply
        } else {
            Some(stored)
        };
        let _ = self.stored.set(reply);
        Ok(Outcome::Replay)
    }

    /// What the request key already answers in `unit`, if anything.
    fn replayed(
        &self,
        unit: &mut dyn UnitOfWork,
        scope: &RequestScope,
        hash: &str,
        now: i64,
    ) -> Result<Option<Outcome>, StoreError> {
        Ok(match unit.check_request_key(scope, OP, hash, now)? {
            KeyCheck::Replay(stored) => Some(self.replay(stored)?),
            KeyCheck::ReplayWithoutResult => {
                let _ = self.stored.set(None);
                Some(Outcome::Replay)
            }
            KeyCheck::Mismatch => Some(Outcome::KeyConflict),
            KeyCheck::New => None,
        })
    }
}

impl From<Request> for Order {
    fn from(request: Request) -> Self {
        Self {
            task: request.task,
            revision: Some(request.revision),
            key: Some(request.key),
            hash: None,
            caller: None,
            result: Box::new(|_: &Task, _| Ok("cancelled".to_owned())),
            writer: None,
            seen: Arc::default(),
        }
    }
}

/// How a unit knows an order: whose it is and which key it answers.
struct Bound {
    task: String,
    revision: Option<Revision>,
    caller: Caller,
    key: Option<(RequestScope, String)>,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error(transparent)]
    Admission(super::assembly::Error),
    #[error(transparent)]
    Store(#[from] StoreError),
}

pub(super) struct Transaction {
    authority: Arc<Authority>,
    caller: Caller,
    clock: Arc<dyn Clock>,
    /// Ends the next retained cancel after its settlement and before its
    /// release, where a crash would.
    #[cfg(test)]
    pub(super) interrupt: std::sync::atomic::AtomicBool,
    /// Holds the next release inside its admitted write.
    #[cfg(test)]
    pub(super) admitted: std::sync::Mutex<Option<Admitted>>,
    /// Signals when the original answer has reached survivor readback.
    #[cfg(test)]
    pub(super) readback_started: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
}

/// Told when the release is running, and waited for before it goes on.
#[cfg(test)]
type Admitted = (
    tokio::sync::oneshot::Sender<()>,
    std::sync::mpsc::Receiver<()>,
);

impl Transaction {
    pub(super) fn new(authority: Arc<Authority>, caller: Caller, clock: Arc<dyn Clock>) -> Self {
        Self {
            authority,
            caller,
            clock,
            #[cfg(test)]
            interrupt: Default::default(),
            #[cfg(test)]
            admitted: Default::default(),
            #[cfg(test)]
            readback_started: Default::default(),
        }
    }

    fn bound(&self, order: &Order) -> Result<Bound, StoreError> {
        let caller = order.caller.clone().unwrap_or_else(|| self.caller.clone());
        let key = match &order.key {
            None => None,
            Some(key) => {
                let hash = match &order.hash {
                    Some(hash) => hash.clone(),
                    None => hash_of(&order.task, order.revision)?,
                };
                Some((RequestScope::of(&caller, key)?, hash))
            }
        };
        Ok(Bound {
            task: order.task.clone(),
            revision: order.revision,
            caller,
            key,
        })
    }

    pub(super) async fn apply(&self, request: impl Into<Order>) -> Result<Outcome, StoreError> {
        let order = request.into();
        self.authority.sample()?;
        let storage = self.authority.storage(&self.caller)?;
        self.commit_retained(storage.as_ref(), order, None).await
    }

    /// #1591: the refusal of a cancel that was already waiting when its run's
    /// failed Git closed admission. It stores the refusal under the key and
    /// writes nothing else. A run that no finish has settled answers nothing.
    pub(super) async fn refuse_waiting(&self, order: Order) -> Result<Option<Outcome>, StoreError> {
        let Some(run) = order.seen.waiting_run.get().cloned() else {
            return Ok(None);
        };
        if self.authority.sample().is_err() {
            return Ok(None);
        }
        let storage = self.authority.storage(&self.caller)?;
        let Bound {
            task, caller, key, ..
        } = self.bound(&order)?;
        let Order { writer, seen, .. } = order;
        let now = self.clock.now_ms();
        let session = self.authority.session.clone();
        transact(storage.as_ref(), writer, caller, move |unit| {
            if unit.get_restart_session()?.as_ref() != Some(&session) {
                return Err(StoreError::StaleEpoch);
            }
            if let Some((scope, hash)) = &key
                && let Some(outcome) = seen.replayed(unit, scope, hash, now)?
            {
                return Ok(Some(outcome));
            }
            if !matches!(unit.get(EntityKind::Run, &run)?,
                Some(Record { entity: Entity::Run(run), .. })
                    if run.status != RunStatus::Running)
            {
                return Ok(None);
            }
            refuse_merged(unit, &task, &run, key.as_ref(), now)
        })
        .await
    }

    /// What `order`'s key already answers, read in a unit of its own before any
    /// gate, so that a stored reply outlives the gate's refusals.
    pub(super) fn answered<'a>(
        &'a self,
        order: &Order,
    ) -> impl Future<Output = Result<Option<Outcome>, StoreError>> + Send + 'a {
        let bound = self.bound(order);
        let writer = order.writer.clone();
        let seen = order.seen.clone();
        async move {
            let Bound { caller, key, .. } = bound?;
            let Some((scope, hash)) = key else {
                return Ok(None);
            };
            self.authority.sample()?;
            let storage = self.authority.storage(&self.caller)?;
            let now = self.clock.now_ms();
            let session = self.authority.session.clone();
            transact(storage.as_ref(), writer, caller, move |unit| {
                if unit.get_restart_session()?.as_ref() != Some(&session) {
                    return Err(StoreError::StaleEpoch);
                }
                seen.replayed(unit, &scope, &hash, now)
            })
            .await
        }
    }

    /// [`Self::apply_retained`] in a task of its own, which keeps `hold` until
    /// the cut has its end: a caller that stops waiting withdraws nothing and
    /// opens no intake.
    pub(super) async fn apply_owned(
        self: Arc<Self>,
        hold: impl Send + 'static,
        request: impl Into<Order>,
        retained: Option<(Lease, Collector)>,
    ) -> Result<Outcome, StoreError> {
        let order = request.into();
        joined(tokio::spawn(async move {
            let _hold = hold;
            self.apply_retained(order, retained).await
        }))
        .await
    }

    pub(super) fn agent_stop_sample(
        &self,
    ) -> Result<(orch_core::store::leases::restart::RestartSession, i64), StoreError> {
        self.authority.sample()?;
        Ok((self.authority.session.clone(), self.clock.now_ms()))
    }

    /// R37 over a run whose output is still in memory, in the order of E534:
    /// seal, confirmed settlement, release. A settlement that storage does not
    /// confirm fails the cancel and releases nothing.
    pub(super) async fn apply_retained(
        &self,
        request: impl Into<Order>,
        retained: Option<(Lease, Collector)>,
    ) -> Result<Outcome, StoreError> {
        let order = request.into();
        let Some((lease, collector)) = retained else {
            return self.apply(order).await;
        };
        self.authority.sample()?;
        let storage = self.authority.storage(&self.caller)?;
        // Only a request that would end exactly this run may cut it.
        let bound = self.bound(&order)?;
        if !self
            .would_end(storage.as_ref(), bound, lease.clone())
            .await?
        {
            let outcome = self
                .commit_retained(storage.as_ref(), order, Some((lease.clone(), None)))
                .await;
            if let Some(cut) = collector.pending_cut() {
                self.end_cut(storage.as_ref(), lease, cut, &outcome).await;
            }
            return outcome;
        }
        let cut = collector.cut();
        let outcome = async {
            collector
                .settle(storage.clone(), &self.caller, &lease)
                .await?;
            #[cfg(test)]
            if self
                .interrupt
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                return Err(StoreError::Backend(orch_core::Error::other(
                    "interrupted before release".to_owned(),
                )));
            }
            self.commit_retained(
                storage.as_ref(),
                order,
                Some((lease.clone(), Some(collector.share()))),
            )
            .await
        }
        .await;
        self.end_cut(storage.as_ref(), lease, cut, &outcome).await;
        outcome
    }

    async fn end_cut(
        &self,
        storage: &dyn Storage,
        lease: Lease,
        cut: Cut,
        outcome: &Result<Outcome, StoreError>,
    ) {
        if matches!(outcome, Ok(Outcome::Cancelled)) {
            cut.release();
        } else {
            // The cut follows what storage holds, not what this call heard: a
            // release whose reply was lost has still ended the lease.
            #[cfg(test)]
            if let Some(started) = self.readback_started.lock().unwrap().take() {
                let _ = started.send(());
            }
            match standing_leases(storage, self.caller.clone(), vec![lease]).await {
                Ok(standing) if standing[0] => cut.give_up(),
                Ok(_) => cut.release(),
                // Unavailable readback leaves both counts behind the cut.
                Err(_) => {}
            }
        }
    }

    /// Whether `request` would release `lease` now. It reads in a unit of its
    /// own, because only a unit answers for a request key, and writes nothing.
    async fn would_end(
        &self,
        storage: &dyn Storage,
        bound: Bound,
        lease: Lease,
    ) -> Result<bool, StoreError> {
        let Bound {
            task: id,
            revision,
            caller,
            key,
        } = bound;
        let now = self.clock.now_ms();
        let session = self.authority.session.clone();
        storage
            .transaction(caller, Lane::Entities, move |unit| {
                if unit.get_restart_session()?.as_ref() != Some(&session) {
                    return Ok(false);
                }
                if let Some((scope, hash)) = &key
                    && !matches!(unit.check_request_key(scope, OP, hash, now)?, KeyCheck::New)
                {
                    return Ok(false);
                }
                let Some(row) = selected(unit, &id, revision)? else {
                    return Ok(false);
                };
                let Entity::Task(task) = row.entity else {
                    return Err(StoreError::Unrepresentable);
                };
                if task.status != TaskStatus::InProgress
                    || !can_transition(task.status, TaskStatus::Cancelled)
                {
                    return Ok(false);
                }
                let Some(current) = unit.get_lease(&id)? else {
                    return Ok(false);
                };
                if !same_lease(&current, &lease) {
                    return Ok(false);
                }
                let Some(execution) = Execution::of(unit, current)? else {
                    return Ok(false);
                };
                if key.is_some() {
                    execution.check_stop_receipt()?;
                }
                Ok(true)
            })
            .await
    }

    #[cfg(test)]
    async fn commit(
        &self,
        storage: &dyn Storage,
        request: impl Into<Order>,
    ) -> Result<Outcome, StoreError> {
        self.commit_retained(storage, request, None).await
    }

    async fn commit_retained(
        &self,
        storage: &dyn Storage,
        request: impl Into<Order>,
        retained: Option<(Lease, Option<Collector>)>,
    ) -> Result<Outcome, StoreError> {
        let order = request.into();
        let Bound {
            task: id,
            revision,
            caller,
            key,
        } = self.bound(&order)?;
        let Order {
            result,
            writer,
            seen,
            ..
        } = order;
        let now = self.clock.now_ms();
        let session = self.authority.session.clone();
        #[cfg(test)]
        let admitted = self.admitted.lock().unwrap().take();
        transact(storage, writer, caller, move |unit| {
            #[cfg(test)]
            if let Some((reached, proceed)) = admitted {
                let _ = reached.send(());
                let _ = proceed.recv_timeout(std::time::Duration::from_secs(10));
            }
            if unit.get_restart_session()?.as_ref() != Some(&session) {
                return Err(StoreError::StaleEpoch);
            }
            if let Some((scope, hash)) = &key
                && let Some(outcome) = seen.replayed(unit, scope, hash, now)?
            {
                return Ok(outcome);
            }

            if let Some(run) = seen.waiting_run.get()
                && let Some(refusal) = refuse_merged(unit, &id, run, key.as_ref(), now)?
            {
                return Ok(refusal);
            }
            let Some(row) = selected(unit, &id, revision)? else {
                return Ok(Outcome::Missing);
            };
            let Entity::Task(mut task) = row.entity else {
                return Err(StoreError::Unrepresentable);
            };
            // Expiry does not end a lease, so an expired one still names
            // the run to end. A running task without a lease, a lease
            // without a running task, and rows that disagree are custody
            // that recovery or the run's supervisor settles.
            let running = task.status == TaskStatus::InProgress;
            let current = unit.get_lease(&id)?;
            let selection = seen.peer.get();
            let selected_peer = selection.and_then(Option::as_ref);
            if selected_peer.is_some_and(|expected| {
                current
                    .as_ref()
                    .is_none_or(|lease| !same_lease(lease, &expected.lease))
            }) {
                return Err(StoreError::StaleEpoch);
            }
            if let Some((expected, collector)) = &retained
                && (current
                    .as_ref()
                    .is_some_and(|lease| !same_lease(lease, expected))
                    || (collector.is_some() && current.is_none()))
            {
                return Err(StoreError::StaleEpoch);
            }
            let (local, peer) = match current {
                Some(lease) if running => match peer_reservation(unit, &lease)? {
                    Some(reservation)
                        if retained.is_none()
                            && selection.is_none_or(|expected| {
                                expected.as_ref() == Some(&reservation.reservation)
                            })
                            && peer_custody(unit, &session, &task, &lease, &reservation)? =>
                    {
                        (None, Some(reservation))
                    }
                    Some(_) => return Ok(Outcome::ActiveExecution),
                    None if selected_peer.is_some() => return Err(StoreError::StaleEpoch),
                    None => match Execution::of(unit, lease)? {
                        Some(execution) => (Some(execution), None),
                        None => return Ok(Outcome::ActiveExecution),
                    },
                },
                None if !running => (None, None),
                _ => return Ok(Outcome::ActiveExecution),
            };
            if !can_transition(task.status, TaskStatus::Cancelled) {
                let _ = seen.status.set(task.status);
                return Ok(Outcome::NotCancellable);
            }

            if key.is_some()
                && let Some(execution) = &local
            {
                execution.check_stop_receipt()?;
            }
            if let (Some(execution), Some((_, collector))) = (&local, retained) {
                let collector = collector.ok_or(StoreError::StaleEpoch)?;
                collector.sample_release(unit, &execution.lease.run)?;
            }
            task.status = TaskStatus::Cancelled;
            task.updated_at = iso_from_epoch_ms(now);
            let written = match peer {
                Some(record) => end_peer(
                    unit,
                    &session,
                    &record.reservation,
                    *task,
                    row.revision,
                    now,
                )?,
                None => unit.update(Entity::Task(task), row.revision)?,
            };
            unit.delete_retry(&id)?;
            let stop = match local {
                Some(execution) => execution.end(unit, now)?,
                None => None,
            };
            let Entity::Task(task) = &written.entity else {
                return Err(StoreError::Unrepresentable);
            };
            let reply = result(task, written.revision)?;
            if let Some((scope, hash)) = &key {
                match &stop {
                    Some(stop) => store_reply(unit, scope, hash, now, &reply, stop)?,
                    None => unit.store_request_key(scope, OP, hash, &reply, now)?,
                }
            }
            if let Some(stop) = stop {
                let _ = seen.stop.set(stop);
            }
            Ok(Outcome::Cancelled)
        })
        .await
    }
}

/// One unit, committed by the order's writer if it brought one.
async fn transact<T: Send + 'static>(
    storage: &dyn Storage,
    writer: Option<Writer>,
    caller: Caller,
    work: impl FnOnce(&mut dyn UnitOfWork) -> Result<T, StoreError> + Send + 'static,
) -> Result<T, StoreError> {
    let Some(writer) = writer else {
        return storage.transaction(caller, Lane::Entities, work).await;
    };
    let (reply, value) = tokio::sync::oneshot::channel();
    writer(
        caller,
        Box::new(move |unit| {
            let _ = reply.send(work(unit)?);
            Ok(())
        }),
    )
    .await?;
    value.await.map_err(|_| {
        StoreError::Backend(orch_core::Error::other(
            "the cancel writer ran no work".to_owned(),
        ))
    })
}

/// Refuse a cancel that waited out `run`'s merge, and store that refusal under
/// its key in the same unit. It writes nothing else.
fn refuse_merged(
    unit: &mut dyn UnitOfWork,
    task: &str,
    run: &str,
    key: Option<&(RequestScope, String)>,
    now: i64,
) -> Result<Option<Outcome>, StoreError> {
    let Some(conflict) = merge_conflict(unit, task, run)? else {
        return Ok(None);
    };
    if let Some((scope, hash)) = key {
        let receipt = format!("{MERGE_CONFLICT_RECEIPT}{conflict}");
        if receipt.len() > MAX_RESULT_BYTES {
            return Err(StoreError::Unrepresentable);
        }
        unit.store_request_key(scope, OP, hash, &receipt, now)?;
    }
    Ok(Some(Outcome::MergeConflict(conflict)))
}

/// Read the actual state after settlement, which can have advanced the
/// revision the waiting caller supplied. Use the settled conflict or the
/// original warning when Git could have changed the target.
fn merge_conflict(
    unit: &dyn UnitOfWork,
    task: &str,
    run: &str,
) -> Result<Option<String>, StoreError> {
    let Some(Record {
        entity: Entity::Run(run),
        ..
    }) = unit.get(EntityKind::Run, run)?
    else {
        return Ok(None);
    };
    if run.task_id != task {
        return Err(StoreError::StaleEpoch);
    }
    let Some(error) = run.error.as_deref() else {
        return Ok(None);
    };
    let diagnostic = if run.status == RunStatus::Succeeded
        && error.starts_with(super::completion::MERGE_CONFLICT)
    {
        error
    } else if let Some(warning) = error
        .lines()
        .next()
        .filter(|error| error.starts_with(orch_domain::Run::MERGE_STARTED_PREFIX))
    {
        warning
    } else {
        return Ok(None);
    };
    let Some(Record {
        entity: Entity::Task(task),
        ..
    }) = unit.get(EntityKind::Task, task)?
    else {
        return Ok(None);
    };
    Ok((task.status != TaskStatus::Done).then(|| format!("Task is {}; {diagnostic}", task.status)))
}

/// The task row an order names: at its revision, or as stored.
fn selected(
    unit: &dyn UnitOfWork,
    task: &str,
    revision: Option<Revision>,
) -> Result<Option<Record>, StoreError> {
    match revision {
        Some(revision) => Ok(Some(claim_v2::selected(
            unit,
            EntityKind::Task,
            task,
            revision,
        )?)),
        None => unit.get(EntityKind::Task, task),
    }
}

/// The served answer when the stop keeps the reservation.
pub(super) fn agent_stop_unverified() -> StoreError {
    StoreError::Backend(orch_core::Error::other(
        crate::NativeReadError::AGENT_STOP_UNVERIFIED,
    ))
}

/// Absence must still be absence. An earlier run cannot authorize mutating
/// a replacement, including one with a reused run ID but a different epoch.
pub(super) fn agent_stop_lease_matches(expected: Option<&Lease>, current: Option<&Lease>) -> bool {
    match (expected, current) {
        (None, None) => true,
        (Some(expected), Some(current)) => same_lease(current, expected),
        _ => false,
    }
}

#[cfg(test)]
#[test]
fn agent_stop_final_fence_refuses_replacements() {
    let expected = Lease {
        task: "tsk_stop".into(),
        agent: "agt_stop".into(),
        run: "run_stop".into(),
        lineage: "synthetic".into(),
        epoch: 1,
        expires_at: 10,
    };
    assert!(agent_stop_lease_matches(None, None));
    assert!(agent_stop_lease_matches(Some(&expected), Some(&expected)));
    assert!(!agent_stop_lease_matches(None, Some(&expected)));
    assert!(!agent_stop_lease_matches(Some(&expected), None));
    for replacement in [
        Lease {
            run: "run_next".into(),
            ..expected.clone()
        },
        Lease {
            epoch: 2,
            ..expected.clone()
        },
        Lease {
            lineage: "new-generation".into(),
            ..expected.clone()
        },
    ] {
        assert!(!agent_stop_lease_matches(
            Some(&expected),
            Some(&replacement)
        ));
    }
    let renewed = Lease {
        expires_at: 20,
        ..expected.clone()
    };
    assert!(agent_stop_lease_matches(Some(&expected), Some(&renewed)));
}

pub(super) struct StopExecution {
    task: Box<orch_domain::Task>,
    task_revision: Revision,
    execution: Execution,
}

impl StopExecution {
    pub(super) fn validate(
        lease: &Lease,
        records: [Option<Record>; 3],
    ) -> Result<Self, StoreError> {
        let [Some(task), Some(run), Some(agent)] = records else {
            return Err(StoreError::StaleEpoch);
        };
        let (Entity::Task(stored_task), Entity::Run(stored_run), Entity::Agent(stored_agent)) =
            (task.entity, &run.entity, &agent.entity)
        else {
            return Err(StoreError::Unrepresentable);
        };
        if stored_task.id != lease.task
            || stored_task.status != TaskStatus::InProgress
            || stored_run.id != lease.run
            || stored_run.task_id != lease.task
            || stored_run.agent_id != lease.agent
            || stored_agent.id != lease.agent
            || stored_agent.current_task.as_deref() != Some(lease.task.as_str())
        {
            return Err(StoreError::StaleEpoch);
        }
        let lost = |text: Option<&str>| {
            text.is_some_and(|text| {
                text.starts_with("Worker execution collector lost; outcome unknown")
            })
        };
        if lost(stored_task.feedback.as_deref())
            || lost(stored_run.error.as_deref())
            || stored_run.pending_workspace_merge().is_some()
            || stored_task
                .labels
                .iter()
                .any(|label| label.starts_with("remote-ctl:"))
        {
            return Err(agent_stop_unverified());
        }
        match stored_run.status {
            RunStatus::Preparing => {}
            RunStatus::Running if stored_run.pid.is_some() => {}
            _ => return Err(StoreError::StaleEpoch),
        }
        Ok(Self {
            task: stored_task,
            task_revision: task.revision,
            execution: Execution {
                lease: lease.clone(),
                run,
                agent,
            },
        })
    }

    pub(super) fn end(
        mut self,
        unit: &mut dyn UnitOfWork,
        now: i64,
        reply: orch_core::store::WriteWork,
    ) -> Result<(), StoreError> {
        self.task.status = TaskStatus::Failed;
        self.task.updated_at = iso_from_epoch_ms(now);
        unit.update(Entity::Task(self.task), self.task_revision)?;
        reply(unit)?;
        self.execution.end(unit, now).map(drop)
    }
}

fn hash_of(task: &str, revision: Option<Revision>) -> Result<String, StoreError> {
    let body = serde_json::to_vec(&(task, revision)).map_err(|_| StoreError::Unrepresentable)?;
    Ok(request_hash(&body))
}

fn peer_reservation(
    unit: &dyn UnitOfWork,
    lease: &Lease,
) -> Result<Option<PeerReservationRecord>, StoreError> {
    let Some((alias, key)) = crate::run_cap::peer_key(lease) else {
        return Ok(None);
    };
    match unit.get_peer_reservation(alias, key) {
        // The file reference has no peer reservations.
        Err(StoreError::StaleEpoch) => Ok(None),
        result => result,
    }
}

fn peer_custody(
    unit: &dyn UnitOfWork,
    session: &RestartSession,
    task: &Task,
    lease: &Lease,
    record: &PeerReservationRecord,
) -> Result<bool, StoreError> {
    if !matches!(unit.caller().principal, Principal::Owner { .. })
        || record.state == PeerReservationState::Closed
        || !same_lease(lease, &record.reservation.lease)
        || lease.lineage != session.lineage
        || task.assignee.as_deref() != Some(lease.agent.as_str())
        || unit.get(EntityKind::Agent, &lease.agent)?.is_some()
    {
        return Ok(false);
    }
    Ok(matches!(
        unit.get(EntityKind::Run, &lease.run)?,
        Some(Record { entity: Entity::Run(run), .. })
            if run.task_id == lease.task
                && run.agent_id == lease.agent
                && run.attempt == task.attempts
                && matches!(run.status, RunStatus::Preparing | RunStatus::Running)
                && run.pid.is_none()
                && run.process_start.is_none()
                && run.pending_workspace_merge().is_none()
    ))
}

/// The owner ends the controller's claim. The close port arbitrates against
/// challenged worker finishes in this same writer and verifies the binding.
fn end_peer(
    unit: &mut dyn UnitOfWork,
    session: &RestartSession,
    reservation: &PeerReservation,
    task: Task,
    revision: Revision,
    now: i64,
) -> Result<Record, StoreError> {
    let lease = &reservation.lease;
    let finish = RunFinish {
        run: lease.run.clone(),
        lineage: lease.lineage.clone(),
        epoch: lease.epoch,
        outcome: RunOutcome {
            status: RunStatus::Cancelled,
            finished_at: iso_from_epoch_ms(now),
            error: Some("Remote run cancelled by owner; outcome unknown".into()),
            error_kind: None,
            tokens: None,
        },
        usage: Default::default(),
        result: None,
        task: Some(TaskFinish {
            next: task,
            expected: revision,
        }),
        agent: None,
        retry: None,
        totals: Default::default(),
        remove_workspace: false,
    };
    match unit.close_peer(session, reservation, &finish, now)? {
        ReservationClose::Settled(settled) => match *settled {
            FinishOutcome::Finished(written) => written.task.ok_or(StoreError::Unrepresentable),
            _ => Err(StoreError::StaleEpoch),
        },
        ReservationClose::AlreadyClosed => Err(StoreError::StaleEpoch),
    }
}

/// The one execution a task's lease stands for, as its run and its agent agree.
/// R38's pause settles the tasks it cancels the same way.
pub(super) struct Execution {
    lease: Lease,
    run: Record,
    agent: Record,
}

impl Execution {
    pub(super) fn of(unit: &dyn UnitOfWork, lease: Lease) -> Result<Option<Self>, StoreError> {
        let (Some(run), Some(agent)) = (
            unit.get(EntityKind::Run, &lease.run)?,
            unit.get(EntityKind::Agent, &lease.agent)?,
        ) else {
            return Ok(None);
        };
        let (Entity::Run(stored), Entity::Agent(bound)) = (&run.entity, &agent.entity) else {
            return Err(StoreError::Unrepresentable);
        };
        // A running process without a recorded PID could never be stopped.
        let live = match stored.status {
            RunStatus::Preparing => true,
            RunStatus::Running => {
                stored.pid.is_some() && stored.pending_workspace_merge().is_none()
            }
            _ => false,
        };
        let agreed = stored.task_id == lease.task
            && stored.agent_id == lease.agent
            && bound.current_task.as_deref() == Some(lease.task.as_str());
        Ok((live && agreed).then_some(Self { lease, run, agent }))
    }

    pub(super) fn lease(&self) -> &Lease {
        &self.lease
    }

    fn check_stop_receipt(&self) -> Result<(), StoreError> {
        let Entity::Run(run) = &self.run.entity else {
            return Err(StoreError::Unrepresentable);
        };
        // The intent number is allocated by the write. Reserve enough room
        // for its largest representation and the omitted-result marker.
        if run.pid.is_some() && run.process_start.is_some() {
            reply_budget(stop_prefix(u64::MAX, "").len() + run.id.len())?;
        }
        Ok(())
    }

    /// End the run, free the agent and release the lease. No workspace removal
    /// is asked for: the directory stays.
    pub(super) fn end(
        self,
        unit: &mut dyn UnitOfWork,
        now: i64,
    ) -> Result<Option<(u64, String)>, StoreError> {
        let (Entity::Run(mut run), Entity::Agent(mut agent)) = (self.run.entity, self.agent.entity)
        else {
            return Err(StoreError::Unrepresentable);
        };
        run.status = RunStatus::Cancelled;
        run.finished_at = Some(iso_from_epoch_ms(now));
        // A start that recorded no PID aborts its own held child once the
        // lease is gone, and replay could never complete a stop for it.
        let recorded = run.pid.is_some();
        let identified = run.process_start.is_some();
        let id = run.id.clone();
        unit.update(Entity::Run(run), self.run.revision)?;
        agent.status = AgentStatus::Idle;
        agent.current_task = None;
        unit.update(Entity::Agent(agent), self.agent.revision)?;
        let stop = if recorded {
            // The port takes the intent only while the lease still names it.
            let intent = unit.add_intent(&IntentPayload::ProcessStop { run: id.clone() }, now)?;
            identified.then_some((intent.id, id))
        } else {
            None
        };
        unit.release_lease(&self.lease.task, &self.lease.lineage, self.lease.epoch)?;
        Ok(stop)
    }
}

#[cfg(test)]
mod assembled;
#[cfg(test)]
mod tests;
