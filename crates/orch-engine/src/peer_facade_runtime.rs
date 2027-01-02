//! Runtime-owned native peer phases; transport never owns SQLite arbitration.
//!
//! All admitted phases outlive their waiting caller. Streams remain with this
//! owner until durable settlement; Unknown is never permission to resubmit.
use crate::{
    container::{
        finish_spool::port::{DecisionContext, FinishRecord, RetryObservation},
        restart_authority::Authority,
    },
    joined_controls::{Acceptance, Accepted, Effect, Launch, Refusal, Start},
    orchestrator::lifecycle_v2::evaluate_finish,
    peer_facade::alias::{AliasTable, Held, Removal},
};
use futures::{FutureExt, StreamExt, future::BoxFuture};
use orch_core::{
    remote::{
        RemoteBridge, RemoteExecuteHandle, RemoteExecutionAuthority, RemoteOutcome, RemoteRecovery,
        RemoteRunEvent, RemoteSubmit,
    },
    store::{
        Caller, CommitEvidence, EntityKind, Lane, ReadSnapshot, Record, Storage, StorageExt,
        StoreError, UnitOfWork,
        events::SequencedEvent,
        leases::{Lease, restart::*},
    },
};
use orch_domain::{RemoteConfig, RunStatus, SchedulingConfig, TaskStatus};
use std::{
    collections::{BTreeMap, BTreeSet},
    panic::AssertUnwindSafe,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{sync::oneshot, task::JoinSet};
use tokio_util::sync::CancellationToken;

#[path = "peer_facade_runtime/consumer.rs"]
mod consumer;
use consumer::Recovered;
pub(crate) use consumer::{Consumer, RecoveryPolicy};

#[cfg(test)]
pub(crate) struct ClaimHandoffBarrier {
    pub(crate) committed: oneshot::Sender<()>,
    pub(crate) release: oneshot::Receiver<()>,
    pub(crate) reader_present: oneshot::Sender<bool>,
}

#[cfg(test)]
tokio::task_local! {
    pub(crate) static CLAIM_HANDOFF: std::cell::Cell<Option<ClaimHandoffBarrier>>;
}

#[cfg(feature = "r39-test-barrier")]
tokio::task_local! {
    static R39_CLAIM: std::cell::Cell<Option<R39ClaimBarrier>>;
}

/// One integration fixture's claim handshake, scoped to its dispatch future.
#[cfg(feature = "r39-test-barrier")]
pub struct R39ClaimBarrier {
    pub admitted: oneshot::Sender<()>,
    pub caller_lost: oneshot::Receiver<()>,
    pub committed: oneshot::Sender<(String, String, u64)>,
    pub release: oneshot::Receiver<()>,
}

#[cfg(feature = "r39-test-barrier")]
impl R39ClaimBarrier {
    pub async fn scope<F: std::future::Future>(self, future: F) -> F::Output {
        R39_CLAIM
            .scope(std::cell::Cell::new(Some(self)), future)
            .await
    }
}

#[cfg(feature = "r39-test-barrier")]
async fn park_r39_claim(
    caller_lost: oneshot::Receiver<()>,
    committed: oneshot::Sender<(String, String, u64)>,
    release: oneshot::Receiver<()>,
    lease: &Lease,
    execution_key: &str,
) {
    caller_lost.await.expect("R39 caller dropped");
    committed
        .send((lease.task.clone(), execution_key.to_owned(), lease.epoch))
        .expect("R39 fixture observes the committed claim");
    release.await.expect("R39 fixture releases the claim");
}

type Result<T> = std::result::Result<T, Error>;

struct ClaimFence;

#[async_trait::async_trait]
impl CommitEvidence for ClaimFence {
    async fn committed(&self, _: &dyn ReadSnapshot) -> std::result::Result<bool, StoreError> {
        Ok(true) // The fence writes no rows.
    }
}
pub(crate) type PhaseCompletion = Arc<Result<Phase>>;
pub(crate) type JoinedPhase = std::result::Result<PhaseCompletion, Arc<tokio::task::JoinError>>;
#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Transport(#[from] orch_core::Error),
    #[error("native peer runtime is not ready or is stopping")]
    Stopped,
    #[error("native peer stream or original association differs")]
    Association,
    #[error("native peer outcome is not settled")]
    Unknown,
    #[error("could not persist terminal peer replay: {0}")]
    ReplayAppend(StoreError),
    /// The elapsed observation stopped at the claim's sample: a stop, not a
    /// replaced or missing session. Nothing was pinned, written or sent.
    #[error("elapsed observation stopped")]
    ElapsedStopped,
    /// The claim committed and the original Submit was not enqueued. The
    /// reservation stays held for recovery; nothing is resent and nothing
    /// is reclaimed or settled on the strength of this.
    #[error("committed original Submit was not enqueued: {reason}")]
    Unsent { lease: Box<Lease>, reason: String },
}
#[derive(Debug)]
pub(crate) enum Phase {
    Submitted,
    Existing,
    Bound,
    CancellationPending,
    Settled,
    AlreadyClosed,
    /// A remote claim's one claims transaction decided; see [`Claimed`].
    Claimed(Claimed),
    /// A removal gave its own caller a [`RemoveAnswer`].
    RemovalSettled,
    ConsumerEnded,
}
/// The record of a committed remote claim: the task and Run it moved, the
/// fenced lease, and the original reservation bound to that lease.
#[derive(Debug)]
pub(crate) struct Created {
    pub task: Record,
    pub run: Record,
    pub lease: Lease,
    pub reservation: PeerReservation,
}
/// What a remote claim's claims transaction decided. Only [`Self::Created`]
/// (a known commit that created the original reservation) permits the one
/// Submit; every other answer sends nothing and left no claim behind.
#[derive(Debug)]
pub(crate) enum Claimed {
    Created(Box<Created>),
    Replay(Option<String>),
    Refused(crate::orchestrator::claim_v2::Refusal),
    Exhausted(Record),
    KeyConflict,
    /// The live link refused to be pinned. This precedes any commit, so no
    /// lease or reservation exists for the key; it is a decision, not a fault.
    LinkRefused(String),
    /// The native transport refused to carry this request (its encoded Submit
    /// cannot fit one frame, or it does not answer). Asked before the pin and
    /// the claims transaction, so no pin, queue entry or durable row exists.
    Unsendable(String),
    /// Final admission refused the start of a gated claim, directly before the
    /// claims transaction: nothing was written or sent.
    Controlled(Refusal),
}
/// Why the alias table gave a claim no link.
const UNCLAIMABLE: &str =
    "the remote was removed or changed, is being removed, or its status is unsaved";
/// The controls of one remote start while its claim and original Submit run.
/// Nothing in production makes one.
pub(crate) struct Gate {
    pub(crate) launch: Arc<Launch>,
    pub(crate) acceptance: Arc<dyn Acceptance>,
    /// The seat of a claim that found the retries spent: the caller writes the
    /// exhaustion on it, so it is handed back here.
    pub(crate) exhausted: Mutex<Option<Start>>,
}
/// The claim's whole durable body, run in one claims transaction with the
/// session that issued this runtime's reservations. It must create the
/// original reservation itself, in the same unit, whenever it returns
/// [`Claimed::Created`].
pub(crate) type ClaimBody = Box<
    dyn FnOnce(&mut dyn UnitOfWork, &RestartSession) -> orch_core::store::Result<Claimed> + Send,
>;
/// Every stored association of one alias, read as one snapshot (SD-13).
#[async_trait::async_trait]
pub(crate) trait Associations: Send + Sync {
    /// The runs ever tied to `alias`, open or closed, or an error; never a part.
    async fn runs_of(
        &self,
        caller: Caller,
        alias: String,
    ) -> orch_core::store::Result<Vec<AliasRun>>;
}
/// How a removal's registry edit failed.
#[derive(Debug)]
pub enum EditError {
    /// The registry was definitely not changed.
    NotExecuted(orch_core::Error),
    /// The registry may or may not have been changed.
    Unknown(orch_core::Error),
    /// The listed registration is not the selected one. Nothing was changed.
    Replaced,
}
/// Whether the registration listed under the registry lock is still the one the
/// removal selected.
pub type StillSelected = Box<dyn FnOnce(&RemoteConfig) -> bool + Send>;
/// Told, under the registry lock, of a registration this process has added.
pub type RegistrationNote = Box<dyn FnOnce(&RemoteConfig) + Send>;
/// The single registry edit of a removal. It runs once or not at all, and
/// deletes only an entry [`StillSelected`] accepts.
pub type RegistryEdit =
    Box<dyn FnOnce(StillSelected) -> BoxFuture<'static, std::result::Result<(), EditError>> + Send>;
type RegistryRead =
    Arc<dyn Fn() -> BoxFuture<'static, orch_core::Result<Vec<RemoteConfig>>> + Send + Sync>;
/// What became of one `remote.remove`. Only [`Self::Removed`],
/// [`Self::RemovedReplaced`] and an unknown [`Self::Edit`] say that the
/// registry changed or may have. An unknown one is given only while the
/// selected registration stays kept for the next removal to settle.
#[derive(Debug)]
pub enum RemoveAnswer {
    Removed,
    /// These runs have no confirmed end on the other machine.
    Unconfirmed(Vec<String>),
    /// The closed runs were to be assumed stopped, and these are still open.
    StillOpen(Vec<String>),
    /// A run is being started on the alias.
    Claiming,
    /// Another removal of the alias is not settled.
    Removing,
    /// The alias no longer names the selected registration.
    Replaced,
    /// The selected registration was removed and the alias now names a
    /// different one, which stays.
    RemovedReplaced,
    Edit(EditError),
}
/// The registration number a reread lists under the alias: `None` if the read
/// failed, `Some(None)` if the alias is not listed.
type Listed = Option<Option<u64>>;

/// The signed removal table. Every answer that depends on an edit comes from
/// here.
///
/// | Edit    | Reread            | Answer                    | Kept       |
/// |---------|-------------------|---------------------------|------------|
/// | success | any               | Removed                   | nothing    |
/// | unknown | alias not listed  | Removed                   | nothing    |
/// | unknown | other number      | RemovedReplaced           | nothing    |
/// | unknown | the same number   | not removed, may repeat   | nothing    |
/// | unknown | failed            | Unknown                   | the number |
/// | refused | any               | the refusal               | nothing    |
///
/// "Nothing" holds once the answer is handed to the caller. An answer that
/// reaches nobody keeps the selected number, and the next removal settles it
/// by this table before anything else (see [`Removal::hand_over`]). That is
/// in-process only: a restart forgets it.
///
/// An edit with no selected number deletes nothing (see [`StillSelected`]), so
/// its unknown result is "not removed" and leaves nothing to keep.
fn decide(
    selected: Option<u64>,
    edit: std::result::Result<(), EditError>,
    listed: Listed,
) -> RemoveAnswer {
    match edit {
        Ok(()) => RemoveAnswer::Removed,
        Err(EditError::Replaced) => RemoveAnswer::Replaced,
        Err(refusal @ EditError::NotExecuted(_)) => RemoveAnswer::Edit(refusal),
        Err(EditError::Unknown(error)) => match (selected, listed) {
            (None, _) => RemoveAnswer::Edit(EditError::NotExecuted(error)),
            (Some(_), None) => RemoveAnswer::Edit(EditError::Unknown(error)),
            (Some(selected), Some(Some(listed))) if selected == listed => {
                RemoveAnswer::Edit(EditError::NotExecuted(error))
            }
            (Some(_), Some(None)) => RemoveAnswer::Removed,
            (Some(_), Some(Some(_))) => RemoveAnswer::RemovedReplaced,
        },
    }
}

/// Whether `answer` leaves the selected registration kept even when it is
/// handed over.
fn keeps(answer: &RemoveAnswer) -> bool {
    matches!(answer, RemoveAnswer::Edit(EditError::Unknown(_)))
}

fn unknown_edit(reason: &str) -> std::result::Result<(), EditError> {
    Err(EditError::Unknown(orch_core::Error::other(reason)))
}

/// The answer for a removal whose job was lost. `reached` is the number its
/// edit was given, set only once the edit was about to run. Such an edit has an
/// unknown result and no read; before it nothing was changed.
fn lost(reached: Option<&Option<u64>>) -> RemoveAnswer {
    match reached {
        Some(selected) => decide(*selected, unknown_edit("peer removal result lost"), None),
        None => RemoveAnswer::Edit(EditError::NotExecuted(orch_core::Error::other(
            "peer removal ended before its edit",
        ))),
    }
}

/// Whether the other machine is known to have ended `run`. Nothing stored says
/// so. A status, a closed reservation, a binding or a local close records only
/// what happened here, and a retry or a restore removes even part of that
/// (E877). The one later proof is a fresh challenged `finished` from the
/// original worker, held in memory once SD-16 is in; this is the only place it
/// would be read.
fn end_confirmed(_run: &str) -> bool {
    false
}
pub(crate) struct Job(oneshot::Receiver<Arc<Result<Phase>>>);
impl Job {
    pub(crate) async fn wait(self) -> Result<Arc<Result<Phase>>> {
        self.0.await.map_err(|_| Error::Stopped)
    }
}
struct Stream {
    handle: RemoteExecuteHandle,
    terminal_hint: bool,
}
type RetainedStream = Arc<tokio::sync::Mutex<Stream>>;
struct Transport {
    bridge: Arc<dyn RemoteBridge>,
    authority: Arc<dyn RemoteExecutionAuthority>,
    acceptance: Option<Arc<dyn Acceptance>>,
    same_event: fn(SequencedEvent, &SequencedEvent) -> bool,
}
struct Discovery {
    row: PeerDiscovery,
    consumer: Option<Arc<Recovered>>,
}

struct Work {
    stopped: bool,
    transport: Option<Arc<Transport>>,
    tasks: JoinSet<Arc<Result<Phase>>>,
    completed: Vec<JoinedPhase>,
}
#[allow(
    dead_code,
    reason = "inactive native phases require exact-head admission before executable wiring"
)]
pub(crate) struct PeerRuns {
    storage: Arc<dyn Storage>,
    caller: Caller,
    authority: Arc<Authority>,
    issuer: Mutex<Option<Box<dyn PeerAuthority>>>,
    discovery: Mutex<Option<Vec<Arc<Discovery>>>>,
    prepare_gate: tokio::sync::Mutex<()>,
    attempted: Mutex<BTreeMap<(String, String), PeerReservation>>,
    /// Keys admitted to a claim whose reservation is not yet known.
    claiming: Mutex<BTreeSet<(String, String)>>,
    /// One table: the links write it, outbound selection reads it, and claims
    /// and removals exclude each other on it.
    pub(crate) aliases: Arc<AliasTable>,
    registry: Option<RegistryRead>,
    streams: Mutex<BTreeMap<(String, String), RetainedStream>>,
    work: Mutex<Work>,
    shutdown_gate: tokio::sync::Mutex<()>,
    stop_consumers: CancellationToken,
    #[cfg(test)]
    pub(crate) consumer_failed: tokio::sync::Notify,
}
#[allow(
    dead_code,
    reason = "inactive native phases require exact-head admission before executable wiring"
)]
impl PeerRuns {
    pub(crate) async fn new(
        caller: Caller,
        authority: Arc<Authority>,
        issuer: Box<dyn PeerAuthority>,
    ) -> Result<Self> {
        let storage = authority.storage(&caller)?;
        authority.sample()?;
        // Only concrete assembly supplies the issuer, from this authority's
        // held storage and the same acquired DataDir. No network call occurs.
        Ok(Self {
            storage,
            caller,
            authority,
            issuer: Mutex::new(Some(issuer)),
            discovery: Mutex::new(None),
            prepare_gate: tokio::sync::Mutex::new(()),
            attempted: Mutex::new(BTreeMap::new()),
            claiming: Mutex::new(BTreeSet::new()),
            aliases: Arc::new(AliasTable::default()),
            registry: None,
            streams: Mutex::new(BTreeMap::new()),
            shutdown_gate: tokio::sync::Mutex::new(()),
            stop_consumers: CancellationToken::new(),
            #[cfg(test)]
            consumer_failed: Default::default(),
            work: Mutex::new(Work {
                stopped: false,
                transport: None,
                tasks: JoinSet::new(),
                completed: Vec::new(),
            }),
        })
    }
    pub(crate) fn with_registry(mut self, registry: RegistryRead) -> Self {
        self.registry = Some(registry);
        self
    }

    pub(crate) fn take_issuer(&self) -> Result<Box<dyn PeerAuthority>> {
        let work = self.work.lock().unwrap_or_else(|e| e.into_inner());
        if work.stopped {
            return Err(Error::Stopped);
        }
        self.issuer
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .ok_or(Error::Stopped)
    }
    /// Complete discovery occurs during explicit transport preparation, after
    /// local startup replay. Incomplete peer recovery refuses transport before
    /// dialing; it must not erase the local blocked/remaining-work report.
    pub(crate) async fn prepare(&self) -> Result<Vec<RemoteRecovery>> {
        let _prepare = self.prepare_gate.lock().await;
        self.authority.sample()?;
        let existing = self
            .discovery
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let discovery = match existing {
            Some(discovery) => discovery,
            None => {
                let view = self.storage.read(self.caller.clone()).await?;
                let mut discovery = Vec::new();
                for row in view.read_peer_discovery().await? {
                    let consumer = match &row {
                        PeerDiscovery::Bound(binding) => {
                            Recovered::read(view.as_ref(), binding).await?.map(Arc::new)
                        }
                        PeerDiscovery::Uncertain(_) => None,
                    };
                    discovery.push(Arc::new(Discovery { row, consumer }));
                }
                *self.discovery.lock().unwrap_or_else(|e| e.into_inner()) = Some(discovery.clone());
                discovery
            }
        };
        Ok(discovery
            .iter()
            .map(|entry| match &entry.row {
                PeerDiscovery::Bound(binding) => RemoteRecovery::Bound(
                    binding.evidence.clone(),
                    entry
                        .consumer
                        .as_ref()
                        .map_or(0, |consumer| consumer.cursor),
                ),
                PeerDiscovery::Uncertain(r) => RemoteRecovery::Uncertain {
                    alias: r.alias.clone(),
                    exec_key: r.execution_key.clone(),
                },
            })
            .collect())
    }
    /// Install once before transport starts; every recovered stream is retained
    /// in the complete discovery order. Failure leaves admission closed.
    #[cfg(test)]
    pub(crate) fn install(
        self: &Arc<Self>,
        bridge: Arc<dyn RemoteBridge>,
        authority: Arc<dyn RemoteExecutionAuthority>,
        recovered: Vec<RemoteExecuteHandle>,
    ) -> Result<()> {
        self.install_with_acceptance(bridge, authority, recovered, None, None, |event, stored| {
            &event == stored
        })
    }

    pub(crate) fn install_with_acceptance(
        self: &Arc<Self>,
        bridge: Arc<dyn RemoteBridge>,
        authority: Arc<dyn RemoteExecutionAuthority>,
        recovered: Vec<RemoteExecuteHandle>,
        acceptance: Option<Arc<dyn Acceptance>>,
        policy: Option<RecoveryPolicy>,
        same_event: fn(SequencedEvent, &SequencedEvent) -> bool,
    ) -> Result<()> {
        let mut work = self.work.lock().unwrap_or_else(|e| e.into_inner());
        let discovery = self.discovery.lock().unwrap_or_else(|e| e.into_inner());
        let discovery = discovery.as_ref().ok_or(Error::Stopped)?;
        if work.stopped || work.transport.is_some() || recovered.len() != discovery.len() {
            return Err(Error::Association);
        }
        let mut streams = BTreeMap::new();
        let mut consumers = Vec::new();
        for (entry, handle) in discovery.iter().zip(recovered) {
            if handle.pid != 0 {
                return Err(Error::Association);
            }
            let key = match &entry.row {
                PeerDiscovery::Bound(RestartBinding {
                    evidence:
                        ExecutionIdentity::PeerV2 {
                            alias,
                            execution_key,
                            ..
                        },
                    ..
                }) => (alias.clone(), execution_key.clone()),
                PeerDiscovery::Uncertain(r) => (r.alias.clone(), r.execution_key.clone()),
                _ => return Err(Error::Association),
            };
            if let Some(consumer) = &entry.consumer {
                let policy = policy.as_ref().ok_or(Error::Stopped)?;
                if authority.original_binding(&key.0, &key.1)? != consumer.binding.evidence {
                    return Err(Error::Association);
                }
                consumers.push((consumer.clone(), policy.clone()));
            }
            if streams
                .insert(
                    key,
                    Arc::new(tokio::sync::Mutex::new(Stream {
                        handle,
                        terminal_hint: false,
                    })),
                )
                .is_some()
            {
                return Err(Error::Association);
            }
        }
        if !consumers.is_empty() && tokio::runtime::Handle::try_current().is_err() {
            return Err(Error::Stopped);
        }
        let transport = Arc::new(Transport {
            bridge,
            authority,
            acceptance,
            same_event,
        });
        *self.streams.lock().unwrap_or_else(|e| e.into_inner()) = streams;
        // Install all handles first, then attach their readers under the same
        // admission as transport publication. There is no partial install.
        for (consumer, policy) in consumers {
            self.attach_recovered(transport.clone(), &mut work.tasks, consumer, policy);
        }
        work.transport = Some(transport);
        Ok(())
    }
    pub(crate) fn acceptance(&self) -> Option<Arc<dyn Acceptance>> {
        let work = self.work.lock().unwrap_or_else(|e| e.into_inner());
        if work.stopped {
            return None;
        }
        work.transport.as_ref()?.acceptance.clone()
    }

    pub(crate) fn reservation(
        &self,
        lease: Lease,
        request: &RemoteSubmit,
        controller: &str,
    ) -> Result<PeerReservation> {
        let reservation = PeerReservation {
            lease,
            session: self.authority.session.sequence,
            controller_id: controller.into(),
            alias: request.alias.clone(),
            execution_key: request.exec_key.clone(),
        };
        if !reservation.valid() {
            return Err(Error::Association);
        }
        Ok(reservation)
    }
    fn phase(
        self: &Arc<Self>,
        run: impl FnOnce(
            Arc<Self>,
            Arc<Transport>,
        ) -> futures::future::BoxFuture<'static, Result<Phase>>,
    ) -> Result<Job> {
        self.admit_phase(move |owner, transport, _| run(owner, transport))
    }

    fn admit_phase(
        self: &Arc<Self>,
        run: impl FnOnce(
            Arc<Self>,
            Arc<Transport>,
            &mut JoinSet<PhaseCompletion>,
        ) -> BoxFuture<'static, Result<Phase>>,
    ) -> Result<Job> {
        let mut work = self.work.lock().unwrap_or_else(|e| e.into_inner());
        if work.stopped {
            return Err(Error::Stopped);
        }
        let transport = work.transport.clone().ok_or(Error::Stopped)?;
        let future = run(self.clone(), transport, &mut work.tasks);
        let (sender, receiver) = oneshot::channel();
        work.tasks.spawn(async move {
            let result = Arc::new(future.await);
            let _ = sender.send(result.clone());
            result
        });
        Ok(Job(receiver))
    }
    /// Remove one registry alias, if no run tied to it may still live on the
    /// other machine. `assume_stopped` is the owner's word, for this request
    /// only, that the closed runs have ended; an open run still refuses.
    /// This job owns the alias from before the snapshot until the one edit has
    /// settled, so no claim and no second removal runs beside it. A lost caller changes nothing about the edit, and the selected
    /// number stays kept until a later removal's answer is handed over. It
    /// needs no transport. `reread` reads the registry into the alias table,
    /// which is what settles an edit whose result is unknown. The returned
    /// future answers even if the job is lost.
    pub(crate) fn remove_remote(
        self: &Arc<Self>,
        alias: String,
        assume_stopped: bool,
        associations: Arc<dyn Associations>,
        reread: Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>,
        edit: RegistryEdit,
    ) -> Result<BoxFuture<'static, Result<RemoveAnswer>>> {
        let mut work = self.work.lock().unwrap_or_else(|e| e.into_inner());
        if work.stopped {
            return Err(Error::Stopped);
        }
        let owner = self.clone();
        let (sender, receiver) = oneshot::channel();
        let reached = Arc::new(OnceLock::new());
        let at_edit = reached.clone();
        work.tasks.spawn(async move {
            let (answer, definite) = owner
                .removal(alias, assume_stopped, associations, reread, edit, &at_edit)
                .await;
            match definite {
                Some((removal, removed)) => {
                    removal.hand_over(removed, || sender.send(answer).is_ok());
                }
                // The removal was dropped, which keeps what it selected.
                None => drop(sender.send(answer)),
            }
            Arc::new(Ok(Phase::RemovalSettled))
        });
        Ok(Box::pin(async move {
            receiver.await.unwrap_or_else(|_| Ok(lost(reached.get())))
        }))
    }
    /// One removal's answer. With a definite one comes its owner, still
    /// holding the alias, and whether the edit is known to have happened.
    async fn removal(
        &self,
        alias: String,
        assume_stopped: bool,
        associations: Arc<dyn Associations>,
        reread: Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>,
        edit: RegistryEdit,
        reached: &OnceLock<Option<u64>>,
    ) -> (Result<RemoveAnswer>, Option<(Removal, bool)>) {
        // Ownership is asked once. A removal that finds another one never
        // retries: the alias may name a new registration by then.
        let removal = match self.aliases.begin_removal(&alias) {
            Ok(removal) => removal,
            Err(Held::Claim) => return (Ok(RemoveAnswer::Claiming), None),
            Err(Held::Removal) => return (Ok(RemoveAnswer::Removing), None),
        };
        // The registration is selected from a read made while owning the alias.
        reread().await;
        let listed = removal.listed();
        let selected = match removal.kept() {
            // A kept number is settled first, by the same table. Only the same
            // registration still listed is edited again.
            Some(kept) => {
                let listed = listed.map(|now| now.map(|now| now.number()));
                let earlier = unknown_edit("the earlier removal of this remote is not settled");
                match decide(Some(kept.number()), earlier, listed) {
                    RemoveAnswer::Edit(EditError::NotExecuted(_)) => Some(kept),
                    answer => {
                        // Dropped while it still awaits a read, the removal
                        // keeps the number and the alias held.
                        if keeps(&answer) {
                            return (Ok(answer), None);
                        }
                        return (Ok(answer), Some((removal, false)));
                    }
                }
            }
            None => match listed {
                Some(now) => now,
                None => return (Ok(RemoveAnswer::Removing), None),
            },
        };
        removal.selects(selected.clone());
        let mut runs = match associations
            .runs_of(self.caller.clone(), alias.clone())
            .await
        {
            Ok(runs) => runs,
            Err(error) => return (Err(error.into()), Some((removal, false))),
        };
        runs.retain(|run| run.open || !(assume_stopped || end_confirmed(&run.run)));
        if !runs.is_empty() {
            let runs = runs.into_iter().map(|run| run.run).collect();
            let refused = if assume_stopped {
                RemoveAnswer::StillOpen(runs)
            } else {
                RemoveAnswer::Unconfirmed(runs)
            };
            return (Ok(refused), Some((removal, false)));
        }
        let number = selected.as_ref().map(|selected| selected.number());
        let _ = reached.set(number);
        let table = self.aliases.clone();
        let still: StillSelected = Box::new(move |listed| {
            listed.alias == alias
                && selected
                    .as_ref()
                    .is_some_and(|selected| table.still(selected, listed))
        });
        let edited = AssertUnwindSafe(async move { edit(still).await })
            .catch_unwind()
            .await
            .unwrap_or_else(|_| unknown_edit("the registry edit did not finish"));
        let succeeded = edited.is_ok();
        let listed = if matches!(edited, Err(EditError::Unknown(_))) {
            removal.unknown();
            reread().await;
            removal.listed().map(|now| now.map(|now| now.number()))
        } else {
            None
        };
        let answer = decide(number, edited, listed);
        // A removal not handed back is dropped: the number and the alias stay.
        if keeps(&answer) {
            return (Ok(answer), None);
        }
        (Ok(answer), Some((removal, succeeded)))
    }
    /// Forget one admitted key whose claim is decided.
    fn end_claim(&self, key: &(String, String)) {
        if self
            .claiming
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(key)
        {
            self.aliases.leave_claim(&key.0);
        }
    }

    /// A failed claim can free its key only after the writer has crossed a
    /// fence and a fresh snapshot proves that its atomic reservation is absent.
    async fn claim_absent_after_fence(&self, key: &(String, String)) -> bool {
        if self
            .storage
            .write_daemon_owned(
                self.caller.clone(),
                Lane::Claims,
                Box::new(|_| Ok(())),
                Arc::new(ClaimFence),
            )
            .await
            .is_err()
        {
            return false;
        }
        let Ok(snapshot) = self.storage.read(self.caller.clone()).await else {
            return false;
        };
        // A new outbound claim uses its run ID as the execution key. A run or
        // lease without the reservation is contradictory and keeps custody.
        matches!(
            snapshot.read_peer_reservation(&key.0, &key.1).await,
            Ok(None)
        ) && matches!(snapshot.get(EntityKind::Run, &key.1).await, Ok(None))
            && snapshot
                .read_leases()
                .await
                .is_ok_and(|leases| leases.iter().all(|lease| lease.run != key.1))
    }
    /// Only the original known-committed Created result permits one enqueue.
    /// A dropped caller retains this entire phase and its returned stream.
    /// `number` is the registration the caller selected under: see
    /// [`AliasTable`].
    pub(crate) fn submit(
        self: &Arc<Self>,
        reservation: PeerReservation,
        number: u64,
        request: RemoteSubmit,
    ) -> Result<Job> {
        if reservation.alias != request.alias || reservation.execution_key != request.exec_key {
            return Err(Error::Association);
        }
        let first = {
            let mut attempted = self.attempted.lock().unwrap_or_else(|e| e.into_inner());
            let key = (reservation.alias.clone(), reservation.execution_key.clone());
            match attempted.get(&key) {
                Some(original) if original != &reservation => return Err(Error::Association),
                Some(_) => false,
                None => {
                    attempted.insert(key, reservation.clone());
                    true
                }
            }
        };
        self.phase(move |owner, transport| {
            Box::pin(async move {
                if !first {
                    return Ok(Phase::Existing);
                }
                owner.authority.sample()?;
                if !owner.aliases.enter_claim(&reservation.alias, number) {
                    return Err(Error::Association);
                }
                // Capture the worker on the live link before the reservation
                // commits: the committed original may be submitted only to it.
                // A refusal here precedes the commit, so it holds no lease.
                let pinned = owner.aliases.admit_pin(&reservation.alias, number, || {
                    transport
                        .authority
                        .pin_original(&reservation.alias, &reservation.execution_key)
                });
                if !matches!(pinned, Some(Ok(()))) {
                    owner.aliases.leave_claim(&reservation.alias);
                    return Err(pinned
                        .and_then(std::result::Result::err)
                        .map_or(Error::Association, Into::into));
                }
                let session = owner.authority.session.clone();
                let copy = reservation.clone();
                let outcome = owner
                    .storage
                    .transaction(owner.caller.clone(), Lane::Entities, move |u| {
                        u.reserve_peer(&session, &copy)
                    })
                    .await?;
                owner.aliases.leave_claim(&reservation.alias);
                if outcome == ReservationOutcome::Existing {
                    return Ok(Phase::Existing);
                }
                let handle = transport.authority.submit_original(request)?;
                if handle.pid != 0 {
                    return Err(Error::Association);
                }
                let key = (reservation.alias, reservation.execution_key);
                let mut streams = owner.streams.lock().unwrap_or_else(|e| e.into_inner());
                if streams.contains_key(&key) {
                    return Err(Error::Association);
                }
                streams.insert(
                    key,
                    Arc::new(tokio::sync::Mutex::new(Stream {
                        handle,
                        terminal_hint: false,
                    })),
                );
                Ok(Phase::Submitted)
            })
        })
    }
    /// The remote claim and its one original Submit. Under the phase's own
    /// typed elapsed sample, the transport first answers whether it can carry
    /// the request (`preflight_original`, which also refuses when it does not
    /// answer). Only then is the key admitted, atomically with the exclusion
    /// of any other claim or [`Self::submit`] of it, and the link pinned,
    /// outside the writer, and only if it still holds `worker`, the declared
    /// instance the dispatch was selected under (a replacement refuses here);
    /// `body` then commits the task, Run, lease, request key and original
    /// reservation together; only a known-committed [`Claimed::Created`]
    /// enqueues the request, once, and success is that enqueue on the pinned
    /// link, not delivery. A phase that is not admitted, a stop, a refused
    /// preflight and a refused pin precede the commit and hold no lease and no
    /// admitted key, so the same key may be claimed again. A definite
    /// non-creation outcome (`Replay`, `Exhausted`, `Refused`, `KeyConflict`)
    /// releases only this claim's selected pin and admitted key before
    /// returning. A failed or unknown commit preserves both and sends nothing
    /// more. A refused enqueue after the commit is [`Error::Unsent`]. In every
    /// one of these the durable reservation stays held for recovery and is
    /// never submitted again. The key must not have
    /// been admitted by an earlier claim or [`Self::submit`]; an earlier
    /// attempt is refused here, and a claim still in flight for the key is
    /// refused by the phase. `number` is the alias's registration number,
    /// captured before the read that selected `worker`; a claim whose
    /// registration has since been removed or changed is refused, never moved
    /// to the newer one.
    pub(crate) fn claim(
        self: &Arc<Self>,
        request: RemoteSubmit,
        number: u64,
        worker: String,
        body: ClaimBody,
    ) -> Result<Job> {
        self.claim_gated(request, number, worker, body, None)
    }
    /// [`Self::claim`] under the start controls of `gate`: final admission
    /// before retaining the selected link and entering the claims transaction.
    /// After the claim, the second permission and the transport's own ordered
    /// acceptance have nothing awaited between them. Either refusal after the
    /// commit is [`Error::Unsent`].
    pub(crate) fn claim_gated(
        self: &Arc<Self>,
        request: RemoteSubmit,
        number: u64,
        worker: String,
        body: ClaimBody,
        gate: Option<Arc<Gate>>,
    ) -> Result<Job> {
        self.claim_inner(request, number, worker, body, gate, None)
    }

    pub(crate) fn claim_collected(
        self: &Arc<Self>,
        request: RemoteSubmit,
        number: u64,
        worker: String,
        body: ClaimBody,
        gate: Option<Arc<Gate>>,
        consumer: Consumer,
    ) -> Result<Job> {
        self.claim_inner(request, number, worker, body, gate, Some(consumer))
    }

    fn claim_inner(
        self: &Arc<Self>,
        request: RemoteSubmit,
        number: u64,
        worker: String,
        body: ClaimBody,
        gate: Option<Arc<Gate>>,
        consumer: Option<Consumer>,
    ) -> Result<Job> {
        let key = (request.alias.clone(), request.exec_key.clone());
        if self
            .attempted
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&key)
        {
            return Err(Error::Association);
        }
        #[cfg(feature = "r39-test-barrier")]
        let barrier = R39_CLAIM.try_with(std::cell::Cell::take).ok().flatten();
        #[cfg(test)]
        let handoff_barrier = CLAIM_HANDOFF.try_with(std::cell::Cell::take).ok().flatten();
        self.admit_phase(move |owner, transport, tasks| {
            let delivery =
                consumer.map(|consumer| owner.attach_consumer(transport.clone(), tasks, consumer));
            Box::pin(async move {
                #[cfg(feature = "r39-test-barrier")]
                let barrier = barrier.map(|barrier| {
                    barrier
                        .admitted
                        .send(())
                        .expect("R39 fixture awaits admission");
                    (barrier.caller_lost, barrier.committed, barrier.release)
                });
                // The typed stop at the phase's own sample, before any claim
                // state, pin or write. Nothing was admitted, so nothing is
                // released.
                if owner.authority.sample_stop().is_err() {
                    return Err(Error::ElapsedStopped);
                }
                // The transport measures the identical native frame first. A
                // request it cannot enqueue never reaches the pin or the
                // claims transaction, and a transport that cannot answer
                // refuses. No key is admitted yet.
                if let Err(refused) = transport.authority.preflight_original(&request) {
                    return Ok(Phase::Claimed(Claimed::Unsendable(refused.to_string())));
                }
                // Mark the key as claiming under both locks,
                // so a concurrent claim or an earlier attempt excludes it.
                {
                    let attempted = owner.attempted.lock().unwrap_or_else(|e| e.into_inner());
                    let mut claiming = owner.claiming.lock().unwrap_or_else(|e| e.into_inner());
                    if attempted.contains_key(&key) || claiming.contains(&key) {
                        return Err(Error::Association);
                    }
                    if !owner.aliases.enter_claim(&key.0, number) {
                        return Ok(Phase::Claimed(Claimed::LinkRefused(UNCLAIMABLE.into())));
                    }
                    claiming.insert(key.clone());
                }
                // Final admission before retaining the link. A refusal leaves
                // neither a pin nor a claims transaction behind.
                let start = match gate.map(|gate| gate.launch.admit().map(|start| (start, gate))) {
                    None => None,
                    Some(Ok(admitted)) => Some(admitted),
                    Some(Err(refusal)) => {
                        owner.end_claim(&key);
                        return Ok(Phase::Claimed(Claimed::Controlled(refusal)));
                    }
                };
                // The status may have gone unsaved since the claim entered.
                let pinned = owner.aliases.admit_pin(&key.0, number, || {
                    transport
                        .authority
                        .pin_selected(&request.alias, &request.exec_key, &worker)
                });
                let refused = match pinned {
                    Some(Ok(())) => None,
                    Some(Err(refused)) => Some(refused.to_string()),
                    None => Some(UNCLAIMABLE.into()),
                };
                if let Some(refused) = refused {
                    if let Some((start, _)) = start {
                        start.settle(Effect::NotCommitted);
                        start.end(false);
                    }
                    owner.end_claim(&key);
                    return Ok(Phase::Claimed(Claimed::LinkRefused(refused)));
                }
                let session = owner.authority.session.clone();
                let abandoned = Arc::new(AtomicBool::new(false));
                let refuse_abandoned = abandoned.clone();
                let claimed = owner
                    .storage
                    .transaction(owner.caller.clone(), Lane::Claims, move |u| {
                        if refuse_abandoned.load(Ordering::Acquire) {
                            return Err(StoreError::StaleEpoch);
                        }
                        body(u, &session)
                    })
                    .await;
                let claimed = match claimed {
                    Ok(claimed) => claimed,
                    Err(error) => {
                        // A fence that overtakes an admitted write must also
                        // prevent that write from committing after the fence.
                        abandoned.store(true, Ordering::Release);
                        let absent = owner.claim_absent_after_fence(&key).await;
                        if absent {
                            if let Err(error) = transport.authority.release_selected_pin(
                                &request.alias,
                                &request.exec_key,
                                &worker,
                            ) {
                                tracing::debug!(%error, "Peer selected pin release unavailable");
                            }
                            owner.end_claim(&key);
                        }
                        // A present row or unreadable verdict retains W0.
                        // This failed job never attempts Submit.
                        if let Some((start, _)) = start {
                            if absent {
                                start.settle(Effect::NotCommitted);
                                start.end(false);
                            } else {
                                start.fail(&error);
                            }
                        }
                        return Err(error.into());
                    }
                };
                let Claimed::Created(created) = claimed else {
                    // Nothing committed under this key; it can never be sent.
                    // Release only this claim's selected pin before settling
                    // start controls or freeing `claiming`.
                    if matches!(
                        claimed,
                        Claimed::Replay(_)
                            | Claimed::Exhausted(_)
                            | Claimed::Refused(_)
                            | Claimed::KeyConflict
                    ) && let Err(error) = transport.authority.release_selected_pin(
                        &request.alias,
                        &request.exec_key,
                        &worker,
                    ) {
                        tracing::debug!(%error, "Peer selected pin release unavailable");
                    }
                    if let Some((start, gate)) = start {
                        start.settle(Effect::NotCommitted);
                        if matches!(claimed, Claimed::Exhausted(_)) {
                            *gate.exhausted.lock().unwrap_or_else(|e| e.into_inner()) = Some(start);
                        } else {
                            if let Claimed::Replay(Some(run)) = &claimed {
                                gate.launch.observe(run.clone());
                            }
                            start.end(false);
                        }
                    }
                    owner.end_claim(&key);
                    return Ok(Phase::Claimed(claimed));
                };
                if let Some((start, _)) = &start {
                    start.settle(Effect::Committed {
                        run: created.lease.run.clone(),
                    });
                }
                let valid = created.reservation.valid()
                    && created.reservation.alias == request.alias
                    && created.reservation.execution_key == request.exec_key;
                owner
                    .attempted
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(key.clone(), created.reservation.clone());
                owner.end_claim(&key);
                if !valid {
                    if let Some((start, _)) = start {
                        start.end(true);
                    }
                    return Err(Error::Association);
                }
                #[cfg(feature = "r39-test-barrier")]
                if let Some((caller_lost, committed, release)) = barrier {
                    park_r39_claim(
                        caller_lost,
                        committed,
                        release,
                        &created.lease,
                        &request.exec_key,
                    )
                    .await;
                }
                #[cfg(test)]
                if let Some(barrier) = handoff_barrier {
                    barrier
                        .committed
                        .send(())
                        .expect("fixture observes the committed claim");
                    barrier.release.await.expect("fixture releases the claim");
                    barrier
                        .reader_present
                        .send(delivery.as_ref().is_some_and(|send| !send.is_closed()))
                        .expect("fixture observes the reader before Submit");
                }
                // Success is a positive enqueue on the pinned link. A refusal
                // after the commit keeps the fenced reservation held and is
                // reported as such; it is never resent or reclaimed here.
                // Under controls the second permission is a book step and the
                // transport asks its common condition again under the lock
                // that orders its close. Nothing is awaited between them.
                let sent = match &start {
                    None => transport
                        .authority
                        .submit_original(request)
                        .map_err(|refused| refused.to_string()),
                    Some((start, gate)) if start.go().is_ok() => match gate
                        .acceptance
                        .accept_original(request, &|| start.may_accept())
                    {
                        Accepted::Accepted(handle) => Ok(handle),
                        Accepted::Returned { reason, .. } => Err(reason),
                    },
                    Some(_) => Err("the start's second permission was refused".to_owned()),
                };
                let handle = match sent {
                    Ok(handle) => handle,
                    Err(reason) => {
                        if let Some((start, _)) = start {
                            start.end_held();
                        }
                        return Err(Error::Unsent {
                            lease: Box::new(created.lease.clone()),
                            reason,
                        });
                    }
                };
                let retained = handle.pid == 0 && {
                    let mut streams = owner.streams.lock().unwrap_or_else(|e| e.into_inner());
                    let absent = !streams.contains_key(&key);
                    if absent {
                        streams.insert(
                            key,
                            Arc::new(tokio::sync::Mutex::new(Stream {
                                handle,
                                terminal_hint: false,
                            })),
                        );
                    }
                    absent
                };
                if let Some((start, _)) = start {
                    start.end(!retained);
                }
                if !retained {
                    return Err(Error::Association);
                }
                if let Some(delivery) = delivery {
                    // The reader waits for this handoff even during Stop.
                    // Cancellation of stream reads leaves the reservation held.
                    let _ = delivery.send((created.reservation.clone(), created.task.clone()));
                }
                Ok(Phase::Claimed(Claimed::Created(created)))
            })
        })
    }
    /// Original correlation and live custody are separate: observe outside the
    /// writer, then consume the opaque challenge in the exact fenced mutation.
    pub(crate) fn bind(self: &Arc<Self>, reservation: PeerReservation) -> Result<Job> {
        self.phase(move |owner, transport| {
            Box::pin(async move {
                owner.bind_original(&transport, &reservation).await?;
                Ok(Phase::Bound)
            })
        })
    }

    async fn bind_original(
        &self,
        transport: &Transport,
        reservation: &PeerReservation,
    ) -> Result<()> {
        self.authority.sample()?;
        let evidence = transport
            .authority
            .original_binding(&reservation.alias, &reservation.execution_key)?;
        if !matches!(&evidence, ExecutionIdentity::PeerV2 { controller_id, alias, execution_key, .. }
            if controller_id == &reservation.controller_id && alias == &reservation.alias
                && execution_key == &reservation.execution_key)
        {
            return Err(Error::Association);
        }
        let session = self.authority.session.clone();
        transport
            .authority
            .observe(PeerTransition {
                project: self.caller.project.clone(),
                current: session.clone(),
                prior: None,
                lease: reservation.lease.clone(),
                evidence: evidence.clone(),
                action: PeerAction::Reserve,
            })
            .await?;
        let reservation = reservation.clone();
        self.storage
            .transaction(self.caller.clone(), Lane::Entities, move |unit| {
                unit.bind_peer(&session, &reservation, &evidence)
            })
            .await?;
        Ok(())
    }
    /// Enqueue for an execution that still has an engine stream. This does
    /// not settle its durable reservation.
    pub(crate) fn cancel(self: &Arc<Self>, alias: String, key: String) -> Result<Job> {
        self.stream(&alias, &key)?;
        self.phase(move |_owner, transport| {
            Box::pin(async move {
                transport.bridge.cancel(&alias, &key).await?;
                Ok(Phase::CancellationPending)
            })
        })
    }

    /// After the owner's known commit, retire the exact closure, then enqueue
    /// one best-effort Cancel without looking for the retired stream.
    pub(crate) async fn finish_owner_cancel(
        &self,
        reservation: PeerReservation,
        number: Option<u64>,
    ) {
        if let Err(error) = self.retire_and_cancel(&reservation, number).await {
            tracing::debug!(%error, "Could not enqueue the owner cancellation");
        }
    }

    async fn retire_and_cancel(
        &self,
        reservation: &PeerReservation,
        number: Option<u64>,
    ) -> Result<()> {
        let Some(closure) =
            KnownPeerClosure::read(self.storage.as_ref(), self.caller.clone(), reservation).await?
        else {
            return Err(Error::Association);
        };
        // Local custody ends at the known close, even if removal prevents a send.
        self.evict(closure.reservation());
        let transport = {
            let work = self.work.lock().unwrap_or_else(|e| e.into_inner());
            if work.stopped {
                return Err(Error::Stopped);
            }
            work.transport.clone().ok_or(Error::Stopped)?
        };
        if number.is_none()
            && let Some(registry) = &self.registry
        {
            // On startup the recovered transport can precede the first link
            // poll. A registry read must still respect the captured generation.
            let captured = self.aliases.numbers();
            if captured.get(&reservation.alias).copied().unwrap_or(0) == 0 {
                self.aliases.observe(&captured, &registry().await?);
            }
        }
        let registration = tokio::select! {
            biased;
            () = self.stop_consumers.cancelled() => return Err(Error::Stopped),
            hold = self.aliases.hold_registered(&reservation.alias, number.unwrap_or(0)) => hold,
        };
        let Some(_registration) = registration else {
            return Ok(());
        };
        transport.authority.acknowledge_closed(&closure)?;
        transport
            .bridge
            .cancel(&reservation.alias, &reservation.execution_key)
            .await?;
        Ok(())
    }
    fn stream(&self, alias: &str, key: &str) -> Result<Arc<tokio::sync::Mutex<Stream>>> {
        self.streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(alias.into(), key.into()))
            .cloned()
            .ok_or(Error::Association)
    }
    #[cfg(test)]
    pub(crate) fn retains_stream(&self, alias: &str, key: &str) -> bool {
        self.stream(alias, key).is_ok()
    }
    pub(crate) async fn next(&self, alias: &str, key: &str) -> Result<Option<RemoteRunEvent>> {
        let stream = self.stream(alias, key)?;
        let mut stream = stream.lock().await;
        let event = stream.handle.events.next().await;
        match &event {
            Some(event) if event.is_terminal_hint() => stream.terminal_hint = true,
            Some(RemoteRunEvent::Unknown) | None => stream.terminal_hint = false,
            _ => {}
        }
        Ok(event)
    }

    /// A known Closed readback is sufficient for acknowledgement. For every
    /// held execution the worker's hint only prompts a fresh terminal Attach.
    pub(crate) fn settle(
        self: &Arc<Self>,
        reservation: PeerReservation,
        record: FinishRecord,
        scheduling: &SchedulingConfig,
    ) -> Result<Job> {
        if record.project != self.caller.project
            || record.run != reservation.lease.run
            || record.task != reservation.lease.task
            || record.agent != reservation.lease.agent
            || record.lineage != reservation.lease.lineage
            || record.epoch != reservation.lease.epoch
        {
            return Err(Error::Association);
        }
        let scheduling = scheduling.clone();
        self.phase(move |owner, transport| {
            Box::pin(async move {
                owner
                    .settle_stream(&transport, &reservation, record, &scheduling, None)
                    .await
            })
        })
    }

    async fn settle_stream(
        &self,
        transport: &Transport,
        reservation: &PeerReservation,
        mut record: FinishRecord,
        scheduling: &SchedulingConfig,
        replay: Option<&mut consumer::EventCursor<'_>>,
    ) -> Result<Phase> {
        self.authority.sample()?;
        let current = self.authority.session.clone();
        let attempt = record.policy.attempt;
        if let Some(closure) =
            KnownPeerClosure::read(self.storage.as_ref(), self.caller.clone(), reservation).await?
        {
            // A second acknowledgement could discard the owner's Cancel.
            if !self.owner_cancelled(reservation, attempt).await? {
                self.acknowledge_closure(transport, &closure);
            }
            return Ok(Phase::AlreadyClosed);
        }
        let stream = self.stream(&reservation.alias, &reservation.execution_key)?;
        if !stream.lock().await.terminal_hint {
            return Err(Error::Unknown);
        }
        let evidence = transport
            .authority
            .original_binding(&reservation.alias, &reservation.execution_key)?;
        if replay
            .as_ref()
            .and_then(|cursor| cursor.recovered_evidence())
            .is_some_and(|expected| expected != &evidence)
            || !matches!(&evidence, ExecutionIdentity::PeerV2 { controller_id, alias, execution_key, .. }
                if controller_id == &reservation.controller_id && alias == &reservation.alias
                    && execution_key == &reservation.execution_key)
        {
            return Err(Error::Association);
        }
        let outcome = transport
            .authority
            .observe_terminal(PeerTransition {
                project: self.caller.project.clone(),
                current: current.clone(),
                prior: None,
                lease: reservation.lease.clone(),
                evidence: evidence.clone(),
                action: PeerAction::Terminal,
            })
            .await;
        if let Some(replay) = replay {
            // Drain even when the challenge was refused. Its offered events
            // remain progress, and make room for the next bounded challenge.
            let mut reader = stream.lock().await;
            record.last_event_number = match replay
                .drain(self, &mut reader, reservation, &evidence)
                .await
            {
                Err(Error::ReplayAppend(StoreError::StaleEpoch))
                    if self.owner_cancelled(reservation, attempt).await? =>
                {
                    return Ok(Phase::AlreadyClosed);
                }
                result => result?,
            };
        }
        let outcome = outcome?;
        apply_terminal_outcome(&reservation.alias, &mut record, &outcome, scheduling)?;
        let committed = KnownPeerClosure::commit(
            self.storage.as_ref(),
            self.caller.clone(),
            reservation.clone(),
            move |unit, reservation| {
                let finish = if record.outcome.status == RunStatus::Succeeded {
                    record.evaluate_remote(unit, &reservation.alias, &outcome)
                } else {
                    evaluate_finish(unit, &record)
                }?;
                let close = unit.close_peer_terminal(
                    &current,
                    reservation,
                    &evidence,
                    &outcome,
                    &finish,
                    record.policy.now_ms,
                )?;
                if matches!(close, ReservationClose::Settled(_)) {
                    for (after, dropped) in record.event_gaps {
                        unit.record_event_gap(&record.run, after, dropped)?;
                    }
                }
                Ok(close)
            },
        )
        .await;
        let (closure, close) = match committed {
            Err(StoreError::StaleEpoch) if self.owner_cancelled(reservation, attempt).await? => {
                return Ok(Phase::AlreadyClosed);
            }
            result => result?,
        };
        let phase = match close {
            ReservationClose::Settled(_) => Phase::Settled,
            ReservationClose::AlreadyClosed => Phase::AlreadyClosed,
        };
        self.acknowledge_closure(transport, &closure);
        Ok(phase)
    }

    fn acknowledge_closure(&self, transport: &Transport, closure: &KnownPeerClosure) {
        self.evict(closure.reservation());
        if let Err(error) = transport.authority.acknowledge_closed(closure) {
            tracing::debug!(%error, "Peer closure acknowledgement deferred");
        }
    }

    pub(crate) fn evict(&self, reservation: &PeerReservation) {
        let key = (reservation.alias.clone(), reservation.execution_key.clone());
        self.streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&key);
        self.attempted
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&key);
        if let Some(discovery) = self
            .discovery
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_mut()
        {
            discovery.retain(|entry| match &entry.row {
                PeerDiscovery::Bound(binding) => !matches!(&binding.evidence,
                    ExecutionIdentity::PeerV2 { alias, execution_key, .. } if alias == &key.0 && execution_key == &key.1),
                PeerDiscovery::Uncertain(held) => held.alias != key.0 || held.execution_key != key.1,
            });
        }
    }
    /// Called after external calls/collectors are quiesced, before releasing
    /// storage. Every admitted phase is joined, including lost caller results.
    /// Joined work keeps the installed transport; once every phase has ended
    /// the runtime drops its hold on it. Otherwise the transport's facade
    /// reaches this runtime and its storage again, and the data directory stays
    /// locked until the process exits.
    pub(crate) async fn shutdown(&self) -> Vec<JoinedPhase> {
        let _shutdown = self.shutdown_gate.lock().await;
        self.work.lock().unwrap_or_else(|e| e.into_inner()).stopped = true;
        self.stop_consumers.cancel();
        // Retain under the same lock that removes each task. Neither a dropped
        // drain nor an outer shutdown await may discard the sole typed result.
        // Each caller receives a snapshot; repeated/concurrent drains therefore
        // report the same failures, including the original non-Clone JoinError.
        let (completed, transport) = std::future::poll_fn(|cx| {
            let mut work = self.work.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                match work.tasks.poll_join_next(cx) {
                    // Stop joins the consumer. A clean consumer exit adds no
                    // second dispatch receipt for the already-reported claim.
                    std::task::Poll::Ready(Some(Ok(result)))
                        if matches!(result.as_ref(), Ok(Phase::ConsumerEnded)) => {}
                    std::task::Poll::Ready(Some(result)) => {
                        work.completed.push(result.map_err(Arc::new));
                    }
                    std::task::Poll::Ready(None) => {
                        // Admission is closed, so nothing can take it again.
                        // Retained streams only hold receivers, not the hub.
                        return std::task::Poll::Ready((
                            work.completed.clone(),
                            work.transport.take(),
                        ));
                    }
                    std::task::Poll::Pending => return std::task::Poll::Pending,
                }
            }
        })
        .await;
        // Dropped outside the lock: releasing the last hub reference runs
        // arbitrary teardown.
        drop(transport);
        completed
    }
    /// The owner is being dropped without an explicit shutdown. Closes
    /// admission, aborts every pending phase and gives up the installed
    /// transport, whose hub reaches this runtime and its storage again.
    /// Aborted phases produce no typed result; only [`Self::shutdown`] reports
    /// outcomes. Harmless after an orderly shutdown, which already did all of
    /// it.
    pub(crate) fn abandon(&self) {
        let transport = {
            let mut work = self.work.lock().unwrap_or_else(|e| e.into_inner());
            work.stopped = true;
            work.tasks.abort_all();
            work.transport.take()
        };
        // Dropped outside the lock: releasing the last hub reference runs
        // arbitrary teardown.
        drop(transport);
    }
}

/// Maximum per-field token count accepted from one peer run (10^12).
/// Counts above this bound are treated as not reported (`None`) with a warning.
/// The bound limits one run's contribution. An accepted count can still exceed
/// the remaining capacity of a checked `i64` project total.
const MAX_PEER_REPORTED_TOKENS_PER_FIELD: u64 = 1_000_000_000_000;

/// Convert one peer-reported `TokenUsage` counter to a stored SQLite count.
/// The unchanged wire format encodes absent and explicit zero identically as
/// `0`, so zero stays unknown (`None`) without a warning. A count above
/// [`MAX_PEER_REPORTED_TOKENS_PER_FIELD`] also counts as not reported (`None`)
/// with one warning naming the peer, run, and field; sibling fields and
/// settlement continue normally.
fn positive_reported_count(peer: &str, run: &str, field: &'static str, count: u64) -> Option<i64> {
    if count == 0 {
        return None;
    }
    if count > MAX_PEER_REPORTED_TOKENS_PER_FIELD {
        tracing::warn!(
            peer = %peer,
            run = %run,
            field,
            reported = count,
            limit = MAX_PEER_REPORTED_TOKENS_PER_FIELD,
            "peer-reported token count exceeds per-run plausibility limit; treating field as not reported"
        );
        return None;
    }
    i64::try_from(count).ok()
}

fn apply_terminal_outcome(
    peer: &str,
    record: &mut FinishRecord,
    outcome: &RemoteOutcome,
    scheduling: &SchedulingConfig,
) -> Result<()> {
    let policy = &mut record.policy;
    let (run, result) = outcome.finish_fields(orch_core::clock::iso_from_epoch_ms(policy.now_ms));
    let changed_status = record.outcome.status != run.status;
    let tokens = run.tokens;
    record.outcome = run;
    record.result = result.map(|result| result.summary);
    // Persist positive peer-reported counts within the per-field plausibility
    // limit from the challenged terminal outcome without inventing zeros for
    // zero, absent, or out-of-range fields, without leaking
    // `TokenUsage::total`, and without discarding already-observed usage when
    // the wire outcome omits, zeroes, or exceeds the limit on a counter.
    if let Some(tokens) = tokens {
        for (field, destination, reported) in [
            ("tokens_input", &mut record.usage.tokens_input, tokens.input),
            (
                "tokens_output",
                &mut record.usage.tokens_output,
                tokens.output,
            ),
            (
                "tokens_reasoning",
                &mut record.usage.tokens_reasoning,
                tokens.reasoning,
            ),
            (
                "tokens_cache_read",
                &mut record.usage.tokens_cache_read,
                tokens.cache_read,
            ),
            (
                "tokens_cache_write",
                &mut record.usage.tokens_cache_write,
                tokens.cache_write,
            ),
        ] {
            if let Some(count) = positive_reported_count(peer, &record.run, field, reported) {
                *destination = Some(count);
            }
        }
    }

    if outcome.requires_review() {
        policy.completion_override = Some(TaskStatus::Review);
        policy.decision = Some(DecisionContext::ExplicitOverride);
        policy.remove_workspace = false;
    } else if changed_status {
        // Criteria, overrides and workspace effects captured for a different
        // terminal status cannot decide this finish.
        policy.completion_override = None;
        policy.decision = Some(DecisionContext::Ordinary);
        policy.remove_workspace = false;
    }
    if record.outcome.status != RunStatus::Failed || policy.attempt >= policy.max_attempts {
        policy.retry = None;
    } else if changed_status || policy.retry.is_none() {
        let base = scheduling.retry_base_delay_ms;
        let max = scheduling.retry_max_delay_ms;
        let delay = orch_domain::calculate_retry_delay(policy.attempt.saturating_sub(1), base, max);
        let next_attempt = policy
            .attempt
            .checked_add(1)
            .ok_or(StoreError::CounterExhausted)?;
        let due_at_ms = policy
            .now_ms
            .checked_add(i64::try_from(delay).map_err(|_| StoreError::CounterExhausted)?)
            .ok_or(StoreError::CounterExhausted)?;
        policy.retry = Some(RetryObservation {
            next_attempt,
            base_delay_ms: base,
            max_delay_ms: max,
            sampled_delay_ms: delay,
            due_at_ms,
        });
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    pub(crate) fn admit(
        owner: &Arc<PeerRuns>,
        future: impl std::future::Future<Output = Result<Phase>> + Send + 'static,
    ) -> Job {
        owner.phase(move |_, _| Box::pin(future)).unwrap()
    }
    pub(crate) fn pending(owner: &PeerRuns) -> usize {
        owner.work.lock().unwrap().tasks.len()
    }
    /// What the owner still retains for one key: its stream, its original
    /// attempt, and whether the key is admitted to a claim not yet decided.
    pub(crate) fn retained(owner: &PeerRuns, alias: &str, key: &str) -> (bool, bool, bool) {
        let key = (alias.to_owned(), key.to_owned());
        (
            owner.streams.lock().unwrap().contains_key(&key),
            owner.attempted.lock().unwrap().contains_key(&key),
            owner.claiming.lock().unwrap().contains(&key),
        )
    }
    pub(crate) fn apply_terminal_outcome(
        peer: &str,
        record: &mut FinishRecord,
        outcome: &RemoteOutcome,
        scheduling: &SchedulingConfig,
    ) -> Result<()> {
        super::apply_terminal_outcome(peer, record, outcome, scheduling)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::container::finish_spool::port::{DecisionContext, FinishPolicy};
    use orch_core::{RunUsage, store::finish::RunOutcome};
    use orch_domain::{AdapterErrorKind, TokenUsage};

    #[derive(Clone, Default)]
    struct Warnings(Arc<Mutex<Vec<BTreeMap<&'static str, String>>>>);

    impl Warnings {
        fn taken(&self) -> Vec<BTreeMap<&'static str, String>> {
            std::mem::take(&mut *self.0.lock().expect("read warnings"))
        }
    }

    impl tracing::Subscriber for Warnings {
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
            *metadata.level() == tracing::Level::WARN
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            struct Fields(BTreeMap<&'static str, String>);
            impl tracing::field::Visit for Fields {
                fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                    self.0.insert(field.name(), value.to_owned());
                }
                fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
                    self.0.insert(field.name(), value.to_string());
                }
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    self.0.insert(field.name(), format!("{value:?}"));
                }
            }
            let mut fields = Fields(BTreeMap::new());
            event.record(&mut fields);
            self.0.lock().expect("record warning").push(fields.0);
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    fn seeded_record(usage: RunUsage) -> FinishRecord {
        FinishRecord {
            project: "peer-usage".into(),
            run: "run_peer".into(),
            task: "tsk_peer".into(),
            agent: "agent@worker".into(),
            lineage: "lineage".into(),
            epoch: 1,
            outcome: RunOutcome {
                status: RunStatus::Succeeded,
                finished_at: "2026-12-31T00:00:00Z".into(),
                error: None,
                error_kind: None,
                tokens: None,
            },
            result: Some("unchallenged".into()),
            usage,
            last_event_number: None,
            event_gaps: vec![],
            policy: FinishPolicy {
                decision: Some(DecisionContext::Ordinary),
                attempt: 1,
                max_attempts: 1,
                task_autonomous: false,
                remote_controlled: false,
                approval_policy: None,
                completion_override: None,
                local_accounting: false,
                runtime_ms: 0,
                remove_workspace: false,
                now_ms: 1_796_000_000_000,
                retry: None,
            },
        }
    }

    #[test]
    fn apply_terminal_outcome_maps_positive_counts_and_leaves_zero_absent_or_overflow_unknown() {
        let scheduling = orch_domain::OrchestratorConfig::default().scheduling;
        let warnings = Warnings::default();
        // With a second dispatcher registered, a callsite first reached on
        // another test's thread is not cached as disabled for this one.
        let _other = tracing::Dispatch::new(Warnings::default());
        let _logs = tracing::subscriber::set_default(warnings.clone());

        let empty_with_model = RunUsage {
            model: Some("requested-model".into()),
            ..RunUsage::default()
        };

        // Mixed positive (including the exact plausibility limit) and zero fields,
        // with a non-matching wire `total`, emit no warning.
        let reported = TokenUsage {
            input: 42,
            output: 0,
            reasoning: 1,
            total: 9_999,
            cache_read: MAX_PEER_REPORTED_TOKENS_PER_FIELD,
            cache_write: 0,
        };
        let mut record = seeded_record(empty_with_model.clone());
        apply_terminal_outcome(
            "worker",
            &mut record,
            &RemoteOutcome::Succeeded {
                summary: "done".into(),
                files_changed: vec![],
                branch: None,
                review_results: None,
                tokens: Some(reported),
            },
            &scheduling,
        )
        .expect("mixed success applies");
        assert_eq!(record.outcome.tokens, Some(reported));
        assert_eq!(
            record.usage,
            RunUsage {
                tokens_input: Some(42),
                tokens_output: None,
                tokens_reasoning: Some(1),
                tokens_cache_read: Some(MAX_PEER_REPORTED_TOKENS_PER_FIELD as i64),
                tokens_cache_write: None,
                model: Some("requested-model".into()),
                adapter_version: None,
            }
        );
        assert!(warnings.taken().is_empty(), "in-limit counts warn nothing");

        // Counts above the plausibility limit (limit + 1, i64::MAX, u64::MAX) stay
        // unknown per field with one warning per over-limit field naming peer, run,
        // and field while valid sibling counts persist.
        for (input_val, output_val) in [
            (MAX_PEER_REPORTED_TOKENS_PER_FIELD + 1, i64::MAX as u64),
            ((i64::MAX as u64) + 1, u64::MAX),
        ] {
            let overflowing = TokenUsage {
                input: input_val,
                output: output_val,
                reasoning: 17,
                total: u64::MAX,
                cache_read: 0,
                cache_write: 3,
            };
            let mut record = seeded_record(empty_with_model.clone());
            apply_terminal_outcome(
                "worker",
                &mut record,
                &RemoteOutcome::Succeeded {
                    summary: "done".into(),
                    files_changed: vec![],
                    branch: None,
                    review_results: None,
                    tokens: Some(overflowing),
                },
                &scheduling,
            )
            .expect("over-limit counts degrade per field to unknown");
            assert_eq!(record.outcome.tokens, Some(overflowing));
            assert_eq!(
                record.usage,
                RunUsage {
                    tokens_input: None,
                    tokens_output: None,
                    tokens_reasoning: Some(17),
                    tokens_cache_read: None,
                    tokens_cache_write: Some(3),
                    model: Some("requested-model".into()),
                    adapter_version: None,
                }
            );
            let emitted = warnings.taken();
            assert_eq!(
                emitted.len(),
                2,
                "one warning per over-limit field: {emitted:?}"
            );
            assert_eq!(emitted[0].get("peer").map(String::as_str), Some("worker"));
            assert_eq!(emitted[0].get("run").map(String::as_str), Some("run_peer"));
            assert_eq!(
                emitted[0].get("field").map(String::as_str),
                Some("tokens_input")
            );
            assert_eq!(
                emitted[0].get("reported").map(String::as_str),
                Some(input_val.to_string().as_str())
            );
            assert_eq!(emitted[1].get("peer").map(String::as_str), Some("worker"));
            assert_eq!(emitted[1].get("run").map(String::as_str), Some("run_peer"));
            assert_eq!(
                emitted[1].get("field").map(String::as_str),
                Some("tokens_output")
            );
            assert_eq!(
                emitted[1].get("reported").map(String::as_str),
                Some(output_val.to_string().as_str())
            );
        }

        // All-zero counts with a positive `total` stay unknown across all five fields
        // without warnings.
        let zero_only = TokenUsage {
            input: 0,
            output: 0,
            reasoning: 0,
            total: 777,
            cache_read: 0,
            cache_write: 0,
        };
        let mut record = seeded_record(empty_with_model.clone());
        apply_terminal_outcome(
            "worker",
            &mut record,
            &RemoteOutcome::Succeeded {
                summary: "done".into(),
                files_changed: vec![],
                branch: None,
                review_results: None,
                tokens: Some(zero_only),
            },
            &scheduling,
        )
        .expect("all-zero counts apply as unknown");
        assert_eq!(record.outcome.tokens, Some(zero_only));
        assert_eq!(record.usage, empty_with_model);
        assert!(warnings.taken().is_empty());

        // Absent tokens and non-success outcomes leave unknown usage untouched.
        for outcome in [
            RemoteOutcome::Succeeded {
                summary: "done".into(),
                files_changed: vec![],
                branch: None,
                review_results: None,
                tokens: None,
            },
            RemoteOutcome::ReviewFailed {
                summary: "review".into(),
                review_results: vec![],
            },
            RemoteOutcome::IntegrationFailed {
                summary: "integration".into(),
                info: "conflict".into(),
            },
            RemoteOutcome::Failed {
                error: "failed".into(),
                error_kind: Some(AdapterErrorKind::Unknown),
            },
            RemoteOutcome::Cancelled {
                reason: "stopped".into(),
            },
        ] {
            let mut record = seeded_record(empty_with_model.clone());
            apply_terminal_outcome("worker", &mut record, &outcome, &scheduling)
                .expect("outcome without tokens applies");
            assert_eq!(record.outcome.tokens, None);
            assert_eq!(
                record.usage, empty_with_model,
                "unknown counts must stay unknown for {outcome:?}"
            );
        }
        assert!(warnings.taken().is_empty());

        // Prior observed usage survives absent, zero, or over-limit wire fields,
        // while valid positive wire counts replace their matching counter.
        let observed = RunUsage {
            tokens_input: Some(11),
            tokens_output: Some(7),
            tokens_reasoning: Some(5),
            tokens_cache_read: Some(3),
            tokens_cache_write: Some(2),
            model: Some("model-x".into()),
            adapter_version: Some("cli-1.2.3".into()),
        };
        let mut record = seeded_record(observed.clone());
        apply_terminal_outcome(
            "worker",
            &mut record,
            &RemoteOutcome::Succeeded {
                summary: "done".into(),
                files_changed: vec![],
                branch: None,
                review_results: None,
                tokens: None,
            },
            &scheduling,
        )
        .expect("absent wire tokens preserve prior observed usage");
        assert_eq!(record.usage, observed);
        assert!(warnings.taken().is_empty());

        let mut record = seeded_record(observed);
        apply_terminal_outcome(
            "worker",
            &mut record,
            &RemoteOutcome::Succeeded {
                summary: "done".into(),
                files_changed: vec![],
                branch: None,
                review_results: None,
                tokens: Some(TokenUsage {
                    input: 50,
                    output: 0,
                    reasoning: MAX_PEER_REPORTED_TOKENS_PER_FIELD + 1,
                    total: 50,
                    cache_read: 9,
                    cache_write: 0,
                }),
            },
            &scheduling,
        )
        .expect("positive wire tokens update matching fields without erasing others");
        assert_eq!(
            record.usage,
            RunUsage {
                tokens_input: Some(50),
                tokens_output: Some(7),
                tokens_reasoning: Some(5),
                tokens_cache_read: Some(9),
                tokens_cache_write: Some(2),
                model: Some("model-x".into()),
                adapter_version: Some("cli-1.2.3".into()),
            }
        );
        let emitted = warnings.taken();
        assert_eq!(emitted.len(), 1, "{emitted:?}");
        assert_eq!(
            emitted[0].get("field").map(String::as_str),
            Some("tokens_reasoning")
        );
    }
}
