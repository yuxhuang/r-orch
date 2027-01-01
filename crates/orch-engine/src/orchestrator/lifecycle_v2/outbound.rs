//! Native outbound dispatch of a task to a projected remote agent (option 1).
//!
//! The controller keeps no Agent row for a worker's agents. The directory
//! projects them from the peer's advertisement; a dispatch names one by its
//! canonical `<worker agent id>@<alias>` and the claims transaction binds the
//! request key, retry transition, task, Run, fenced lease and the original
//! peer reservation together, with no Agent revision and no Agent write. Link
//! observation (directory reads and the link pin) happens outside the SQLite
//! writer. Only the committed original `Created` reservation sends one Submit;
//! `PeerRuns::claim` owns that order. Cached advertisement fields choose among
//! candidates; they never authorize anything the receiving worker decides for
//! itself (its own agent configuration and approval policy).
//!
//! The project's agent limit ([`crate::run_cap`]) is on this machine's runs, so
//! no claim here reads it. The peer limits its own, and the one active lease per
//! agent holds a remote agent to one task.
//!
//! Not here: custody, restart/orphan policy, the event collector and its
//! spool, metadata/liveness publication for a native daemon, cancellation.
//! A claim that cannot send leaves its reservation held, and nothing submits
//! it again.
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
};

use orch_core::{
    clock::Clock,
    ids::IdGenerator,
    remote::RemoteSubmit,
    store::{
        Caller, Entity, EntityKind, Filter, Record, Storage, StoreError, UnitOfWork,
        leases::restart::{PeerReservation, RestartSession},
        request_keys::{KeyCheck, RequestScope},
    },
};
use orch_domain::{Agent, OrchestratorConfig, Task, TaskStatus};

use super::{
    assembly::{
        Lifecycle,
        admission::{DiskAdmission, Held, Refusal as Floor},
    },
    coordinator::{self, Blocked},
    permanent_failure,
    start::{self, StartError},
};
mod drain;

use crate::{
    joined_controls::{self, Acceptance, Effect, Launch, Origin},
    orchestrator::claim_v2::{self, ClaimResult, Mode, Refusal, RemoteClaimRequest},
    peer_facade::runtime::{self, Claimed, Created, PeerRuns, Phase},
    scheduler::stored::{PlanEvidence, RemoteCandidate},
};

#[cfg(test)]
tokio::task_local! {
    static FIXTURE_READS_TERMINAL: ();
}

/// A native outbound dispatch: stored task, remote agent and request key.
#[derive(Debug, Clone)]
pub struct Request {
    pub task: String,
    /// The canonical `<id>@<alias>`, or a display name that resolves to
    /// exactly one projected remote agent. Resolved once, here.
    pub agent: String,
    pub key: String,
    pub explicit: bool,
}

/// What an outbound dispatch decided. [`Self::Submitted`] and [`Self::Held`]
/// are the only outcomes that left a lease and a reservation. Every other
/// outcome sent nothing and holds neither ([`Self::Exhausted`] records the
/// task's final failure). A caller that got an error instead has learned
/// nothing about whether a claim exists (an unknown commit, a stop, a lost
/// waiter): replay the same request key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Dispatched {
    /// Committed, and its one original Submit placed on the pinned link's
    /// queue. This reports the enqueue, not delivery: the worker may not have
    /// received it yet, and a later link loss is the lease's recovery to
    /// settle, never a reason to submit again.
    Submitted {
        task: String,
        run: String,
        agent: String,
        alias: String,
        epoch: u64,
    },
    /// Committed, but the transport refused to enqueue the original Submit
    /// (the link was replaced or lost after the pin, or the transport
    /// stopped). The fenced original reservation stays held for
    /// reconciliation. Nothing was sent, and nothing is resent, reclaimed or
    /// settled here.
    Held {
        task: String,
        run: String,
        agent: String,
        alias: String,
        epoch: u64,
        reason: String,
    },
    /// The native transport cannot carry this request: its Submit exceeds one
    /// frame, the remote roster in its prompt is over the bound, or the
    /// transport does not answer. Refused before any pin, claim or send.
    Unsendable(String),
    /// The request key already ran; this is its receipt, never a new claim.
    Replay(Option<String>),
    Blocked(&'static str),
    Refused(Refusal),
    /// The retry budget was exhausted and recorded as a final failure (R39).
    Exhausted(usize),
}

#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct Error(#[from] coordinator::Error);
impl From<StoreError> for Error {
    fn from(error: StoreError) -> Self {
        Self(error.into())
    }
}
impl From<StartError> for Error {
    fn from(error: StartError) -> Self {
        Self(coordinator::Error::Start(Box::new(error)))
    }
}
type Result<T> = std::result::Result<T, Error>;

pub(crate) enum PlannedError {
    /// Preparation failed before this attempt could grant, write or send.
    BeforeClaim(Error),
    /// Keep the automatic loop stopped if custody or the answer may be lost.
    Lost(Error),
}

impl From<Error> for PlannedError {
    fn from(error: Error) -> Self {
        Self::Lost(error)
    }
}

fn before_claim(error: impl Into<Error>) -> PlannedError {
    PlannedError::BeforeClaim(error.into())
}

fn remote(error: orch_core::Error) -> Error {
    Error(coordinator::Error::Remote(error.to_string()))
}
/// An elapsed stop keeps its type outward; everything else is a phase failure.
fn peer(error: runtime::Error) -> Error {
    Error(match error {
        runtime::Error::ElapsedStopped => coordinator::Error::elapsed_stopped(None, None),
        other => coordinator::Error::Peer(other.to_string()),
    })
}

/// Most projected remote agents rendered into one outbound prompt. Past it the
/// dispatch refuses; it never drops agents silently, which could change what
/// the worker's roster says about the selection.
const MAX_REMOTE_ROSTER: usize = 64;

/// The persisted remote reads a dispatch makes outside the SQLite writer.
/// Assembly injects the file-backed implementation, so this module names no
/// concrete store.
#[async_trait::async_trait]
pub(crate) trait RemoteReads: Send + Sync {
    /// Every configured alias's projected agents, each paired with the
    /// declared worker instance of the status record it was projected from.
    /// `None` means no handshake completed.
    async fn observe(&self) -> orch_core::Result<Vec<(Agent, Option<String>)>>;
    /// The same projection for a prompt roster, gathered under `limit`:
    /// `None` once more than `limit` agents exist. The collection itself stops
    /// there, so an over-large directory is never materialized to be counted.
    async fn roster(&self, limit: usize) -> orch_core::Result<Option<Vec<Agent>>>;
    /// This controller's own peer id.
    async fn controller_id(&self) -> orch_core::Result<String>;
    /// Each alias's registration number, taken before [`Self::observe`] so
    /// that a selection cannot survive a removal and an equal re-add. A
    /// supplier that keeps none never changes one.
    fn numbers(&self) -> BTreeMap<String, u64> {
        BTreeMap::new()
    }
    /// Whether `alias` still has the captured `number` and no removal runs.
    fn unchanged(&self, _alias: &str, _number: u64) -> bool {
        true
    }
}

type RemoteEvidence = PlanEvidence<RemoteCandidate>;
type CurrentPlan = dyn Fn(&RemoteEvidence, &Task) -> bool + Send + Sync;

struct PlanFence {
    evidence: Box<RemoteEvidence>,
    current: Box<CurrentPlan>,
}

/// The native outbound entry. Constructed beside the lifecycle it shares its
/// admission gate, storage and caller with.
pub(crate) struct Outbound {
    storage: Arc<dyn Storage>,
    caller: Caller,
    lifecycle: Arc<Lifecycle>,
    peer: Arc<PeerRuns>,
    remote: Arc<dyn RemoteReads>,
    templates: Arc<dyn orch_core::template::TemplateEngine>,
    skills: Arc<dyn orch_core::skills::SkillLoader>,
    config: OrchestratorConfig,
    clock: Arc<dyn Clock>,
    ids: Arc<dyn IdGenerator>,
    events: Arc<crate::events::EventBus>,
    /// This path's wait for its admitted dispatches (#782), and its seal.
    drain: drain::Drain,
    /// Where a stored receipt is read once the writer refuses its lookup (R139).
    receipts: Option<Arc<dyn start::Receipts>>,
    /// The disk floor that a remote start is held to (R85). Only an inactive
    /// composition installs one, and a runtime without one measures nothing.
    disk: OnceLock<Arc<DiskAdmission>>,
    /// The Book whose Stop and loss cut a sample. A runtime without one still
    /// rechecks the seal and the saved switch after the wait.
    controls: OnceLock<Arc<joined_controls::Controls>>,
    /// Restart authority sampled again after a wait. Bound only by an inactive
    /// composition; the peer phase still samples before its pin.
    authority: OnceLock<Arc<crate::container::restart_authority::Authority>>,
    /// Set once a composition serves a saved switch: from then on a fresh
    /// start waits for [`Self::paired`] (R85). Standalone fixtures never set it.
    pairing: OnceLock<Arc<AtomicBool>>,
}

/// The refusal of a fresh start before the paired launch installation.
pub(crate) const NOT_INSTALLED: &str = "not_installed";

impl Outbound {
    #[allow(
        clippy::too_many_arguments,
        reason = "same-owner assembly injects existing services"
    )]
    pub(crate) fn new(
        storage: Arc<dyn Storage>,
        caller: Caller,
        lifecycle: Arc<Lifecycle>,
        peer: Arc<PeerRuns>,
        remote: Arc<dyn RemoteReads>,
        templates: Arc<dyn orch_core::template::TemplateEngine>,
        skills: Arc<dyn orch_core::skills::SkillLoader>,
        config: OrchestratorConfig,
        clock: Arc<dyn Clock>,
        ids: Arc<dyn IdGenerator>,
        events: Arc<crate::events::EventBus>,
    ) -> Self {
        Self {
            storage,
            caller,
            lifecycle,
            peer,
            remote,
            templates,
            skills,
            config,
            clock,
            ids,
            events,
            drain: drain::Drain::default(),
            receipts: None,
            disk: OnceLock::new(),
            controls: OnceLock::new(),
            authority: OnceLock::new(),
            pairing: OnceLock::new(),
        }
    }

    /// A served switch shares the local route's publication boundary. Arm
    /// this before binding the switch or saving its first row.
    pub(crate) fn require_pairing(&self, ready: Arc<AtomicBool>) {
        let _ = self.pairing.set(ready);
    }

    fn paired(&self) -> bool {
        self.pairing
            .get()
            .is_none_or(|ready| ready.load(Ordering::Acquire))
    }

    /// Every remote start that reaches its claim from here on measures `disk`
    /// first (R85). The first call decides. Inactive: nothing in production
    /// calls it.
    #[allow(
        dead_code,
        reason = "inactive until a composition owns the paths and the probe"
    )]
    pub(crate) fn ask_disk(&self, disk: Arc<DiskAdmission>) {
        let _ = self.disk.set(disk);
    }

    /// The Book whose Stop cuts a sample and whose loss outranks it. The first
    /// call decides. Inactive: nothing in production calls it.
    #[allow(
        dead_code,
        reason = "inactive until a composition owns the start controls"
    )]
    pub(crate) fn ask_controls(&self, controls: Arc<joined_controls::Controls>) {
        let _ = self.controls.set(controls);
    }

    /// Recheck this authority after a sample. The first call decides. Inactive:
    /// nothing in production calls it.
    #[allow(
        dead_code,
        reason = "inactive until a composition binds the restart authority"
    )]
    pub(crate) fn bind_authority(
        &self,
        authority: Arc<crate::container::restart_authority::Authority>,
    ) {
        let _ = self.authority.set(authority);
    }

    /// Takes the seal that the owner's local route reads, so that one store
    /// closes final admission on both.
    pub(crate) fn sealed_by(mut self, seal: Arc<AtomicBool>) -> Self {
        self.drain = drain::Drain::sharing(seal);
        self
    }

    /// Stored receipts are read from `storage` once the writer refuses their
    /// lookup, as on the local route.
    pub(crate) fn receipts_from(mut self, storage: Arc<dyn start::Receipts>) -> Self {
        self.receipts = Some(storage);
        self
    }

    /// Synchronous, repeatable and final (T24 6.5). No claim that has not
    /// passed final admission is made afterwards: it answers
    /// [`Dispatched::Blocked`] with `shutting_down` and writes and sends
    /// nothing. Receipts still replay and admitted dispatches settle.
    pub(crate) fn seal(&self) {
        self.drain.seal();
    }

    #[cfg(test)]
    pub(crate) fn is_sealed(&self) -> bool {
        self.drain.is_sealed()
    }

    /// Inactive: nothing in production calls it. Refuses every later claim,
    /// with [`coordinator::Error::Stopped`] unless [`Self::seal`] came first,
    /// then waits for each admitted dispatch and the settlement retained for
    /// it. Receipts still replay.
    pub(crate) async fn drain(&self) {
        self.drain.drain().await;
    }

    pub(crate) async fn dispatch(&self, request: Request) -> Result<Dispatched> {
        self.dispatch_controlled(request, None).await
    }

    #[cfg(test)]
    pub(super) async fn dispatch_with_fixture_terminal_reader(
        &self,
        request: Request,
    ) -> Result<Dispatched> {
        FIXTURE_READS_TERMINAL
            .scope((), self.dispatch(request))
            .await
    }

    /// [`Self::dispatch`] under the start controls of one launch request and
    /// the transport's ordered acceptance. Nothing in production passes them.
    /// A refused admission answers [`Dispatched::Blocked`] and writes nothing.
    /// The launch also says who asked: without one the start is automatic,
    /// which a saved switch that is off refuses (R44). `explicit` says nothing
    /// about who asked.
    pub(crate) async fn dispatch_controlled(
        &self,
        request: Request,
        controls: Option<(Arc<Launch>, Arc<dyn Acceptance>)>,
    ) -> Result<Dispatched> {
        self.dispatch_inner(request, controls, None)
            .await
            .map_err(|error| match error {
                PlannedError::BeforeClaim(error) | PlannedError::Lost(error) => error,
            })
    }

    pub(crate) fn acceptance(&self) -> Option<Arc<dyn Acceptance>> {
        self.peer.acceptance()
    }

    pub(crate) async fn dispatch_planned(
        &self,
        request: Request,
        launch: Arc<Launch>,
        acceptance: Arc<dyn Acceptance>,
        evidence: Box<RemoteEvidence>,
        current: impl Fn(&RemoteEvidence, &Task) -> bool + Send + Sync + 'static,
    ) -> std::result::Result<Dispatched, PlannedError> {
        let plan = PlanFence {
            evidence,
            current: Box::new(current),
        };
        self.dispatch_inner(request, Some((launch, acceptance)), Some(plan))
            .await
    }

    async fn dispatch_inner(
        &self,
        request: Request,
        controls: Option<(Arc<Launch>, Arc<dyn Acceptance>)>,
        plan: Option<PlanFence>,
    ) -> std::result::Result<Dispatched, PlannedError> {
        start::dispatcher(&self.caller).map_err(Error::from)?;
        let hash = request_hash(&request)?;
        // SR-1: looked up as soon as the gate is held, so that no refusal that
        // follows the wait outranks a receipt. Only an answer ends the request
        // there: a lookup that could not tell leaves the refusals in place.
        let committed = async {
            let answer = start::retrieve_start(
                self.storage.as_ref(),
                self.receipts.as_deref(),
                self.caller.clone(),
                request.key.clone(),
                hash.clone(),
                self.clock.now_ms(),
            )
            .await;
            match answer {
                Ok(Some(receipt)) => Some(Ok(receipt)),
                Err(error @ StartError::RequestKeyConflict) => Some(Err(error)),
                _ => None,
            }
        };
        let entered = enter(
            self.storage.as_ref(),
            self.receipts.as_deref(),
            &self.caller,
            &request.key,
            &hash,
            self.clock.as_ref(),
            async {
                self.lifecycle
                    .admit_task_claim_unless(&request.task, committed)
                    .await
                    .map_err(Error)
            },
        )
        .await?;
        let replayed = |receipt: Option<String>| {
            if let (Some((launch, _)), Some(run)) = (&controls, &receipt) {
                launch.observe(run.clone());
            }
            Ok(Dispatched::Replay(receipt))
        };
        let gate = match entered {
            Entry::Admitted(coordinator::AtGate::Held(gate)) => gate,
            Entry::Admitted(coordinator::AtGate::Answered(answer)) => {
                return replayed(answer.map_err(Error::from)?);
            }
            Entry::Replay(receipt) => return replayed(receipt),
            Entry::Blocked(reason) => return Ok(Dispatched::Blocked(reason)),
        };
        // A receipt has replayed above. A start that is still fresh waits for
        // the paired installation, so it can never skip the disk sample: it
        // takes no place and reaches no claim or Submit.
        if !self.paired() {
            return Ok(Dispatched::Blocked(NOT_INSTALLED));
        }
        // Taken under the claim gate, so a queued dispatch holds no place.
        let Some(place) = self.drain.admit() else {
            if self.drain.is_sealed() {
                return blocked(Blocked::Controls(joined_controls::Refusal::ShuttingDown));
            }
            return Err(Error(coordinator::Error::Stopped).into());
        };
        // R44: a receipt replays first, then the seal refuses, then the saved
        // switch. It is read under the claim gate, held from here through the
        // claim's commit, so a save made under that gate cannot fall in between.
        // A refusal is a start not made: nothing is pinned, written or sent.
        let origin = controls
            .as_ref()
            .map_or(Origin::Automatic, |(launch, _)| launch.origin());
        if let Some(refusal) = self.lifecycle.switch_refusal(origin).await {
            return blocked(Blocked::Controls(refusal));
        }
        let view = self
            .storage
            .read(self.caller.clone())
            .await
            .map_err(before_claim)?;
        let Some(task_row) = view
            .get(EntityKind::Task, &request.task)
            .await
            .map_err(before_claim)?
        else {
            return blocked(Blocked::Unavailable);
        };
        let Entity::Task(task) = &task_row.entity else {
            return blocked(Blocked::Unavailable);
        };
        let mode = if request.explicit {
            Mode::Explicit
        } else {
            Mode::Automatic
        };
        if task.awaits_approval() {
            return blocked(Blocked::Approval);
        }
        if !mode.accepts(task.status) {
            return blocked(Blocked::Unavailable);
        }
        if let Some(plan) = &plan {
            let evidence = &plan.evidence;
            if origin != Origin::Automatic
                || evidence.origin != origin
                || evidence.request != orch_core::scheduler::Request::Tick
                || request.explicit
                || evidence.exhausted
                || evidence.controller.is_some()
                || evidence.pair.task_id != request.task
                || evidence.pair.agent_id != request.agent
                || evidence.task != (task_row.revision, task_row.position)
            {
                return blocked(Blocked::Unavailable);
            }
        }
        // A remote-controlled task is an inbound mirror; it is never relayed.
        if crate::peer_facade::inbound::controller_of(task).is_some() {
            return blocked(Blocked::Remote);
        }
        if let Err(reason) = coordinator::task_blocker(view.as_ref(), task)
            .await
            .map_err(before_claim)?
        {
            return blocked(reason);
        }
        let planned = plan.is_some();
        let stale_agent = || {
            if planned {
                Dispatched::Refused(Refusal::AgentUnavailable)
            } else {
                Dispatched::Blocked(Blocked::Unavailable.as_str())
            }
        };
        // Read before the directory is: see `RemoteReads::numbers`.
        let numbers = self.remote.numbers();
        let (projection, instance) = match self
            .resolve(task, &request.agent)
            .await
            .map_err(PlannedError::BeforeClaim)?
        {
            Ok(selected) => selected,
            Err(_) => return Ok(stale_agent()),
        };
        if let Some(plan) = &plan
            && (instance != plan.evidence.agent.instance
                || projection.id != plan.evidence.agent.agent.id
                || projection.remote != plan.evidence.agent.agent.remote
                || !(plan.current)(&plan.evidence, task))
        {
            return blocked(Blocked::Remote);
        }
        // A stored Agent with the projected ID is a collision, never a target.
        if view
            .get(EntityKind::Agent, &projection.id)
            .await
            .map_err(before_claim)?
            .is_some()
        {
            return Ok(stale_agent());
        }
        let Some(remote_ref) = projection.remote.clone() else {
            return Ok(stale_agent());
        };
        let Some((worker_agent, _)) = projection.id.rsplit_once('@') else {
            return Ok(stale_agent());
        };
        let worker_agent = worker_agent.to_owned();
        let remote_alias = remote_ref.alias.clone();
        let number = numbers.get(&remote_alias).copied().unwrap_or(0);
        let workspace = format!("remote:{remote_alias}");
        let mut agents = Vec::new();
        for row in coordinator::rows(view.as_ref(), Filter::Agents)
            .await
            .map_err(before_claim)?
        {
            if let Entity::Agent(agent) = row.entity {
                agents.push(*agent);
            }
        }
        let Some(roster) = self
            .remote
            .roster(MAX_REMOTE_ROSTER)
            .await
            .map_err(|error| before_claim(remote(error)))?
        else {
            return Ok(Dispatched::Unsendable(format!(
                "remote roster exceeds the {MAX_REMOTE_ROSTER} agents a prompt carries"
            )));
        };
        agents.extend(roster);
        let (prompt, _system) = crate::orchestrator::dispatch::render_local_prompt(
            self.templates.as_ref(),
            self.skills.as_ref(),
            task,
            &projection,
            &self.config,
            &workspace,
            &agents,
        )
        .await
        .map_err(|e| {
            PlannedError::BeforeClaim(Error(coordinator::Error::Process(orch_core::Error::other(
                e.to_string(),
            ))))
        })?;
        drop(view);
        // Last look before the claim: the directory and link may have changed
        // while the prompt rendered. The pin inside the claim is the link
        // check, and it holds the worker instance selected here.
        if self
            .recheck(task, &projection, &instance, number)
            .await
            .map_err(PlannedError::BeforeClaim)?
            .is_err()
        {
            return Ok(stale_agent());
        }
        let controller = self
            .remote
            .controller_id()
            .await
            .map_err(|error| before_claim(remote(error)))?;
        let run_id = self.ids.generate("run");
        let now_ms = self.clock.now_ms();
        let submit = RemoteSubmit {
            alias: remote_alias.clone(),
            exec_key: run_id.clone(),
            agent_id: worker_agent,
            from: task
                .labels
                .iter()
                .find_map(|label| label.strip_prefix("remote-from:"))
                .unwrap_or("cli")
                .to_owned(),
            prompt: prompt.clone(),
            title: task.title.clone(),
            priority: task.priority,
            review_criteria: task.review_criteria.clone().unwrap_or_default(),
            goal_id: task.goal_id.clone(),
        };
        let consumer = runtime::Consumer::new(
            self.clock.clone(),
            self.config.scheduling.clone(),
            projection.config.approval_policy == Some(orch_domain::ApprovalPolicy::Auto),
        );
        let input = ClaimInput {
            selection: RemoteClaimRequest {
                task_id: request.task.clone(),
                task_revision: task_row.revision,
                agent_id: projection.id.clone(),
                run_id: run_id.clone(),
                now_ms,
                prompt,
                workspace_path: workspace,
            },
            projection,
            explicit: request.explicit,
            key: request.key,
            hash,
            controller,
            alias: remote_alias.clone(),
            plan,
        };
        let controlled = controls.map(|(launch, acceptance)| {
            Arc::new(runtime::Gate {
                launch,
                acceptance,
                exhausted: Mutex::new(None),
            })
        });
        // R85: measured under the claim gate, after every replay and before the
        // final seat, so it precedes each write of this start. A refusal is a
        // start not made. Whatever stops starts is asked again after the sample.
        if let Some(disk) = self.disk.get() {
            let latch = self.drain.latch();
            let book = self.controls.get().cloned();
            let authority = self.authority.get().cloned();
            let stopped = async {
                let published = async {
                    match book.as_ref() {
                        Some(book) => book.fences().stopped().await,
                        None => std::future::pending().await,
                    }
                };
                let lost_authority = async {
                    match authority.as_ref() {
                        Some(authority) => authority.wait_stopped().await,
                        None => std::future::pending().await,
                    }
                };
                let sealed = async {
                    while !latch.load(Ordering::Acquire) {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                };
                tokio::select! {
                    () = published => {}
                    () = lost_authority => {}
                    () = sealed => {}
                }
            };
            let fences = async {
                if self.drain.is_sealed() {
                    return Some(blocked(Blocked::Controls(
                        joined_controls::Refusal::ShuttingDown,
                    )));
                }
                if let Some(refusal) = self.lifecycle.switch_refusal(origin).await {
                    return Some(blocked(Blocked::Controls(refusal)));
                }
                if authority
                    .as_ref()
                    .is_some_and(|authority| authority.sample_stop().is_err())
                {
                    return Some(Err(
                        Error(coordinator::Error::elapsed_stopped(None, None)).into()
                    ));
                }
                match self
                    .recheck(task, &input.projection, &instance, number)
                    .await
                {
                    Ok(Ok(())) => None,
                    Ok(Err(())) => Some(Ok(stale_agent())),
                    Err(error) => Some(Err(PlannedError::BeforeClaim(error))),
                }
            };
            match disk.hold(stopped, fences).await {
                None => {}
                Some(Held::Fence(outcome)) => return outcome,
                Some(Held::Floor(floor)) => {
                    return blocked(match floor {
                        Floor::Low => Blocked::DiskFloor,
                        Floor::Unavailable => Blocked::DiskUnavailable,
                    });
                }
                Some(Held::Stopped) => {
                    return blocked(Blocked::Controls(joined_controls::Refusal::ShuttingDown));
                }
            }
        }
        // Final admission, directly before the claim is handed over. A seal
        // that came after the place was given returns it with the gate: no
        // claim and no Submit exist.
        if self.drain.is_sealed() {
            return blocked(Blocked::Controls(joined_controls::Refusal::ShuttingDown));
        }
        // A removal may have begun since the last look; no await follows it.
        if !self.remote.unchanged(&remote_alias, number) {
            return Ok(stale_agent());
        }
        let reserve: runtime::ClaimBody =
            Box::new(move |unit, session| reserve_remote_start(unit, session, input));
        // The contest fixture drives the same retained stream and settlement gates.
        #[cfg(test)]
        let fixture_reads_terminal = FIXTURE_READS_TERMINAL.try_with(|_| ()).is_ok();
        #[cfg(not(test))]
        let fixture_reads_terminal = false;
        let job = if fixture_reads_terminal {
            self.peer
                .claim_gated(submit, number, instance, reserve, controlled.clone())
        } else {
            self.peer.claim_collected(
                submit,
                number,
                instance,
                reserve,
                controlled.clone(),
                consumer,
            )
        }
        .map_err(peer)?;
        // The peer phase is already retained. Hand off the gate and the drain
        // place in the same poll so losing the reply cannot interrupt settlement
        // or publication.
        let storage = self.storage.clone();
        let caller = self.caller.clone();
        let clock = self.clock.clone();
        let events = self.events.clone();
        let sealed = self.drain.latch();
        tokio::spawn(async move {
            // Tuple order: the claim gate is free before a drain returns.
            let _held = (gate, place);
            let phase = job.wait().await.map_err(peer)?;
            match phase.as_ref() {
                Ok(Phase::Claimed(Claimed::Created(created))) => Ok(submitted(created)),
                Ok(Phase::Claimed(Claimed::Replay(receipt))) => {
                    Ok(Dispatched::Replay(receipt.clone()))
                }
                Ok(Phase::Claimed(Claimed::Refused(reason))) => {
                    Ok(Dispatched::Refused(reason.clone()))
                }
                Ok(Phase::Claimed(Claimed::KeyConflict)) => {
                    Err(StartError::RequestKeyConflict.into())
                }
                Ok(Phase::Claimed(Claimed::Exhausted(row))) => {
                    // The exhaustion is a further durable write of a gated
                    // start: it passes final admission again, on its own seat.
                    let mut seat = controlled.and_then(|gate| {
                        gate.exhausted
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .take()
                    });
                    let refusal = if sealed.load(Ordering::Acquire) {
                        Some(joined_controls::Refusal::ShuttingDown)
                    } else {
                        seat.as_mut().and_then(|seat| seat.admit_next().err())
                    };
                    if let Some(refusal) = refusal {
                        if let Some(seat) = seat {
                            seat.end_held();
                        }
                        return blocked(Blocked::Controls(refusal));
                    }
                    let written = permanent_failure::exhausted(
                        storage.as_ref(),
                        caller,
                        row.clone(),
                        "retry budget exhausted".into(),
                        clock.now_ms(),
                    )
                    .await;
                    if let Some(seat) = seat {
                        match &written {
                            Ok(_) => {
                                seat.settle(Effect::CommittedNoRun);
                                seat.end(false);
                            }
                            Err(error) => seat.fail(error),
                        }
                    }
                    let notices = written?;
                    let affected = notices
                        .iter()
                        .filter(|event| {
                            matches!(
                                event,
                                orch_domain::OrchestratorEvent::TaskStatusChanged { .. }
                            )
                        })
                        .count();
                    for event in notices {
                        events.emit(event);
                    }
                    Ok(Dispatched::Exhausted(affected))
                }
                // The link refused its pin before anything committed.
                Ok(Phase::Claimed(Claimed::LinkRefused(_))) => blocked(Blocked::Remote),
                // Final admission refused the claim: nothing was written.
                Ok(Phase::Claimed(Claimed::Controlled(refusal))) => {
                    blocked(Blocked::Controls(*refusal))
                }
                // The transport would not carry the request: nothing committed.
                Ok(Phase::Claimed(Claimed::Unsendable(reason))) => {
                    Ok(Dispatched::Unsendable(reason.clone()))
                }
                // Committed, then refused at the enqueue: held, not sent.
                Err(runtime::Error::Unsent { lease, reason }) => Ok(Dispatched::Held {
                    task: lease.task.clone(),
                    run: lease.run.clone(),
                    agent: lease.agent.clone(),
                    alias: remote_alias,
                    epoch: lease.epoch,
                    reason: reason.clone(),
                }),
                Err(runtime::Error::ElapsedStopped) => {
                    Err(Error(coordinator::Error::elapsed_stopped(None, None)))
                }
                Err(error) => Err(Error(coordinator::Error::Peer(error.to_string()))),
                Ok(other) => Err(Error(coordinator::Error::Peer(format!(
                    "unexpected claim phase {other:?}"
                )))),
            }
        })
        .await
        .map_err(|_| Error(coordinator::Error::WorkerLost))?
        .map_err(PlannedError::Lost)
    }

    /// Resolve the request's agent to exactly one eligible, online projection,
    /// with the worker instance declared by the record it was projected from.
    async fn resolve(
        &self,
        task: &Task,
        requested: &str,
    ) -> Result<std::result::Result<(Agent, String), Blocked>> {
        let observed = self.remote.observe().await.map_err(remote)?;
        Ok(select(&observed, task, requested))
    }

    /// The selected projection must still be the one the directory shows:
    /// same ID, alias, availability, eligibility and declared worker instance,
    /// under the registration it was selected from.
    async fn recheck(
        &self,
        task: &Task,
        selected: &Agent,
        instance: &str,
        number: u64,
    ) -> Result<std::result::Result<(), ()>> {
        let observed = self.remote.observe().await.map_err(remote)?;
        let registered = selected
            .remote
            .as_ref()
            .is_some_and(|remote| self.remote.unchanged(&remote.alias, number));
        Ok(
            if registered && still_selected(&observed, task, selected, instance) {
                Ok(())
            } else {
                Err(())
            },
        )
    }
}

/// The directory's remote agents, each with the instance its record declares.
type Observed = [(Agent, Option<String>)];

/// An exact ID wins; a display name is accepted only when it names exactly
/// one projected agent. Anything else is refused, not guessed. A record with
/// no declared instance has completed no handshake, so it is unavailable.
fn select(
    observed: &Observed,
    task: &Task,
    requested: &str,
) -> std::result::Result<(Agent, String), Blocked> {
    let mut named: Vec<_> = observed.iter().filter(|(a, _)| a.id == requested).collect();
    if named.is_empty() {
        named = observed
            .iter()
            .filter(|(a, _)| a.name == requested)
            .collect();
    }
    let [(agent, Some(instance))] = named.as_slice() else {
        return Err(Blocked::Unavailable);
    };
    if eligible(task, agent) {
        Ok((agent.clone(), instance.clone()))
    } else {
        Err(Blocked::Unavailable)
    }
}

/// The selection still holds: one projection with the selected ID, unchanged
/// remote reference and name, still eligible, declared by the same instance.
fn still_selected(observed: &Observed, task: &Task, selected: &Agent, instance: &str) -> bool {
    let mut same = observed.iter().filter(|(a, _)| a.id == selected.id);
    matches!(
        (same.next(), same.next()),
        (Some((now, Some(declared))), None)
            if now.remote == selected.remote
                && now.name == selected.name
                && eligible(task, now)
                && declared == instance
    )
}

/// How a dispatch got past its entry checks.
enum Entry<G> {
    /// The key already ran. Its stored receipt answers, whatever state the
    /// claim gate is in.
    Replay(Option<String>),
    /// A fresh key, and the gate refuses new claims.
    Blocked(&'static str),
    /// A fresh key got past the gate, with what the gate gave: the claim gate,
    /// whose holder may start a claim, or the answer it found there.
    Admitted(G),
}

/// What the claim gate gives a fresh key.
trait GateGrant {
    /// The gate found the request answered and was given back (SR-1).
    fn answered(&self) -> bool;
}

impl<T> GateGrant for coordinator::AtGate<T> {
    fn answered(&self) -> bool {
        matches!(self, Self::Answered(_))
    }
}

/// A test's stand-in gate, which only admits.
#[cfg(test)]
impl GateGrant for () {
    fn answered(&self) -> bool {
        false
    }
}

/// The stored receipt for the request key comes before the claim gate: a
/// claim that committed but whose reply was lost leaves an unresolved lease
/// that blocks every fresh claim until recovery settles it, and its owner must
/// still get the original answer (or the conflict for a changed body), never
/// `Blocked`. A fresh key stays blocked. Dispatcher authorization comes first
/// of all; the lookup refuses any other principal. The lookup repeats once
/// the gate is held so that a same-key request which committed while this one
/// waited replays before it pins a link. `gate` itself also looks before it
/// refuses (SR-1), and an answer it found is final: nothing is asked after it,
/// since a later lookup could only lose it. The claims transaction still
/// repeats the check for the writer. Each lookup reads the clock itself: a key
/// that expires while this request waits for the gate is no longer a receipt,
/// and a retained row past its expiry must not supply a replay or a conflict.
async fn enter<G: GateGrant>(
    storage: &dyn Storage,
    receipts: Option<&dyn start::Receipts>,
    caller: &Caller,
    key: &str,
    hash: &str,
    clock: &dyn Clock,
    gate: impl std::future::Future<Output = Result<std::result::Result<G, Blocked>>>,
) -> Result<Entry<G>> {
    let replay = || {
        start::retrieve_start(
            storage,
            receipts,
            caller.clone(),
            key.to_owned(),
            hash.to_owned(),
            clock.now_ms(),
        )
    };
    if let Some(receipt) = replay().await? {
        return Ok(Entry::Replay(receipt));
    }
    let gate = match gate.await? {
        Ok(gate) => gate,
        Err(blocked) => return Ok(Entry::Blocked(blocked.as_str())),
    };
    if gate.answered() {
        return Ok(Entry::Admitted(gate));
    }
    Ok(match replay().await? {
        Some(receipt) => Entry::Replay(receipt),
        None => Entry::Admitted(gate),
    })
}

fn eligible(task: &Task, agent: &Agent) -> bool {
    agent.remote.as_ref().is_some_and(|remote| remote.online)
        && crate::scheduler::agent_eligible(task, agent)
        && crate::agent_service::AgentService::find_best_in(task, vec![agent.clone()]).is_some()
}

fn blocked<E>(reason: Blocked) -> std::result::Result<Dispatched, E> {
    Ok(Dispatched::Blocked(reason.as_str()))
}

fn submitted(created: &Created) -> Dispatched {
    Dispatched::Submitted {
        task: created.lease.task.clone(),
        run: created.lease.run.clone(),
        agent: created.lease.agent.clone(),
        alias: created.reservation.alias.clone(),
        epoch: created.lease.epoch,
    }
}

fn request_hash(request: &Request) -> Result<String> {
    let body = serde_json::to_vec(&("run.start", &request.task, &request.agent, request.explicit))
        .map_err(|_| StoreError::Unrepresentable)?;
    Ok(crate::container::held_launch::request_hash(&body))
}

pub(crate) struct ClaimInput {
    selection: RemoteClaimRequest,
    projection: Agent,
    explicit: bool,
    key: String,
    hash: String,
    controller: String,
    alias: String,
    plan: Option<PlanFence>,
}

/// The one claims transaction of a remote dispatch. A refusal returns before
/// any write; an error rolls the whole unit back, so a refused or failed
/// claim leaves no Run, lease, task change, retry removal, request key or
/// reservation.
fn reserve_remote_start(
    unit: &mut dyn UnitOfWork,
    session: &RestartSession,
    input: ClaimInput,
) -> orch_core::store::Result<Claimed> {
    let now = input.selection.now_ms;
    let scope = RequestScope::of(unit.caller(), &input.key)?;
    match unit.check_request_key(&scope, "run.start", &input.hash, now)? {
        KeyCheck::Replay(result) => return Ok(Claimed::Replay(Some(result))),
        KeyCheck::ReplayWithoutResult => return Ok(Claimed::Replay(None)),
        KeyCheck::Mismatch => return Ok(Claimed::KeyConflict),
        KeyCheck::New => {}
    }
    let row = if let Some(plan) = &input.plan {
        let Some(row) = unit.get(EntityKind::Task, &input.selection.task_id)? else {
            return Ok(Claimed::Refused(Refusal::TaskUnavailable));
        };
        if plan.evidence.task != (row.revision, row.position) {
            return Ok(Claimed::Refused(Refusal::TaskUnavailable));
        }
        row
    } else {
        claim_v2::selected(
            unit,
            EntityKind::Task,
            &input.selection.task_id,
            input.selection.task_revision,
        )?
    };
    let Entity::Task(task) = &row.entity else {
        return Ok(Claimed::Refused(Refusal::TaskUnavailable));
    };
    let mode = if input.explicit {
        Mode::Explicit
    } else {
        Mode::Automatic
    };
    if !mode.accepts(task.status) || task.awaits_approval() || !start::dispatch_policy(unit, task)?
    {
        return Ok(Claimed::Refused(Refusal::TaskUnavailable));
    }
    if let Some(plan) = &input.plan {
        if unit.caller() != &plan.evidence.admitted.caller || !planned_scope_admits(unit, task)? {
            return Ok(Claimed::Refused(Refusal::TaskUnavailable));
        }
        if plan.evidence.goal_seen
            && let Some(goal) = &task.goal_id
            && !matches!(
                unit.get(EntityKind::Goal, goal)?,
                Some(Record {
                    entity: Entity::Goal(_),
                    ..
                })
            )
        {
            return Ok(Claimed::Refused(Refusal::TaskUnavailable));
        }
        // Last observation, inside this write and after its stored policy
        // checks. The existing pin still orders the one post-commit enqueue.
        if !(plan.current)(&plan.evidence, task) {
            return Ok(Claimed::Refused(Refusal::AgentUnavailable));
        }
    }
    if task.status == TaskStatus::Retrying && task.attempts >= task.max_attempts {
        // Exhaustion bypasses the grant fence, but must leave a held task
        // with its current lease owner.
        if let Some(lease) = unit.get_lease(&task.id)? {
            return Ok(Claimed::Refused(Refusal::Held(lease)));
        }
        return Ok(Claimed::Exhausted(row));
    }
    let (task, run, lease) =
        match claim_v2::reserve_remote(unit, input.selection, &input.projection, input.explicit)? {
            ClaimResult::Reserved { task, run, lease } => (task, run, lease),
            ClaimResult::Refused(reason) => return Ok(Claimed::Refused(reason)),
        };
    let reservation = PeerReservation {
        lease: lease.clone(),
        session: session.sequence,
        controller_id: input.controller,
        alias: input.alias,
        execution_key: lease.run.clone(),
    };
    // A fresh run ID cannot have an association already; if one exists the
    // store is damaged, and the whole claim rolls back rather than commit.
    match unit.reserve_peer(session, &reservation)? {
        orch_core::store::leases::restart::ReservationOutcome::Created => {}
        orch_core::store::leases::restart::ReservationOutcome::Existing => {
            return Err(StoreError::Unrepresentable);
        }
    }
    unit.store_request_key(&scope, "run.start", &input.hash, &lease.run, now)?;
    Ok(Claimed::Created(Box::new(Created {
        task: *task,
        run: *run,
        lease,
        reservation,
    })))
}

/// Leases hold their scopes through settlement even if their tasks have
/// already left InProgress.
fn planned_scope_admits(unit: &dyn UnitOfWork, task: &Task) -> orch_core::store::Result<bool> {
    if task.scope.as_ref().is_none_or(Vec::is_empty) {
        return Ok(true);
    }
    for lease in unit.list_leases()? {
        let Some(orch_core::store::Record {
            entity: Entity::Task(other),
            ..
        }) = unit.get(EntityKind::Task, &lease.task)?
        else {
            return Ok(false);
        };
        if orch_domain::scopes_overlap(task.scope.as_deref(), other.scope.as_deref()) {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
pub(crate) mod tests;

/// SR-1: an answer found under the claim gate is not looked up again. The
/// entry checks only: nothing here dispatches.
#[cfg(test)]
mod answered_at_the_gate {
    use super::{
        tests::{caller, fixture, full},
        *,
    };
    use std::sync::atomic::AtomicUsize;

    /// The committed-snapshot lookup, counted and failing. It is asked only
    /// once the writer has refused a lookup.
    #[derive(Default)]
    struct Unanswering(AtomicUsize);

    #[async_trait::async_trait]
    impl start::Receipts for Unanswering {
        async fn receipt(
            &self,
            _: Caller,
            _: RequestScope,
            _: &'static str,
            _: String,
            _: i64,
        ) -> orch_core::store::Result<KeyCheck> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(StoreError::Unrepresentable)
        }
    }

    type Answer = std::result::Result<Option<String>, StartError>;

    /// The entry checks with a gate that gives `granted`. The first lookup
    /// misses; while the gate is waited for, the writer is cut, so that any
    /// later lookup asks `receipts` and fails.
    async fn enter_then_cut(
        granted: impl std::future::Future<Output = coordinator::AtGate<Answer>>,
        receipts: &Unanswering,
    ) -> Result<Entry<coordinator::AtGate<Answer>>> {
        let f = fixture().await;
        enter(
            f.storage.as_ref(),
            Some(receipts),
            &caller(),
            &full("key-a"),
            &crate::container::held_launch::request_hash(b"body"),
            &orch_core::test_support::FixedClock::at(1_000),
            async {
                let granted = granted.await;
                f.storage
                    .set_write_drain_deadline(std::time::Instant::now());
                Ok(Ok(granted))
            },
        )
        .await
    }

    #[tokio::test]
    async fn an_answer_found_at_the_gate_is_final() {
        let receipts = Unanswering::default();
        let replay = async { coordinator::AtGate::Answered(Ok(Some("run_a".to_owned()))) };
        let entry = enter_then_cut(replay, &receipts).await;
        assert!(matches!(
            entry,
            Ok(Entry::Admitted(coordinator::AtGate::Answered(Ok(Some(run))))) if run == "run_a"
        ));
        let conflict = async { coordinator::AtGate::Answered(Err(StartError::RequestKeyConflict)) };
        let entry = enter_then_cut(conflict, &receipts).await;
        assert!(matches!(
            entry,
            Ok(Entry::Admitted(coordinator::AtGate::Answered(Err(
                StartError::RequestKeyConflict
            ))))
        ));
        assert_eq!(receipts.0.load(Ordering::SeqCst), 0);

        // The control: a held gate is looked up again, and that lookup fails.
        let held = async {
            let serial = Arc::new(tokio::sync::Mutex::new(()));
            coordinator::AtGate::Held(serial.lock_owned().await)
        };
        assert!(matches!(
            enter_then_cut(held, &receipts).await,
            Err(Error(coordinator::Error::Start(start)))
                if matches!(&*start, StartError::Store(error)
                    if error.to_string().contains("SQLite writer is closed"))
        ));
        assert_eq!(receipts.0.load(Ordering::SeqCst), 1);
    }
}
