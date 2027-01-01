use std::collections::{BTreeSet, VecDeque};
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use orch_core::clock::Clock;
use orch_core::ids::IdGenerator;
use orch_core::scheduler::{Assignment, Request as PlanRequest};
use orch_core::storage::ConfigStore;
use orch_core::store::{Entity, EntityKind, Storage};
use orch_domain::RunStatus;
use tokio::{sync::Notify, time::Instant};
use tokio_util::sync::CancellationToken;

use super::{
    Caller, Inactive, NativeReadError, PersistedRemote, SqliteStorage, StoreError, saved_dispatch,
    write,
};
use crate::attention::inputs::DiskProbe;
use crate::joined_controls::{BatchRefusal, Controls, Launch, LaunchSample, Origin, Row};
use crate::orchestrator::claim_v2::Refusal as ClaimRefusal;
use crate::orchestrator::lifecycle_v2::assembly::{
    Began, Lifecycle, Request, StartDisposition, StartRefusal, admission::DiskAdmission,
};
use crate::orchestrator::lifecycle_v2::outbound::{Dispatched, Outbound, PlannedError};
use crate::peer_facade::inbound::Inbound;
use crate::scheduler::{
    LegacyScheduler,
    metrics::{SystemMonotonic, TickRecorder, TickSample},
    stored::{AdmittedPlan, Pass, PlanInput, StoredInputError},
};

const PAGE_LIMIT: usize = 256;
const RETIREMENT_BOUND: Duration = Duration::from_secs(10);
const WORKER_TABLE_RECHECK: Duration = Duration::from_millis(10);

/// The overlap and its replan share one cutoff per round. Regular starts keep
/// their existing receipt wait once they have registered.
async fn within_replan<T>(deadline: Option<Instant>, step: impl Future<Output = T>) -> Option<T> {
    if let Some(deadline) = deadline {
        if Instant::now() >= deadline {
            return None;
        }
        tokio::select! {
            biased;
            () = tokio::time::sleep_until(deadline) => None,
            result = step => Some(result),
        }
    } else {
        Some(step.await)
    }
}

/// Why an inactive launch could not answer with a round sample.
#[derive(Debug, thiserror::Error)]
pub enum LaunchError {
    #[error(transparent)]
    Runtime(#[from] NativeReadError),
    #[error("the launch batch was refused: {0:?}")]
    Batch(BatchRefusal),
    #[error("the saved switch cannot be read: {0}")]
    Unreadable(StoreError),
    #[error("the launch routes are not installed")]
    NotInstalled,
    /// The round or a start lost its answer. Its effects are unknown.
    #[error("the launch lost its answer")]
    Lost,
}

/// Which authority the owner asks the Book for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaunchKind {
    Owner,
    Batch,
}

/// What to plan in one pass.
pub enum Round {
    Tick,
    /// Only an explicit single-task request overrides its retry wait.
    Tasks {
        ids: Vec<String>,
        explicit: bool,
    },
}

/// A released or already running run.
#[derive(Debug, PartialEq, Eq)]
pub struct Launched {
    pub task: String,
    pub run: String,
    pub observed: bool,
}

/// The starts answered in this pass and the request's effect evidence so far.
#[derive(Debug, PartialEq, Eq)]
pub struct RoundResult {
    pub launched: Vec<Launched>,
    pub ended_by: Option<&'static str>,
    pub sample: LaunchSample,
}

/// One request log, optionally holding the only active batch. The ticket does
/// not share ownership of the runtime or its storage.
pub struct LaunchTicket {
    routes: Weak<Routes>,
    controls: Arc<Controls>,
    launch: Arc<Launch>,
    cancelled: CancellationToken,
}

impl LaunchTicket {
    /// Sample effect certainty, including after a refused or lost round.
    pub fn sample(&self) -> LaunchSample {
        self.launch.sample()
    }
}

impl Drop for LaunchTicket {
    fn drop(&mut self) {
        self.launch.release();
        if let Origin::Batch(id) = self.launch.origin() {
            self.controls.step(|book, seen| {
                book.end_batch(id, seen);
                book.release_batch(id, seen);
            });
        }
        self.cancelled.cancel();
    }
}

/// A dropped reply stops new admissions under its log. The round and any
/// already admitted start still have their retained owners.
pub(super) struct Watching {
    controls: Arc<Controls>,
    launch: Option<Arc<Launch>>,
    cancelled: CancellationToken,
}

impl Watching {
    fn answered(mut self) {
        self.launch = None;
    }
}

impl Drop for Watching {
    fn drop(&mut self) {
        if let Some(launch) = self.launch.take() {
            self.controls
                .step(|book, seen| book.stop_watching(launch.request(), seen));
            self.cancelled.cancel();
        }
    }
}

pub(super) type Receipt<T> = write::Receipt<Result<T, LaunchError>>;

/// The request key of one internal launch. One generated id is only 14 bytes,
/// under the 16-byte minimum of a request key, so three are joined the way the
/// observation nonce is (`peer_facade_native.rs`): 42 bytes, 126 random bits.
fn launch_key(ids: &dyn IdGenerator) -> String {
    (0..3).map(|_| ids.generate("launch")).collect()
}

pub(super) async fn answer<T>(receipt: Receipt<T>) -> Result<T, LaunchError> {
    receipt.await.map_err(|_| LaunchError::Lost)??
}

pub(super) async fn answer_round(
    receipt: Receipt<RoundResult>,
    watching: Watching,
) -> Result<RoundResult, LaunchError> {
    let answer = answer(receipt).await;
    if answer.is_ok() {
        watching.answered();
    }
    answer
}

pub(super) struct Routes {
    outbound: Arc<Outbound>,
    remote_projection: Arc<PersistedRemote>,
    controls: Arc<Controls>,
    port: Arc<saved_dispatch::SavedRow>,
    storage: Arc<SqliteStorage>,
    caller: Caller,
    lifecycle: Arc<Lifecycle>,
    inbound: Arc<Inbound>,
    clock: Arc<dyn Clock>,
    ids: Arc<dyn IdGenerator>,
    last_tick: Arc<Mutex<Option<TickSample>>>,
    #[cfg(test)]
    pub(super) planning: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
}

#[derive(Default)]
pub(super) struct Automatic {
    wake: Notify,
    settled: AtomicBool,
    /// Why the last round ended, so a reason is logged once per change.
    ended: Mutex<Option<&'static str>>,
}

impl Automatic {
    pub(super) fn failed(&self) -> bool {
        !self.settled.load(Ordering::Acquire)
    }

    /// Log why a round ended before it planned everything. The same reason
    /// again is silent; a round that ran to its end clears the reason, so the
    /// same reason later is a new event.
    fn ended(&self, reason: Option<&'static str>) {
        let mut last = self.ended.lock().unwrap_or_else(|e| e.into_inner());
        if *last != reason {
            if let Some(reason) = reason {
                tracing::warn!(reason, "automatic launch round ended");
            }
            *last = reason;
        }
    }
}

struct LoopExit(Arc<Automatic>);

impl LoopExit {
    async fn run(self, routes: Arc<Routes>, config: Arc<dyn ConfigStore>) {
        if routes.run_automatic(config.as_ref(), &self.0).await {
            self.0.settled.store(true, Ordering::Release);
        }
    }
}

impl Drop for LoopExit {
    fn drop(&mut self) {
        if self.0.failed() {
            tracing::error!("the automatic launch loop lost its owner");
        }
    }
}

fn refusal(controls: &Controls, origin: Origin, row: Row) -> Option<&'static str> {
    controls.step(|book, seen| {
        let live = book.sample(seen);
        if seen.lost() {
            return Some("ownership_lost");
        }
        if seen.t0().is_some() {
            return Some("shutting_down");
        }
        match origin {
            Origin::Batch(id) if !book.batch_is_active(id) => Some("interrupted"),
            Origin::Automatic if row != Row::On || !live.dispatch_on => Some("switched_off"),
            _ => None,
        }
    })
}

async fn interruptible_round(
    controls: &Controls,
    origin: Origin,
    cancelled: &CancellationToken,
    pass: impl Future<Output = Result<Option<&'static str>, LaunchError>>,
) -> Result<Option<&'static str>, LaunchError> {
    tokio::select! {
        biased;
        () = controls.fences().stopped() => Ok(Some(
            refusal(controls, origin, Row::Off).unwrap_or("shutting_down")
        )),
        () = cancelled.cancelled() => Ok(Some("interrupted")),
        result = pass => result,
    }
}

impl Inactive {
    pub(super) fn install_launches(&self, disk: Arc<dyn DiskProbe>) -> Result<(), LaunchError> {
        self.stage_launches(disk)?;
        self.publish_launches();
        Ok(())
    }

    pub(super) fn stage_launches(&self, disk: Arc<dyn DiskProbe>) -> Result<(), LaunchError> {
        let (Some(_), Some(controls), Some(port)) = (
            self.switch.get(),
            self.switch_book.get(),
            self.launch_port.get(),
        ) else {
            return Err(LaunchError::NotInstalled);
        };
        let directory = self.directory.upgrade().ok_or(NativeReadError::Stopping)?;
        let database = directory.database_path();
        let data = database.parent().expect("the database has a directory");
        let mut installed = false;
        self.launch_routes.get_or_init(|| {
            let disk = Arc::new(DiskAdmission::new(
                disk,
                data.to_path_buf(),
                self.state_root.join("workspaces"),
            ));
            self.lifecycle.ask_disk(disk.clone());
            self.outbound.ask_disk(disk);
            self.outbound.ask_controls(controls.clone());
            self.outbound.bind_authority(self.authority.clone());
            installed = true;
            Arc::new(Routes {
                outbound: self.outbound.clone(),
                remote_projection: self.remote_projection.clone(),
                controls: controls.clone(),
                port: port.clone(),
                storage: self.storage.clone(),
                caller: self.caller.clone(),
                lifecycle: self.lifecycle.clone(),
                inbound: self.facade.inbound().clone(),
                clock: self.clock.clone(),
                ids: self.ids.clone(),
                last_tick: self.last_tick.clone(),
                #[cfg(test)]
                planning: Mutex::default(),
            })
        });
        if installed {
            Ok(())
        } else {
            Err(LaunchError::Runtime(NativeReadError::NotPermitted))
        }
    }

    pub(super) fn publish_launches(&self) {
        // Both routes are installed. Neither serves fresh requests until
        // this single publication after the route initializer returns.
        self.launches_ready.store(true, Ordering::Release);
    }

    fn ready_launch_routes(&self) -> Result<&Arc<Routes>, LaunchError> {
        if !self.launches_ready.load(Ordering::Acquire) {
            return Err(LaunchError::NotInstalled);
        }
        Ok(self.launch_routes.get().expect("published launch routes"))
    }

    pub(super) fn start_automatic(&self) -> Result<(), LaunchError> {
        let routes = self.ready_launch_routes()?.clone();
        let state = Arc::new(Automatic::default());
        self.automatic
            .set(state.clone())
            .map_err(|_| NativeReadError::NotPermitted)?;
        let exit = LoopExit(state);
        let config = self.source.clone();
        drop(self.transitions.start(async move {
            exit.run(routes, config).await;
            Ok(())
        }));
        Ok(())
    }

    pub(super) fn wake_automatic(&self) {
        if let Some(state) = self.automatic.get() {
            state.wake.notify_one();
        }
    }

    pub(super) fn open_launch(
        &self,
        caller: Caller,
        kind: LaunchKind,
    ) -> Result<Receipt<LaunchTicket>, LaunchError> {
        if caller != self.caller {
            return Err(NativeReadError::NotPermitted.into());
        }
        let routes = self.ready_launch_routes()?.clone();
        Ok(self
            .transitions
            .start(async move { Ok(routes.open_owner(kind).await) }))
    }

    pub(super) fn launch_round(
        &self,
        ticket: &LaunchTicket,
        round: Round,
    ) -> Result<(Receipt<RoundResult>, Watching), LaunchError> {
        let routes = self.ready_launch_routes()?.clone();
        if !ticket.routes.ptr_eq(&Arc::downgrade(&routes)) {
            return Err(NativeReadError::NotPermitted.into());
        }
        let watch = Watching {
            controls: ticket.controls.clone(),
            launch: Some(ticket.launch.clone()),
            cancelled: ticket.cancelled.clone(),
        };
        let launch = ticket.launch.clone();
        let cancelled = ticket.cancelled.clone();
        let receipt = self
            .transitions
            .start(async move { Ok(routes.run(&launch, &cancelled, round).await) });
        Ok((receipt, watch))
    }
}

impl Routes {
    pub(super) async fn read_row(&self) -> Result<Row, LaunchError> {
        self.port
            .read_for_launch()
            .await
            .map(|on| if on == Some(true) { Row::On } else { Row::Off })
            .map_err(LaunchError::Unreadable)
    }

    async fn open_owner(self: &Arc<Self>, kind: LaunchKind) -> Result<LaunchTicket, LaunchError> {
        let row = tokio::select! {
            biased;
            () = self.controls.fences().stopped() => return Err(NativeReadError::Stopping.into()),
            row = self.read_row() => row?,
        };
        let origin = match kind {
            LaunchKind::Owner => {
                self.controls.step(|_, seen| {
                    if !seen.fresh() {
                        return Err(NativeReadError::Stopping);
                    }
                    Ok(())
                })?;
                Origin::Owner
            }
            LaunchKind::Batch if row == Row::On => {
                return Err(LaunchError::Batch(BatchRefusal::DispatchOn));
            }
            LaunchKind::Batch => Origin::Batch(
                self.controls
                    .step(|book, seen| book.register_batch(seen))
                    .map_err(LaunchError::Batch)?,
            ),
        };
        let Some(launch) = Launch::open(self.controls.clone(), origin, row) else {
            if let Origin::Batch(id) = origin {
                self.controls
                    .step(|book, seen| book.release_batch(id, seen));
            }
            return Err(NativeReadError::NotPermitted.into());
        };
        Ok(LaunchTicket {
            routes: Arc::downgrade(self),
            controls: self.controls.clone(),
            launch: Arc::new(launch),
            cancelled: CancellationToken::new(),
        })
    }

    /// Returns whether the loop ended by Stop.
    async fn run_automatic(&self, config: &dyn ConfigStore, state: &Automatic) -> bool {
        loop {
            let round = async {
                let delay = config
                    .read()
                    .await
                    .map_or(Duration::from_secs(10), |config| {
                        Duration::from_millis(config.scheduling.poll_interval_ms.max(100))
                    });
                tokio::select! {
                    () = tokio::time::sleep(delay) => {}
                    () = state.wake.notified() => {}
                }
                let row = self.read_row().await?;
                let refused = refusal(&self.controls, Origin::Automatic, row);
                if row == Row::Off && refused == Some("switched_off") {
                    tracing::trace!(name: "automatic_launch_saved_off", "automatic launch skipped after reading saved Off");
                }
                let ended = if refused.is_none() {
                    let launch = Launch::open(self.controls.clone(), Origin::Automatic, row)
                        .ok_or(LaunchError::Lost)?;
                    let ticket = LaunchTicket {
                        routes: Weak::new(),
                        controls: self.controls.clone(),
                        launch: Arc::new(launch),
                        cancelled: CancellationToken::new(),
                    };
                    self.plan_round(&ticket.launch, row, Round::Tick, &mut Vec::new())
                        .await?
                } else {
                    None
                };
                state.ended(ended);
                Ok::<(), LaunchError>(())
            };
            tokio::select! {
                biased;
                () = self.controls.fences().stopped() => return true,
                result = round => {
                    if let Err(error) = result {
                        tracing::warn!(%error, "automatic launch round failed");
                        if matches!(error, LaunchError::Lost) {
                            return false;
                        }
                    }
                }
            }
        }
    }

    async fn run(
        &self,
        launch: &Arc<Launch>,
        cancelled: &CancellationToken,
        round: Round,
    ) -> Result<RoundResult, LaunchError> {
        let mut launched = Vec::new();
        let pass = async {
            let row = self.read_row().await?;
            self.plan_round(launch, row, round, &mut launched).await
        };
        let ended_by =
            interruptible_round(&self.controls, launch.origin(), cancelled, pass).await?;
        Ok(RoundResult {
            launched,
            ended_by,
            sample: launch.sample(),
        })
    }

    pub(super) async fn plan_round(
        &self,
        launch: &Arc<Launch>,
        row: Row,
        round: Round,
        launched: &mut Vec<Launched>,
    ) -> Result<Option<&'static str>, LaunchError> {
        let retirement_deadline = Instant::now() + RETIREMENT_BOUND;
        let mut replanning = None;
        let mut requests = Requests::from(round);
        let mut skips = Skips::default();
        let mut recorder = TickRecorder::new(SystemMonotonic::new());
        let mut measured = recorder.pass();
        let mut recorded = false;
        let acceptance = (launch.origin() == Origin::Automatic)
            .then(|| self.outbound.acceptance())
            .flatten();
        let remote = if acceptance.is_some() {
            match self.remote_projection.candidates().await {
                Ok(candidates) => candidates,
                Err(error) => {
                    tracing::warn!(%error, "automatic launch could not read remote agents");
                    Vec::new()
                }
            }
        } else {
            Vec::new()
        };
        while let Some(request) = requests.next(&skips.tasks) {
            if let Some(reason) = refusal(&self.controls, launch.origin(), row) {
                return Ok(Some(reason));
            }
            let explicit = matches!(
                request,
                PlanRequest::Launch {
                    override_retry_wait: true,
                    ..
                }
            );
            if explicit && let PlanRequest::Launch { task_id, .. } = &request {
                let Some(running) = within_replan(replanning, self.running(task_id)).await else {
                    return Ok(None);
                };
                if let Some(run) = running? {
                    launch.observe(run.clone());
                    launched.push(Launched {
                        task: task_id.clone(),
                        run,
                        observed: true,
                    });
                    skips.tasks.insert(task_id.clone());
                    continue;
                }
            }
            let pass = Pass {
                origin: launch.origin(),
                controller: self.inbound.dispatchable_controller(),
                below_disk_floor: false,
                skip_tasks: &skips.tasks,
                skip_agents: &skips.agents,
            };
            // Stand in for a planner snapshot that has yet to answer. Stop
            // must drop the planning wait before it can wait for storage.
            #[cfg(test)]
            {
                let entered = self.planning.lock().expect("held planning probe").take();
                if let Some(entered) = entered {
                    let _ = entered.send(());
                    std::future::pending::<()>().await;
                }
            }
            let Some(plan) = within_replan(
                replanning,
                measured.plan_admitted(
                    &self.port.provider,
                    LegacyScheduler,
                    PlanInput {
                        caller: &self.caller,
                        request,
                        pass: &pass,
                        remote: &remote,
                        page_limit: PAGE_LIMIT,
                        now_ms: self.clock.now_ms(),
                    },
                ),
            )
            .await
            else {
                return Ok(None);
            };
            let plan = plan.map_err(plan_error)?;
            if !recorded && let Some(sample) = measured.sample() {
                *self.last_tick.lock().expect("last scheduler tick") = Some(sample.clone());
                recorded = true;
            }
            let evidence = match plan {
                AdmittedPlan::NotAdmitted => return Ok(Some("not_admitted")),
                AdmittedPlan::NoPair => {
                    requests.advance();
                    continue;
                }
                AdmittedPlan::Remote(evidence) => {
                    let Some(acceptance) = &acceptance else {
                        return Ok(Some("not_admitted"));
                    };
                    let Assignment {
                        task_id: task,
                        agent_id: agent,
                    } = evidence.pair.clone();
                    let request = crate::orchestrator::lifecycle_v2::outbound::Request {
                        task: task.clone(),
                        agent: agent.clone(),
                        key: launch_key(self.ids.as_ref()),
                        explicit: false,
                    };
                    let provider = self.port.provider.clone();
                    let projection = self.remote_projection.clone();
                    if replanning.is_some_and(|deadline| Instant::now() >= deadline) {
                        return Ok(None);
                    }
                    // Once a remote claim starts, its answer can carry custody.
                    // The replan cutoff must not drop that answer.
                    let answer = self
                        .outbound
                        .dispatch_planned(
                            request,
                            launch.clone(),
                            acceptance.clone(),
                            evidence,
                            move |evidence, task| {
                                provider.plan_context_is_current(evidence)
                                    && projection.current_candidate(&evidence.agent, task)
                            },
                        )
                        .await;
                    match answer {
                        Ok(Dispatched::Blocked(
                            reason @ ("shutting_down" | "ownership_lost" | "interrupted"
                            | "switched_off" | "switch_unreadable" | "disk_floor"
                            | "disk_unavailable" | "seat_mismatch"),
                        )) => return Ok(Some(reason)),
                        Ok(
                            Dispatched::Refused(
                                ClaimRefusal::AgentUnavailable | ClaimRefusal::LocalCollision,
                            )
                            | Dispatched::Blocked("remote"),
                        ) => {
                            skips.agents.insert(agent);
                        }
                        Ok(Dispatched::Refused(ClaimRefusal::Held(lease)))
                            if lease.agent == agent && lease.task != task =>
                        {
                            skips.agents.insert(agent);
                        }
                        // A submitted run is queued. Held and replayed runs
                        // already have custody and are never submitted here.
                        Ok(_) => {
                            skips.tasks.insert(task);
                        }
                        Err(PlannedError::BeforeClaim(error)) => {
                            tracing::warn!(%error, "automatic remote start failed before its claim");
                            skips.tasks.insert(task);
                        }
                        Err(PlannedError::Lost(error)) => {
                            tracing::warn!(%error, "automatic remote start lost its answer");
                            return Err(LaunchError::Lost);
                        }
                    }
                    continue;
                }
                AdmittedPlan::Proposed(evidence) => evidence,
            };
            let Assignment {
                task_id: task,
                agent_id: agent,
            } = evidence.pair.clone();
            if agent.contains('@') {
                skips.agents.insert(agent);
                continue;
            }
            let start = Request {
                task: task.clone(),
                agent: agent.clone(),
                key: launch_key(self.ids.as_ref()),
                explicit,
            };
            let provider = self.port.provider.clone();
            let Some(started) = within_replan(
                replanning,
                self.lifecycle
                    .start_planned(start, launch.clone(), evidence, move |evidence| {
                        provider.plan_context_is_current(evidence)
                    }),
            )
            .await
            else {
                return Ok(None);
            };
            let (receipt, _job) = match started {
                Ok(started) => started,
                Err(error) => match error.start_refusal() {
                    StartRefusal::Stopped => {
                        return Ok(Some(
                            refusal(&self.controls, launch.origin(), row)
                                .unwrap_or("shutting_down"),
                        ));
                    }
                    StartRefusal::Full => return Ok(None),
                    StartRefusal::WorkerTableBusy => {
                        // The drain may hold the mutex while awaiting a worker.
                        // Yield before replanning within the same round cutoff.
                        replanning = Some(retirement_deadline);
                        if within_replan(replanning, tokio::time::sleep(WORKER_TABLE_RECHECK))
                            .await
                            .is_none()
                        {
                            return Ok(None);
                        }
                        continue;
                    }
                    StartRefusal::Registered(registration) => {
                        let Some(registration) = registration else {
                            skips.tasks.insert(task);
                            continue;
                        };
                        tracing::trace!(name: "launch_waiting_for_registered_start", "round waiting for a competing start decision");
                        match within_replan(Some(retirement_deadline), registration.settled()).await
                        {
                            Some(Some(StartDisposition::Occupied)) => {
                                skips.tasks.insert(task);
                            }
                            Some(Some(StartDisposition::Retired)) => {
                                replanning = Some(retirement_deadline);
                            }
                            Some(None) => return Err(LaunchError::Lost),
                            None => return Ok(None),
                        }
                        continue;
                    }
                    StartRefusal::Lost => return Err(LaunchError::Lost),
                },
            };
            replanning = None;
            match receipt.wait().await.map_err(|_| LaunchError::Lost)? {
                Began::Released { run } => {
                    launched.push(Launched {
                        task: task.clone(),
                        run,
                        observed: false,
                    });
                }
                Began::Replayed { run: Some(run) } => {
                    launched.push(Launched {
                        task: task.clone(),
                        run,
                        observed: true,
                    });
                }
                Began::Replayed { run: None } => {}
                Began::Ended(completion) => {
                    if completion.failed() {
                        return Err(LaunchError::Lost);
                    }
                    match completion.block_kind() {
                        Some("remote") => {
                            skips.agents.insert(agent);
                        }
                        Some("unavailable") if explicit => {
                            if let Some(run) = self.running(&task).await? {
                                launch.observe(run.clone());
                                launched.push(Launched {
                                    task: task.clone(),
                                    run,
                                    observed: true,
                                });
                            } else {
                                skips.refused(agent);
                            }
                        }
                        Some(
                            "unavailable" | "dependency" | "goal" | "scope" | "approval"
                            | "criteria" | "exhausted" | "recovery",
                        ) => {
                            skips.refused(agent);
                        }
                        // Capacity, a settled exhaustion and a failed start whose
                        // run the finish settled all have no kind. The Book
                        // records whether the exhaustion committed; a failed
                        // start is its failed run, one attempt and a back-off,
                        // and the next tick plans around it.
                        reason => return Ok(reason.or(Some("start_ended"))),
                    }
                }
            }
            skips.tasks.insert(task);
        }
        Ok(None)
    }

    async fn running(&self, task: &str) -> Result<Option<String>, NativeReadError> {
        let snapshot = self.storage.read(self.caller.clone()).await?;
        let Some(lease) = snapshot.read_lease(task).await? else {
            return Ok(None);
        };
        let row = snapshot.get(EntityKind::Run, &lease.run).await?;
        Ok(row.and_then(|row| match row.entity {
            Entity::Run(run) if run.status == RunStatus::Running => Some(run.id),
            _ => None,
        }))
    }
}

fn plan_error(error: StoredInputError) -> LaunchError {
    NativeReadError::Store(match error {
        StoredInputError::Read { source, .. } => source,
        StoredInputError::Incomplete { .. } => {
            StoreError::Backend(orch_core::Error::other(error.to_string()))
        }
    })
    .into()
}

enum Requests {
    Tick(bool),
    Tasks {
        ids: VecDeque<String>,
        explicit: bool,
    },
}

impl From<Round> for Requests {
    fn from(round: Round) -> Self {
        match round {
            Round::Tick => Self::Tick(true),
            Round::Tasks { ids, explicit } => Self::Tasks {
                explicit: explicit && ids.len() == 1,
                ids: ids.into(),
            },
        }
    }
}

impl Requests {
    fn next(&mut self, skipped: &BTreeSet<String>) -> Option<PlanRequest> {
        match self {
            Self::Tick(open) => open.then_some(PlanRequest::Tick),
            Self::Tasks { ids, explicit } => {
                while ids.front().is_some_and(|task| skipped.contains(task)) {
                    ids.pop_front();
                }
                Some(PlanRequest::Launch {
                    task_id: ids.front()?.clone(),
                    override_retry_wait: *explicit,
                })
            }
        }
    }

    fn advance(&mut self) {
        match self {
            Self::Tick(open) => *open = false,
            Self::Tasks { ids, .. } => {
                ids.pop_front();
            }
        }
    }
}

#[derive(Default)]
struct Skips {
    tasks: BTreeSet<String>,
    agents: BTreeSet<String>,
    refused_once: BTreeSet<String>,
}

impl Skips {
    fn refused(&mut self, agent: String) {
        if self.refused_once.contains(&agent) {
            self.agents.insert(agent);
        } else {
            self.refused_once.insert(agent);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::container::EngineSeams;
    use crate::joined_controls::{Certainty, Effect};
    use orch_core::store::{Principal, request_keys::RequestScope};

    #[tokio::test(start_paused = true)]
    async fn a_round_stops_waiting_at_its_retirement_deadline() {
        let deadline = Instant::now() + RETIREMENT_BOUND;
        let result = within_replan(Some(deadline), std::future::pending::<()>()).await;
        assert_eq!(result, None);
        assert!(Instant::now() >= deadline);
        // Retirement at the boundary cannot open a new start.
        assert_eq!(within_replan(Some(deadline), async { true }).await, None);
    }

    #[tokio::test]
    async fn a_waiting_round_answers_stop_loss_and_cancellation() {
        for (stop, lost, expected) in [
            (true, false, "shutting_down"),
            (true, true, "ownership_lost"),
            (false, false, "interrupted"),
        ] {
            let controls = Controls::new(std::time::Instant::now);
            let cancelled = CancellationToken::new();
            let retirement = async {
                let deadline = Instant::now() + RETIREMENT_BOUND;
                within_replan(Some(deadline), std::future::pending::<()>()).await;
                Ok(None)
            };
            let mut round = std::pin::pin!(interruptible_round(
                &controls,
                Origin::Owner,
                &cancelled,
                retirement,
            ));
            assert!(futures::poll!(round.as_mut()).is_pending());
            if lost {
                controls.fences().publish_loss();
            }
            if stop {
                controls.fences().publish_stop(std::time::Instant::now());
            } else {
                cancelled.cancel();
            }
            assert!(matches!(futures::poll!(round),
                std::task::Poll::Ready(Ok(Some(reason))) if reason == expected
            ));
        }
    }

    /// The `reason` of every warning, in order.
    #[derive(Clone, Default)]
    struct Reasons(Arc<Mutex<Vec<String>>>);

    impl tracing::Subscriber for Reasons {
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
            *metadata.level() == tracing::Level::WARN
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            struct Reason(Option<String>);
            impl tracing::field::Visit for Reason {
                fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                    if field.name() == "reason" {
                        self.0 = Some(value.to_owned());
                    }
                }
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    if field.name() == "reason" {
                        self.0 = Some(format!("{value:?}"));
                    }
                }
            }
            let mut reason = Reason(None);
            event.record(&mut reason);
            if let Some(reason) = reason.0 {
                self.0.lock().expect("record a reason").push(reason);
            }
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    #[test]
    fn an_ended_round_logs_its_reason_once_per_change() {
        let reasons = Reasons::default();
        let _capture = tracing::subscriber::set_default(reasons.clone());
        let state = Automatic::default();
        // A disk floor ends every tick while it lasts, and is logged once.
        state.ended(Some("disk_floor"));
        state.ended(Some("disk_floor"));
        state.ended(Some("disk_unavailable"));
        state.ended(Some("disk_unavailable"));
        // A round that plans to its end is silent and clears the reason, so
        // the same reason later is a new event.
        state.ended(None);
        state.ended(None);
        state.ended(Some("disk_unavailable"));
        // A failed start whose run the finish settled ends its round too.
        state.ended(Some("start_ended"));
        state.ended(Some("start_ended"));
        assert_eq!(
            *reasons.0.lock().expect("read the reasons"),
            [
                "disk_floor".to_owned(),
                "disk_unavailable".to_owned(),
                "disk_unavailable".to_owned(),
                "start_ended".to_owned(),
            ]
        );
    }

    #[test]
    fn a_generated_launch_key_is_a_valid_request_key() {
        // The production default seam: the real `NanoIdGenerator`.
        let ids = EngineSeams::default().ids;
        let caller = Caller {
            principal: Principal::Owner {
                identity: "owner".into(),
            },
            project: "project".into(),
        };
        // The id alone is 14 bytes and is refused: the cause of the Lost starts.
        RequestScope::of(&caller, &ids.generate("launch"))
            .expect_err("a bare generated id is under the key minimum");
        let mut seen = BTreeSet::new();
        for _ in 0..200 {
            let key = launch_key(ids.as_ref());
            RequestScope::of(&caller, &key).expect("a launch key is a valid request key");
            assert!(seen.insert(key), "launch keys do not repeat");
        }
    }

    #[tokio::test]
    async fn aborting_a_retained_round_sender_preserves_unknown() {
        let controls = Arc::new(Controls::new(std::time::Instant::now));
        controls.step(|book, seen| book.activate(seen));
        let launch = Arc::new(
            Launch::open(controls.clone(), Origin::Owner, Row::Off).expect("owner launch log"),
        );
        let cancelled = CancellationToken::new();
        let watching = Watching {
            controls,
            launch: Some(launch.clone()),
            cancelled: cancelled.clone(),
        };
        let transitions = write::Writes::default();
        let (recorded, evidence) = tokio::sync::oneshot::channel();
        let request = launch.clone();
        let receipt = transitions.start(async move {
            let start = request.admit().expect("admit synthetic effect");
            // Record the Book side of a committed effect without starting or
            // writing anything. The integration proof covers a real claim.
            start.settle(Effect::Committed {
                run: "run_synthetic".into(),
            });
            start.end(false);
            recorded.send(()).expect("reached receipt wait");
            std::future::pending().await
        });
        tokio::time::timeout(Duration::from_secs(5), evidence)
            .await
            .expect("synthetic effect recorded in time")
            .expect("effect before lost sender");
        transitions.abort_all();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(5), answer_round(receipt, watching))
                .await
                .expect("lost reply returned in time"),
            Err(LaunchError::Lost)
        ));
        assert!(cancelled.is_cancelled());
        let sample = launch.release();
        assert_eq!(sample.runs, ["run_synthetic"]);
        assert_eq!(sample.certainty(Certainty::NotExecuted), Certainty::Unknown);
        transitions.drain().await;
    }
}
