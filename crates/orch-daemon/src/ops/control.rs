//! Dispatch mode, finite observers, and live daemon lifecycle adapters.
use super::{OpContext, ServiceHandler, invalid, service_error};
use crate::coordinator::{Lane, OpResult};
use orch_domain::{Task, is_dispatchable, is_terminal};
use orch_engine::events::{IncompleteOutput, follow_output};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::{Part, PartKind, Store, limits};
use orch_proto::ops::{args::*, results::*};
use orch_proto::path::WirePath;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;

pub(super) struct ControlState {
    dispatch_on: AtomicBool,
    batch: Mutex<Option<Batch>>,
    next_batch: AtomicU64,
    pub(super) next_subscription: AtomicU64,
    automatic_guard: Mutex<Arc<AtomicBool>>,
    status: Mutex<DaemonStatus>,
    stopped: watch::Sender<Option<bool>>,
    probes: tokio::sync::Semaphore,
    #[cfg(feature = "testing")]
    run_all_pass_hook: Mutex<Option<RunAllPassHook>>,
    #[cfg(test)]
    after_launch_hook: Mutex<Option<AfterLaunchHook>>,
}
/// Test seam run once, between a launch call and the read that looks for its
/// run, so that a test can make that read miss it.
#[cfg(test)]
type AfterLaunchHook = Box<dyn FnOnce() + Send>;
/// Test seam awaited after every finite run-all pass, before the snapshot that
/// decides whether the batch is finished. The argument is whether the pass
/// launched anything.
#[cfg(feature = "testing")]
pub type RunAllPassHook = Arc<
    dyn Fn(bool) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send + Sync,
>;
struct Batch {
    id: u64,
    cancelled: Arc<AtomicBool>,
}
impl ControlState {
    pub(super) fn new(engine: &orch_engine::container::FullEngine) -> Self {
        let instance = engine.ids.generate("daemon");
        let path = |path| WirePath::new(path).expect("validated daemon path");
        Self {
            dispatch_on: AtomicBool::new(false),
            batch: Mutex::new(None),
            next_batch: AtomicU64::new(1),
            next_subscription: AtomicU64::new(1),
            automatic_guard: Mutex::new(Arc::new(AtomicBool::new(false))),
            stopped: watch::channel(None).0,
            probes: tokio::sync::Semaphore::new(2),
            #[cfg(feature = "testing")]
            run_all_pass_hook: Mutex::new(None),
            #[cfg(test)]
            after_launch_hook: Mutex::new(None),
            status: Mutex::new(DaemonStatus {
                pid: std::process::id(),
                project_root: path(engine.paths.project_root().to_path_buf()),
                socket: path(engine.paths.root().join("run/orch.sock")),
                protocol: orch_proto::LOCAL_PROTOCOL,
                binary: orch_proto::BINARY_VERSION.into(),
                instance,
                executable: path(std::env::current_exe().unwrap_or_default()),
                started_at: engine.clock.now_iso(),
                dispatch: DispatchState {
                    dispatch_on: false,
                    batch_active: false,
                },
                running_tasks: Vec::new(),
                sessions: 0,
                session_cap: limits::MAX_SESSIONS as u32,
                busy_rejections: 0,
                ownership: OwnershipStatus::Held,
                removed_env: Vec::new(),
            }),
        }
    }
    pub(super) fn instance(&self) -> String {
        self.status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .instance
            .clone()
    }
    pub(super) async fn probe_permit(&self) -> OpResult<tokio::sync::SemaphorePermit<'_>> {
        self.probes.try_acquire().map_err(|_| {
            ErrorBody::new(
                ErrorCode::Overloaded,
                "daemon probe capacity is full",
                Execution::NotExecuted,
            )
        })
    }
}

struct BatchGuard {
    control: Arc<ControlState>,
    engine: Arc<orch_engine::container::FullEngine>,
    id: u64,
}
impl Drop for BatchGuard {
    fn drop(&mut self) {
        let mut batch = self.control.batch.lock().unwrap_or_else(|e| e.into_inner());
        if batch.as_ref().is_some_and(|batch| batch.id == self.id) {
            batch.take();
            self.engine.orchestrator.set_daemon_batch_active(false);
        }
    }
}

#[cfg(feature = "testing")]
impl ServiceHandler {
    pub fn set_run_all_pass_hook(&self, hook: RunAllPassHook) {
        *self
            .control
            .run_all_pass_hook
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(hook);
    }
}
#[cfg(test)]
impl ServiceHandler {
    fn run_after_launch_hook(&self) {
        let hook = self
            .control
            .after_launch_hook
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(hook) = hook {
            hook();
        }
    }
}
impl ServiceHandler {
    pub fn dispatch_state(&self) -> DispatchState {
        DispatchState {
            dispatch_on: self.control.dispatch_on.load(Ordering::SeqCst),
            batch_active: self
                .control
                .batch
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_some(),
        }
    }
    /// Lifecycle owns the actual endpoint, session counters and ownership
    /// heartbeat. Status reads take those live values, never discovery files.
    pub fn configure_status(&self, status: DaemonStatus) {
        *self
            .control
            .status
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = status;
    }
    pub(crate) fn ownership_lost(&self) -> bool {
        self.control
            .status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .ownership
            == OwnershipStatus::Lost
    }
    pub async fn set_ownership_lost(&self) -> OpResult<()> {
        let handler = self.clone();
        self.coordinator
            .run_op(Lane::Control, move |permit| {
                Box::pin(async move {
                    permit.invalidate(Store::State);
                    handler.apply_ownership_lost();
                    Ok(())
                })
            })
            .await
            .map(|_| ())
    }
    fn apply_ownership_lost(&self) {
        self.control.dispatch_on.store(false, Ordering::SeqCst);
        self.end_batch();
        self.control
            .automatic_guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .store(true, Ordering::SeqCst);
        self.control
            .status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .ownership = OwnershipStatus::Lost;
        for cancelled in self
            .observations
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
        {
            cancelled.store(true, Ordering::SeqCst);
        }
    }
    pub fn update_session_counts(&self, sessions: u32, busy_rejections: u64) {
        let mut status = self
            .control
            .status
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        status.sessions = sessions;
        status.busy_rejections = busy_rejections;
    }
    /// Listener waits for cleanup outcome, sends the stop terminal frame, then
    /// removes its own endpoint/discovery generation and releases ownership.
    pub fn stopped(&self) -> watch::Receiver<Option<bool>> {
        self.control.stopped.subscribe()
    }
    fn end_batch(&self) {
        if let Some(batch) = self
            .control
            .batch
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            batch.cancelled.store(true, Ordering::SeqCst);
            self.engine.orchestrator.set_daemon_batch_active(false);
        }
    }
    pub(super) async fn dispatch_set(
        &self,
        _: &OpContext,
        a: DispatchSetArgs,
    ) -> OpResult<DispatchState> {
        if self
            .control
            .status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .ownership
            == OwnershipStatus::Lost
        {
            return Err(conflict("daemon ownership was lost"));
        }
        self.end_batch();
        let mut automatic = self
            .control
            .automatic_guard
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        automatic.store(true, Ordering::SeqCst);
        *automatic = Arc::new(AtomicBool::new(false));
        self.control
            .dispatch_on
            .store(a.dispatch == DispatchSwitch::On, Ordering::SeqCst);
        Ok(self.dispatch_state())
    }
    /// Automatic loop calls this only after checking mode. No lifecycle lock
    /// is reacquired and expiry remains a separate dispatch-OFF operation.
    pub async fn automatic_tick(&self) -> OpResult<()> {
        let guard = {
            let guard = self
                .control
                .automatic_guard
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if !self.control.dispatch_on.load(Ordering::SeqCst) || self.coordinator.is_stopping() {
                return Ok(());
            }
            Arc::clone(&guard)
        };
        self.engine
            .orchestrator
            .daemon_tick_with_guard(false, guard)
            .await
            .map_err(service_error)?;
        Ok(())
    }
    /// Dedicated maintenance clock, called even when automatic dispatch is OFF.
    pub async fn expire_context(&self) -> OpResult<u64> {
        let engine = Arc::clone(&self.engine);
        Ok(self
            .engine
            .operation_boundary()
            .with_source(
                orch_engine::container::commit::CommitSource::Expiry,
                self.coordinator.run_op(Lane::Internal, move |_| {
                    Box::pin(async move {
                        Ok(engine
                            .context_service
                            .expire_now()
                            .await
                            .map_err(service_error)?
                            .len() as u64)
                    })
                }),
            )
            .await?
            .value)
    }
    /// Runtime maintenance is independent of the dispatch switch. Lifecycle
    /// starts this owner task after recovery and joins it during shutdown.
    pub async fn run_maintenance(&self) {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_error = None;
        while !self.coordinator.is_stopping() {
            interval.tick().await;
            if self.coordinator.is_stopping() {
                break;
            }
            let engine = Arc::clone(&self.engine);
            let result = self
                .coordinator
                .run_op(Lane::Internal, move |_| {
                    Box::pin(async move {
                        engine
                            .orchestrator
                            .daemon_reconcile_dead_local_runs()
                            .await
                            .map_err(service_error)
                    })
                })
                .await;
            match result {
                Ok(_) => last_error = None,
                Err(error) => {
                    let error = error.message.to_string();
                    if last_error.as_ref() != Some(&error) {
                        self.engine.events.emit(
                            orch_domain::OrchestratorEvent::OrchestratorError {
                                error: error.clone(),
                                context: "local run maintenance".into(),
                                fatal: false,
                            },
                        );
                        last_error = Some(error);
                    }
                }
            }
            if let Err(error) = self.expire_context().await {
                self.engine
                    .events
                    .emit(orch_domain::OrchestratorEvent::OrchestratorError {
                        error: error.message.to_string(),
                        context: "context expiry".into(),
                        fatal: false,
                    });
            }
            self.transfers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .expire();
        }
    }

    pub(super) async fn dispatch_tick(
        &self,
        ctx: &OpContext,
        _: DispatchTickArgs,
    ) -> OpResult<TickResult> {
        let mut events = self.engine.events.subscribe();
        let before = self.read_tasks().await?;
        let skip = self.dispatch_state().batch_active;
        self.engine
            .orchestrator
            .daemon_tick_with_guard(skip, Arc::clone(&ctx.cancelled))
            .await
            .map_err(service_error)?;
        let after = self.read_tasks().await?;
        let launched = after
            .into_iter()
            .filter(|task| {
                before
                    .iter()
                    .any(|old| old.id == task.id && task.attempts > old.attempts)
            })
            .map(|task| task.id)
            .collect();
        self.send_event_parts(ctx, &mut 0, &mut events).await?;
        Ok(TickResult { launched })
    }
    pub(super) async fn dispatch_run_task(
        &self,
        ctx: &OpContext,
        a: DispatchRunTaskArgs,
    ) -> OpResult<RunOutcome> {
        let (mut started, mut possible_save, mut possible_retry_state_write) =
            (false, false, false);
        self.launch_and_observe(
            ctx,
            a,
            &mut started,
            &mut possible_save,
            &mut possible_retry_state_write,
        )
        .await
        .map_err(|error| {
            after_start(
                error,
                started || possible_save || possible_retry_state_write,
            )
        })
    }
    /// `started` is set once this request starts a run, as in
    /// [`Self::run_all_passes`]. The other flags carry possible task and
    /// retry-state writes through launch and observation.
    async fn launch_and_observe(
        &self,
        ctx: &OpContext,
        a: DispatchRunTaskArgs,
        started: &mut bool,
        possible_save: &mut bool,
        possible_retry_state_write: &mut bool,
    ) -> OpResult<RunOutcome> {
        let events = self.engine.events.subscribe();
        let (_, before, _) = self.read_execution_snapshot().await?;
        *started = self
            .engine
            .orchestrator
            .daemon_launch_task_with_receipt(
                &a.task_id,
                Arc::clone(&ctx.cancelled),
                true,
                possible_save,
                possible_retry_state_write,
            )
            .await
            .map_err(service_error)?;
        #[cfg(test)]
        self.run_after_launch_hook();
        let (_, runs, state) = self.read_execution_snapshot().await?;
        let run = runs
            .iter()
            .find(|run| {
                run.task_id == a.task_id.as_str() && !before.iter().any(|old| old.id == run.id)
            })
            .or_else(|| {
                state
                    .running
                    .get(&*a.task_id)
                    .and_then(|entry| runs.iter().find(|run| run.id == entry.run_id))
            })
            .ok_or_else(|| conflict("task is not eligible for launch"))?;
        // A new record counts even without a receipt: it may have been closed
        // before spawn, which stays uncertain.
        *started |= !before.iter().any(|old| old.id == run.id);
        self.observe_runs(ctx, vec![(a.task_id.into_inner(), run.id.clone())], events)
            .await
    }
    pub(super) async fn dispatch_run_all(
        &self,
        ctx: &OpContext,
        _: DispatchRunAllArgs,
    ) -> OpResult<RunOutcome> {
        let mut started = false;
        self.run_all_passes(ctx, &mut started)
            .await
            .map_err(|error| after_start(error, started))
    }
    /// `started` is set once the batch starts a run, so that the caller can
    /// report any later failure as such.
    async fn run_all_passes(&self, ctx: &OpContext, started: &mut bool) -> OpResult<RunOutcome> {
        let mut events = self.engine.events.subscribe();
        let mut settled = self.read_execution_snapshot().await?;
        let mut pending = settled
            .0
            .iter()
            .filter(|task| is_dispatchable(task.status) && !task.awaits_approval())
            .map(|task| task.id.clone())
            .collect::<Vec<_>>();
        let mut targets = Vec::<(String, String)>::new();
        let mut n = 0;
        loop {
            if ctx.is_cancelled() || self.coordinator.is_stopping() {
                return Err(conflict(
                    "observation interrupted; runs continue in the daemon",
                ));
            }
            let mut progressed = false;
            for id in pending.clone() {
                let (_, before, _) = self.read_execution_snapshot().await?;
                *started |= self
                    .engine
                    .orchestrator
                    .daemon_launch_task_with_receipt(
                        &id,
                        Arc::clone(&ctx.cancelled),
                        false,
                        &mut false,
                        &mut false,
                    )
                    .await
                    .map_err(service_error)?;
                #[cfg(test)]
                self.run_after_launch_hook();
                let (tasks, runs, state) = self.read_execution_snapshot().await?;
                let run = runs
                    .iter()
                    .find(|run| run.task_id == id && !before.iter().any(|old| old.id == run.id))
                    .or_else(|| {
                        state
                            .running
                            .get(&id)
                            .and_then(|entry| runs.iter().find(|run| run.id == entry.run_id))
                    });
                if let Some(run) = run {
                    *started |= !before.iter().any(|old| old.id == run.id);
                    targets.push((id.clone(), run.id.clone()));
                    pending.retain(|task| task != &id);
                    progressed = true;
                } else if tasks
                    .iter()
                    .find(|task| task.id == id)
                    .is_none_or(|task| !is_dispatchable(task.status))
                {
                    pending.retain(|task| task != &id);
                }
            }
            #[cfg(feature = "testing")]
            {
                let hook = self
                    .control
                    .run_all_pass_hook
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                if let Some(hook) = hook {
                    hook(progressed).await;
                }
            }
            let snapshot = self.read_execution_snapshot().await?;
            // A pass that launched nothing proves the rest ineligible only if
            // the project stayed idle and unchanged since the previous snapshot:
            // a run that ends mid-pass frees capacity (or a dependency) after
            // the refusal was decided, so that work must be tried again.
            let (_, runs, state) = &snapshot;
            let exhausted = !progressed
                && state.running.is_empty()
                && state.claimed.is_empty()
                && snapshot == settled;
            if runs_finished(&targets, runs)? && (pending.is_empty() || exhausted) {
                self.send_event_parts(ctx, &mut n, &mut events).await?;
                let (tasks, runs, _) = snapshot;
                return Ok(run_outcome(&targets, tasks, &runs));
            }
            settled = snapshot;
            self.send_event_parts(ctx, &mut n, &mut events).await?;
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }
    pub(super) async fn dispatch_until_terminal(
        &self,
        ctx: &OpContext,
        _: DispatchUntilTerminalArgs,
    ) -> OpResult<BatchResult> {
        let control = Arc::clone(&self.control);
        let observation_cancel = Arc::clone(&ctx.cancelled);
        let engine = Arc::clone(&self.engine);
        let (id, cancelled) = self
            .coordinator
            .run_op(Lane::Control, move |_| {
                Box::pin(async move {
                    if control.dispatch_on.load(Ordering::SeqCst) {
                        return Err(invalid("dispatch is ON; serve --once needs dispatch OFF"));
                    }
                    let mut batch = control.batch.lock().unwrap_or_else(|e| e.into_inner());
                    if batch.is_some() {
                        let mut error = conflict("another serve --once batch is active");
                        error.exit_code = 4;
                        return Err(error);
                    }
                    let id = control.next_batch.fetch_add(1, Ordering::Relaxed);
                    let cancelled = observation_cancel;
                    *batch = Some(Batch {
                        id,
                        cancelled: Arc::clone(&cancelled),
                    });
                    engine.orchestrator.set_daemon_batch_active(true);
                    Ok((id, cancelled))
                })
            })
            .await?
            .value;
        let _batch = BatchGuard {
            control: Arc::clone(&self.control),
            engine: Arc::clone(&self.engine),
            id,
        };
        let mut n = 0;
        let mut events = self.engine.events.subscribe();
        loop {
            if ctx.is_cancelled()
                || cancelled.load(Ordering::SeqCst)
                || self.coordinator.is_stopping()
            {
                cancelled.store(true, Ordering::SeqCst);
                return Ok(BatchResult::Interrupted);
            }
            self.engine
                .orchestrator
                .daemon_tick_with_guard(true, Arc::clone(&cancelled))
                .await
                .map_err(service_error)?;
            self.send_event_parts(ctx, &mut n, &mut events).await?;
            let tasks = self.read_tasks().await?;
            if ctx.is_cancelled() || cancelled.load(Ordering::SeqCst) {
                return Ok(BatchResult::Interrupted);
            }
            if tasks.iter().all(|task| is_terminal(task.status)) {
                return Ok(
                    if tasks
                        .iter()
                        .any(|task| task.status == orch_domain::TaskStatus::Failed)
                    {
                        BatchResult::HasFailed
                    } else {
                        BatchResult::AllDone
                    },
                );
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }
    pub(super) async fn daemon_status(
        &self,
        _: &OpContext,
        _: DaemonStatusArgs,
    ) -> OpResult<DaemonStatus> {
        let mut status = self
            .control
            .status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        status.dispatch = self.dispatch_state();
        status.running_tasks = self
            .engine
            .state
            .read()
            .await
            .map_err(service_error)?
            .running
            .into_keys()
            .collect();
        Ok(status)
    }
    pub(super) async fn daemon_stop(
        &self,
        _: &OpContext,
        _: DaemonStopArgs,
    ) -> OpResult<StopOutcome> {
        let drain_deadline = tokio::time::Instant::now() + crate::lifecycle::SESSION_DRAIN;
        self.coordinator.stop_admission();
        self.diagnostics.spawn_work().seal();
        self.control.dispatch_on.store(false, Ordering::SeqCst);
        self.end_batch();
        self.control
            .automatic_guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .store(true, Ordering::SeqCst);
        let result = self.stop_execution().await.map_err(service_error);
        let result = match result {
            Ok(()) => {
                tokio::time::timeout_at(drain_deadline, self.diagnostics.spawn_work().wait_idle())
                    .await
                    .map_err(|_| {
                        ErrorBody::new(
                            ErrorCode::General,
                            "Daemon shutdown incomplete; diagnostic spawn work remains",
                            Execution::Unknown,
                        )
                    })
            }
            Err(error) => Err(error),
        };
        self.control.stopped.send_replace(Some(result.is_ok()));
        result.map(|()| StopOutcome { clean: true })
    }
    pub(super) async fn logs_follow(&self, ctx: &OpContext, a: LogsFollowArgs) -> OpResult<()> {
        let mut events = self.engine.events.subscribe();
        let mut n = 0;
        while !ctx.is_cancelled() && !self.coordinator.is_stopping() {
            tokio::select! {
                (event,incomplete)=follow_output(events.recv())=> {
                    if let Some(run)=incomplete {
                        if LogEventIds::from_incomplete(&run).matches(&a) {
                            return Err(incomplete_output(&run));
                        }
                        continue;
                    }
                    let Some(event)=event else {break};
                    if !self.log_event_matches(&a,event.as_ref()).await? {continue;}
                    self.send_part(ctx,&mut n,event.as_ref()).await?;
                }
                ()=tokio::time::sleep(Duration::from_millis(25))=>{}
            }
        }
        Ok(())
    }
    async fn log_event_matches(
        &self,
        args: &LogsFollowArgs,
        event: &orch_domain::OrchestratorEvent,
    ) -> OpResult<bool> {
        let ids = LogEventIds::from_event(event);
        if !ids.matches_run(args) {
            return Ok(false);
        }
        if let Some(run_id) = ids.run_for_lookup(args) {
            let engine = Arc::clone(&self.engine);
            let run_id = run_id.to_owned();
            if let Some(run) = self
                .coordinator
                .run_op(Lane::Internal, move |_| {
                    Box::pin(
                        async move { engine.run_service.get(&run_id).await.map_err(service_error) },
                    )
                })
                .await?
                .value
            {
                return Ok(ids
                    .with_run(&run.task_id, &run.agent_id)
                    .matches_task_and_agent(args));
            }
        }
        Ok(ids.matches_task_and_agent(args))
    }
    async fn read_tasks(&self) -> OpResult<Vec<Task>> {
        let engine = Arc::clone(&self.engine);
        Ok(self
            .coordinator
            .run_op(Lane::Internal, move |_| {
                Box::pin(async move {
                    engine
                        .task_service
                        .list(&Default::default())
                        .await
                        .map_err(service_error)
                })
            })
            .await?
            .value)
    }
    async fn read_execution_snapshot(
        &self,
    ) -> OpResult<(
        Vec<Task>,
        Vec<orch_domain::Run>,
        orch_domain::OrchestratorState,
    )> {
        let engine = Arc::clone(&self.engine);
        Ok(self
            .coordinator
            .run_op(Lane::Internal, move |_| {
                Box::pin(async move {
                    Ok((
                        engine
                            .task_service
                            .list(&Default::default())
                            .await
                            .map_err(service_error)?,
                        engine
                            .orchestrator
                            .execution_history()
                            .await
                            .map_err(service_error)?,
                        engine.state.read().await.map_err(service_error)?,
                    ))
                })
            })
            .await?
            .value)
    }
    async fn observe_runs(
        &self,
        ctx: &OpContext,
        targets: Vec<(String, String)>,
        mut events: orch_engine::events::EventSubscription,
    ) -> OpResult<RunOutcome> {
        let mut n = 0;
        loop {
            let (tasks, runs, _) = self.read_execution_snapshot().await?;
            self.send_event_parts(ctx, &mut n, &mut events).await?;
            if runs_finished(&targets, &runs)? {
                return Ok(run_outcome(&targets, tasks, &runs));
            }
            if ctx.is_cancelled() || self.coordinator.is_stopping() {
                return Err(conflict(
                    "observation interrupted; runs continue in the daemon",
                ));
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }
    async fn send_event_parts(
        &self,
        ctx: &OpContext,
        n: &mut u64,
        events: &mut orch_engine::events::EventSubscription,
    ) -> OpResult<()> {
        for event in events.try_drain() {
            if ctx.is_cancelled() {
                break;
            }
            self.send_part(ctx, n, event.as_ref()).await?;
        }
        Ok(())
    }
    async fn send_part<T: serde::Serialize>(
        &self,
        ctx: &OpContext,
        n: &mut u64,
        value: &T,
    ) -> OpResult<()> {
        if ctx.is_cancelled() {
            return Ok(());
        }
        if let Some(parts) = &ctx.parts {
            let part = Part {
                n: *n,
                kind: PartKind::Event,
                data: serde_json::value::to_raw_value(value)
                    .map_err(|_| invalid("event cannot be encoded"))?,
            };
            *n += 1;
            if !matches!(
                tokio::time::timeout(orch_proto::frame::WRITE_TIMEOUT, parts.send(part)).await,
                Ok(Ok(()))
            ) {
                ctx.cancel_observation();
            }
        }
        Ok(())
    }
}
/// The fields used by both log followers. A matching run can fill in an
/// absent task or agent; an [`IncompleteOutput`] carries all three. Keep the
/// wire names in sync with the event variants.
pub(super) struct LogEventIds<'a> {
    run: Option<&'a str>,
    task: Option<&'a str>,
    agent: Option<&'a str>,
}

impl<'a> LogEventIds<'a> {
    pub(super) fn from_event(event: &'a orch_domain::OrchestratorEvent) -> Self {
        use orch_domain::OrchestratorEvent::*;
        let (run, task, agent) = match event {
            TaskCreated { task } => (None, Some(&task.id), None),
            TaskAssigned { task_id, agent_id }
            | TeamTaskClaimed {
                task_id, agent_id, ..
            } => (None, Some(task_id), Some(agent_id)),
            TaskStatusChanged { task_id, .. }
            | TaskAutoReviewed { task_id, .. }
            | TaskScopeOverlap { task_id, .. }
            | TaskCascadeFailed { task_id, .. }
            | WorkspaceMergeSucceeded { task_id, .. }
            | WorkspaceMergeConflict { task_id, .. }
            | TaskOrphaned { task_id }
            | MessageDelivered { task_id, .. }
            | TeamTaskAdded { task_id, .. } => (None, Some(task_id), None),
            AgentStarted {
                run_id,
                task_id,
                agent_id,
            } => (Some(run_id), Some(task_id), Some(agent_id)),
            AgentOutput {
                run_id, agent_id, ..
            }
            | AgentFileChanged {
                run_id, agent_id, ..
            }
            | AgentCompleted {
                run_id, agent_id, ..
            }
            | AgentError {
                run_id, agent_id, ..
            } => (Some(run_id), None, Some(agent_id)),
            RunRetry { run_id, .. } | OrchestratorStallDetected { run_id } => {
                (Some(run_id), None, None)
            }
            TeamMemberJoined { agent_id, .. }
            | TeamMemberLeft { agent_id, .. }
            | AgentAutonomousToggled { agent_id, .. } => (None, None, Some(agent_id)),
            OrchestratorTick { .. }
            | OrchestratorError { .. }
            | OrchestratorShutdown { .. }
            | MessageSent { .. }
            | TeamCreated { .. }
            | TeamDisbanded { .. }
            | GoalCreated { .. }
            | GoalStatusChanged { .. }
            | GoalUpdated { .. }
            | GoalDeleted { .. } => (None, None, None),
        };
        Self {
            run: run.map(String::as_str),
            task: task.map(String::as_str),
            agent: agent.map(String::as_str),
        }
    }

    pub(super) fn from_incomplete(run: &'a IncompleteOutput) -> Self {
        Self {
            run: Some(&run.run_id),
            task: Some(&run.task_id),
            agent: Some(&run.agent_id),
        }
    }

    /// Every filter, for facts that carry all three ids.
    pub(super) fn matches(&self, args: &LogsFollowArgs) -> bool {
        self.matches_run(args) && self.matches_task_and_agent(args)
    }

    pub(super) fn matches_run(&self, args: &LogsFollowArgs) -> bool {
        args.run_id.as_deref().is_none_or(|id| self.run == Some(id))
    }

    pub(super) fn run_for_lookup(&self, args: &LogsFollowArgs) -> Option<&'a str> {
        self.run.filter(|_| {
            (args.task_id.is_some() && self.task.is_none())
                || (args.agent_id.is_some() && self.agent.is_none())
        })
    }

    pub(super) fn with_run<'b>(&self, task: &'b str, agent: &'b str) -> LogEventIds<'b>
    where
        'a: 'b,
    {
        LogEventIds {
            run: self.run,
            task: Some(task),
            agent: Some(agent),
        }
    }

    pub(super) fn matches_task_and_agent(&self, args: &LogsFollowArgs) -> bool {
        args.task_id
            .as_deref()
            .is_none_or(|id| self.task == Some(id))
            && args
                .agent_id
                .as_deref()
                .is_none_or(|id| self.agent == Some(id))
    }
}

/// Ends a follower that cannot be given all of a run's output, so that the
/// stream does not pass for complete.
pub(super) fn incomplete_output(run: &IncompleteOutput) -> ErrorBody {
    conflict(&format!(
        "live output of run {0} is incomplete; read the stored logs with `orch logs {0}`",
        run.run_id
    ))
}

fn conflict(message: &str) -> ErrorBody {
    ErrorBody::new(ErrorCode::Conflict, message, Execution::NotExecuted)
}

/// Once a request has started a run, no failure of it may read as
/// `not_executed`: a client told that could start the same work twice. The
/// standalone request can also report possible writes without starting a run.
fn after_start(mut error: ErrorBody, changed: bool) -> ErrorBody {
    if changed {
        error.execution = Execution::Unknown;
    }
    error
}

fn runs_finished(targets: &[(String, String)], runs: &[orch_domain::Run]) -> OpResult<bool> {
    for (_, id) in targets {
        let run = runs
            .iter()
            .find(|run| &run.id == id)
            .ok_or_else(|| conflict("observed run record disappeared"))?;
        if matches!(
            run.status,
            orch_domain::RunStatus::Preparing | orch_domain::RunStatus::Running
        ) {
            return Ok(false);
        }
    }
    Ok(true)
}
fn run_outcome(
    targets: &[(String, String)],
    tasks: Vec<Task>,
    runs: &[orch_domain::Run],
) -> RunOutcome {
    RunOutcome {
        tasks: tasks
            .into_iter()
            .filter(|task| targets.iter().any(|(id, _)| id == &task.id))
            .collect(),
        exit_code: i32::from(targets.iter().any(|(_, id)| {
            runs.iter()
                .find(|run| &run.id == id)
                .is_some_and(|run| run.status != orch_domain::RunStatus::Succeeded)
        })),
    }
}
#[cfg(test)]
#[path = "tests/control.rs"]
mod tests;

/// `dispatch.run_task` records an exhausted retry without creating a run, so
/// its refusal must not read as `not_executed`. Each test calls dispatch, so
/// they run in hosted CI. The project has no agent: nothing can start.
#[cfg(test)]
mod retry_exhaustion_tests {
    use super::*;
    use crate::coordinator::ProjectCoordinator;
    use crate::ops::Handler;
    use async_trait::async_trait;
    use orch_core::error::{Error, Result};
    use orch_core::storage::{ConfigStore, StateStore, TaskFilter, TaskStore};
    use orch_core::test_support::{FakeProcessManager, FixedClock};
    use orch_domain::{OrchestratorState, RetryEntry, TaskStatus, calculate_retry_delay};
    use orch_engine::container::{EngineSeams, FullEngine, build_full_with_processes};
    use orch_engine::orchestrator::{Orchestrator, OrchestratorDeps};
    use orch_engine::review_runner::ProcessCommandRunner;
    use orch_infra::storage::{FileConfigStore, FileStateStore, Paths};
    use orch_proto::handshake::{Caller, CallerKind, Session, SessionMode};
    use std::sync::atomic::AtomicUsize;

    const STATE_ACK_ERROR: &str = "retry state write acknowledgement lost";

    struct CascadeListFault {
        inner: Arc<dyn TaskStore>,
        lists: AtomicUsize,
        writes: AtomicUsize,
    }

    #[async_trait]
    impl TaskStore for CascadeListFault {
        async fn list(&self, _: &TaskFilter) -> Result<Vec<Task>> {
            self.lists.fetch_add(1, Ordering::Relaxed);
            Err(Error::other("cascade task list unavailable"))
        }

        async fn get(&self, id: &str) -> Result<Option<Task>> {
            self.inner.get(id).await
        }

        async fn save(&self, task: &Task) -> Result<()> {
            self.writes.fetch_add(1, Ordering::Relaxed);
            self.inner.save(task).await
        }

        async fn delete(&self, id: &str) -> Result<()> {
            self.writes.fetch_add(1, Ordering::Relaxed);
            self.inner.delete(id).await
        }
    }

    struct RetryStateWrites {
        inner: Arc<dyn StateStore>,
        writes: AtomicUsize,
        lose_acknowledgement: bool,
    }

    #[async_trait]
    impl StateStore for RetryStateWrites {
        async fn read(&self) -> Result<OrchestratorState> {
            self.inner.read().await
        }

        async fn write(&self, state: &OrchestratorState) -> Result<()> {
            self.writes.fetch_add(1, Ordering::Relaxed);
            self.inner.write(state).await?;
            if self.lose_acknowledgement {
                return Err(Error::other(STATE_ACK_ERROR));
            }
            Ok(())
        }
    }

    /// The fault is on the launch's list, so both observation snapshots can
    /// still read the normal task service. Only launch state writes are counted.
    fn fault_launch_stores(
        engine: &mut FullEngine,
        lose_acknowledgement: bool,
    ) -> (Arc<CascadeListFault>, Arc<RetryStateWrites>) {
        let tasks = Arc::new(CascadeListFault {
            inner: Arc::clone(&engine.tasks),
            lists: AtomicUsize::new(0),
            writes: AtomicUsize::new(0),
        });
        let state = Arc::new(RetryStateWrites {
            inner: Arc::clone(&engine.state),
            writes: AtomicUsize::new(0),
            lose_acknowledgement,
        });
        engine.orchestrator = Arc::new(Orchestrator::new(OrchestratorDeps {
            task_store: tasks.clone(),
            state_store: state.clone(),
            agent_store: Arc::clone(&engine.agents),
            run_store: Arc::clone(&engine.runs),
            adapters: Arc::clone(&engine.adapters),
            workspace: Arc::clone(&engine.workspace),
            templates: Arc::clone(&engine.templates),
            processes: Arc::clone(&engine.processes),
            events: Arc::clone(&engine.events),
            task_service: Arc::clone(&engine.task_service),
            agent_service: Arc::clone(&engine.agent_service),
            run_service: Arc::clone(&engine.run_service),
            clock: Arc::clone(&engine.clock),
            lock: Arc::clone(&engine.lock),
            command_runner: Arc::new(ProcessCommandRunner),
            config: engine.config.clone(),
            project_root: engine.paths.project_root().to_path_buf(),
            context_store: Some(Arc::clone(&engine.context)),
            message_service: Some(Arc::clone(&engine.message_service)),
            goal_store: Some(Arc::clone(&engine.goals)),
            skill_loader: Some(Arc::clone(&engine.skills)),
        }));
        (tasks, state)
    }

    /// A new project with a task whose attempts are spent and whose failure is
    /// still to be recorded, and a task that depends on it.
    struct Fixture {
        handler: ServiceHandler,
        engine: Arc<FullEngine>,
        task: String,
        dependent: String,
        processes: Arc<FakeProcessManager>,
        _temp: tempfile::TempDir,
    }

    fn owner() -> OpContext {
        OpContext::new(Session {
            caller: Caller {
                kind: CallerKind::Cli,
                agent_id: None,
                pid: None,
            },
            mode: SessionMode::Normal,
        })
    }

    async fn fixture() -> Fixture {
        fixture_with(|_| ()).await.0
    }

    async fn fixture_with<T>(configure: impl FnOnce(&mut FullEngine) -> T) -> (Fixture, T) {
        let temp = tempfile::tempdir().expect("a temporary project");
        std::fs::create_dir(temp.path().join(".orchestry")).expect("project directory");
        // A configured peer name keeps the build from asking the host for one.
        let mut config = orch_domain::default_config();
        config.peer.name = Some("fixture".into());
        FileConfigStore::new(Paths::new(temp.path()))
            .write(&config)
            .await
            .expect("project configuration");
        let processes = Arc::new(FakeProcessManager::new());
        let mut engine = build_full_with_processes(
            temp.path(),
            EngineSeams {
                clock: Arc::new(FixedClock::new()),
                global_config_path: Some(temp.path().join("global.yml")),
                claude_prompt_directory: Some(temp.path().join("prompts")),
                ..Default::default()
            },
            orch_domain::PeerConfig::default(),
            processes.clone(),
        )
        .await
        .expect("engine");
        let configured = configure(&mut engine);
        let engine = Arc::new(engine);
        let coordinator = Arc::new(ProjectCoordinator::new(engine.operation_boundary()));
        let handler = ServiceHandler::new(Arc::clone(&engine), coordinator);
        let ctx = owner();
        let task = create(&handler, &ctx, serde_json::json!({"title":"spent"})).await;
        let dependent = create(
            &handler,
            &ctx,
            serde_json::json!({"title":"dependent","depends_on":[task]}),
        )
        .await;
        let mut spent = engine.task_service.get(&task).await.expect("task");
        spent.status = TaskStatus::Retrying;
        spent.attempts = spent.max_attempts;
        engine.tasks.save(&spent).await.expect("spent attempts");
        (
            Fixture {
                handler,
                engine,
                task,
                dependent,
                processes,
                _temp: temp,
            },
            configured,
        )
    }

    async fn create(handler: &ServiceHandler, ctx: &OpContext, args: serde_json::Value) -> String {
        let args = serde_json::from_value(args).expect("task arguments");
        Handler::task_create(handler, ctx, args)
            .await
            .expect("task")
            .id
    }

    impl Fixture {
        async fn refusal(&self) -> ErrorBody {
            let args = DispatchRunTaskArgs {
                task_id: self.task.clone().try_into().expect("task id"),
            };
            Handler::dispatch_run_task(&self.handler, &owner(), args)
                .await
                .expect_err("there is no run to report")
        }

        async fn status(&self, id: &str) -> TaskStatus {
            self.engine.task_service.get(id).await.expect("task").status
        }

        async fn task_records(&self) -> [serde_json::Value; 2] {
            let task = self
                .engine
                .task_service
                .get(&self.task)
                .await
                .expect("task");
            let dependent = self
                .engine
                .task_service
                .get(&self.dependent)
                .await
                .expect("dependent");
            [
                serde_json::to_value(task).expect("task record"),
                serde_json::to_value(dependent).expect("dependent record"),
            ]
        }

        async fn persisted_state(&self) -> OrchestratorState {
            FileStateStore::new(self.engine.paths.clone())
                .read()
                .await
                .expect("reopened state")
        }

        async fn seed_retry(&self) -> (OrchestratorState, RetryEntry) {
            let task = self
                .engine
                .task_service
                .get(&self.task)
                .await
                .expect("task");
            let queued = RetryEntry {
                task_id: self.task.clone(),
                attempt: task.attempts,
                due_at: self.engine.clock.now_iso(),
                error: "workspace preparation failed".into(),
            };
            let scheduling = &self.engine.config.scheduling;
            let delay = calculate_retry_delay(
                task.attempts - 1,
                scheduling.retry_base_delay_ms,
                scheduling.retry_max_delay_ms,
            );
            let due_at = orch_core::clock::iso_from_epoch_ms(
                self.engine.clock.now_ms() + i64::try_from(delay).expect("retry delay fits"),
            );
            assert_ne!(queued.due_at, due_at);
            let expected = RetryEntry {
                due_at,
                ..queued.clone()
            };
            let state = OrchestratorState {
                retry_queue: vec![queued],
                ..OrchestratorState::default()
            };
            self.engine.state.write(&state).await.expect("seed retry");
            (state, expected)
        }

        async fn assert_no_task_or_run_effects(
            &self,
            before: [serde_json::Value; 2],
            tasks: &CascadeListFault,
        ) {
            assert_eq!(tasks.writes.load(Ordering::Relaxed), 0);
            assert_eq!(self.task_records().await, before);
            assert!(self.processes.spawned().is_empty());
            assert!(
                self.engine
                    .orchestrator
                    .execution_history()
                    .await
                    .expect("history")
                    .is_empty()
            );
        }

        async fn assert_recorded(&self) {
            assert_eq!(self.status(&self.task).await, TaskStatus::Failed);
            assert_eq!(self.status(&self.dependent).await, TaskStatus::Failed);
            assert!(
                self.engine
                    .orchestrator
                    .execution_history()
                    .await
                    .expect("history")
                    .is_empty()
            );
        }
    }

    #[track_caller]
    fn assert_ineligible(error: &ErrorBody, execution: Execution) {
        assert_eq!(error.code, ErrorCode::Conflict);
        assert_eq!(error.exit_code, 1);
        assert_eq!(error.message.as_str(), "task is not eligible for launch");
        assert_eq!(error.execution, execution);
    }

    #[tokio::test]
    async fn recording_an_exhausted_retry_is_unknown_and_refusing_it_afterwards_is_not() {
        let fixture = fixture().await;
        assert_ineligible(&fixture.refusal().await, Execution::Unknown);
        fixture.assert_recorded().await;
        // Nothing is left to record.
        assert_ineligible(&fixture.refusal().await, Execution::NotExecuted);
    }

    #[tokio::test]
    async fn replacing_a_retry_backoff_without_a_task_save_is_unknown() {
        let (fixture, (tasks, state)) = fixture_with(|e| fault_launch_stores(e, false)).await;
        let before = fixture.task_records().await;
        let (mut expected, retry) = fixture.seed_retry().await;
        expected.retry_queue = vec![retry];

        // Conflict pins a successful post-launch snapshot. A snapshot error
        // would already report Unknown for a different reason.
        assert_ineligible(&fixture.refusal().await, Execution::Unknown);
        assert_eq!(fixture.persisted_state().await, expected);
        assert_eq!(tasks.lists.load(Ordering::Relaxed), 1);
        assert_eq!(state.writes.load(Ordering::Relaxed), 1);
        fixture.assert_no_task_or_run_effects(before, &tasks).await;
    }

    #[tokio::test]
    async fn refusing_an_ineligible_task_does_not_write_retry_state() {
        let (fixture, (tasks, state)) = fixture_with(|e| fault_launch_stores(e, false)).await;
        let (expected, _) = fixture.seed_retry().await;
        let mut task = fixture
            .engine
            .task_service
            .get(&fixture.task)
            .await
            .expect("task");
        task.status = TaskStatus::Cancelled;
        fixture
            .engine
            .tasks
            .save(&task)
            .await
            .expect("cancelled task");
        let before = fixture.task_records().await;

        assert_ineligible(&fixture.refusal().await, Execution::NotExecuted);
        assert_eq!(fixture.persisted_state().await, expected);
        assert_eq!(tasks.lists.load(Ordering::Relaxed), 0);
        assert_eq!(state.writes.load(Ordering::Relaxed), 0);
        fixture.assert_no_task_or_run_effects(before, &tasks).await;
    }

    #[tokio::test]
    async fn a_retry_backoff_written_before_a_state_error_is_unknown() {
        let (fixture, (tasks, state)) = fixture_with(|e| fault_launch_stores(e, true)).await;
        let before = fixture.task_records().await;
        let (mut expected, retry) = fixture.seed_retry().await;
        expected.retry_queue = vec![retry];

        let error = fixture.refusal().await;
        assert_eq!(error.code, ErrorCode::General);
        assert_eq!(error.exit_code, 1);
        assert_eq!(error.message.as_str(), STATE_ACK_ERROR);
        assert_eq!(error.execution, Execution::Unknown);
        assert_eq!(fixture.persisted_state().await, expected);
        assert_eq!(tasks.lists.load(Ordering::Relaxed), 1);
        assert_eq!(state.writes.load(Ordering::Relaxed), 1);
        fixture.assert_no_task_or_run_effects(before, &tasks).await;
    }
}

/// The live follower of a new, empty project. Nothing is ever dispatched.
#[cfg(test)]
mod follow_tests {
    use std::num::NonZeroU64;

    use orch_engine::container::{EngineSeams, build_full_with};
    use orch_engine::events::IncompleteOutput;
    use orch_proto::frame::RequestId;
    use orch_proto::handshake::{Caller, CallerKind, Session, SessionMode};
    use orch_proto::ops::OpClass;
    use serde_json::{Value, json};
    use tokio::sync::mpsc;

    use super::*;
    use crate::coordinator::ProjectCoordinator;

    const DEADLINE: Duration = Duration::from_secs(10);

    fn started() -> orch_domain::OrchestratorEvent {
        orch_domain::OrchestratorEvent::AgentStarted {
            run_id: "run_1".into(),
            task_id: "tsk_1".into(),
            agent_id: "agt_1".into(),
        }
    }

    fn unsent(run: &str, task: &str, agent: &str) -> IncompleteOutput {
        IncompleteOutput {
            run_id: run.into(),
            task_id: task.into(),
            agent_id: agent.into(),
        }
    }

    /// Follow `args`, then `emit`. With `cancel_after_a_part` the client ends
    /// the stream itself once it has a part; otherwise the daemon must end it.
    async fn follow(
        args: Value,
        cancel_after_a_part: bool,
        emit: impl FnOnce(&orch_engine::events::EventBus),
    ) -> (OpResult<()>, Vec<Part>) {
        let temp = tempfile::tempdir().expect("a new temporary project");
        std::fs::create_dir(temp.path().join(".orchestry")).expect("the project marker");
        // A configured peer name keeps the build from asking the host for one.
        let mut config = orch_domain::default_config();
        config.peer.name = Some("fixture".into());
        orch_core::storage::ConfigStore::write(
            &orch_infra::storage::FileConfigStore::new(orch_infra::storage::Paths::new(
                temp.path(),
            )),
            &config,
        )
        .await
        .expect("write the config");
        let engine = Arc::new(
            build_full_with(
                temp.path(),
                EngineSeams {
                    global_config_path: Some(temp.path().join("global.yml")),
                    ..Default::default()
                },
            )
            .await
            .expect("build the engine"),
        );
        let coordinator = Arc::new(ProjectCoordinator::new(engine.operation_boundary()));
        let handler = ServiceHandler::new(Arc::clone(&engine), coordinator);
        let (tx, mut rx) = mpsc::channel(16);
        let ctx = OpContext::new(Session {
            caller: Caller {
                kind: CallerKind::Cli,
                agent_id: None,
                pid: None,
            },
            mode: SessionMode::Normal,
        })
        .for_request(
            RequestId(NonZeroU64::new(7).expect("a request id")),
            OpClass::Read,
            Some(tx),
        );
        let args = serde_json::from_value(args).expect("follow arguments");
        let before = engine.events.subscriber_count();
        let mut parts = Vec::new();
        let (result, ()) = tokio::time::timeout(DEADLINE, async {
            tokio::join!(handler.logs_follow(&ctx, args), async {
                while engine.events.subscriber_count() == before {
                    tokio::task::yield_now().await;
                }
                emit(&engine.events);
                if cancel_after_a_part {
                    parts.push(rx.recv().await.expect("a part"));
                    ctx.cancel_observation();
                }
            })
        })
        .await
        .expect("the follower ends");
        while let Ok(part) = rx.try_recv() {
            parts.push(part);
        }
        (result, parts)
    }

    fn filters() -> [Value; 4] {
        [
            json!({}),
            json!({"run_id": "run_1"}),
            json!({"task_id": "tsk_1"}),
            json!({"agent_id": "agt_1"}),
        ]
    }

    #[tokio::test]
    async fn an_incomplete_run_ends_the_follower_with_a_typed_error_after_its_lines() {
        for args in filters() {
            let (result, parts) = follow(args.clone(), false, |bus| {
                bus.emit(started());
                bus.report_incomplete_output(unsent("run_1", "tsk_1", "agt_1"));
                bus.emit(started());
            })
            .await;
            let error = result.expect_err("an incomplete stream does not end as a success");
            assert_eq!(
                (error.code, error.execution),
                (ErrorCode::Conflict, Execution::NotExecuted),
                "{args}"
            );
            assert!(error.message.contains("orch logs run_1"), "{error:?}");
            assert_eq!(parts.len(), 1, "no line after the end and no invented one");
        }
    }

    #[tokio::test]
    async fn an_incomplete_run_outside_the_filters_is_not_disclosed() {
        for args in filters().into_iter().skip(1) {
            let (result, parts) = follow(args.clone(), true, |bus| {
                bus.report_incomplete_output(unsent("run_2", "tsk_2", "agt_2"));
                bus.emit(started());
            })
            .await;
            result.expect("another run's loss does not end this follower");
            assert_eq!(parts.len(), 1, "{args}");
        }
    }
}
