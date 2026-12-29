//! Inactive joined routing for `dispatch.tick`, `dispatch.run_task`,
//! `dispatch.run_all` and `dispatch.until_terminal`.
//!
//! Each operation enters through the router's authorization check and delegates
//! launch ticket opening and round execution to the non-owning runtime seam.
//! Observation runs over point and paged snapshots; cancelling or disconnecting
//! stops watching while any admitted start keeps its retained custody.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::io::{self, Write};
use std::pin::Pin;
use std::time::Duration;

use orch_core::store::leases::Lease;
use orch_core::store::{Caller, Entity, EntityKind, Filter, PageRequest, ReadSnapshot, StoreError};
use orch_domain::{
    Agent, AgentStatus, Run, RunStatus, Task, TaskStatus, is_dispatchable, is_terminal,
};
use orch_engine::NativeReadError;
use orch_engine::container::{LaunchError, LaunchKind, LaunchTicket, Round, RoundResult};
use orch_engine::joined_controls::{BatchRefusal, Certainty, LaunchSample};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::{MAX_DEPTH, MAX_FRAME_BYTES, RequestId};
use orch_proto::ndjson;
use orch_proto::ops::Request;
use orch_proto::ops::results::{BatchResult, RunOutcome, TickResult};
use orch_proto::v3::response::OkFrame3;
use serde::Serialize;
use serde_json::value::RawValue;

use super::super::refusal;
use super::super::work_admission::Shortage;
use super::{Runtime, unavailable};
use crate::ops::OpContext;
use crate::ops::protocol3::store_error;
use crate::ops::read_reply::{ReadReply, fits};

const PAGE_LIMIT: usize = 256;
const POLL_INTERVAL: Duration = Duration::from_millis(25);
const CANCEL_POLL: Duration = Duration::from_millis(10);
/// Upper bound on consecutive idle no-progress passes in `dispatch.run_all`
/// when unrelated concurrent writes keep changing snapshot revisions.
const MAX_IDLE_REVISITS: usize = 8;

const STOPPING: &str = "daemon is stopping";
const OWNERSHIP_LOST: &str = "daemon ownership was lost";
const INTERRUPTED: &str = "observation interrupted; runs continue in the daemon";
const NOT_ELIGIBLE: &str = "task is not eligible for launch";
const SPENT_RETRY_UNSETTLEABLE: &str =
    "spent retry cannot be settled without an eligible local agent";

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;
type OpenFuture<T> = BoxFuture<Result<T, LaunchError>>;
type RoundFuture = BoxFuture<Result<RoundResult, LaunchError>>;
type TargetsResult = Result<Result<(Vec<Task>, Vec<Run>), StoreError>, NativeReadError>;
type ProjectResult = Result<Result<ProjectSnapshot, StoreError>, NativeReadError>;

trait Ticket: Send + Sync {
    fn sample(&self) -> LaunchSample;
}

impl Ticket for LaunchTicket {
    fn sample(&self) -> LaunchSample {
        LaunchTicket::sample(self)
    }
}

struct Ops<'a, T> {
    open_launch: &'a (dyn Fn(Caller, LaunchKind) -> OpenFuture<T> + Sync),
    launch_round: &'a (dyn Fn(&T, Round) -> RoundFuture + Sync),
    read_targets: &'a (dyn Fn(Caller, Vec<(String, String)>) -> BoxFuture<TargetsResult> + Sync),
    read_project: &'a (dyn Fn(Caller, Vec<String>) -> BoxFuture<ProjectResult> + Sync),
}

#[derive(Debug)]
pub(super) struct DispatchResult {
    body: Box<RawValue>,
    effect_possible: bool,
}

impl DispatchResult {
    pub(super) fn reply(self, id: RequestId, commit_seq: u64) -> Result<ReadReply, ErrorBody> {
        let frame = OkFrame3::applied(id, self.body, commit_seq);
        // The protocol 3 client only accepts result parts for Read operations.
        // Count the full envelope, including the outer object in the depth bound.
        if !fits(&frame) || ndjson::check_depth(frame.ok.get().as_bytes(), MAX_DEPTH - 1).is_err() {
            return Err(result_unavailable(self.effect_possible));
        }
        ReadReply::new(frame, || "dispatch result".into())
            .map_err(|_| result_unavailable(self.effect_possible))
    }
}

// Stop serialization at one frame's worth of body, even if the caller
// collected far more task records. The envelope is measured at reply time.
#[derive(Default)]
struct BoundedResult(Vec<u8>);

impl Write for BoundedResult {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_FRAME_BYTES - self.0.len() {
            return Err(io::Error::other("dispatch result exceeds the frame limit"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn result_unavailable(effect_possible: bool) -> ErrorBody {
    ErrorBody::new(
        ErrorCode::General,
        "dispatch result unavailable within the local transport frame limits",
        if effect_possible {
            Execution::Unknown
        } else {
            Execution::NotExecuted
        },
    )
}

fn encode_result(
    value: &impl Serialize,
    sample: &LaunchSample,
) -> Result<DispatchResult, ErrorBody> {
    let effect_possible = sample.effect_possible;
    let unavailable = |_| result_unavailable(effect_possible);
    let mut writer = BoundedResult::default();
    serde_json::to_writer(&mut writer, value).map_err(unavailable)?;
    let json = String::from_utf8(writer.0).map_err(|_| result_unavailable(effect_possible))?;
    let body = RawValue::from_string(json).map_err(unavailable)?;
    Ok(DispatchResult {
        body,
        effect_possible,
    })
}

pub(super) async fn run(
    ctx: &OpContext,
    caller: &Caller,
    request: &Request,
    runtime: &impl Runtime,
) -> Result<DispatchResult, ErrorBody> {
    let open_launch = |caller, kind| -> BoxFuture<Result<LaunchTicket, LaunchError>> {
        Box::pin(runtime.open_launch(caller, kind))
    };
    let launch_round =
        |ticket: &LaunchTicket, round| -> BoxFuture<Result<RoundResult, LaunchError>> {
            Box::pin(runtime.launch_round(ticket, round))
        };
    let read_targets_fn = |caller, targets| -> BoxFuture<TargetsResult> {
        Box::pin(runtime.read(caller, move |snapshot| {
            Box::pin(read_targets(snapshot, targets))
        }))
    };
    let read_project_fn = |caller, run_ids| -> BoxFuture<ProjectResult> {
        Box::pin(runtime.read(caller, move |snapshot| {
            Box::pin(load_project_snapshot(snapshot, run_ids))
        }))
    };
    let ops = Ops {
        open_launch: &open_launch,
        launch_round: &launch_round,
        read_targets: &read_targets_fn,
        read_project: &read_project_fn,
    };
    run_with(ctx, caller, request, &ops).await
}

async fn run_with<T: Ticket>(
    ctx: &OpContext,
    caller: &Caller,
    request: &Request,
    ops: &Ops<'_, T>,
) -> Result<DispatchResult, ErrorBody> {
    // Pre-admission cancellation starts nothing and opens no launch ticket.
    if ctx.is_cancelled() {
        return Err(ErrorBody::new(
            ErrorCode::Conflict,
            "request cancelled before execution",
            Execution::NotExecuted,
        ));
    }
    match request {
        Request::DispatchTick(_) => tick(ctx, caller, ops).await,
        Request::DispatchRunTask(args) => run_task(ctx, caller, args.task_id.as_str(), ops).await,
        Request::DispatchRunAll(_) => run_all(ctx, caller, ops).await,
        Request::DispatchUntilTerminal(_) => until_terminal(ctx, caller, ops).await,
        _ => Err(unavailable(
            request.name(),
            "operation is not a joined launch route",
        )),
    }
}

async fn tick<T: Ticket>(
    ctx: &OpContext,
    caller: &Caller,
    ops: &Ops<'_, T>,
) -> Result<DispatchResult, ErrorBody> {
    let ticket = open_ticket(ctx, caller, LaunchKind::Owner, "dispatch.tick", ops).await?;
    let round = run_round(ctx, &ticket, Round::Tick, "dispatch.tick", ops).await?;
    if let Some(error) = round_ended_error(round.ended_by, &round.sample, false) {
        return Err(error);
    }
    let launched = round
        .launched
        .into_iter()
        .filter(|entry| !entry.observed)
        .map(|entry| entry.task)
        .collect();
    encode_result(&TickResult { launched }, &round.sample)
}

async fn run_task<T: Ticket>(
    ctx: &OpContext,
    caller: &Caller,
    task_id: &str,
    ops: &Ops<'_, T>,
) -> Result<DispatchResult, ErrorBody> {
    let ticket = open_ticket(ctx, caller, LaunchKind::Owner, "dispatch.run_task", ops).await?;
    let round = run_round(
        ctx,
        &ticket,
        Round::Tasks {
            ids: vec![task_id.to_owned()],
            explicit: true,
        },
        "dispatch.run_task",
        ops,
    )
    .await?;
    if let Some(error) = round_ended_error(round.ended_by, &round.sample, false) {
        return Err(error);
    }
    let Some(entry) = round
        .launched
        .into_iter()
        .find(|entry| entry.task == task_id)
    else {
        return Err(not_eligible(&round.sample));
    };
    let outcome = observe_runs(ctx, caller, &ticket, &[(entry.task, entry.run)], ops).await?;
    encode_result(&outcome, &ticket.sample())
}

async fn run_all<T: Ticket>(
    ctx: &OpContext,
    caller: &Caller,
    ops: &Ops<'_, T>,
) -> Result<DispatchResult, ErrorBody> {
    let ticket = open_ticket(ctx, caller, LaunchKind::Owner, "dispatch.run_all", ops).await?;
    let initial = read_project_snapshot(ctx, caller, &ticket, &[], ops).await?;
    let mut pending: Vec<String> = initial
        .tasks
        .iter()
        .filter(|task| is_dispatchable(task.status) && !task.awaits_approval())
        .map(|task| task.id.clone())
        .collect();
    if pending.is_empty() {
        return encode_result(
            &RunOutcome {
                tasks: Vec::new(),
                exit_code: 0,
            },
            &ticket.sample(),
        );
    }
    let mut settled = initial.fingerprint();
    let mut targets: Vec<(String, String)> = Vec::new();
    let mut idle_revisits: usize = 0;

    loop {
        if ctx.is_cancelled() {
            return Err(interrupted(&ticket.sample()));
        }
        let mut progressed = false;
        if !pending.is_empty() {
            let round = run_round(
                ctx,
                &ticket,
                Round::Tasks {
                    ids: pending.clone(),
                    explicit: false,
                },
                "dispatch.run_all",
                ops,
            )
            .await?;
            if let Some(error) = round_ended_error(round.ended_by, &round.sample, false) {
                return Err(error);
            }
            for entry in round.launched {
                if pending.iter().any(|id| id == &entry.task) {
                    pending.retain(|id| id != &entry.task);
                    targets.push((entry.task, entry.run));
                    progressed = true;
                }
            }
        }

        let snapshot = read_project_snapshot(ctx, caller, &ticket, &targets, ops).await?;
        let mut finished = runs_finished(&targets, &snapshot.target_runs, &ticket.sample())?;
        let leased: BTreeMap<_, _> = snapshot
            .leases
            .iter()
            .map(|lease| (&lease.task, &lease.run))
            .collect();
        let dispatchable: BTreeSet<_> = snapshot
            .tasks
            .iter()
            .filter(|task| is_dispatchable(task.status) && !task.awaits_approval())
            .map(|task| &task.id)
            .collect();
        pending.retain(|id| {
            if let Some(run) = leased.get(id) {
                // This lease belongs to an initial member, but this request
                // did not start it. Read its run in the next snapshot.
                targets.push((id.clone(), (*run).clone()));
                progressed = true;
                finished = false;
                false
            } else {
                dispatchable.contains(id)
            }
        });

        let idle = snapshot.leases.is_empty();
        let current = snapshot.fingerprint();
        if progressed {
            idle_revisits = 0;
        }
        let exhausted = if !progressed && idle {
            if current == settled {
                true
            } else {
                idle_revisits += 1;
                idle_revisits >= MAX_IDLE_REVISITS
            }
        } else {
            false
        };
        if finished && (pending.is_empty() || exhausted) {
            return encode_result(
                &run_outcome(&targets, snapshot.tasks, &snapshot.target_runs),
                &ticket.sample(),
            );
        }
        settled = current;
        if !sleep_or_cancel(ctx, POLL_INTERVAL).await {
            return Err(interrupted(&ticket.sample()));
        }
    }
}

async fn until_terminal<T: Ticket>(
    ctx: &OpContext,
    caller: &Caller,
    ops: &Ops<'_, T>,
) -> Result<DispatchResult, ErrorBody> {
    let ticket = open_ticket(
        ctx,
        caller,
        LaunchKind::Batch,
        "dispatch.until_terminal",
        ops,
    )
    .await?;
    let mut was_unsettleable = false;

    let result = loop {
        if ctx.is_cancelled() {
            break BatchResult::Interrupted;
        }
        let Some(result) = race_cancel(ctx, (ops.launch_round)(&ticket, Round::Tick)).await else {
            break BatchResult::Interrupted;
        };
        let round = match result {
            Ok(round) => round,
            Err(error) => {
                return Err(launch_error(
                    "dispatch.until_terminal",
                    error,
                    &ticket.sample(),
                ));
            }
        };
        if round.ended_by == Some("interrupted") {
            break BatchResult::Interrupted;
        }
        if let Some(error) = round_ended_error(round.ended_by, &round.sample, true) {
            return Err(error);
        }
        let Some(snapshot) = read_project_snapshot_batch(ctx, caller, &ticket, ops).await? else {
            break BatchResult::Interrupted;
        };
        if ctx.is_cancelled() {
            break BatchResult::Interrupted;
        }
        if snapshot.tasks.iter().all(|task| is_terminal(task.status)) {
            break if snapshot
                .tasks
                .iter()
                .any(|task| task.status == TaskStatus::Failed)
            {
                BatchResult::HasFailed
            } else {
                BatchResult::AllDone
            };
        }
        // Give the batch one idle revisit to recover. Unrelated row revisions
        // cannot reset this observation of the same unavailability condition.
        let unsettleable = round.launched.is_empty()
            && round.ended_by.is_none()
            && snapshot.leases.is_empty()
            && has_unsettleable_spent_retry(&snapshot.tasks, &snapshot.agents);
        if was_unsettleable && unsettleable {
            return Err(by_log(
                ErrorBody::new(
                    ErrorCode::Conflict,
                    SPENT_RETRY_UNSETTLEABLE,
                    Execution::NotExecuted,
                ),
                &ticket.sample(),
            ));
        }
        was_unsettleable = unsettleable;
        if !sleep_or_cancel(ctx, POLL_INTERVAL).await {
            break BatchResult::Interrupted;
        }
    };
    encode_result(&result, &ticket.sample())
}

async fn open_ticket<T: Ticket>(
    ctx: &OpContext,
    caller: &Caller,
    kind: LaunchKind,
    operation: &str,
    ops: &Ops<'_, T>,
) -> Result<T, ErrorBody> {
    let empty = LaunchSample::default();
    let Some(result) = race_cancel(ctx, (ops.open_launch)(caller.clone(), kind)).await else {
        return Err(interrupted(&empty));
    };
    result.map_err(|error| launch_error(operation, error, &empty))
}

async fn run_round<T: Ticket>(
    ctx: &OpContext,
    ticket: &T,
    round: Round,
    operation: &str,
    ops: &Ops<'_, T>,
) -> Result<RoundResult, ErrorBody> {
    let Some(result) = race_cancel(ctx, (ops.launch_round)(ticket, round)).await else {
        return Err(interrupted(&ticket.sample()));
    };
    result.map_err(|error| launch_error(operation, error, &ticket.sample()))
}

async fn observe_runs<T: Ticket>(
    ctx: &OpContext,
    caller: &Caller,
    ticket: &T,
    targets: &[(String, String)],
    ops: &Ops<'_, T>,
) -> Result<RunOutcome, ErrorBody> {
    loop {
        if ctx.is_cancelled() {
            return Err(interrupted(&ticket.sample()));
        }
        let target_ids: Vec<(String, String)> = targets.to_vec();
        let Some(read_result) =
            race_cancel(ctx, (ops.read_targets)(caller.clone(), target_ids)).await
        else {
            return Err(interrupted(&ticket.sample()));
        };
        let (tasks, runs) = match read_result {
            Ok(Ok(pair)) => pair,
            Ok(Err(error)) => {
                return Err(read_launch_error(
                    NativeReadError::Store(error),
                    &ticket.sample(),
                ));
            }
            Err(error) => return Err(read_launch_error(error, &ticket.sample())),
        };
        if runs_finished(targets, &runs, &ticket.sample())? {
            return Ok(run_outcome(targets, tasks, &runs));
        }
        if !sleep_or_cancel(ctx, POLL_INTERVAL).await {
            return Err(interrupted(&ticket.sample()));
        }
    }
}

struct ProjectSnapshot {
    tasks: Vec<Task>,
    agents: Vec<Agent>,
    leases: Vec<Lease>,
    target_runs: Vec<Run>,
    task_revisions: Vec<(String, u64, TaskStatus)>,
    agent_revisions: Vec<(String, u64, AgentStatus)>,
    run_revisions: Vec<(String, u64, RunStatus)>,
}

#[derive(Debug, PartialEq, Eq)]
struct ProjectFingerprint {
    task_revisions: Vec<(String, u64, TaskStatus)>,
    agent_revisions: Vec<(String, u64, AgentStatus)>,
    run_revisions: Vec<(String, u64, RunStatus)>,
    leases: Vec<(String, String, String, u64)>,
}

impl ProjectSnapshot {
    fn fingerprint(&self) -> ProjectFingerprint {
        let mut leases: Vec<_> = self
            .leases
            .iter()
            .map(|lease| {
                (
                    lease.task.clone(),
                    lease.agent.clone(),
                    lease.run.clone(),
                    lease.epoch,
                )
            })
            .collect();
        leases.sort();
        ProjectFingerprint {
            task_revisions: self.task_revisions.clone(),
            agent_revisions: self.agent_revisions.clone(),
            run_revisions: self.run_revisions.clone(),
            leases,
        }
    }
}

async fn read_project_snapshot<T: Ticket>(
    ctx: &OpContext,
    caller: &Caller,
    ticket: &T,
    targets: &[(String, String)],
    ops: &Ops<'_, T>,
) -> Result<ProjectSnapshot, ErrorBody> {
    let run_ids: Vec<String> = targets.iter().map(|(_, run)| run.clone()).collect();
    let Some(result) = race_cancel(ctx, (ops.read_project)(caller.clone(), run_ids)).await else {
        return Err(interrupted(&ticket.sample()));
    };
    match result {
        Ok(Ok(snapshot)) => Ok(snapshot),
        Ok(Err(error)) => Err(read_launch_error(
            NativeReadError::Store(error),
            &ticket.sample(),
        )),
        Err(error) => Err(read_launch_error(error, &ticket.sample())),
    }
}

async fn read_project_snapshot_batch<T: Ticket>(
    ctx: &OpContext,
    caller: &Caller,
    ticket: &T,
    ops: &Ops<'_, T>,
) -> Result<Option<ProjectSnapshot>, ErrorBody> {
    let Some(result) = race_cancel(ctx, (ops.read_project)(caller.clone(), Vec::new())).await
    else {
        return Ok(None);
    };
    match result {
        Ok(Ok(snapshot)) => Ok(Some(snapshot)),
        Ok(Err(error)) => Err(read_launch_error(
            NativeReadError::Store(error),
            &ticket.sample(),
        )),
        Err(error) => Err(read_launch_error(error, &ticket.sample())),
    }
}

async fn read_targets(
    snapshot: &dyn ReadSnapshot,
    targets: Vec<(String, String)>,
) -> Result<(Vec<Task>, Vec<Run>), StoreError> {
    let mut tasks = Vec::with_capacity(targets.len());
    let mut runs = Vec::with_capacity(targets.len());
    let mut seen_tasks = BTreeSet::new();
    for (task_id, run_id) in targets {
        if let Some(record) = snapshot.get(EntityKind::Run, &run_id).await?
            && let Entity::Run(run) = record.entity
        {
            runs.push(*run);
        }
        if seen_tasks.insert(task_id.clone())
            && let Some(record) = snapshot.get(EntityKind::Task, &task_id).await?
            && let Entity::Task(task) = record.entity
        {
            tasks.push(*task);
        }
    }
    Ok((tasks, runs))
}

async fn load_project_snapshot(
    snapshot: &dyn ReadSnapshot,
    run_ids: Vec<String>,
) -> Result<ProjectSnapshot, StoreError> {
    let mut tasks = Vec::new();
    let mut task_revisions = Vec::new();
    let mut page = PageRequest {
        limit: PAGE_LIMIT,
        ..PageRequest::default()
    };
    loop {
        let found = snapshot
            .list(
                &Filter::Tasks {
                    status: None,
                    goal: None,
                },
                &page,
            )
            .await?;
        for record in found.items {
            if let Entity::Task(task) = record.entity {
                task_revisions.push((task.id.clone(), record.revision.get(), task.status));
                tasks.push(*task);
            }
        }
        let Some(cursor) = found.next_cursor else {
            break;
        };
        page.cursor = Some(cursor);
    }

    let mut agents = Vec::new();
    let mut agent_revisions = Vec::new();
    let mut page = PageRequest {
        limit: PAGE_LIMIT,
        ..PageRequest::default()
    };
    loop {
        let found = snapshot.list(&Filter::Agents, &page).await?;
        for record in found.items {
            if let Entity::Agent(agent) = record.entity {
                agent_revisions.push((agent.id.clone(), record.revision.get(), agent.status));
                agents.push(*agent);
            }
        }
        let Some(cursor) = found.next_cursor else {
            break;
        };
        page.cursor = Some(cursor);
    }

    let leases = snapshot.read_leases().await?;
    let mut target_runs = Vec::with_capacity(run_ids.len());
    let mut run_revisions = Vec::with_capacity(run_ids.len());
    for run_id in run_ids {
        if let Some(record) = snapshot.get(EntityKind::Run, &run_id).await?
            && let Entity::Run(run) = record.entity
        {
            run_revisions.push((run.id.clone(), record.revision.get(), run.status));
            target_runs.push(*run);
        }
    }

    task_revisions.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
    agent_revisions.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
    run_revisions.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
    Ok(ProjectSnapshot {
        tasks,
        agents,
        leases,
        target_runs,
        task_revisions,
        agent_revisions,
        run_revisions,
    })
}

fn runs_finished(
    targets: &[(String, String)],
    runs: &[Run],
    sample: &LaunchSample,
) -> Result<bool, ErrorBody> {
    for (_, run_id) in targets {
        let Some(run) = runs.iter().find(|run| &run.id == run_id) else {
            return Err(by_log(
                ErrorBody::new(
                    ErrorCode::Conflict,
                    "observed run record disappeared",
                    Execution::NotExecuted,
                ),
                sample,
            ));
        };
        if matches!(run.status, RunStatus::Preparing | RunStatus::Running) {
            return Ok(false);
        }
    }
    Ok(true)
}

fn run_outcome(targets: &[(String, String)], tasks: Vec<Task>, runs: &[Run]) -> RunOutcome {
    RunOutcome {
        tasks: tasks
            .into_iter()
            .filter(|task| targets.iter().any(|(id, _)| id == &task.id))
            .collect(),
        exit_code: i32::from(targets.iter().any(|(_, run_id)| {
            runs.iter()
                .find(|run| &run.id == run_id)
                .is_some_and(|run| run.status != RunStatus::Succeeded)
        })),
    }
}

fn is_idle_local_agent(agent: &Agent) -> bool {
    agent.status == AgentStatus::Idle && agent.current_task.is_none() && agent.remote.is_none()
}

fn dependencies_done(task: &Task, tasks: &[Task]) -> bool {
    task.depends_on.iter().all(|dep| {
        tasks
            .iter()
            .find(|other| other.id == *dep)
            .is_some_and(|other| other.status == TaskStatus::Done)
    })
}

fn has_unsettleable_spent_retry(tasks: &[Task], agents: &[Agent]) -> bool {
    let any_idle_local = agents.iter().any(is_idle_local_agent);
    tasks.iter().any(|task| {
        if task.status != TaskStatus::Retrying
            || task.attempts < task.max_attempts
            || task.awaits_approval()
            || !dependencies_done(task, tasks)
        {
            return false;
        }
        match task.assignee.as_deref() {
            Some(assignee) => !agents
                .iter()
                .any(|agent| agent.id == assignee && is_idle_local_agent(agent)),
            None => !any_idle_local,
        }
    })
}

fn by_log(mut body: ErrorBody, sample: &LaunchSample) -> ErrorBody {
    let table = if body.execution == Execution::Unknown {
        Certainty::Unknown
    } else {
        Certainty::NotExecuted
    };
    body.execution = match sample.certainty(table) {
        Certainty::Done => Execution::Completed,
        Certainty::Unknown => Execution::Unknown,
        Certainty::NotExecuted => Execution::NotExecuted,
    };
    body
}

fn stopping() -> ErrorBody {
    ErrorBody::new(ErrorCode::ShuttingDown, STOPPING, Execution::NotExecuted)
}

fn ownership_lost() -> ErrorBody {
    ErrorBody::new(ErrorCode::Conflict, OWNERSHIP_LOST, Execution::NotExecuted)
}

fn interrupted(sample: &LaunchSample) -> ErrorBody {
    by_log(
        ErrorBody::new(ErrorCode::Conflict, INTERRUPTED, Execution::NotExecuted),
        sample,
    )
}

fn not_eligible(sample: &LaunchSample) -> ErrorBody {
    by_log(
        ErrorBody::new(ErrorCode::Conflict, NOT_ELIGIBLE, Execution::NotExecuted),
        sample,
    )
}

fn storage_unknown(error: &StoreError) -> ErrorBody {
    ErrorBody {
        execution: Execution::Unknown,
        ..store_error(error)
    }
}

fn read_launch_error(error: NativeReadError, sample: &LaunchSample) -> ErrorBody {
    match error {
        NativeReadError::NotPermitted => by_log(refusal(), sample),
        NativeReadError::Stopping => by_log(stopping(), sample),
        NativeReadError::Store(error) => by_log(storage_unknown(&error), sample),
    }
}

fn launch_error(operation: &str, error: LaunchError, sample: &LaunchSample) -> ErrorBody {
    match error {
        LaunchError::Runtime(error) => read_launch_error(error, sample),
        LaunchError::Batch(BatchRefusal::DispatchOn) => by_log(
            ErrorBody::new(
                ErrorCode::InvalidArguments,
                "dispatch is ON; serve --once needs dispatch OFF",
                Execution::NotExecuted,
            ),
            sample,
        ),
        LaunchError::Batch(BatchRefusal::Busy) => {
            let mut body = ErrorBody::new(
                ErrorCode::Conflict,
                "another serve --once batch is active",
                Execution::NotExecuted,
            );
            body.exit_code = 4;
            by_log(body, sample)
        }
        LaunchError::Batch(BatchRefusal::ShuttingDown) => by_log(stopping(), sample),
        LaunchError::Batch(BatchRefusal::OwnershipLost) => by_log(ownership_lost(), sample),
        LaunchError::Unreadable(error) => by_log(storage_unknown(&error), sample),
        LaunchError::NotInstalled => by_log(
            unavailable(operation, "launch routes are not installed"),
            sample,
        ),
        LaunchError::Lost => ErrorBody::new(
            ErrorCode::General,
            "the launch lost its answer",
            Execution::Unknown,
        ),
    }
}

fn round_ended_error(
    ended_by: Option<&'static str>,
    sample: &LaunchSample,
    batch_interrupt_ok: bool,
) -> Option<ErrorBody> {
    match ended_by {
        None | Some("start_ended" | "switched_off") => None,
        Some("shutting_down") => Some(by_log(stopping(), sample)),
        Some("ownership_lost") => Some(by_log(ownership_lost(), sample)),
        Some("interrupted") if batch_interrupt_ok => None,
        Some("interrupted") => Some(interrupted(sample)),
        Some("disk_floor") => Some(by_log(Shortage::BelowFloor.error(), sample)),
        Some("disk_unavailable") => Some(by_log(Shortage::Unmeasured.error(), sample)),
        Some("switch_unreadable") => Some(ErrorBody::new(
            ErrorCode::General,
            "saved dispatch setting could not be read",
            Execution::Unknown,
        )),
        Some("seat_mismatch") => Some(not_eligible(sample)),
        Some("not_admitted") => Some(by_log(
            ErrorBody::new(
                ErrorCode::Conflict,
                "launch plan was not admitted",
                Execution::NotExecuted,
            ),
            sample,
        )),
        Some(other) => Some(by_log(
            ErrorBody::new(
                ErrorCode::General,
                &format!("launch ended unexpectedly: {other}"),
                Execution::Unknown,
            ),
            sample,
        )),
    }
}

async fn called_off(ctx: &OpContext) {
    while !ctx.is_cancelled() {
        tokio::time::sleep(CANCEL_POLL).await;
    }
}

async fn sleep_or_cancel(ctx: &OpContext, duration: Duration) -> bool {
    tokio::select! {
        biased;
        () = called_off(ctx) => false,
        () = tokio::time::sleep(duration) => !ctx.is_cancelled(),
    }
}

async fn race_cancel<T>(ctx: &OpContext, work: impl Future<Output = T>) -> Option<T> {
    tokio::select! {
        biased;
        () = called_off(ctx) => None,
        result = work => Some(result),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use orch_core::store::{Lane, Principal, Storage, StorageExt};
    use orch_domain::{
        Agent, AgentConfig, AgentStats, AgentStatus, Run, RunStatus, Task, TaskStatus,
    };
    use orch_engine::container::Launched;
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::{SqliteStorage, StorageOptions};
    use orch_proto::handshake::{CallerKind, SessionMode};
    use orch_proto::ops::args::{
        DispatchRunAllArgs, DispatchRunTaskArgs, DispatchTickArgs, DispatchUntilTerminalArgs,
    };
    use tokio::sync::Notify;

    use super::*;
    use crate::ops::authorization::tests::session;

    fn owner(project: &str) -> Caller {
        Caller {
            project: project.into(),
            principal: Principal::Owner {
                identity: "owner".into(),
            },
        }
    }

    struct FakeTicket {
        sample: Arc<Mutex<LaunchSample>>,
        dropped: Arc<AtomicBool>,
    }

    impl Ticket for FakeTicket {
        fn sample(&self) -> LaunchSample {
            self.sample.lock().expect("fake ticket sample lock").clone()
        }
    }

    impl Drop for FakeTicket {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    type RoundAction = Box<
        dyn FnOnce(
                Arc<Mutex<LaunchSample>>,
                Round,
            ) -> std::pin::Pin<
                Box<dyn Future<Output = Result<RoundResult, LaunchError>> + Send>,
            > + Send,
    >;

    struct ScriptedPort {
        storage: Arc<SqliteStorage>,
        opened_kinds: Mutex<Vec<LaunchKind>>,
        open_results: Mutex<VecDeque<Result<Arc<AtomicBool>, LaunchError>>>,
        rounds: Mutex<VecDeque<RoundAction>>,
        round_calls: Mutex<Vec<String>>,
        read_error: Mutex<Option<fn() -> NativeReadError>>,
        sample: Arc<Mutex<LaunchSample>>,
    }

    impl ScriptedPort {
        fn new(storage: Arc<SqliteStorage>) -> Self {
            Self {
                storage,
                opened_kinds: Mutex::default(),
                open_results: Mutex::default(),
                rounds: Mutex::default(),
                round_calls: Mutex::default(),
                read_error: Mutex::default(),
                sample: Arc::new(Mutex::new(LaunchSample::default())),
            }
        }

        fn push_open_ok(&self) -> Arc<AtomicBool> {
            let dropped = Arc::new(AtomicBool::new(false));
            self.open_results
                .lock()
                .expect("open queue")
                .push_back(Ok(Arc::clone(&dropped)));
            dropped
        }

        fn push_open_err(&self, error: LaunchError) {
            self.open_results
                .lock()
                .expect("open queue")
                .push_back(Err(error));
        }

        fn push_round(&self, action: RoundAction) {
            self.rounds.lock().expect("round queue").push_back(action);
        }

        fn push_round_ok(&self, result: RoundResult) {
            self.push_round(Box::new(move |sample, _| {
                *sample.lock().expect("sample") = result.sample.clone();
                Box::pin(std::future::ready(Ok(result)))
            }));
        }

        fn push_round_err(&self, error: LaunchError) {
            self.push_round(Box::new(move |_, _| {
                Box::pin(std::future::ready(Err(error)))
            }));
        }

        fn set_read_error(&self, error: fn() -> NativeReadError) {
            *self.read_error.lock().expect("read error") = Some(error);
        }

        fn opened_kinds(&self) -> Vec<LaunchKind> {
            self.opened_kinds.lock().expect("opened kinds").clone()
        }

        fn round_calls(&self) -> Vec<String> {
            self.round_calls.lock().expect("round calls").clone()
        }
    }

    impl ScriptedPort {
        fn open_launch(
            &self,
            _caller: Caller,
            kind: LaunchKind,
        ) -> BoxFuture<Result<FakeTicket, LaunchError>> {
            self.opened_kinds.lock().expect("opened kinds").push(kind);
            let next = self
                .open_results
                .lock()
                .expect("open queue")
                .pop_front()
                .unwrap_or(Err(LaunchError::NotInstalled));
            let sample = Arc::clone(&self.sample);
            Box::pin(std::future::ready(
                next.map(|dropped| FakeTicket { sample, dropped }),
            ))
        }

        fn launch_round(
            &self,
            _ticket: &FakeTicket,
            round: Round,
        ) -> BoxFuture<Result<RoundResult, LaunchError>> {
            let tag = match &round {
                Round::Tick => "tick".to_owned(),
                Round::Tasks { ids, explicit } => {
                    format!("tasks:explicit={explicit}:{}", ids.join(","))
                }
            };
            self.round_calls.lock().expect("round calls").push(tag);
            let action = self.rounds.lock().expect("round queue").pop_front();
            let sample = Arc::clone(&self.sample);
            Box::pin(async move {
                match action {
                    Some(action) => action(sample, round).await,
                    None => Ok(RoundResult {
                        launched: Vec::new(),
                        ended_by: None,
                        sample: sample.lock().expect("sample").clone(),
                    }),
                }
            })
        }

        fn read_targets(
            &self,
            caller: Caller,
            targets: Vec<(String, String)>,
        ) -> BoxFuture<TargetsResult> {
            let storage = Arc::clone(&self.storage);
            let forced = *self.read_error.lock().expect("read error");
            Box::pin(async move {
                if let Some(failure) = forced {
                    return Err(failure());
                }
                let snapshot = storage.read(caller).await?;
                Ok(read_targets(snapshot.as_ref(), targets).await)
            })
        }

        fn read_project(&self, caller: Caller, run_ids: Vec<String>) -> BoxFuture<ProjectResult> {
            let storage = Arc::clone(&self.storage);
            let forced = *self.read_error.lock().expect("read error");
            Box::pin(async move {
                if let Some(failure) = forced {
                    return Err(failure());
                }
                let snapshot = storage.read(caller).await?;
                Ok(load_project_snapshot(snapshot.as_ref(), run_ids).await)
            })
        }
    }

    async fn run_scripted(
        ctx: &OpContext,
        caller: &Caller,
        request: &Request,
        port: &ScriptedPort,
    ) -> Result<Box<RawValue>, ErrorBody> {
        let open_launch = |caller, kind| port.open_launch(caller, kind);
        let launch_round = |ticket: &FakeTicket, round| port.launch_round(ticket, round);
        let read_targets_fn = |caller, targets| port.read_targets(caller, targets);
        let read_project_fn = |caller, run_ids| port.read_project(caller, run_ids);
        let ops = Ops {
            open_launch: &open_launch,
            launch_round: &launch_round,
            read_targets: &read_targets_fn,
            read_project: &read_project_fn,
        };
        run_with(ctx, caller, request, &ops)
            .await
            .map(|result| result.body)
    }

    struct Fixture {
        _root: tempfile::TempDir,
        project: String,
        storage: Arc<SqliteStorage>,
    }

    impl Fixture {
        fn new() -> Self {
            let root = tempfile::tempdir().expect("invented project directory");
            let project = root
                .path()
                .to_str()
                .expect("invented path is UTF-8")
                .to_owned();
            let holder = Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            };
            let data = Arc::new(
                DataDir::acquire(&root.path().join("data"), &holder)
                    .expect("invented data directory"),
            );
            let storage = Arc::new(
                SqliteStorage::open(data, StorageOptions::default())
                    .expect("invented sqlite storage"),
            );
            Self {
                _root: root,
                project,
                storage,
            }
        }

        fn caller(&self) -> Caller {
            owner(&self.project)
        }

        async fn seed_task(&self, task: Task) {
            self.storage
                .transaction(self.caller(), Lane::Entities, move |unit| {
                    unit.create(Entity::Task(Box::new(task)))?;
                    Ok(())
                })
                .await
                .expect("seed invented task");
        }

        async fn update_task(&self, task: Task) {
            let id = task.id.clone();
            self.storage
                .transaction(self.caller(), Lane::Entities, move |unit| {
                    let row = unit
                        .get(EntityKind::Task, &id)?
                        .expect("existing invented task");
                    unit.update(Entity::Task(Box::new(task)), row.revision)?;
                    Ok(())
                })
                .await
                .expect("update invented task");
        }

        async fn seed_agent(&self, agent: Agent) {
            self.storage
                .transaction(self.caller(), Lane::Entities, move |unit| {
                    unit.create(Entity::Agent(Box::new(agent)))?;
                    Ok(())
                })
                .await
                .expect("seed invented agent");
        }

        async fn seed_run(&self, run: Run) {
            self.storage
                .transaction(self.caller(), Lane::Entities, move |unit| {
                    unit.create(Entity::Run(Box::new(run)))?;
                    Ok(())
                })
                .await
                .expect("seed invented run");
        }

        async fn snapshot_rows(&self) -> (Vec<(String, u64)>, usize, usize) {
            let snapshot = self
                .storage
                .read(self.caller())
                .await
                .expect("read invented snapshot");
            let mut records = Vec::new();
            for filter in [
                Filter::Tasks {
                    status: None,
                    goal: None,
                },
                Filter::Agents,
                Filter::Runs {
                    task: None,
                    agent: None,
                    finished_since: None,
                },
            ] {
                let page = snapshot
                    .list(&filter, &PageRequest::default())
                    .await
                    .expect("list invented rows");
                for row in page.items {
                    records.push((row.entity.id().to_owned(), row.revision.get()));
                }
            }
            records.sort();
            let leases = snapshot.read_leases().await.expect("leases").len();
            let intents = snapshot
                .read_pending_intents(0, 16)
                .await
                .expect("intents")
                .len();
            (records, leases, intents)
        }

        async fn close(self) {
            self.storage
                .close()
                .await
                .expect("close invented sqlite storage");
        }
    }

    fn make_task() -> Task {
        Task {
            id: "tsk_test1".into(),
            title: "Synthetic task".into(),
            description: String::new(),
            status: TaskStatus::Todo,
            priority: 3,
            assignee: None,
            labels: Vec::new(),
            depends_on: Vec::new(),
            created_at: "2026-01-01T00:00:00.000Z".into(),
            updated_at: "2026-01-01T00:00:00.000Z".into(),
            attempts: 0,
            max_attempts: 3,
            workspace_mode: None,
            workspace: None,
            proof: None,
            review_criteria: None,
            review_results: None,
            scope: None,
            feedback: None,
            goal_id: None,
            attachments: None,
        }
    }

    fn make_agent() -> Agent {
        Agent {
            id: "agt_test1".into(),
            name: "synthetic".into(),
            adapter: "shell".into(),
            role: None,
            config: AgentConfig::default(),
            status: AgentStatus::Idle,
            current_task: None,
            autonomous: None,
            stats: AgentStats::default(),
            last_error: None,
            capabilities: Vec::new(),
            remote: None,
        }
    }

    fn make_run(id: &str, task_id: &str, agent_id: &str, status: RunStatus) -> Run {
        Run {
            id: id.into(),
            task_id: task_id.into(),
            agent_id: agent_id.into(),
            attempt: 1,
            status,
            started_at: "2026-01-01T00:00:00.000Z".into(),
            finished_at: None,
            workspace_path: "/invented/workspace".into(),
            prompt: "synthetic prompt".into(),
            pid: None,
            process_start: None,
            error: None,
            error_kind: None,
            tokens: None,
        }
    }

    fn sample(effect_possible: bool, runs: &[&str]) -> LaunchSample {
        LaunchSample {
            effect_possible,
            runs: runs.iter().map(|id| (*id).to_owned()).collect(),
        }
    }

    #[test]
    fn control_reply_accepts_exact_frame_and_refuses_one_more_byte() {
        let id = RequestId(std::num::NonZeroU64::MAX);
        let commit = u64::MAX;
        let overhead = serde_json::to_vec(&OkFrame3::applied(
            id,
            serde_json::value::to_raw_value("").expect("empty string serializes"),
            commit,
        ))
        .expect("measure frame overhead")
        .len();
        let exact = "x".repeat(MAX_FRAME_BYTES - overhead);
        let launched = sample(true, &["run_test"]);
        let answer = encode_result(&exact, &launched)
            .expect("body fits")
            .reply(id, commit)
            .expect("exact frame fits");
        let mut lines = answer.lines();
        let line = lines.next().expect("one terminal line");
        assert_eq!(line.len(), MAX_FRAME_BYTES + 1);
        let frame: OkFrame3 = ndjson::decode(&line[..MAX_FRAME_BYTES]).expect("terminal frame");
        assert_eq!(frame.id, id);
        assert_eq!(frame.commit_seq, commit);
        assert!(lines.next().is_none());

        let overflow = exact + "x";
        for (sample, certainty) in [
            (launched, Execution::Unknown),
            (LaunchSample::default(), Execution::NotExecuted),
        ] {
            let error = encode_result(&overflow, &sample)
                .expect("the body alone still fits")
                .reply(id, commit)
                .expect_err("oversize control must not emit parts");
            assert_eq!(error.execution, certainty);
        }
    }

    #[test]
    fn control_result_stops_serializing_before_stream_aggregate_ceiling() {
        let limit = crate::session::MAX_STREAMED_RESULT_BYTES;
        let chunk = "x".repeat(MAX_FRAME_BYTES / 4);
        for aggregate in [limit - 1, limit, limit + 1] {
            // Serialize an array whose complete JSON size would be exactly aggregate,
            // with no materialization of the tail after the writer refuses a frame.
            let item_bytes = chunk.len() + 3; // commas and string quotes
            let items = (aggregate - 4) / item_bytes;
            let remaining = (aggregate - 4) % item_bytes;
            let visits = std::cell::Cell::new(0);
            let error = encode_result(
                &RepeatedResult {
                    chunk: &chunk,
                    items,
                    remaining,
                    visits: &visits,
                },
                &sample(true, &["run_test"]),
            )
            .expect_err("writer refuses the aggregate");
            assert_eq!(error.execution, Execution::Unknown);
            assert!(
                visits.get() <= 4,
                "serialization must stop at the first overfull chunk"
            );
        }
    }

    struct RepeatedResult<'a> {
        chunk: &'a str,
        items: usize,
        remaining: usize,
        visits: &'a std::cell::Cell<usize>,
    }

    impl Serialize for RepeatedResult<'_> {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            use serde::ser::SerializeSeq;
            let mut seq = serializer.serialize_seq(Some(self.items + 1))?;
            for _ in 0..self.items {
                self.visits.set(self.visits.get() + 1);
                seq.serialize_element(self.chunk)?;
            }
            seq.serialize_element(&self.chunk[..self.remaining])?;
            seq.end()
        }
    }

    #[tokio::test]
    async fn oversized_tick_result_after_scripted_launch_reports_unknown() {
        let fixture = Fixture::new();
        let port = ScriptedPort::new(Arc::clone(&fixture.storage));
        port.push_open_ok();
        port.push_round_ok(RoundResult {
            launched: (0..32_768)
                .map(|i| Launched {
                    task: format!("tsk_{i:05}_{}", "x".repeat(32)),
                    run: format!("run_{i:04}"),
                    observed: false,
                })
                .collect(),
            ended_by: None,
            sample: sample(true, &["run_0000"]),
        });
        let ctx = session(CallerKind::Cli, SessionMode::Normal);
        let unavailable = run_scripted(
            &ctx,
            &fixture.caller(),
            &Request::DispatchTick(DispatchTickArgs {}),
            &port,
        )
        .await
        .expect_err("scripted admitted result exceeds one frame");
        assert_eq!(unavailable.code, ErrorCode::General);
        assert_eq!(unavailable.execution, Execution::Unknown);
        assert_eq!(port.round_calls(), ["tick"]);
        fixture.close().await;
    }

    #[tokio::test]
    async fn pre_admission_cancellation_refuses_all_four_without_opening_a_ticket() {
        let fixture = Fixture::new();
        let port = ScriptedPort::new(Arc::clone(&fixture.storage));
        let ctx = session(CallerKind::Cli, SessionMode::Normal);
        ctx.cancel_observation();
        let before = fixture.snapshot_rows().await;

        let requests = [
            Request::DispatchTick(DispatchTickArgs {}),
            Request::DispatchRunTask(DispatchRunTaskArgs {
                task_id: "tsk_fake1".try_into().expect("valid synthetic task id"),
            }),
            Request::DispatchRunAll(DispatchRunAllArgs {}),
            Request::DispatchUntilTerminal(DispatchUntilTerminalArgs {}),
        ];
        for request in requests {
            let error = run_scripted(&ctx, &fixture.caller(), &request, &port)
                .await
                .expect_err("cancelled before admission");
            assert_eq!(error.code, ErrorCode::Conflict, "{}", request.name());
            assert_eq!(
                error.execution,
                Execution::NotExecuted,
                "{}",
                request.name()
            );
        }
        assert!(port.opened_kinds().is_empty());
        assert!(port.round_calls().is_empty());
        assert_eq!(fixture.snapshot_rows().await, before);

        // Falsify the row comparison with a storage-only write (never dispatch).
        fixture.seed_task(make_task()).await;
        assert_ne!(fixture.snapshot_rows().await, before);
        fixture.close().await;
    }

    #[tokio::test]
    async fn tick_returns_newly_launched_tasks_before_completion_and_excludes_replays() {
        let fixture = Fixture::new();
        let task1 = Task {
            id: "tsk_tick1".into(),
            ..make_task()
        };
        let task2 = Task {
            id: "tsk_tick2".into(),
            ..make_task()
        };
        fixture.seed_task(task1).await;
        fixture.seed_task(task2).await;
        fixture
            .seed_run(make_run("run_1", "tsk_tick1", "agt_1", RunStatus::Running))
            .await;

        let port = ScriptedPort::new(Arc::clone(&fixture.storage));
        let dropped = port.push_open_ok();
        port.push_round_ok(RoundResult {
            launched: vec![
                Launched {
                    task: "tsk_tick1".into(),
                    run: "run_1".into(),
                    observed: false,
                },
                Launched {
                    task: "tsk_tick2".into(),
                    run: "run_existing".into(),
                    observed: true,
                },
            ],
            ended_by: Some("start_ended"),
            sample: sample(true, &["run_1"]),
        });

        let ctx = session(CallerKind::Cli, SessionMode::Normal);
        let raw = run_scripted(
            &ctx,
            &fixture.caller(),
            &Request::DispatchTick(DispatchTickArgs {}),
            &port,
        )
        .await
        .expect("tick succeeds on start receipt");
        let reply: TickResult = serde_json::from_str(raw.get()).expect("decode TickResult");
        assert_eq!(reply.launched, ["tsk_tick1"]);
        assert_eq!(port.opened_kinds(), [LaunchKind::Owner]);
        assert!(dropped.load(Ordering::SeqCst));
        fixture.close().await;
    }

    #[tokio::test]
    async fn tick_maps_disk_stop_loss_and_lost_receipt_with_exact_certainty() {
        let fixture = Fixture::new();
        let ctx = session(CallerKind::Cli, SessionMode::Normal);
        let before = fixture.snapshot_rows().await;

        let cases = [
            (
                Some("disk_floor"),
                sample(false, &[]),
                ErrorCode::QuotaExceeded,
                Execution::NotExecuted,
            ),
            (
                Some("disk_floor"),
                sample(true, &["run_1"]),
                ErrorCode::QuotaExceeded,
                Execution::Unknown,
            ),
            (
                Some("disk_unavailable"),
                sample(false, &[]),
                ErrorCode::General,
                Execution::NotExecuted,
            ),
            (
                Some("shutting_down"),
                sample(false, &[]),
                ErrorCode::ShuttingDown,
                Execution::NotExecuted,
            ),
            (
                Some("shutting_down"),
                sample(true, &["run_1"]),
                ErrorCode::ShuttingDown,
                Execution::Unknown,
            ),
            (
                Some("ownership_lost"),
                sample(false, &[]),
                ErrorCode::Conflict,
                Execution::NotExecuted,
            ),
            (
                Some("ownership_lost"),
                sample(true, &["run_1"]),
                ErrorCode::Conflict,
                Execution::Unknown,
            ),
            (
                Some("switch_unreadable"),
                sample(false, &[]),
                ErrorCode::General,
                Execution::Unknown,
            ),
        ];

        for (ended_by, log, expected_code, expected_execution) in cases {
            let port = ScriptedPort::new(Arc::clone(&fixture.storage));
            port.push_open_ok();
            port.push_round_ok(RoundResult {
                launched: Vec::new(),
                ended_by,
                sample: log,
            });
            let error = run_scripted(
                &ctx,
                &fixture.caller(),
                &Request::DispatchTick(DispatchTickArgs {}),
                &port,
            )
            .await
            .expect_err("refused round");
            assert_eq!(error.code, expected_code, "{ended_by:?}");
            assert_eq!(error.execution, expected_execution, "{ended_by:?}");
        }

        // Lost receipt is always Unknown, even when the sample recorded no start.
        let port = ScriptedPort::new(Arc::clone(&fixture.storage));
        port.push_open_ok();
        port.push_round_err(LaunchError::Lost);
        let error = run_scripted(
            &ctx,
            &fixture.caller(),
            &Request::DispatchTick(DispatchTickArgs {}),
            &port,
        )
        .await
        .expect_err("lost receipt");
        assert_eq!(error.code, ErrorCode::General);
        assert_eq!(error.execution, Execution::Unknown);
        assert_eq!(fixture.snapshot_rows().await, before);
        fixture.close().await;
    }

    #[tokio::test]
    async fn cancelling_an_in_flight_round_drops_the_waiter_and_preserves_sample_certainty() {
        for (effect_possible, expected_execution) in
            [(false, Execution::NotExecuted), (true, Execution::Unknown)]
        {
            let fixture = Fixture::new();
            let port = ScriptedPort::new(Arc::clone(&fixture.storage));
            port.push_open_ok();
            let entered = Arc::new(Notify::new());
            let dropped = Arc::new(AtomicBool::new(false));
            let entered_clone = Arc::clone(&entered);
            let dropped_clone = Arc::clone(&dropped);
            port.push_round(Box::new(move |sample_lock, _| {
                if effect_possible {
                    *sample_lock.lock().expect("sample") = sample(true, &["run_mid"]);
                }
                struct DropFlag(Arc<AtomicBool>);
                impl Drop for DropFlag {
                    fn drop(&mut self) {
                        self.0.store(true, Ordering::SeqCst);
                    }
                }
                Box::pin(async move {
                    let _flag = DropFlag(dropped_clone);
                    entered_clone.notify_one();
                    std::future::pending::<Result<RoundResult, LaunchError>>().await
                })
            }));
            let ctx = session(CallerKind::Cli, SessionMode::Normal);
            let cancel = ctx.clone();
            let trigger = tokio::spawn(async move {
                entered.notified().await;
                cancel.cancel_observation();
            });
            let error = run_scripted(
                &ctx,
                &fixture.caller(),
                &Request::DispatchTick(DispatchTickArgs {}),
                &port,
            )
            .await
            .expect_err("interrupted round");
            trigger.await.expect("cancel trigger");
            assert_eq!(error.code, ErrorCode::Conflict);
            assert_eq!(error.execution, expected_execution);
            assert!(
                dropped.load(Ordering::SeqCst),
                "dropping the round future stops watching while retained custody stays"
            );
            fixture.close().await;
        }
    }

    #[tokio::test]
    async fn run_task_observes_completion_and_reports_exit_code_for_success_and_failure() {
        for (run_status, task_status, expected_exit) in [
            (RunStatus::Succeeded, TaskStatus::Review, 0),
            (RunStatus::Failed, TaskStatus::Failed, 1),
        ] {
            let fixture = Fixture::new();
            let task = Task {
                id: "tsk_one".into(),
                status: TaskStatus::InProgress,
                ..make_task()
            };
            fixture.seed_task(task.clone()).await;
            fixture
                .seed_run(make_run("run_one", "tsk_one", "agt_1", RunStatus::Running))
                .await;

            let port = ScriptedPort::new(Arc::clone(&fixture.storage));
            port.push_open_ok();
            port.push_round_ok(RoundResult {
                launched: vec![Launched {
                    task: "tsk_one".into(),
                    run: "run_one".into(),
                    observed: false,
                }],
                ended_by: None,
                sample: sample(true, &["run_one"]),
            });

            let storage = Arc::clone(&fixture.storage);
            let caller = fixture.caller();
            let finisher = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(30)).await;
                storage
                    .transaction(caller, Lane::Entities, move |unit| {
                        let run_row = unit.get(EntityKind::Run, "run_one")?.expect("existing run");
                        let Entity::Run(mut run) = run_row.entity else {
                            panic!("expected run entity");
                        };
                        run.status = run_status;
                        unit.update(Entity::Run(run), run_row.revision)?;

                        let task_row = unit
                            .get(EntityKind::Task, "tsk_one")?
                            .expect("existing task");
                        let Entity::Task(mut task) = task_row.entity else {
                            panic!("expected task entity");
                        };
                        task.status = task_status;
                        unit.update(Entity::Task(task), task_row.revision)?;
                        Ok(())
                    })
                    .await
                    .expect("finish run");
            });

            let ctx = session(CallerKind::Cli, SessionMode::Normal);
            let raw = run_scripted(
                &ctx,
                &fixture.caller(),
                &Request::DispatchRunTask(DispatchRunTaskArgs {
                    task_id: "tsk_one".try_into().expect("valid task id"),
                }),
                &port,
            )
            .await
            .expect("run_task finishes");
            finisher.await.expect("finisher");

            let outcome: RunOutcome = serde_json::from_str(raw.get()).expect("decode RunOutcome");
            assert_eq!(outcome.exit_code, expected_exit);
            assert_eq!(outcome.tasks.len(), 1);
            assert_eq!(outcome.tasks[0].id, "tsk_one");
            assert_eq!(outcome.tasks[0].status, task_status);
            assert_eq!(port.round_calls(), ["tasks:explicit=true:tsk_one"]);
            fixture.close().await;
        }
    }

    #[tokio::test]
    async fn run_task_interruption_distinguishes_own_start_from_observed_replay_and_spent_retry() {
        // 1. Observed replay cancelled during observation -> NotExecuted.
        // 2. Own start cancelled during observation -> Unknown.
        for (observed, expected_execution) in
            [(true, Execution::NotExecuted), (false, Execution::Unknown)]
        {
            let fixture = Fixture::new();
            fixture
                .seed_task(Task {
                    id: "tsk_obs".into(),
                    status: TaskStatus::InProgress,
                    ..make_task()
                })
                .await;
            fixture
                .seed_run(make_run("run_obs", "tsk_obs", "agt_1", RunStatus::Running))
                .await;
            let port = ScriptedPort::new(Arc::clone(&fixture.storage));
            port.push_open_ok();
            port.push_round_ok(RoundResult {
                launched: vec![Launched {
                    task: "tsk_obs".into(),
                    run: "run_obs".into(),
                    observed,
                }],
                ended_by: None,
                sample: sample(!observed, if observed { &[] } else { &["run_obs"] }),
            });
            let ctx = session(CallerKind::Cli, SessionMode::Normal);
            let cancel = ctx.clone();
            let trigger = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                cancel.cancel_observation();
            });
            let error = run_scripted(
                &ctx,
                &fixture.caller(),
                &Request::DispatchRunTask(DispatchRunTaskArgs {
                    task_id: "tsk_obs".try_into().expect("valid task id"),
                }),
                &port,
            )
            .await
            .expect_err("interrupted observation");
            trigger.await.expect("cancel task");
            assert_eq!(error.code, ErrorCode::Conflict);
            assert_eq!(error.message.as_str(), INTERRUPTED);
            assert_eq!(error.execution, expected_execution);
            fixture.close().await;
        }

        // 3. Ineligible task with no write -> NotExecuted.
        // 4. Spent retry settled without a run (effect_possible = true) -> Unknown.
        for (effect_possible, expected_execution) in
            [(false, Execution::NotExecuted), (true, Execution::Unknown)]
        {
            let fixture = Fixture::new();
            let port = ScriptedPort::new(Arc::clone(&fixture.storage));
            port.push_open_ok();
            port.push_round_ok(RoundResult {
                launched: Vec::new(),
                ended_by: effect_possible.then_some("start_ended"),
                sample: sample(effect_possible, &[]),
            });
            let ctx = session(CallerKind::Cli, SessionMode::Normal);
            let error = run_scripted(
                &ctx,
                &fixture.caller(),
                &Request::DispatchRunTask(DispatchRunTaskArgs {
                    task_id: "tsk_spent".try_into().expect("valid task id"),
                }),
                &port,
            )
            .await
            .expect_err("no run launched");
            assert_eq!(error.code, ErrorCode::Conflict);
            assert_eq!(error.message.as_str(), NOT_ELIGIBLE);
            assert_eq!(error.execution, expected_execution);
            fixture.close().await;
        }
    }

    #[tokio::test]
    async fn run_all_freezes_membership_revisits_after_mid_pass_release_and_keeps_unrelated_rows() {
        let fixture = Fixture::new();
        fixture
            .seed_task(Task {
                id: "tsk_a".into(),
                status: TaskStatus::Todo,
                ..make_task()
            })
            .await;
        fixture
            .seed_task(Task {
                id: "tsk_b".into(),
                status: TaskStatus::Todo,
                ..make_task()
            })
            .await;
        fixture
            .seed_task(Task {
                id: "tsk_already_done".into(),
                status: TaskStatus::Done,
                ..make_task()
            })
            .await;

        let port = ScriptedPort::new(Arc::clone(&fixture.storage));
        port.push_open_ok();

        // Pass 1: launches tsk_a, tsk_b stays pending. Also inserts a brand new
        // task tsk_later that must NOT join the frozen run_all membership.
        let storage1 = Arc::clone(&fixture.storage);
        let caller1 = fixture.caller();
        port.push_round(Box::new(move |sample_lock, _| {
            Box::pin(async move {
                storage1
                    .transaction(caller1, Lane::Entities, |unit| {
                        unit.create(Entity::Run(Box::new(make_run(
                            "run_a",
                            "tsk_a",
                            "agt_1",
                            RunStatus::Running,
                        ))))?;
                        let row = unit.get(EntityKind::Task, "tsk_a")?.expect("tsk_a");
                        let Entity::Task(mut task) = row.entity else {
                            panic!("expected task");
                        };
                        task.status = TaskStatus::InProgress;
                        unit.update(Entity::Task(task), row.revision)?;
                        unit.create(Entity::Task(Box::new(Task {
                            id: "tsk_later".into(),
                            status: TaskStatus::Todo,
                            ..make_task()
                        })))?;
                        Ok(())
                    })
                    .await
                    .expect("pass 1 seed");
                let next = sample(true, &["run_a"]);
                *sample_lock.lock().expect("sample") = next.clone();
                Ok(RoundResult {
                    launched: vec![Launched {
                        task: "tsk_a".into(),
                        run: "run_a".into(),
                        observed: false,
                    }],
                    ended_by: None,
                    sample: next,
                })
            })
        }));

        // Pass 2: refuses tsk_b, but tsk_a finishes mid-pass before the
        // post-pass snapshot (F-I1b-1 race). Because snapshot != settled,
        // run_all must revisit tsk_b.
        let storage2 = Arc::clone(&fixture.storage);
        let caller2 = fixture.caller();
        port.push_round(Box::new(move |sample_lock, _| {
            Box::pin(async move {
                storage2
                    .transaction(caller2, Lane::Entities, |unit| {
                        let run_row = unit.get(EntityKind::Run, "run_a")?.expect("run_a");
                        let Entity::Run(mut run) = run_row.entity else {
                            panic!("expected run");
                        };
                        run.status = RunStatus::Succeeded;
                        unit.update(Entity::Run(run), run_row.revision)?;
                        let task_row = unit.get(EntityKind::Task, "tsk_a")?.expect("tsk_a");
                        let Entity::Task(mut task) = task_row.entity else {
                            panic!("expected task");
                        };
                        task.status = TaskStatus::Done;
                        unit.update(Entity::Task(task), task_row.revision)?;
                        Ok(())
                    })
                    .await
                    .expect("mid-pass release");
                let current = sample_lock.lock().expect("sample").clone();
                Ok(RoundResult {
                    launched: Vec::new(),
                    ended_by: None,
                    sample: current,
                })
            })
        }));

        // Pass 3 (revisit): launches tsk_b and finishes it as Failed -> exit_code 1.
        let storage3 = Arc::clone(&fixture.storage);
        let caller3 = fixture.caller();
        port.push_round(Box::new(move |sample_lock, _| {
            Box::pin(async move {
                storage3
                    .transaction(caller3, Lane::Entities, |unit| {
                        unit.create(Entity::Run(Box::new(make_run(
                            "run_b",
                            "tsk_b",
                            "agt_1",
                            RunStatus::Failed,
                        ))))?;
                        let task_row = unit.get(EntityKind::Task, "tsk_b")?.expect("tsk_b");
                        let Entity::Task(mut task) = task_row.entity else {
                            panic!("expected task");
                        };
                        task.status = TaskStatus::Failed;
                        unit.update(Entity::Task(task), task_row.revision)?;
                        Ok(())
                    })
                    .await
                    .expect("pass 3 launch");
                let next = sample(true, &["run_a", "run_b"]);
                *sample_lock.lock().expect("sample") = next.clone();
                Ok(RoundResult {
                    launched: vec![Launched {
                        task: "tsk_b".into(),
                        run: "run_b".into(),
                        observed: false,
                    }],
                    ended_by: None,
                    sample: next,
                })
            })
        }));

        let ctx = session(CallerKind::Cli, SessionMode::Normal);
        let raw = run_scripted(
            &ctx,
            &fixture.caller(),
            &Request::DispatchRunAll(DispatchRunAllArgs {}),
            &port,
        )
        .await
        .expect("run_all completes after revisit");
        let outcome: RunOutcome = serde_json::from_str(raw.get()).expect("decode RunOutcome");
        assert_eq!(outcome.exit_code, 1);
        let mut ids: Vec<String> = outcome.tasks.iter().map(|t| t.id.clone()).collect();
        ids.sort();
        assert_eq!(ids, ["tsk_a", "tsk_b"]);
        assert_eq!(
            port.round_calls(),
            [
                "tasks:explicit=false:tsk_a,tsk_b",
                "tasks:explicit=false:tsk_b",
                "tasks:explicit=false:tsk_b",
            ]
        );
        // Unrelated tasks (pre-existing done and newly created) remain untouched.
        let snapshot = fixture
            .storage
            .read(fixture.caller())
            .await
            .expect("verify unrelated rows");
        let Entity::Task(later) = snapshot
            .get(EntityKind::Task, "tsk_later")
            .await
            .expect("read tsk_later")
            .expect("tsk_later exists")
            .entity
        else {
            panic!("expected task");
        };
        assert_eq!(later.status, TaskStatus::Todo);
        let Entity::Task(done) = snapshot
            .get(EntityKind::Task, "tsk_already_done")
            .await
            .expect("read tsk_already_done")
            .expect("tsk_already_done exists")
            .entity
        else {
            panic!("expected task");
        };
        assert_eq!(done.status, TaskStatus::Done);
        drop(snapshot);
        fixture.close().await;
    }

    #[tokio::test]
    async fn run_all_follows_a_lease_acquired_by_another_caller() {
        let task = make_task();
        let running = Task {
            status: TaskStatus::InProgress,
            ..task.clone()
        };
        let lease = Lease {
            task: task.id.clone(),
            agent: "agt_other".into(),
            run: "run_other".into(),
            lineage: "synthetic".into(),
            epoch: 1,
            expires_at: 100,
        };
        let run = make_run(&lease.run, &task.id, &lease.agent, RunStatus::Running);
        let unrelated = Task {
            id: "tsk_late".into(),
            ..make_task()
        };
        let done = Task {
            status: TaskStatus::Done,
            ..task.clone()
        };
        let succeeded = Run {
            status: RunStatus::Succeeded,
            ..run.clone()
        };
        let snapshot = |tasks, leases, target_runs| ProjectSnapshot {
            tasks,
            leases,
            target_runs,
            agents: Vec::new(),
            task_revisions: Vec::new(),
            agent_revisions: Vec::new(),
            run_revisions: Vec::new(),
        };
        let snapshots = Mutex::new(VecDeque::from([
            (vec![], snapshot(vec![task.clone()], vec![], vec![])),
            (
                vec![],
                snapshot(
                    vec![running.clone(), unrelated.clone()],
                    vec![lease.clone()],
                    vec![],
                ),
            ),
            (
                vec![lease.run.clone()],
                snapshot(
                    vec![running, unrelated.clone()],
                    vec![lease.clone()],
                    vec![run],
                ),
            ),
            (
                vec![lease.run],
                snapshot(vec![done, unrelated], vec![], vec![succeeded]),
            ),
        ]));
        let calls = Mutex::new(Vec::new());
        let witness = Arc::new(Mutex::new(LaunchSample::default()));
        let ops = Ops {
            open_launch: &|_, _| {
                Box::pin(std::future::ready(Ok(FakeTicket {
                    sample: Arc::clone(&witness),
                    dropped: Arc::new(AtomicBool::new(false)),
                })))
            },
            launch_round: &|_, round| {
                let Round::Tasks {
                    ids,
                    explicit: false,
                } = round
                else {
                    panic!("only an ordinary round over frozen members is allowed");
                };
                calls.lock().expect("round calls").push(ids);
                Box::pin(std::future::ready(Ok(RoundResult {
                    launched: vec![],
                    ended_by: None,
                    sample: LaunchSample::default(),
                })))
            },
            read_targets: &|_, _| panic!("only project snapshots are expected"),
            read_project: &|_, run_ids| {
                let (expected, snapshot) = snapshots
                    .lock()
                    .expect("snapshot queue")
                    .pop_front()
                    .expect("an observation was scripted");
                assert_eq!(run_ids, expected);
                Box::pin(std::future::ready(Ok(Ok(snapshot))))
            },
        };

        let reply = run_all(
            &session(CallerKind::Cli, SessionMode::Normal),
            &owner("invented"),
            &ops,
        )
        .await
        .expect("observe the concurrently acquired lease through completion");
        let result: RunOutcome = serde_json::from_str(reply.body.get()).expect("decode result");
        assert_eq!(result.tasks.len(), 1);
        assert_eq!(result.tasks[0].id, task.id);
        assert_eq!(result.tasks[0].status, TaskStatus::Done);
        assert_eq!(result.exit_code, 0);
        assert!(!reply.effect_possible);
        assert_eq!(*calls.lock().expect("round calls"), [vec![task.id]]);
        assert!(snapshots.lock().expect("snapshot queue").is_empty());
    }

    #[tokio::test]
    async fn run_all_bounds_idle_revisits_when_remaining_work_stays_ineligible() {
        let fixture = Fixture::new();
        fixture
            .seed_task(Task {
                id: "tsk_stuck".into(),
                status: TaskStatus::Todo,
                ..make_task()
            })
            .await;
        let port = ScriptedPort::new(Arc::clone(&fixture.storage));
        port.push_open_ok();
        let ctx = session(CallerKind::Cli, SessionMode::Normal);
        let raw = run_scripted(
            &ctx,
            &fixture.caller(),
            &Request::DispatchRunAll(DispatchRunAllArgs {}),
            &port,
        )
        .await
        .expect("run_all exits once idle and unchanged");
        let outcome: RunOutcome = serde_json::from_str(raw.get()).expect("decode RunOutcome");
        assert!(outcome.tasks.is_empty());
        assert_eq!(outcome.exit_code, 0);
        // Exactly one pass sees idle + unchanged snapshot and exits.
        assert_eq!(port.round_calls().len(), 1);
        fixture.close().await;
    }

    #[tokio::test]
    async fn until_terminal_maps_batch_refusals_and_terminal_accounting() {
        let fixture = Fixture::new();
        let ctx = session(CallerKind::Cli, SessionMode::Normal);

        // Batch refusals on open_launch.
        for (refusal, code, exit_code) in [
            (BatchRefusal::DispatchOn, ErrorCode::InvalidArguments, 2),
            (BatchRefusal::Busy, ErrorCode::Conflict, 4),
            (BatchRefusal::ShuttingDown, ErrorCode::ShuttingDown, 7),
            (BatchRefusal::OwnershipLost, ErrorCode::Conflict, 1),
        ] {
            let port = ScriptedPort::new(Arc::clone(&fixture.storage));
            port.push_open_err(LaunchError::Batch(refusal));
            let error = run_scripted(
                &ctx,
                &fixture.caller(),
                &Request::DispatchUntilTerminal(DispatchUntilTerminalArgs {}),
                &port,
            )
            .await
            .expect_err("batch refused");
            assert_eq!(error.code, code, "{refusal:?}");
            assert_eq!(error.exit_code, exit_code, "{refusal:?}");
            assert_eq!(error.execution, Execution::NotExecuted, "{refusal:?}");
        }

        // Empty project -> AllDone.
        let port = ScriptedPort::new(Arc::clone(&fixture.storage));
        let dropped = port.push_open_ok();
        let raw = run_scripted(
            &ctx,
            &fixture.caller(),
            &Request::DispatchUntilTerminal(DispatchUntilTerminalArgs {}),
            &port,
        )
        .await
        .expect("empty batch finishes");
        let result: BatchResult = serde_json::from_str(raw.get()).expect("decode BatchResult");
        assert_eq!(result, BatchResult::AllDone);
        assert_eq!(port.opened_kinds(), [LaunchKind::Batch]);
        assert!(dropped.load(Ordering::SeqCst));

        // Interrupted by dispatch.set ending the batch -> BatchResult::Interrupted.
        fixture
            .seed_task(Task {
                id: "tsk_wait".into(),
                status: TaskStatus::Todo,
                ..make_task()
            })
            .await;
        let port = ScriptedPort::new(Arc::clone(&fixture.storage));
        let dropped = port.push_open_ok();
        port.push_round_ok(RoundResult {
            launched: Vec::new(),
            ended_by: Some("interrupted"),
            sample: sample(false, &[]),
        });
        let raw = run_scripted(
            &ctx,
            &fixture.caller(),
            &Request::DispatchUntilTerminal(DispatchUntilTerminalArgs {}),
            &port,
        )
        .await
        .expect("ended batch returns Interrupted");
        let result: BatchResult = serde_json::from_str(raw.get()).expect("decode BatchResult");
        assert_eq!(result, BatchResult::Interrupted);
        assert!(dropped.load(Ordering::SeqCst));

        // Failure accounting: Done + Failed -> HasFailed.
        fixture
            .update_task(Task {
                id: "tsk_wait".into(),
                status: TaskStatus::Failed,
                ..make_task()
            })
            .await;
        fixture
            .seed_task(Task {
                id: "tsk_done".into(),
                status: TaskStatus::Done,
                ..make_task()
            })
            .await;
        let port = ScriptedPort::new(Arc::clone(&fixture.storage));
        port.push_open_ok();
        let raw = run_scripted(
            &ctx,
            &fixture.caller(),
            &Request::DispatchUntilTerminal(DispatchUntilTerminalArgs {}),
            &port,
        )
        .await
        .expect("terminal with failure");
        let result: BatchResult = serde_json::from_str(raw.get()).expect("decode BatchResult");
        assert_eq!(result, BatchResult::HasFailed);
        fixture.close().await;
    }

    #[tokio::test]
    async fn until_terminal_settles_spent_retry_with_agent_and_fails_closed_without_one() {
        // Case A: eligible idle local agent exists; round settles task to Failed -> HasFailed.
        let fixture = Fixture::new();
        let agent = make_agent();
        fixture.seed_agent(agent.clone()).await;
        fixture
            .seed_task(Task {
                id: "tsk_retry_ok".into(),
                status: TaskStatus::Retrying,
                attempts: 3,
                max_attempts: 3,
                assignee: Some(agent.id.clone()),
                ..make_task()
            })
            .await;
        let port = ScriptedPort::new(Arc::clone(&fixture.storage));
        port.push_open_ok();
        let storage = Arc::clone(&fixture.storage);
        let caller = fixture.caller();
        port.push_round(Box::new(move |sample_lock, _| {
            Box::pin(async move {
                storage
                    .transaction(caller, Lane::Entities, |unit| {
                        let row = unit
                            .get(EntityKind::Task, "tsk_retry_ok")?
                            .expect("spent retry task");
                        let Entity::Task(mut task) = row.entity else {
                            panic!("expected task");
                        };
                        task.status = TaskStatus::Failed;
                        unit.update(Entity::Task(task), row.revision)?;
                        Ok(())
                    })
                    .await
                    .expect("settle spent retry");
                let next = sample(true, &[]);
                *sample_lock.lock().expect("sample") = next.clone();
                Ok(RoundResult {
                    launched: Vec::new(),
                    ended_by: Some("start_ended"),
                    sample: next,
                })
            })
        }));
        let ctx = session(CallerKind::Cli, SessionMode::Normal);
        let raw = run_scripted(
            &ctx,
            &fixture.caller(),
            &Request::DispatchUntilTerminal(DispatchUntilTerminalArgs {}),
            &port,
        )
        .await
        .expect("settled spent retry yields HasFailed");
        let result: BatchResult = serde_json::from_str(raw.get()).expect("decode BatchResult");
        assert_eq!(result, BatchResult::HasFailed);
        fixture.close().await;

        // Case B: NO eligible local agent exists -> fails closed after idle
        // revisit instead of hanging forever, with NotExecuted before any start
        // and Unknown after a prior start in the same batch.
        for (prior_start, expected_execution) in
            [(false, Execution::NotExecuted), (true, Execution::Unknown)]
        {
            let fixture = Fixture::new();
            fixture
                .seed_task(Task {
                    id: "tsk_retry_stuck".into(),
                    status: TaskStatus::Retrying,
                    attempts: 3,
                    max_attempts: 3,
                    assignee: None,
                    ..make_task()
                })
                .await;
            fixture
                .seed_task(Task {
                    id: "tsk_unrelated".into(),
                    status: TaskStatus::Done,
                    ..make_task()
                })
                .await;
            let before = fixture.snapshot_rows().await;
            let before_spent = before
                .0
                .iter()
                .find(|(id, _)| id == "tsk_retry_stuck")
                .expect("seeded spent retry");
            let port = ScriptedPort::new(Arc::clone(&fixture.storage));
            let dropped = port.push_open_ok();
            if prior_start {
                *port.sample.lock().expect("sample") = sample(true, &["run_prev"]);
            }
            for title in ["unrelated revision 1", "unrelated revision 2"] {
                let storage = Arc::clone(&fixture.storage);
                let caller = fixture.caller();
                port.push_round(Box::new(move |sample, _| {
                    Box::pin(async move {
                        storage
                            .transaction(caller, Lane::Entities, move |unit| {
                                let row = unit
                                    .get(EntityKind::Task, "tsk_unrelated")?
                                    .expect("unrelated task");
                                let Entity::Task(mut task) = row.entity else {
                                    panic!("expected task");
                                };
                                task.title = title.into();
                                unit.update(Entity::Task(task), row.revision)?;
                                Ok(())
                            })
                            .await
                            .expect("update unrelated task");
                        Ok(RoundResult {
                            launched: Vec::new(),
                            ended_by: None,
                            sample: sample.lock().expect("sample").clone(),
                        })
                    })
                }));
            }
            port.push_round(Box::new(|_, _| {
                panic!("unrelated revisions extended the idle retry")
            }));
            let ctx = session(CallerKind::Cli, SessionMode::Normal);
            let error = run_scripted(
                &ctx,
                &fixture.caller(),
                &Request::DispatchUntilTerminal(DispatchUntilTerminalArgs {}),
                &port,
            )
            .await
            .expect_err("unsettleable spent retry must fail closed, not hang");
            assert_eq!(error.code, ErrorCode::Conflict);
            assert_eq!(error.message.as_str(), SPENT_RETRY_UNSETTLEABLE);
            assert_eq!(error.execution, expected_execution);
            assert!(dropped.load(Ordering::SeqCst));
            assert_eq!(port.round_calls().len(), 2);
            let after = fixture.snapshot_rows().await;
            let after_spent = after
                .0
                .iter()
                .find(|(id, _)| id == "tsk_retry_stuck")
                .expect("spent retry still present");
            assert_eq!(after_spent, before_spent);
            assert_ne!(after.0, before.0);
            assert_eq!((after.1, after.2), (before.1, before.2));
            fixture.close().await;
        }
    }

    #[tokio::test]
    async fn until_terminal_preserves_unknown_on_lost_receipt_and_releases_batch() {
        let fixture = Fixture::new();
        let port = ScriptedPort::new(Arc::clone(&fixture.storage));
        let dropped = port.push_open_ok();
        port.push_round_err(LaunchError::Lost);
        let ctx = session(CallerKind::Cli, SessionMode::Normal);
        let error = run_scripted(
            &ctx,
            &fixture.caller(),
            &Request::DispatchUntilTerminal(DispatchUntilTerminalArgs {}),
            &port,
        )
        .await
        .expect_err("lost receipt must stay Unknown, never Interrupted");
        assert_eq!(error.code, ErrorCode::General);
        assert_eq!(error.execution, Execution::Unknown);
        assert!(dropped.load(Ordering::SeqCst));
        fixture.close().await;
    }

    #[tokio::test]
    async fn until_terminal_cancellation_mid_batch_returns_interrupted_and_releases_batch() {
        let fixture = Fixture::new();
        fixture
            .seed_task(Task {
                id: "tsk_active".into(),
                status: TaskStatus::Todo,
                ..make_task()
            })
            .await;
        let port = ScriptedPort::new(Arc::clone(&fixture.storage));
        let dropped = port.push_open_ok();
        let entered = Arc::new(Notify::new());
        let entered_clone = Arc::clone(&entered);
        port.push_round(Box::new(move |_, _| {
            Box::pin(async move {
                entered_clone.notify_one();
                std::future::pending::<Result<RoundResult, LaunchError>>().await
            })
        }));
        let ctx = session(CallerKind::Cli, SessionMode::Normal);
        let cancel = ctx.clone();
        let trigger = tokio::spawn(async move {
            entered.notified().await;
            cancel.cancel_observation();
        });
        let raw = run_scripted(
            &ctx,
            &fixture.caller(),
            &Request::DispatchUntilTerminal(DispatchUntilTerminalArgs {}),
            &port,
        )
        .await
        .expect("mid-batch cancellation yields Interrupted");
        trigger.await.expect("cancel task");
        let result: BatchResult = serde_json::from_str(raw.get()).expect("decode BatchResult");
        assert_eq!(result, BatchResult::Interrupted);
        assert!(dropped.load(Ordering::SeqCst));
        fixture.close().await;
    }

    #[tokio::test]
    async fn observation_storage_failure_and_missing_run_preserve_certainty_rules() {
        let fixture = Fixture::new();
        let port = ScriptedPort::new(Arc::clone(&fixture.storage));
        port.push_open_ok();
        port.push_round_ok(RoundResult {
            launched: vec![Launched {
                task: "tsk_missing".into(),
                run: "run_gone".into(),
                observed: true,
            }],
            ended_by: None,
            sample: sample(false, &[]),
        });
        let ctx = session(CallerKind::Cli, SessionMode::Normal);
        let error = run_scripted(
            &ctx,
            &fixture.caller(),
            &Request::DispatchRunTask(DispatchRunTaskArgs {
                task_id: "tsk_missing".try_into().expect("valid task id"),
            }),
            &port,
        )
        .await
        .expect_err("missing run record");
        assert_eq!(error.code, ErrorCode::Conflict);
        assert_eq!(error.execution, Execution::NotExecuted);

        // Storage failure during observation is always Unknown, even for an observed replay.
        let port = ScriptedPort::new(Arc::clone(&fixture.storage));
        port.push_open_ok();
        port.push_round_ok(RoundResult {
            launched: vec![Launched {
                task: "tsk_read_err".into(),
                run: "run_read_err".into(),
                observed: true,
            }],
            ended_by: None,
            sample: sample(false, &[]),
        });
        port.set_read_error(|| {
            NativeReadError::Store(StoreError::Backend(orch_core::Error::other(
                "synthetic read failure",
            )))
        });
        let error = run_scripted(
            &ctx,
            &fixture.caller(),
            &Request::DispatchRunTask(DispatchRunTaskArgs {
                task_id: "tsk_read_err".try_into().expect("valid task id"),
            }),
            &port,
        )
        .await
        .expect_err("storage error during observation");
        assert_eq!(error.execution, Execution::Unknown);
        fixture.close().await;
    }

    #[test]
    fn spent_retry_predicate_respects_assignee_locality_and_dependencies() {
        let local_idle = make_agent();
        let mut disabled = make_agent();
        disabled.id = "agt_disabled".into();
        disabled.status = AgentStatus::Disabled;
        let mut remote = make_agent();
        remote.id = "agt_remote".into();
        remote.remote = Some(orch_domain::RemoteRef {
            alias: "peer_fake".into(),
            online: true,
        });

        let spent_unassigned = Task {
            id: "tsk_1".into(),
            status: TaskStatus::Retrying,
            attempts: 3,
            max_attempts: 3,
            assignee: None,
            ..make_task()
        };
        assert!(has_unsettleable_spent_retry(
            std::slice::from_ref(&spent_unassigned),
            &[disabled.clone(), remote.clone()]
        ));
        assert!(!has_unsettleable_spent_retry(
            std::slice::from_ref(&spent_unassigned),
            std::slice::from_ref(&local_idle)
        ));

        let spent_remote_assignee = Task {
            assignee: Some(remote.id.clone()),
            ..spent_unassigned.clone()
        };
        assert!(has_unsettleable_spent_retry(
            &[spent_remote_assignee],
            &[local_idle.clone(), remote]
        ));

        let dep = Task {
            id: "tsk_dep".into(),
            status: TaskStatus::Todo,
            ..make_task()
        };
        let spent_blocked_on_dep = Task {
            depends_on: vec![dep.id.clone()],
            ..spent_unassigned
        };
        assert!(!has_unsettleable_spent_retry(
            &[dep, spent_blocked_on_dep],
            &[]
        ));
    }
}
