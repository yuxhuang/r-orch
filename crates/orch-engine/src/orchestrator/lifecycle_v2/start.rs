//! R35 and R146 transactions. This private consumer does not enable dispatch.
//!
//! The caller authenticates the dispatcher, checks dependencies/goals/scope and
//! obtains disk/process admission before calling. The run cap is checked again
//! in the claim transaction. Workspace and executable preparation remain owned
//! by their ports; a held child is the only accepted second-transaction input.
use std::{sync::Arc, time::Duration};

use orch_core::{
    process::{HeldChild, HeldProcessManager, SpawnReservation, SpawnedChild},
    store::{
        Caller, Entity, EntityKind, Lane, Principal, Record, Storage, StorageExt, StoreError,
        UnitOfWork,
        events::SequencedEvent,
        intents::{Intent, IntentPayload},
        leases::Lease,
        request_keys::{KeyCheck, RequestScope},
    },
};
use orch_domain::{RunStatus, TaskStatus};
use tokio_util::sync::CancellationToken;

use super::super::claim_v2::{self, ClaimRequest, ClaimResult, Mode, Refusal};

#[derive(Debug, thiserror::Error)]
pub(super) enum StartError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("launch admission refused")]
    Admission,
    #[error("launch cancelled")]
    Cancelled,
    #[error(transparent)]
    Process(#[from] orch_core::Error),
    #[error(transparent)]
    Diagnostics(#[from] orch_core::store::retries::stream::RetryStreamError),
}
type Result<T> = std::result::Result<T, StartError>;

/// Trusted dispatcher inputs. The hash is of its canonical request body, as
/// required by the request-key port; it is never taken from a task principal.
pub(super) struct StartRequest {
    pub(super) selection: ClaimRequest,
    pub(super) explicit: bool,
    pub(super) run_cap: Option<usize>,
    pub(super) key: String,
    pub(super) request_sha256: String,
}

pub(super) struct PreparedStart {
    pub(super) task: Record,
    pub(super) run: Record,
    pub(super) lease: Lease,
    pub(super) intent: Intent,
    pub(super) admission: Option<Box<dyn SpawnReservation>>,
}

pub(super) enum PrepareOutcome {
    Prepared(Box<PreparedStart>),
    Refused(Refusal),
    AtCapacity,
    /// The caller must send this to R39 final-failure recording, never launch.
    Exhausted(Record),
    /// A replay is a receipt, never fresh authority to prepare another child.
    Replay(Option<String>),
}

enum Reserved {
    Prepared(Box<(Record, Record, Lease, Intent)>),
    Refused(Refusal),
    AtCapacity,
    Exhausted(Record),
    Replay(Option<String>),
}

/// The separately owned workspace/process producer supplies this after the
/// preparing transaction. Dropping its future must retain port cleanup owners.
pub(super) struct PreparedLaunch {
    pub(super) prepared: PreparedStart,
    pub(super) child: HeldChild,
    pub(super) publication: HeldPublication,
}

pub(super) struct StartContext<'a> {
    pub(super) storage: &'a dyn Storage,
    pub(super) caller: Caller,
    pub(super) scratch: Arc<crate::container::RetryDiagnosticScratch>,
    pub(super) diagnostic_limit: usize,
    pub(super) cancellation: CancellationToken,
}

pub(super) enum LifecycleOutcome {
    NotStarted(PrepareOutcome),
    Released(Box<ReleasedStart>),
}

/// Actual inactive start call order. Diagnostics are consumed and their
/// snapshot is dropped before the claim. This does not replay finishes; the
/// caller must finish R129 replay successfully before invoking this entry.
pub(super) async fn start_lifecycle<C, F, Fut>(
    context: StartContext<'_>,
    request: StartRequest,
    admission: Box<dyn SpawnReservation>,
    consume: C,
    prepare: F,
    process: Arc<dyn HeldProcessManager>,
) -> Result<LifecycleOutcome>
where
    C: FnMut(&mut dyn std::io::Read) -> orch_core::store::retries::stream::Result<()>
        + Send
        + 'static,
    F: FnOnce(PreparedStart) -> Fut,
    Fut: std::future::Future<Output = Result<PreparedLaunch>>,
{
    dispatcher(&context.caller)?;
    let snapshot = context.storage.read(context.caller.clone()).await?;
    super::consume_retry_diagnostics(
        context.scratch,
        snapshot.as_ref(),
        context.diagnostic_limit,
        context.cancellation.clone(),
        consume,
    )
    .await?;
    drop(snapshot);
    let outcome = prepare_start(
        context.storage,
        context.caller.clone(),
        request,
        admission,
        context.cancellation.clone(),
    )
    .await?;
    let prepared = match outcome {
        PrepareOutcome::Prepared(prepared) => *prepared,
        outcome => return Ok(LifecycleOutcome::NotStarted(outcome)),
    };
    let launch = tokio::select! {
        biased;
        _ = context.cancellation.cancelled() => return Err(StartError::Cancelled),
        result = prepare(prepared) => result?,
    };
    let started = commit_held_start(
        context.storage,
        context.caller,
        launch.prepared,
        launch.child,
        process,
        launch.publication,
        context.cancellation,
    )
    .await?;
    Ok(LifecycleOutcome::Released(Box::new(started)))
}

fn dispatcher(caller: &Caller) -> orch_core::store::Result<()> {
    match caller.principal {
        Principal::Owner { .. } => Ok(()),
        // A task's authenticated lease is never dispatcher reservation authority.
        Principal::Task { .. } => Err(StoreError::StaleEpoch),
        Principal::Worker { .. } => Err(StoreError::Unrepresentable),
    }
}

pub(super) async fn prepare_start(
    storage: &dyn Storage,
    caller: Caller,
    request: StartRequest,
    mut admission: Box<dyn SpawnReservation>,
    cancellation: CancellationToken,
) -> Result<PrepareOutcome> {
    dispatcher(&caller)?;
    if cancellation.is_cancelled() {
        return Err(StartError::Cancelled);
    }
    if !admission.try_admit() {
        return Err(StartError::Admission);
    }
    let reserved = storage
        .transaction(caller, Lane::Claims, move |unit| {
            let scope = RequestScope::of(unit.caller(), &request.key)?;
            let now = request.selection.now_ms;
            let check =
                unit.check_request_key(&scope, "run.start", &request.request_sha256, now)?;
            match check {
                KeyCheck::Replay(result) => return Ok(Reserved::Replay(Some(result))),
                KeyCheck::ReplayWithoutResult => return Ok(Reserved::Replay(None)),
                // Use the port's typed refusal; the engine maps only this case.
                KeyCheck::Mismatch => {
                    return Err(StoreError::InvalidRequestKey("start body mismatch".into()));
                }
                KeyCheck::New => {}
            }
            let selected = &request.selection;
            let row = claim_v2::selected(
                unit,
                EntityKind::Task,
                &selected.task_id,
                selected.task_revision,
            )?;
            let Entity::Task(task) = &row.entity else {
                return Ok(Reserved::Refused(Refusal::TaskUnavailable));
            };
            let mode = if request.explicit {
                Mode::Explicit
            } else {
                Mode::Automatic
            };
            if !mode.accepts(task.status) || task.awaits_approval() {
                return Ok(Reserved::Refused(Refusal::TaskUnavailable));
            }
            let reset = request.explicit
                && matches!(task.status, TaskStatus::Failed | TaskStatus::Cancelled);
            if !reset && task.attempts >= task.max_attempts {
                return Ok(Reserved::Exhausted(row));
            }
            if let Some(cap) = request.run_cap
                && unit.list_leases()?.len() >= cap
            {
                return Ok(Reserved::AtCapacity);
            }
            let (task, run, lease) = match claim_v2::reserve(unit, request.selection, mode)? {
                ClaimResult::Reserved { task, run, lease } => (task, run, lease),
                ClaimResult::Refused(reason) => return Ok(Reserved::Refused(reason)),
            };
            let intent = unit.add_intent(
                &IntentPayload::ProcessStart {
                    run: lease.run.clone(),
                },
                now,
            )?;
            unit.store_request_key(
                &scope,
                "run.start",
                &request.request_sha256,
                &lease.run,
                now,
            )?;
            Ok(Reserved::Prepared(Box::new((*task, *run, lease, intent))))
        })
        .await?;
    Ok(match reserved {
        Reserved::Prepared(value) => {
            let (task, run, lease, intent) = *value;
            PrepareOutcome::Prepared(Box::new(PreparedStart {
                task,
                run,
                lease,
                intent,
                admission: Some(admission),
            }))
        }
        Reserved::Refused(reason) => PrepareOutcome::Refused(reason),
        Reserved::AtCapacity => PrepareOutcome::AtCapacity,
        Reserved::Exhausted(row) => PrepareOutcome::Exhausted(row),
        Reserved::Replay(result) => PrepareOutcome::Replay(result),
    })
}

/// Identity, not expiry, fences the held write. A renewal may change expiry.
fn same_lease(actual: &Lease, expected: &Lease) -> bool {
    actual.task == expected.task
        && actual.agent == expected.agent
        && actual.run == expected.run
        && actual.lineage == expected.lineage
        && actual.epoch == expected.epoch
}

fn fence(unit: &dyn UnitOfWork, lease: &Lease) -> orch_core::store::Result<()> {
    let leases = unit.list_leases()?;
    // Do not emit even an empty event batch until duplicate run leases have
    // been rejected. A corrupt row cannot choose which fence to honor (#449).
    if leases.iter().filter(|l| l.run == lease.run).count() != 1
        || !leases.iter().any(|l| same_lease(l, lease))
    {
        return Err(StoreError::StaleEpoch);
    }
    Ok(())
}

pub(super) struct ReleasedStart {
    pub(super) run: Record,
    pub(super) lease: Lease,
    pub(super) child: SpawnedChild,
}

pub(super) struct HeldPublication {
    pub(super) prompt: String,
    pub(super) workspace_display: String,
    pub(super) events: Vec<SequencedEvent>,
}

/// Commits a complete native Run update. Native storage publishes/syncs prompt
/// chunks on its blocking writer before the transaction can name those bytes.
/// There is no independent prompt linkage writer and no PID-only path.
pub(super) async fn commit_held_start(
    storage: &dyn Storage,
    caller: Caller,
    prepared: PreparedStart,
    child: HeldChild,
    process: Arc<dyn HeldProcessManager>,
    publication: HeldPublication,
    cancellation: CancellationToken,
) -> Result<ReleasedStart> {
    if let Err(error) = dispatcher(&caller) {
        child.abort().await?;
        return Err(error.into());
    }
    if prepared.admission.is_some() {
        child.abort().await?;
        return Err(StartError::Admission);
    }
    let identity = child.identity().clone();
    let mut expected = prepared.run.clone();
    let Entity::Run(run) = &mut expected.entity else {
        child.abort().await?;
        return Err(StoreError::Unrepresentable.into());
    };
    if run.status != RunStatus::Preparing
        || run.pid.is_some()
        || run.process_start.is_some()
        || run.id != prepared.lease.run
        || run.task_id != prepared.lease.task
        || run.agent_id != prepared.lease.agent
    {
        child.abort().await?;
        return Err(StoreError::StaleEpoch.into());
    }
    run.status = RunStatus::Running;
    run.pid = Some(identity.pid);
    run.process_start = Some(identity.start.as_str().to_owned());
    run.prompt = publication.prompt;
    run.workspace_path = publication.workspace_display;
    expected.revision = match expected.revision.next() {
        Ok(revision) => revision,
        Err(error) => {
            child.abort().await?;
            return Err(error.into());
        }
    };
    let written = expected.clone();
    let lease = prepared.lease.clone();
    let old_revision = prepared.run.revision;
    let intent = prepared.intent.clone();
    let intent_id = intent.id;
    let task = prepared.task.clone();
    let write = storage.transaction(caller.clone(), Lane::Claims, move |unit| {
        fence(unit, &lease)?;
        claim_v2::selected(unit, EntityKind::Task, &lease.task, task.revision)?;
        let stored_intent = unit.get_intent(intent.id)?.ok_or(StoreError::StaleEpoch)?;
        if stored_intent != intent
            || intent.done_at.is_some()
            || intent.payload
                != (IntentPayload::ProcessStart {
                    run: lease.run.clone(),
                })
        {
            return Err(StoreError::StaleEpoch);
        }
        let record = unit.update(written.entity, old_revision)?;
        unit.append_events(&lease.run, &lease.lineage, lease.epoch, &publication.events)?;
        unit.finish_intent(intent.id, intent.created_at)?;
        Ok(record)
    });
    let receipt = tokio::select! {
        biased;
        _ = cancellation.cancelled() => {
            child.abort().await?;
            return Err(StartError::Cancelled);
        }
        result = write => result,
    };
    let confirmed = match receipt {
        Ok(ref record) => *record == expected,
        Err(ref error) if matches!(error, StoreError::Backend(_)) => {
            // A new snapshot, never the pre-write one. No retry of the callback.
            let reconcile = async {
                match storage.read(caller).await {
                    Ok(view) => {
                        let run = view.get(EntityKind::Run, &prepared.lease.run).await;
                        let lease = view.read_lease(&prepared.lease.task).await;
                        let intent = view.read_intent(intent_id).await;
                        let task = view.get(EntityKind::Task, &prepared.lease.task).await;
                        matches!(run, Ok(Some(ref row)) if *row == expected)
                            && matches!(lease, Ok(Some(ref l)) if same_lease(l, &prepared.lease))
                            && matches!(intent, Ok(Some(ref i)) if i.id == prepared.intent.id && i.payload == prepared.intent.payload && i.created_at == prepared.intent.created_at && i.done_at == Some(i.created_at))
                            && matches!(task, Ok(Some(ref row)) if row.revision == prepared.task.revision && matches!(&row.entity, Entity::Task(t) if t.status == TaskStatus::InProgress && t.assignee.as_deref() == Some(prepared.lease.agent.as_str())))
                    }
                    Err(_) => false,
                }
            };
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => false,
                matched = reconcile => matched,
            }
        }
        Err(_) => false,
    };
    if !confirmed || cancellation.is_cancelled() {
        child.abort().await?;
        return match receipt {
            Err(error) => Err(error.into()),
            Ok(_) if cancellation.is_cancelled() => Err(StartError::Cancelled),
            Ok(_) => Err(StoreError::StaleEpoch.into()),
        };
    }
    let child = match child.release() {
        Ok(child) => child,
        Err(error) => {
            // Never retry release or launch a replacement. R36/R41 must close
            // the committed row; the process owner retains reap responsibility.
            process
                .stop_identified(&identity, Duration::from_secs(3))
                .await?;
            return Err(error.into());
        }
    };
    Ok(ReleasedStart {
        run: expected,
        lease: prepared.lease,
        child,
    })
}

#[cfg(test)]
mod tests;
