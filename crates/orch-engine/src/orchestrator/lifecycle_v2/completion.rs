//! Checked workspace completion for the same supervised run. A stored path or
//! a branch spelling never recreates a missing directory capability.
use super::{
    coordinator::{Dependencies, Error},
    read_open::{self, Window},
};
use crate::peer_facade::inbound::controller_of;
use orch_core::{
    store::{
        Caller, CommitEvidence, Entity, EntityKind, Lane, ReadSnapshot, Record, Revision,
        StoreError, WriteWork, leases::Lease,
    },
    workspace::{LocalWorkspace, MergeResult},
};
use orch_domain::TaskStatus;
use std::sync::{Arc, Mutex};
use tokio_util::sync::CancellationToken;
type Result<T> = std::result::Result<T, Error>;
/// The synced write that records a warning before Git changes the target. The
/// frozen port's daemon write does not sync, so composition supplies this.
#[async_trait::async_trait]
pub(crate) trait MergeMarkers: Send + Sync {
    /// `Ok` only when the unit's own COMMIT is proven synced.
    async fn write_synced(
        &self,
        caller: Caller,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()>;
}
/// What the completion holds for a worktree merge. Without both there is no
/// marker and no Git call, and the task goes to Review.
#[derive(Clone, Copy)]
pub(super) struct MergeCustody<'a> {
    pub control: &'a super::coordinator::Control,
    pub markers: Option<&'a dyn MergeMarkers>,
    /// The completion gate is held, so no cancel can end this run meanwhile.
    pub gated: bool,
}
pub(super) const MERGE_CONFLICT: &str = "MERGE CONFLICT: ";
pub(super) const MERGE_ERROR: &str = "MERGE ERROR: ";

pub(super) struct Effects {
    pub branch: Option<String>,
    pub approved: bool,
    pub remove: bool,
}
pub(super) enum WorkspaceOutcome {
    Completed(Effects),
    AbortedConflict(String),
    MergeError(orch_core::Error),
}
struct ProofEvidence {
    caller: Caller,
    staged: Mutex<Option<(Record, Record)>>,
}
#[async_trait::async_trait]
impl CommitEvidence for ProofEvidence {
    async fn committed(&self, view: &dyn ReadSnapshot) -> orch_core::store::Result<bool> {
        if view.caller() != &self.caller {
            return Err(StoreError::StaleEpoch);
        }
        let Some((before, expected)) = self
            .staged
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        else {
            return Ok(false);
        };
        let actual = view.get(EntityKind::Task, expected.entity.id()).await?;
        if actual.as_ref() == Some(&expected) {
            Ok(true)
        } else if actual.as_ref() == Some(&before) {
            Ok(false)
        } else {
            Err(StoreError::StaleEpoch)
        }
    }
}
/// One snapshot of the completion phase. No stop applies: its completion was
/// confirmed before any later stop, so only cancellation ends a wait.
async fn snapshot(
    deps: &Dependencies,
    site: &'static str,
    window: &mut Window,
    cancellation: &CancellationToken,
) -> Result<Box<dyn ReadSnapshot>> {
    let opened = read_open::open(
        deps.storage.as_ref(),
        &deps.caller,
        site,
        window,
        cancellation,
        None,
    )
    .await
    .map_err(StoreError::from)?;
    Ok(opened.view)
}
pub(super) async fn authorized(
    deps: &Dependencies,
    run: &Record,
    lease: &Lease,
    site: &'static str,
    cancellation: &CancellationToken,
) -> Result<Record> {
    let view = snapshot(deps, site, &mut Window::default(), cancellation).await?;
    if view.get(EntityKind::Run, &lease.run).await?.as_ref() != Some(run)
        || view
            .read_lease(&lease.task)
            .await?
            .as_ref()
            .is_none_or(|current| !super::start::same_lease(current, lease))
    {
        return Err(StoreError::StaleEpoch.into());
    }
    let row = view
        .get(EntityKind::Task, &lease.task)
        .await?
        .ok_or(StoreError::StaleEpoch)?;
    if !matches!(&row.entity,Entity::Task(task) if task.status==TaskStatus::InProgress && task.assignee.as_deref()==Some(lease.agent.as_str()))
    {
        return Err(StoreError::StaleEpoch.into());
    }
    if !matches!(view.get(EntityKind::Agent,&lease.agent).await?,Some(Record{entity:Entity::Agent(agent),..}) if agent.current_task.as_deref()==Some(lease.task.as_str()))
    {
        return Err(StoreError::StaleEpoch.into());
    }
    Ok(row)
}
pub(super) async fn workspace(
    deps: &Dependencies,
    run: &Record,
    lease: &Lease,
    capability: &LocalWorkspace,
    approve: bool,
    criteria: &super::criteria::Report,
    custody: MergeCustody<'_>,
) -> Result<WorkspaceOutcome> {
    let control = custody.control;
    let cancellation = control.cancellation();
    let before = authorized(deps, run, lease, "workspace", cancellation).await?;
    if control.cancelled() {
        return Ok(WorkspaceOutcome::Completed(Effects {
            branch: None,
            approved: false,
            remove: false,
        }));
    }
    if !matches!(&before.entity,Entity::Task(task) if super::criteria::matches(task,criteria)) {
        super::criteria::invalidate(deps, run, lease, before).await?;
        return Ok(WorkspaceOutcome::Completed(Effects {
            branch: None,
            approved: false,
            remove: false,
        }));
    }
    let Entity::Task(task) = &before.entity else {
        unreachable!()
    };
    let criteria_passed = criteria.passed;
    // A delegated task must keep a failed criterion for the controller to review.
    let can_force_approve =
        |task: &orch_domain::Task| !criteria.configured || controller_of(task).is_none();
    let approve = criteria_passed
        || (approve && can_force_approve(task) && preapproval(deps, cancellation).await?);
    let branch = match capability {
        LocalWorkspace::SharedRoot { .. } => None,
        LocalWorkspace::TaskDirectory {
            branch, directory, ..
        } => {
            directory.recheck()?;
            if task.proof.as_ref().and_then(|p| p.branch.as_ref()) != branch.as_ref() {
                return Err(StoreError::StaleEpoch.into());
            }
            branch.clone()
        }
    };
    let Some(branch) = branch else {
        return Ok(WorkspaceOutcome::Completed(Effects {
            branch: None,
            approved: approve,
            remove: false,
        }));
    };
    let files = deps
        .workspace
        .changed_files_for_task(&lease.task, &branch)
        .await?;
    let observed_branch = branch.clone();
    update_task(deps, run, lease, None, move |current| {
        let Entity::Task(mut task) = current.entity else {
            return Err(StoreError::StaleEpoch);
        };
        if task.proof.as_ref().and_then(|proof| proof.branch.as_ref()) != Some(&observed_branch) {
            return Err(StoreError::StaleEpoch);
        }
        task.proof
            .get_or_insert_with(Default::default)
            .files_changed = files;
        Ok(Entity::Task(task))
    })
    .await?;
    let approve = criteria_passed || (approve && preapproval(deps, cancellation).await?);
    if approve {
        let current = authorized(deps, run, lease, "merge", cancellation).await?;
        let Entity::Task(task) = &current.entity else {
            unreachable!()
        };
        if !super::criteria::matches(task, criteria) {
            super::criteria::invalidate(deps, run, lease, current).await?;
            return Ok(WorkspaceOutcome::Completed(Effects {
                branch: Some(branch),
                approved: false,
                remove: false,
            }));
        }
        // This is the final admission boundary for the irreversible merge.
        // Once admitted, retain its future through settlement even if cancelled.
        if (!criteria_passed && !can_force_approve(task))
            || !custody.gated
            || !control.admit_completion()
        {
            return Ok(WorkspaceOutcome::Completed(Effects {
                branch: Some(branch),
                approved: false,
                remove: false,
            }));
        }
        let Some(markers) = custody.markers else {
            return Err(orch_core::Error::other(
                "workspace merge refused: its warning cannot be stored durably",
            )
            .into());
        };
        #[cfg(feature = "joined-cut-barrier")]
        control.hold_before_merge_warning().await;
        mark_merge(deps, markers, run, lease, &branch).await?;
        #[cfg(feature = "joined-cut-barrier")]
        control.hold_before_merge_git().await;
        match deps
            .workspace
            .merge_back_for_task(&lease.task, &branch)
            .await
        {
            Ok(MergeResult::Success) => {}
            Ok(MergeResult::Conflict { conflict_info }) => {
                return Ok(WorkspaceOutcome::AbortedConflict(conflict_info));
            }
            Err(error) => return Ok(WorkspaceOutcome::MergeError(error)),
        }
    }
    Ok(WorkspaceOutcome::Completed(Effects {
        branch: Some(branch),
        approved: approve,
        remove: approve,
    }))
}
/// The sentence a run carries from before its worktree merge.
pub(super) fn merge_warning(branch: &str) -> String {
    format!(
        "{}branch {branch} may already be merged into the branch checked out in the project root; check before running this task again",
        orch_domain::Run::MERGE_STARTED_PREFIX
    )
}

/// Write the warning on the still-running run, under the checks of
/// [`update_task`]. It states the daemon's intent and never proves that Git ran.
pub(super) async fn mark_merge(
    deps: &Dependencies,
    markers: &dyn MergeMarkers,
    run: &Record,
    lease: &Lease,
    branch: &str,
) -> Result<()> {
    let Entity::Run(observed) = &run.entity else {
        return Err(StoreError::StaleEpoch.into());
    };
    let attempt = observed.attempt;
    let mut marked = observed.clone();
    marked.error = Some(merge_warning(branch));
    let evidence = Arc::new(MarkerEvidence {
        caller: deps.caller.clone(),
        before: run.clone(),
        staged: Mutex::new(None),
    });
    let staged = evidence.clone();
    let run = run.clone();
    let lease = lease.clone();
    markers
        .write_synced(
            deps.caller.clone(),
            Box::new(move |unit| {
                if !matches!(unit.get(EntityKind::Task, &lease.task)?,
                    Some(Record { entity: Entity::Task(task), .. })
                        if task.status == TaskStatus::InProgress && task.attempts == attempt)
                    || unit.get(EntityKind::Run, &lease.run)?.as_ref() != Some(&run)
                    || unit
                        .get_lease(&lease.task)?
                        .as_ref()
                        .is_none_or(|current| !super::start::same_lease(current, &lease))
                    || !matches!(unit.get(EntityKind::Agent, &lease.agent)?,
                        Some(Record { entity: Entity::Agent(agent), .. })
                            if agent.current_task.as_deref() == Some(lease.task.as_str()))
                {
                    return Err(StoreError::StaleEpoch);
                }
                let after = unit.update(Entity::Run(marked), run.revision)?;
                *staged.staged.lock().unwrap_or_else(|e| e.into_inner()) = Some(after);
                Ok(())
            }),
            evidence,
        )
        .await?;
    Ok(())
}

/// The read-back of an unknown COMMIT. It only settles the writer: a row read
/// back never admits the merge.
struct MarkerEvidence {
    caller: Caller,
    before: Record,
    staged: Mutex<Option<Record>>,
}
#[async_trait::async_trait]
impl CommitEvidence for MarkerEvidence {
    async fn committed(&self, view: &dyn ReadSnapshot) -> orch_core::store::Result<bool> {
        if view.caller() != &self.caller {
            return Err(StoreError::StaleEpoch);
        }
        let Some(expected) = self
            .staged
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        else {
            return Ok(false);
        };
        let actual = view.get(EntityKind::Run, expected.entity.id()).await?;
        if actual.as_ref() == Some(&expected) {
            Ok(true)
        } else if actual.as_ref() == Some(&self.before) {
            Ok(false)
        } else {
            Err(StoreError::StaleEpoch)
        }
    }
}

pub(super) async fn cleanup(
    deps: &Dependencies,
    lease: &Lease,
    effects: &Effects,
    intent: orch_core::store::intents::Intent,
    (window, stopping): (&mut Window, &CancellationToken),
    removed: &std::sync::atomic::AtomicBool,
    check_open: impl FnOnce() -> Result<bool>,
) -> Result<()> {
    if !effects.remove {
        return Ok(());
    }
    let view = snapshot(deps, "cleanup", window, stopping).await?;
    if view.read_lease(&lease.task).await?.is_some() {
        return Err(StoreError::StaleEpoch.into());
    }
    if !matches!(view.get(EntityKind::Task,&lease.task).await?,Some(Record{entity:Entity::Task(task),..}) if task.status==TaskStatus::Done && task.proof.as_ref().and_then(|p|p.branch.as_ref())==effects.branch.as_ref())
    {
        return Err(StoreError::StaleEpoch.into());
    }
    drop(view);
    if intent.payload
        != (orch_core::store::intents::IntentPayload::WorkspaceRemove {
            task: lease.task.clone(),
        })
        || intent.done_at.is_some()
    {
        return Err(StoreError::StaleEpoch.into());
    }
    let stop_armed = check_open()?;
    // The ticket's attempt owner serializes cleanup and intent completion.
    // During Stop, carry a successful cleanup to a retry of its intent write
    // without giving the checked tools another operation to settle.
    use std::sync::atomic::Ordering;
    if !stop_armed || !removed.load(Ordering::Relaxed) {
        deps.workspace
            .cleanup_for_task(&lease.task, effects.branch.as_deref())
            .await?;
        removed.store(true, Ordering::Relaxed);
    }
    let now = deps.clock.now_ms();
    let mut done = intent.clone();
    done.done_at = Some(now);
    let evidence = Arc::new(RemovalEvidence {
        caller: deps.caller.clone(),
        before: intent.clone(),
        after: done.clone(),
    });
    let task = lease.task.clone();
    let branch = effects.branch.clone();
    deps.storage
        .write_daemon_owned(
            deps.caller.clone(),
            Lane::Entities,
            Box::new(move |unit| {
                if unit.get_intent(intent.id)?.as_ref() != Some(&intent)
                    || unit.get_lease(&task)?.is_some()
                {
                    return Err(StoreError::StaleEpoch);
                }
                if !matches!(unit.get(EntityKind::Task, &task)?,
                    Some(Record { entity: Entity::Task(task), .. })
                        if task.status == TaskStatus::Done
                            && task.proof.as_ref().and_then(|proof| proof.branch.as_ref()) == branch.as_ref())
                {
                    return Err(StoreError::StaleEpoch);
                }
                unit.finish_intent(intent.id, now)?;
                Ok(())
            }),
            evidence,
        )
        .await?;
    Ok(())
}

struct RemovalEvidence {
    caller: Caller,
    before: orch_core::store::intents::Intent,
    after: orch_core::store::intents::Intent,
}
#[async_trait::async_trait]
impl CommitEvidence for RemovalEvidence {
    async fn committed(&self, view: &dyn ReadSnapshot) -> orch_core::store::Result<bool> {
        if view.caller() != &self.caller {
            return Err(StoreError::StaleEpoch);
        }
        let actual = view.read_intent(self.before.id).await?;
        if actual.as_ref() == Some(&self.after) {
            Ok(true)
        } else if actual.as_ref() == Some(&self.before) {
            Ok(false)
        } else {
            Err(StoreError::StaleEpoch)
        }
    }
}

async fn preapproval(deps: &Dependencies, cancellation: &CancellationToken) -> Result<bool> {
    let view = snapshot(deps, "preapproval", &mut Window::default(), cancellation).await?;
    match view.get(EntityKind::Config, "preapproval").await? {
        Some(Record {
            entity: Entity::Config(entry),
            ..
        }) => serde_json::from_str::<bool>(&entry.value).map_err(|_| {
            StoreError::Backend(orch_core::Error::other(
                "project preapproval is not a boolean",
            ))
            .into()
        }),
        _ => Ok(false),
    }
}

pub(super) async fn save_task(
    deps: &Dependencies,
    run: &Record,
    lease: &Lease,
    before: Record,
    expected: Record,
) -> Result<()> {
    // Criteria observation and invalidation still require the exact task
    // they observed. The workspace file list is the sole live-row update.
    update_task(deps, run, lease, Some(before.revision), move |current| {
        if current != before {
            return Err(StoreError::StaleEpoch);
        }
        Ok(expected.entity)
    })
    .await
}

async fn update_task(
    deps: &Dependencies,
    run: &Record,
    lease: &Lease,
    expected_revision: Option<Revision>,
    edit: impl FnOnce(Record) -> orch_core::store::Result<Entity> + Send + 'static,
) -> Result<()> {
    let Entity::Run(observed) = &run.entity else {
        return Err(StoreError::StaleEpoch.into());
    };
    let attempt = observed.attempt;
    let evidence = Arc::new(ProofEvidence {
        caller: deps.caller.clone(),
        staged: Mutex::new(None),
    });
    let staged = evidence.clone();
    let run = run.clone();
    let lease = lease.clone();
    deps.storage
        .write_daemon_owned(
            deps.caller.clone(),
            Lane::Entities,
            Box::new(move |unit| {
                let current = match expected_revision {
                    Some(revision) => super::super::claim_v2::selected(
                        unit,
                        EntityKind::Task,
                        &lease.task,
                        revision,
                    )?,
                    None => unit
                        .get(EntityKind::Task, &lease.task)?
                        .ok_or(StoreError::StaleEpoch)?,
                };
                if !matches!(&current.entity, Entity::Task(task)
                    if task.status == TaskStatus::InProgress && task.attempts == attempt)
                    || unit.get(EntityKind::Run, &lease.run)?.as_ref() != Some(&run)
                    || unit
                        .get_lease(&lease.task)?
                        .as_ref()
                        .is_none_or(|current| !super::start::same_lease(current, &lease))
                    || !matches!(unit.get(EntityKind::Agent, &lease.agent)?,
                        Some(Record { entity: Entity::Agent(agent), .. })
                            if agent.current_task.as_deref() == Some(lease.task.as_str()))
                {
                    return Err(StoreError::StaleEpoch);
                }
                let next = edit(current.clone())?;
                let after = unit.update(next, current.revision)?;
                *staged.staged.lock().unwrap_or_else(|e| e.into_inner()) = Some((current, after));
                Ok(())
            }),
            evidence,
        )
        .await?;
    Ok(())
}
