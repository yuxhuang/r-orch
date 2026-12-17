//! Checked workspace completion for the same supervised run. A stored path or
//! a branch spelling never recreates a missing directory capability.
use super::coordinator::{Dependencies, Error};
use orch_core::{
    store::{
        Caller, CommitEvidence, Entity, EntityKind, Lane, ReadSnapshot, Record, StoreError,
        leases::Lease,
    },
    workspace::LocalWorkspace,
};
use orch_domain::TaskStatus;
use std::sync::{Arc, Mutex};
type Result<T> = std::result::Result<T, Error>;
pub(super) struct Effects {
    pub branch: Option<String>,
    pub approved: bool,
    pub remove: bool,
}

/// R145 (1) and R106: a recorded branch is the whole name the daemon would give
/// this task's run, judged against the task the engine bound to the call. The
/// adapter checks it again against the repository's own listing.
pub(super) fn recorded_branch_names_task(task_id: &str, branch: &str) -> bool {
    let valid_id = !task_id.is_empty()
        && task_id != "."
        && task_id != ".."
        && task_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    let slug = branch
        .strip_prefix("orchestry/")
        .and_then(|rest| rest.strip_prefix(task_id))
        .and_then(|rest| rest.strip_prefix('/'));
    valid_id
        && slug.is_some_and(|slug| {
            slug == task_id
                || (!slug.is_empty()
                    && slug.len() <= 40
                    && slug
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'))
        })
}

/// The branch a replayed removal may name, or a refusal before any port call.
///
/// Replay has no process-local directory capability, so the authority is the
/// evidence the finished attempt itself wrote when it started: the run's
/// workspace display path, the task's recorded workspace and the recorded
/// branch are published together (`start.rs`, one transaction), and the run's
/// attempt number is the task's. Every piece must be present and agree with
/// the other and with the task the lease binds. Equality of two absent values
/// authorizes nothing, and a stored path selects no filesystem object: the
/// adapter still opens the directory by id and checks its identity and ref.
pub(super) fn replay_branch(
    lease: &Lease,
    run: &orch_domain::Run,
    task: &orch_domain::Task,
) -> Result<String> {
    let refused = || Error::from(StoreError::StaleEpoch);
    let bound = run.id == lease.run
        && run.task_id == lease.task
        && run.agent_id == lease.agent
        && task.id == lease.task
        && task.attempts == run.attempt;
    let branch = task
        .proof
        .as_ref()
        .and_then(|proof| proof.branch.as_deref());
    let Some(branch) = branch.filter(|branch| recorded_branch_names_task(&lease.task, branch))
    else {
        return Err(refused());
    };
    let path = std::path::Path::new(&run.workspace_path);
    let mut names = path.components().rev();
    let named = path.is_absolute()
        && !run.workspace_path.is_empty()
        && path.components().all(|part| {
            matches!(
                part,
                std::path::Component::RootDir
                    | std::path::Component::Prefix(_)
                    | std::path::Component::Normal(_)
            )
        })
        && matches!(names.next(), Some(std::path::Component::Normal(name)) if name == lease.task.as_str())
        && matches!(names.next(), Some(std::path::Component::Normal(name)) if name == "workspaces");
    if !bound || !named || task.workspace.as_deref() != Some(run.workspace_path.as_str()) {
        return Err(refused());
    }
    Ok(branch.to_owned())
}
struct ProofEvidence {
    caller: Caller,
    before: Record,
    after: Mutex<Option<Record>>,
}
#[async_trait::async_trait]
impl CommitEvidence for ProofEvidence {
    async fn committed(&self, view: &dyn ReadSnapshot) -> orch_core::store::Result<bool> {
        if view.caller() != &self.caller {
            return Err(StoreError::StaleEpoch);
        }
        let Some(expected) = self.after.lock().unwrap_or_else(|e| e.into_inner()).clone() else {
            return Ok(false);
        };
        let actual = view.get(EntityKind::Task, expected.entity.id()).await?;
        if actual.as_ref() == Some(&expected) {
            Ok(true)
        } else if actual.as_ref() == Some(&self.before) {
            Ok(false)
        } else {
            Err(StoreError::StaleEpoch)
        }
    }
}
pub(super) async fn authorized(deps: &Dependencies, run: &Record, lease: &Lease) -> Result<Record> {
    let view = deps.storage.read(deps.caller.clone()).await?;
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
    control: &super::coordinator::Control,
) -> Result<Effects> {
    let before = authorized(deps, run, lease).await?;
    if control.cancelled() {
        return Ok(Effects {
            branch: None,
            approved: false,
            remove: false,
        });
    }
    if !matches!(&before.entity,Entity::Task(task) if super::criteria::matches(task,criteria)) {
        super::criteria::invalidate(deps, run, lease, before).await?;
        return Ok(Effects {
            branch: None,
            approved: false,
            remove: false,
        });
    }
    let criteria_passed = criteria.passed;
    let approve = criteria_passed || (approve && preapproval(deps).await?);
    let Entity::Task(task) = &before.entity else {
        unreachable!()
    };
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
        return Ok(Effects {
            branch: None,
            approved: approve,
            remove: false,
        });
    };
    let files = deps
        .workspace
        .changed_files_for_task(&lease.task, &branch)
        .await?;
    let mut expected = before.clone();
    let Entity::Task(task) = &mut expected.entity else {
        unreachable!()
    };
    task.proof
        .get_or_insert_with(Default::default)
        .files_changed = files;
    save_task(deps, run, lease, before, expected).await?;
    let approve = criteria_passed || (approve && preapproval(deps).await?);
    if approve {
        let current = authorized(deps, run, lease).await?;
        if !matches!(&current.entity,Entity::Task(task) if super::criteria::matches(task,criteria))
        {
            super::criteria::invalidate(deps, run, lease, current).await?;
            return Ok(Effects {
                branch: Some(branch),
                approved: false,
                remove: false,
            });
        }
        // This is the final admission boundary for the irreversible merge.
        // Once admitted, retain its future through settlement even if cancelled.
        if !control.admit_completion() {
            return Ok(Effects {
                branch: Some(branch),
                approved: false,
                remove: false,
            });
        }
        let merged = deps
            .workspace
            .merge_back_for_task(&lease.task, &branch)
            .await?;
        if !merged.success() {
            return Err(orch_core::Error::other(
                merged.conflict_info().unwrap_or("workspace merge failed"),
            )
            .into());
        }
    }
    Ok(Effects {
        branch: Some(branch),
        approved: approve,
        remove: approve,
    })
}
pub(super) async fn cleanup(
    deps: &Dependencies,
    lease: &Lease,
    effects: &Effects,
    intent: Option<orch_core::store::intents::Intent>,
    attempt: Option<&(Record, Record)>,
) -> Result<()> {
    if !effects.remove {
        return Ok(());
    }
    let view = deps.storage.read(deps.caller.clone()).await?;
    if view.read_lease(&lease.task).await?.is_some() {
        return Err(StoreError::StaleEpoch.into());
    }
    let task = view.get(EntityKind::Task, &lease.task).await?;
    if !matches!(&task, Some(Record { entity: Entity::Task(task), .. })
        if task.status == TaskStatus::Done
            && task.proof.as_ref().and_then(|proof| proof.branch.as_ref()) == effects.branch.as_ref())
    {
        return Err(StoreError::StaleEpoch.into());
    }
    if let Some((run, finished_task)) = attempt
        && (task.as_ref() != Some(finished_task)
            || view.get(EntityKind::Run, &lease.run).await?.as_ref() != Some(run))
    {
        return Err(StoreError::StaleEpoch.into());
    }
    drop(view);
    if let Some((run, finished_task)) = attempt {
        // Immediately before the port: independent of how the ticket was built.
        let (Entity::Run(run), Entity::Task(task)) = (&run.entity, &finished_task.entity) else {
            return Err(StoreError::StaleEpoch.into());
        };
        if replay_branch(lease, run, task)?.as_str() != effects.branch.as_deref().unwrap_or("") {
            return Err(StoreError::StaleEpoch.into());
        }
    }
    let intent = intent.ok_or(StoreError::StaleEpoch)?;
    if intent.payload
        != (orch_core::store::intents::IntentPayload::WorkspaceRemove {
            task: lease.task.clone(),
        })
        || intent.done_at.is_some()
    {
        return Err(StoreError::StaleEpoch.into());
    }
    deps.workspace
        .cleanup_for_task(&lease.task, effects.branch.as_deref())
        .await?;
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
    let attempt = attempt.cloned();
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
                let current_task = unit.get(EntityKind::Task, &task)?;
                if let Some((run, finished_task)) = &attempt
                    && (current_task.as_ref() != Some(finished_task)
                        || unit.get(EntityKind::Run, run.entity.id())?.as_ref() != Some(run))
                {
                    return Err(StoreError::StaleEpoch);
                }
                if !matches!(current_task, Some(Record { entity: Entity::Task(task), .. })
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

async fn preapproval(deps: &Dependencies) -> Result<bool> {
    let view = deps.storage.read(deps.caller.clone()).await?;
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
    let evidence = Arc::new(ProofEvidence {
        caller: deps.caller.clone(),
        before: before.clone(),
        after: Mutex::new(None),
    });
    let proof = evidence.clone();
    let current_run = run.clone();
    let token = lease.clone();
    deps.storage.write_daemon_owned(deps.caller.clone(),Lane::Entities,Box::new(move|u|{
  let current=super::super::claim_v2::selected(u,EntityKind::Task,&token.task,before.revision)?;
  if current!=before || u.get(EntityKind::Run,&token.run)?.as_ref()!=Some(&current_run) || u.get_lease(&token.task)?.as_ref().is_none_or(|current|!super::start::same_lease(current,&token)) || !matches!(u.get(EntityKind::Agent,&token.agent)?,Some(Record{entity:Entity::Agent(agent),..}) if agent.current_task.as_deref()==Some(token.task.as_str())){return Err(StoreError::StaleEpoch)}
  let row=u.update(expected.entity,before.revision)?;
  *proof.after.lock().unwrap_or_else(|e|e.into_inner())=Some(row);Ok(())
 }),evidence).await?;
    Ok(())
}
