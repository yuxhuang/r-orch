//! R39 permanent failure: prelaunch exhaustion, and the dependents of a task a
//! running finish fails. No process, new claim or extra attempt is made. The
//! returned notifications are published only after the owned write settles.
use orch_core::store::attention::{DeadlineGate, RetryDeletionRoute, RetryOperation};
use orch_core::store::{
    Caller, CommitEvidence, Entity, EntityKind, Filter, Lane, PageRequest, Principal, ReadSnapshot,
    Record, Storage, StoreError, UnitOfWork,
};
use orch_domain::{OrchestratorEvent, TaskStatus};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

use super::super::retry_deletion;

type Result<T> = orch_core::store::Result<T>;
#[derive(Default)]
struct Staged {
    before: Vec<Record>,
    after: Vec<Record>,
}
struct Evidence {
    caller: Caller,
    staged: Mutex<Staged>,
}
#[async_trait::async_trait]
impl CommitEvidence for Evidence {
    async fn committed(&self, view: &dyn ReadSnapshot) -> Result<bool> {
        if view.caller() != &self.caller {
            return Err(StoreError::StaleEpoch);
        }
        let (before, after) = {
            let stage = self.staged.lock().unwrap_or_else(|e| e.into_inner());
            (stage.before.clone(), stage.after.clone())
        };
        if after.is_empty() {
            return Ok(false);
        }
        let mut applied = true;
        let mut unchanged = true;
        for (old, new) in before.iter().zip(&after) {
            let actual = view.get(EntityKind::Task, new.entity.id()).await?;
            applied &= actual.as_ref() == Some(new);
            unchanged &= actual.as_ref() == Some(old);
            // Read the retry only behind a row this unit wrote. Its retry row
            // then went with it, so no diagnostic is opened, and a damaged one
            // that survives a rollback cannot hide that outcome.
            applied = applied
                && view.read_retry(new.entity.id()).await?.is_none()
                && view.read_lease(new.entity.id()).await?.is_none();
        }
        if applied {
            Ok(true)
        } else if unchanged {
            Ok(false)
        } else {
            Err(StoreError::InvalidFinish(
                "partial exhaustion evidence".into(),
            ))
        }
    }
}
/// The failed root followed by every live dependent it reaches, in discovery
/// order: breadth first over the dependency edges as `rows` lists them,
/// terminal tasks are barriers and each task is taken once, however many edges
/// reach it. Every returned reference points into `root` or `rows`; an edge
/// holds a pointer, never a copy of the row it leads to.
pub(super) fn cascade<'a>(root: &'a Record, rows: &'a [Record]) -> Vec<&'a Record> {
    let mut reverse: BTreeMap<&str, Vec<&Record>> = BTreeMap::new();
    for row in rows {
        if let Entity::Task(task) = &row.entity {
            for dependency in &task.depends_on {
                reverse.entry(dependency).or_default().push(row);
            }
        }
    }
    let mut changed = vec![root];
    let mut queue = vec![root.entity.id()];
    let mut visited = BTreeSet::from([root.entity.id()]);
    let mut head = 0;
    while head < queue.len() {
        let parent = queue[head];
        head += 1;
        if let Some(dependents) = reverse.get(parent) {
            for &row in dependents {
                let Entity::Task(task) = &row.entity else {
                    unreachable!()
                };
                if orch_domain::is_terminal(task.status) || !visited.insert(task.id.as_str()) {
                    continue;
                }
                queue.push(&task.id);
                changed.push(row);
            }
        }
    }
    changed
}
/// Every task of the project, read before a cascade's first write so no write
/// moves a row under a cursor.
fn tasks(unit: &dyn UnitOfWork) -> Result<Vec<Record>> {
    let mut page = PageRequest::default();
    let mut rows = Vec::new();
    loop {
        let next = unit.list(
            &Filter::Tasks {
                status: None,
                goal: None,
            },
            &page,
        )?;
        rows.extend(next.items);
        let Some(cursor) = next.next_cursor else {
            return Ok(rows);
        };
        page.cursor = Some(cursor);
    }
}
/// One row of a cascade, as stored after it failed.
struct Fallen {
    id: String,
    from: TaskStatus,
    row: Record,
    /// The retry diagnostic this failure deleted unproved, still to record.
    lost: Option<retry_deletion::Lost>,
}
/// Fails one row of a cascade and drops its retry. Its workspace is kept: a
/// permanent failure asks for no removal (E464).
fn fail(unit: &mut dyn UnitOfWork, row: &Record, now_ms: i64) -> Result<Fallen> {
    let Entity::Task(mut task) = row.entity.clone() else {
        return Err(StoreError::Unrepresentable);
    };
    let from = task.status;
    task.status = TaskStatus::Failed;
    task.updated_at = orch_core::clock::iso_from_epoch_ms(now_ms);
    let id = task.id.clone();
    let row = unit.update(Entity::Task(task), row.revision)?;
    let lost = retry_deletion::delete_retry(unit, &id)?;
    Ok(Fallen {
        id,
        from,
        row,
        lost,
    })
}
/// 1.0's pair for a cascaded task; the root has no dependency to name.
fn announce(
    events: &mut Vec<OrchestratorEvent>,
    task_id: String,
    from: TaskStatus,
    root: &str,
    reason: &str,
) {
    events.push(OrchestratorEvent::TaskStatusChanged {
        task_id: task_id.clone(),
        from,
        to: TaskStatus::Failed,
    });
    if task_id != root {
        events.push(OrchestratorEvent::TaskCascadeFailed {
            task_id,
            failed_dependency_id: root.into(),
            reason: reason.into(),
        });
    }
}
/// Why a finish's cascade failed.
pub(super) enum CascadeError {
    /// A dependent's own write refused its value, so the same write can never
    /// succeed (E386).
    Refused(StoreError),
    /// Anything else, a read included, classified as the finish's own errors are.
    Failed(StoreError),
}
impl From<StoreError> for CascadeError {
    fn from(error: StoreError) -> Self {
        Self::Failed(error)
    }
}
impl CascadeError {
    fn writing(error: StoreError) -> Self {
        match error {
            StoreError::InvalidFinish(_)
            | StoreError::InvalidIntent(_)
            | StoreError::Unrepresentable => Self::Refused(error),
            error => Self::Failed(error),
        }
    }
}
/// Fails the dependents of `root`, which a running finish has just failed for
/// good, in that finish's unit. A leased one is walked through and not written:
/// its run keeps its own authority over it, and the tasks behind it fail all the
/// same. No lease refuses the finish (E386).
/// `run` and `epoch` are the finishing Run's: a dependent's deleted retry is
/// reported under that finish.
pub(super) fn dependents(
    unit: &mut dyn UnitOfWork,
    root: &Record,
    now_ms: i64,
    run: &str,
    epoch: u64,
) -> std::result::Result<Vec<OrchestratorEvent>, CascadeError> {
    let rows = tasks(unit)?;
    let mut events = Vec::new();
    for row in &cascade(root, &rows)[1..] {
        if unit.get_lease(row.entity.id())?.is_some() {
            continue;
        }
        let fallen = fail(unit, row, now_ms).map_err(CascadeError::writing)?;
        if let Some(lost) = fallen.lost {
            let operation = RetryOperation::Finish {
                run: run.into(),
                epoch: Some(epoch),
            };
            retry_deletion::record(
                unit,
                &fallen.id,
                lost,
                RetryDeletionRoute::LiveFinish,
                DeadlineGate::NotApplicable,
                operation,
                now_ms,
            )?;
        }
        // Daemon-owned text: the run's error is unbounded and may hold anything.
        announce(
            &mut events,
            fallen.id,
            fallen.from,
            root.entity.id(),
            "dependency failed permanently",
        );
    }
    Ok(events)
}
pub(super) async fn exhausted(
    storage: &dyn Storage,
    caller: Caller,
    expected: Record,
    reason: String,
    now_ms: i64,
) -> Result<Vec<OrchestratorEvent>> {
    if !matches!(caller.principal, Principal::Owner { .. }) {
        return Err(StoreError::InvalidFinish(
            "exhaustion requires dispatcher".into(),
        ));
    }
    let evidence = Arc::new(Evidence {
        caller: caller.clone(),
        staged: Mutex::new(Staged::default()),
    });
    let proof = evidence.clone();
    let (send, receive) = tokio::sync::oneshot::channel();
    storage
        .write_daemon_owned(
            caller,
            Lane::Entities,
            Box::new(move |unit| {
                let id = expected.entity.id().to_owned();
                let root = super::super::claim_v2::selected(
                    unit,
                    EntityKind::Task,
                    &id,
                    expected.revision,
                )?;
                if root != expected {
                    return Err(StoreError::StaleEpoch);
                }
                let Entity::Task(task) = &root.entity else {
                    return Err(StoreError::Unrepresentable);
                };
                if task.status != TaskStatus::Retrying
                    || task.attempts < task.max_attempts
                    || task.awaits_approval()
                {
                    return Err(StoreError::InvalidFinish(
                        "task is not eligible for exhaustion".into(),
                    ));
                }
                if let Some(goal) = &task.goal_id
                    && matches!(unit.get(EntityKind::Goal, goal)?,
                        Some(Record { entity: Entity::Goal(goal), .. })
                            if goal.status == orch_domain::GoalStatus::Paused)
                {
                    return Err(StoreError::InvalidFinish(
                        "goal paused before exhaustion".into(),
                    ));
                }
                let rows = tasks(unit)?;
                let changed = cascade(&root, &rows);
                // This prelaunch reservation carries no run/lease authority.
                // Refuse the entire unit if an identified process needs T13
                // settlement; never infer a release fence from its assignee.
                for row in &changed {
                    if unit.get_lease(row.entity.id())?.is_some() {
                        return Err(StoreError::StaleEpoch);
                    }
                }
                let mut stage = Staged::default();
                let mut events = Vec::new();
                // In traversal order. A report carries the group's size, so
                // none is written before every member has been failed.
                let mut reports = Vec::new();
                for row in changed {
                    let fallen = fail(unit, row, now_ms)?;
                    stage.before.push(row.clone());
                    stage.after.push(fallen.row);
                    if let Some(lost) = fallen.lost {
                        reports.push((fallen.id.clone(), lost));
                    }
                    announce(&mut events, fallen.id, fallen.from, &id, &reason);
                }
                let count =
                    u32::try_from(reports.len()).map_err(|_| StoreError::CounterExhausted)?;
                for (position, (task, lost)) in (1..=count).zip(reports) {
                    let route = if task == id {
                        RetryDeletionRoute::ExhaustionRoot
                    } else {
                        RetryDeletionRoute::ExhaustionCascade
                    };
                    let operation = RetryOperation::Exhaustion {
                        root: id.clone(),
                        root_revision: expected.revision.get(),
                        position,
                        count,
                    };
                    retry_deletion::record(
                        unit,
                        &task,
                        lost,
                        route,
                        DeadlineGate::NotApplicable,
                        operation,
                        now_ms,
                    )?;
                }
                // The original final-attempt path leaves the goal and
                // unrelated siblings unchanged.
                *proof.staged.lock().unwrap_or_else(|e| e.into_inner()) = stage;
                let _ = send.send(events);
                Ok(())
            }),
            evidence,
        )
        .await?;
    receive.await.map_err(|_| {
        StoreError::Backend(orch_core::Error::other("exhaustion writer response lost"))
    })
}
