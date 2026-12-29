//! Goal changes for the inactive joined writer. Each change and the
//! assignee's `autonomous` flag go in one unit of work (1.0 wrote them apart
//! and dropped the second failure). Turning the flag on starts nothing.
//!
//! A forced achievement retains the conflict when its cancellations commit.

use std::future::Future;

use orch_core::clock::iso_from_epoch_ms;
use orch_core::ids::IdGenerator;
use orch_core::store::attention::DiskSubject;
use orch_core::store::{
    self, Caller, Entity, EntityKind, Filter, PageRequest, StoreError, UnitOfWork, WriteWork,
};
use orch_domain::{
    DomainError, Goal, GoalStatus, TaskStatus, can_transition, is_goal_terminal, is_terminal,
};
use orch_engine::NativeReadError;
use orch_engine::disk_floor::FilesystemSpace;
use orch_infra::ids::NanoIdGenerator;
use orch_infra::sqlite::WriteAttempt;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::Request;
use orch_proto::ops::args::{GoalCreateArgs, GoalUpdateArgs};
use orch_proto::v3::revision::{Revision, Versioned};

use super::AdmittedChange;
use crate::ops::authorization::work_admission;
use crate::ops::protocol3::{Executed, refuse, request_hash, store_error};

impl AdmittedChange {
    pub(in crate::ops::authorization) fn is_goal_pause(&self) -> bool {
        matches!(&self.request.req, Request::GoalStatus(args) if args.status == GoalStatus::Paused)
    }

    pub(in crate::ops::authorization) async fn run_goal_pause<F>(
        self,
        pause: impl FnOnce(Caller, String, Option<store::Revision>, Option<(String, String)>) -> F,
    ) -> Result<Executed, ErrorBody>
    where
        F: Future<Output = Result<Result<(bool, Option<String>), DomainError>, NativeReadError>>,
    {
        let Request::GoalStatus(args) = &self.request.req else {
            return Err(refuse("expected goal.status"));
        };
        let expected = self
            .request
            .expected_revision
            .map(|revision| serde_json::from_value(revision.get().into()))
            .transpose()
            .map_err(|_| refuse("revision is out of range"))?;
        let key = self
            .request
            .effective_key()
            .map(|key| request_hash(&self.request).map(|hash| (key.as_str().to_owned(), hash)))
            .transpose()?;
        let goal = args.id.as_str().to_owned();
        super::controls::settle_with_hint(self.request.req.name(), &self.cancelled, async {
            match pause(self.caller, goal, expected, key).await {
                Ok(Ok((true, text))) => Ok(Executed::Replayed(text)),
                Ok(Ok((false, Some(text)))) => Ok(Executed::Applied(text)),
                Ok(Ok((false, None))) => Err(ErrorBody::new(
                    ErrorCode::General,
                    "goal pause receipt lost",
                    Execution::Unknown,
                )),
                Ok(Err(DomainError::Other(message))) => Err(ErrorBody::new(
                    ErrorCode::Conflict,
                    &message,
                    Execution::NotExecuted,
                )),
                Ok(Err(error)) => Err(ErrorBody::from_domain(&error, Execution::NotExecuted)),
                Err(NativeReadError::NotPermitted) => Err(crate::ops::authorization::refusal()),
                Err(NativeReadError::Stopping) => Err(ErrorBody::new(
                    ErrorCode::ShuttingDown,
                    "daemon is stopping",
                    Execution::NotExecuted,
                )),
                Err(NativeReadError::Store(error)) => Err(store_error(&error)),
            }
        })
        .await
    }

    /// Run one admitted goal change. A result of `None` leaves a request
    /// outside this cut: it opens no writer. `sample` is the daemon's disk
    /// measurement, asked only for the operation that adds work (R85).
    pub(in crate::ops::authorization) async fn run_goal_change<F>(
        self,
        sample: impl AsyncFnMut(DiskSubject) -> Result<FilesystemSpace, StoreError>,
        write: impl FnOnce(Caller, WriteWork) -> F,
    ) -> Result<Option<Executed>, ErrorBody>
    where
        F: Future<Output = Result<WriteAttempt, NativeReadError>>,
    {
        let change = match &self.request.req {
            Request::GoalCreate(args) => Change::Create(args.clone()),
            Request::GoalUpdate(args) => Change::Update(args.clone()),
            Request::GoalDelete(args) => Change::Delete(args.id.as_str().to_owned()),
            Request::GoalStatus(args)
                if args.status != GoalStatus::Paused
                    && !(args.status == GoalStatus::Achieved && args.force) =>
            {
                Change::Status(args.id.as_str().to_owned(), args.status)
            }
            _ => return Ok(None),
        };
        // Measured before the writer, refused inside it: a stored key is
        // still answered under the floor.
        let shortage = if work_admission::adds_work(&self.request.req) {
            work_admission::measure(&self.caller.project, sample)
                .await
                .err()
        } else {
            None
        };
        let expected = self.request.expected_revision;
        let now = iso_from_epoch_ms(self.now_ms);
        self.run_goal_unit(write, move |unit| {
            if let Some(shortage) = shortage {
                return Err(shortage.into_store_error().into());
            }
            change.apply(unit, expected, now)
        })
        .await
        .map(Some)
    }

    pub(in crate::ops::authorization) async fn run_forced_achievement<F>(
        self,
        write: impl FnOnce(Caller, WriteWork) -> F,
    ) -> Result<Executed, ErrorBody>
    where
        F: Future<Output = Result<WriteAttempt, NativeReadError>>,
    {
        let Request::GoalStatus(args) = &self.request.req else {
            return Err(refuse("expected goal.status"));
        };
        let id = args.id.as_str().to_owned();
        let expected = self.request.expected_revision;
        let now = iso_from_epoch_ms(self.now_ms);
        self.run_goal_unit(write, move |unit| {
            set_status(unit, &id, GoalStatus::Achieved, expected, now, true)
        })
        .await
    }

    async fn run_goal_unit<F>(
        self,
        write: impl FnOnce(Caller, WriteWork) -> F,
        apply: impl FnOnce(&mut dyn UnitOfWork) -> Result<String, Refusal> + Send + 'static,
    ) -> Result<Executed, ErrorBody>
    where
        F: Future<Output = Result<WriteAttempt, NativeReadError>>,
    {
        let (refused, mut detail) = tokio::sync::oneshot::channel();
        let outcome = self
            .run(write, move |unit| match apply(unit) {
                Ok(result) => Ok(result),
                Err(Refusal::Store(error)) => Err(error),
                Err(Refusal::Handler(error)) => {
                    let _ = refused.send(error);
                    Err(StoreError::Unrepresentable)
                }
            })
            .await;
        match outcome {
            // The handler's own diagnostic, only once the rollback is proven.
            Err(error)
                if error.execution == Execution::NotExecuted
                    && error.code == ErrorCode::InvalidArguments =>
            {
                Err(detail.try_recv().unwrap_or(error))
            }
            other => other,
        }
    }
}

/// Why a change made nothing: the port's error, or the goal rule's own answer.
pub(super) enum Refusal {
    Store(StoreError),
    Handler(ErrorBody),
}

impl From<StoreError> for Refusal {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl From<ErrorBody> for Refusal {
    fn from(error: ErrorBody) -> Self {
        Self::Handler(error)
    }
}

impl From<DomainError> for Refusal {
    fn from(error: DomainError) -> Self {
        Self::Handler(ErrorBody::from_domain(&error, Execution::NotExecuted))
    }
}

enum Change {
    Create(GoalCreateArgs),
    Update(GoalUpdateArgs),
    Delete(String),
    Status(String, GoalStatus),
}

impl Change {
    fn apply(
        self,
        unit: &mut dyn UnitOfWork,
        expected: Option<Revision>,
        now: String,
    ) -> Result<String, Refusal> {
        match self {
            Self::Create(args) => create(unit, args, now),
            Self::Update(args) => update(unit, args, expected, now),
            Self::Delete(id) => delete(unit, &id, expected),
            Self::Status(id, status) => set_status(unit, &id, status, expected, now, false),
        }
    }
}

fn create(unit: &mut dyn UnitOfWork, args: GoalCreateArgs, now: String) -> Result<String, Refusal> {
    let title = args.title.as_str().trim();
    if title.is_empty() {
        return Err(refuse("Goal title is required").into());
    }
    let goal = Goal {
        id: NanoIdGenerator::new().generate("goal"),
        title: title.to_owned(),
        description: args
            .description
            .as_ref()
            .map_or("", |text| text.as_str().trim())
            .to_owned(),
        status: GoalStatus::Active,
        // Kept as given, as in 1.0: an unknown agent is not an error.
        assignee: args.assignee.map(|id| id.into_inner()),
        created_at: now.clone(),
        updated_at: Some(now),
    };
    let record = unit.create(Entity::Goal(Box::new(goal.clone())))?;
    if let Some(assignee) = assignee_of(&goal) {
        set_autonomous(unit, assignee, true)?;
    }
    reply(&goal, record.revision)
}

fn update(
    unit: &mut dyn UnitOfWork,
    args: GoalUpdateArgs,
    expected: Option<Revision>,
    now: String,
) -> Result<String, Refusal> {
    let (mut goal, revision) = current(unit, args.id.as_str(), expected)?;
    let old = goal.assignee.clone();
    if let Some(title) = &args.title {
        let title = title.as_str().trim();
        if title.is_empty() {
            return Err(refuse("Goal title cannot be empty").into());
        }
        goal.title = title.to_owned();
    }
    if let Some(description) = &args.description {
        goal.description = description.as_str().trim().to_owned();
    }
    if let Some(assignee) = args.assignee {
        // The empty string clears it.
        goal.assignee = Some(assignee.into_inner()).filter(|id| !id.is_empty());
    }
    goal.updated_at = Some(now);
    let record = unit.update(Entity::Goal(goal.clone()), revision)?;
    if goal.assignee != old {
        if let Some(assignee) = assignee_of(&goal) {
            set_autonomous(unit, assignee, true)?;
        }
        if let Some(old) = old.as_deref().filter(|id| !id.is_empty()) {
            end_autonomy_after_last_goal(unit, old)?;
        }
    }
    reply(&goal, record.revision)
}

/// Linked tasks keep their goal id, as in 1.0.
fn delete(
    unit: &mut dyn UnitOfWork,
    id: &str,
    expected: Option<Revision>,
) -> Result<String, Refusal> {
    let (goal, revision) = current(unit, id, expected)?;
    unit.delete(EntityKind::Goal, id, revision)?;
    if let Some(assignee) = assignee_of(&goal) {
        end_autonomy_after_last_goal(unit, assignee)?;
    }
    Ok("null".into())
}

fn set_status(
    unit: &mut dyn UnitOfWork,
    id: &str,
    status: GoalStatus,
    expected: Option<Revision>,
    now: String,
    force: bool,
) -> Result<String, Refusal> {
    let (mut goal, revision) = current(unit, id, expected)?;
    let old = goal.status;
    if !old.can_transition_to(status) {
        return Err(refuse(&format!(
            "Cannot transition goal from '{old}' to '{status}'"
        ))
        .into());
    }
    if status == GoalStatus::Achieved {
        if force {
            if let Some(conflict) = force_cancel(unit, id, &now)? {
                return Ok(conflict);
            }
        } else {
            achieved_guard(unit, id)?;
        }
    }
    goal.status = status;
    goal.updated_at = Some(now);
    let record = unit.update(Entity::Goal(goal.clone()), revision)?;
    if let Some(assignee) = assignee_of(&goal) {
        if status == GoalStatus::Active && old == GoalStatus::Paused {
            set_autonomous(unit, assignee, true)?;
        } else if is_goal_terminal(status) {
            end_autonomy_after_last_goal(unit, assignee)?;
        }
    }
    reply(&goal, record.revision)
}

/// The goal as stored, after the revision the request named (R48).
fn current(
    unit: &dyn UnitOfWork,
    id: &str,
    expected: Option<Revision>,
) -> Result<(Box<Goal>, store::Revision), Refusal> {
    let row = unit.get(EntityKind::Goal, id)?;
    let actual = row.as_ref().map(|row| row.revision);
    if let Some(expected) = expected
        && actual.map(store::Revision::get) != Some(expected.get())
    {
        // Both revision types encode a positive u64.
        let expected = serde_json::from_value(expected.get().into())
            .map_err(|_| refuse("revision is out of range"))?;
        return Err(StoreError::StaleRevision {
            kind: EntityKind::Goal,
            id: id.to_owned(),
            expected,
            actual,
        }
        .into());
    }
    let row = row.ok_or_else(|| DomainError::GoalNotFound(id.to_owned()))?;
    let Entity::Goal(goal) = row.entity else {
        return Err(StoreError::Unrepresentable.into());
    };
    Ok((goal, row.revision))
}

/// Read every page before updating task rows. The autonomous tasks, which
/// exist to achieve the goal, do not block either form of achievement.
fn pending_tasks(unit: &dyn UnitOfWork, goal: &str) -> Result<Vec<store::Record>, StoreError> {
    let filter = Filter::Tasks {
        status: None,
        goal: Some(goal.into()),
    };
    let mut page = PageRequest::default();
    let mut pending = Vec::new();
    loop {
        let next = unit.list(&filter, &page)?;
        for row in next.items {
            let Entity::Task(task) = &row.entity else {
                return Err(StoreError::Unrepresentable);
            };
            if !is_terminal(task.status) && !task.is_autonomous() {
                pending.push(row);
            }
        }
        let Some(cursor) = next.next_cursor else {
            return Ok(pending);
        };
        page.cursor = Some(cursor);
    }
}

fn achieved_guard(unit: &dyn UnitOfWork, goal: &str) -> Result<(), Refusal> {
    let mut pending = Vec::new();
    for row in pending_tasks(unit, goal)? {
        let Entity::Task(task) = row.entity else {
            return Err(StoreError::Unrepresentable.into());
        };
        pending.push(format!("{} ({})", task.id, task.status));
    }
    if pending.is_empty() {
        return Ok(());
    }
    Err(pending_error(goal, pending).into())
}

fn force_cancel(
    unit: &mut dyn UnitOfWork,
    goal: &str,
    now: &str,
) -> Result<Option<String>, StoreError> {
    let mut running = Vec::new();
    for row in pending_tasks(unit, goal)? {
        let Entity::Task(mut task) = row.entity else {
            return Err(StoreError::Unrepresentable);
        };
        if task.status == TaskStatus::InProgress {
            running.push(format!("{} ({})", task.id, task.status));
        } else if can_transition(task.status, TaskStatus::Cancelled)
            && unit.get_lease(&task.id)?.is_none()
        {
            // A standing lease makes record-only cancellation ineligible.
            // A normal leased task was already counted as in progress.
            let id = task.id.clone();
            task.status = TaskStatus::Cancelled;
            task.updated_at = now.to_owned();
            unit.update(Entity::Task(task), row.revision)?;
            unit.delete_retry(&id)?;
        }
    }
    if running.is_empty() {
        return Ok(None);
    }
    // Keep the complete wire message even when serializing it as JSON would
    // exceed the key's retention limit. Success receipts are versioned objects.
    const {
        assert!(
            orch_proto::error::MAX_ERROR_MESSAGE_BYTES <= store::request_keys::MAX_RESULT_BYTES
        );
    }
    let conflict = ErrorBody::from_domain(&pending_error(goal, running), Execution::Completed);
    Ok(Some(conflict.message.as_str().to_owned()))
}

fn pending_error(goal: &str, pending: Vec<String>) -> DomainError {
    DomainError::GoalHasPendingTasks {
        id: goal.to_owned(),
        count: pending.len(),
        summary: pending.join(", "),
    }
}

fn assignee_of(goal: &Goal) -> Option<&str> {
    goal.assignee.as_deref().filter(|id| !id.is_empty())
}

/// A deleted agent, or a peer's, has no row here and changes nothing. A flag
/// already in the wanted state writes no new revision.
fn set_autonomous(unit: &mut dyn UnitOfWork, agent: &str, enabled: bool) -> store::Result<()> {
    if let Some(row) = unit.get(EntityKind::Agent, agent)?
        && let Entity::Agent(mut agent) = row.entity
        && agent.autonomous != Some(enabled)
    {
        agent.autonomous = Some(enabled);
        unit.update(Entity::Agent(agent), row.revision)?;
    }
    Ok(())
}

/// As 1.0: the agent stays autonomous while another of its goals is active.
fn end_autonomy_after_last_goal(unit: &mut dyn UnitOfWork, agent: &str) -> store::Result<()> {
    let filter = Filter::Goals {
        status: Some(GoalStatus::Active),
    };
    let mut page = PageRequest::default();
    loop {
        let next = unit.list(&filter, &page)?;
        if next.items.iter().any(|row| {
            matches!(&row.entity, Entity::Goal(goal) if goal.assignee.as_deref() == Some(agent))
        }) {
            return Ok(());
        }
        let Some(cursor) = next.next_cursor else {
            break;
        };
        page.cursor = Some(cursor);
    }
    set_autonomous(unit, agent, false)
}

fn reply(goal: &Goal, revision: store::Revision) -> Result<String, Refusal> {
    let revision = Revision::new(revision.get()).ok_or(StoreError::Unrepresentable)?;
    serde_json::to_string(&Versioned {
        entity: goal,
        revision,
    })
    .map_err(|_| StoreError::Unrepresentable.into())
}
