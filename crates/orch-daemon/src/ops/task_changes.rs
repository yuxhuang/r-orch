//! Task changes for the inactive joined writer: creation, field edits, the
//! review decisions, retry and deletion. None of them starts, stops or leases
//! anything. `task.cancel` ends a run and lives in the engine.

use orch_core::clock::Clock;
use orch_core::ids::IdGenerator;
use orch_core::store::{
    self, Entity, EntityKind, Filter, PageRequest, Principal, StoreError, UnitOfWork,
};
use orch_domain::{
    AWAITING_APPROVAL_LABEL, Agent, DomainError, Task, TaskStatus, can_transition, default_config,
};
use orch_engine::task_service::UpdateTaskFields;
use orch_infra::{
    clock::SystemClock,
    storage::{Paths, fs_utils::check_definition_write_size, remote::RemoteAgentDirectory},
};
use orch_proto::bounded::Id;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::{
    Request,
    args::{DefinitionInput, MutationKind, TaskCreateArgs},
};
use orch_proto::v3::revision::{Revision, Versioned};
use serde::de::DeserializeOwned;
use serde_json::Value;

use super::authored::{definition_candidate, parse_document, task_authored};
use super::protocol3::refuse;

const LEASED: &str = "stop or cancel it first";

const AUTHORED: &[&str] = &["title", "description", "priority", "labels"];
const READ_ONLY: &[&str] = &[
    "id",
    "status",
    "assignee",
    "depends_on",
    "created_at",
    "updated_at",
    "attempts",
    "max_attempts",
    "workspace_mode",
    "workspace",
    "proof",
    "review_criteria",
    "review_results",
    "scope",
    "feedback",
    "goalId",
    "attachments",
];

pub(super) enum EditError {
    Store(StoreError),
    Refused(ErrorBody),
}

impl From<StoreError> for EditError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl From<ErrorBody> for EditError {
    fn from(error: ErrorBody) -> Self {
        Self::Refused(error)
    }
}

enum Edit {
    Assign(Id),
    AssignPeer(Id, Result<PeerMatches, ErrorBody>),
    Fields(UpdateTaskFields),
    Definition(DefinitionInput, Result<Value, ErrorBody>),
    /// Release a task held for approval, else `review → done`.
    Approve,
    ReviewComplete,
    Reject(Option<String>),
    Retry,
    Delete,
}

#[derive(Clone, Default)]
struct PeerMatches {
    by_id: Option<String>,
    by_name: Option<String>,
}

impl PeerMatches {
    fn find(agents: Vec<(Agent, Option<String>)>, input: &str) -> Self {
        let mut matches = Self::default();
        for (agent, _) in agents {
            if matches.by_id.is_none() && agent.id == input {
                matches.by_id = Some(agent.id.clone());
            }
            if matches.by_name.is_none() && agent.name == input {
                matches.by_name = Some(agent.id);
            }
            if matches.by_id.is_some() && matches.by_name.is_some() {
                break;
            }
        }
        matches
    }
}

pub(super) struct LocalTaskChange {
    id: Id,
    edit: Edit,
}

impl LocalTaskChange {
    pub(super) async fn prepare(request: &Request) -> Option<Self> {
        let (id, edit) = match request {
            // An address containing @ belongs to peer resolution, even if a
            // local row has the same spelling. Never offer it to the writer.
            Request::TaskAssign(args) if !args.agent_id.contains('@') => {
                (args.id.clone(), Edit::Assign(args.agent_id.clone()))
            }
            Request::TaskUpdateFields(args)
                if args
                    .attachments
                    .as_ref()
                    .is_none_or(|paths| paths.is_empty()) =>
            {
                (args.id.clone(), Edit::Fields(fields_from_args(args)))
            }
            Request::TaskDefinitionApply(args)
                if args.definition.input.input_transfer.is_none() =>
            {
                let input = &args.definition.input;
                // Only the new-key callback may use this result. A malformed
                // replacement body must still lose to an existing key conflict.
                let document = match &input.document {
                    Some(text) => parse_document(input.format, text.as_bytes()).await,
                    None => Err(refuse("supply exactly one document or input_transfer")),
                };
                (
                    args.id.clone(),
                    Edit::Definition(args.definition.clone(), document),
                )
            }
            Request::TaskApprove(args) => (args.id.clone(), Edit::Approve),
            Request::TaskReviewComplete(args) => (args.id.clone(), Edit::ReviewComplete),
            Request::TaskReject(args) => (
                args.id.clone(),
                Edit::Reject(args.feedback.clone().map(|value| value.into_inner())),
            ),
            Request::TaskRetry(args) => (args.id.clone(), Edit::Retry),
            Request::TaskDelete(args) => (args.id.clone(), Edit::Delete),
            _ => return None,
        };
        Some(Self { id, edit })
    }

    /// An inactive complete assignment. The caller supplies its served project
    /// paths after admission and calls this before asking W0 for the writer.
    /// W0 must check the key before applying even a failed observation.
    pub(super) async fn prepare_complete_assignment(
        request: &Request,
        paths: &Paths,
    ) -> Option<Self> {
        let Request::TaskAssign(args) = request else {
            return None;
        };
        let assignee = args.agent_id.clone();
        let edit = if assignee.contains('@') {
            let peers = observe_assignee(paths, assignee.as_str()).await;
            Edit::AssignPeer(assignee, peers)
        } else {
            Edit::Assign(assignee)
        };
        Some(Self {
            id: args.id.clone(),
            edit,
        })
    }

    pub(super) fn transferred_definition(
        id: Id,
        definition: DefinitionInput,
        document: Result<Value, ErrorBody>,
    ) -> Self {
        Self {
            id,
            edit: Edit::Definition(definition, document),
        }
    }

    pub(super) fn apply(
        self,
        unit: &mut dyn UnitOfWork,
        expected: Option<Revision>,
    ) -> Result<String, EditError> {
        let id = self.id.as_str();
        let (mut task, revision) = current_task(unit, id, expected)?;
        match self.edit {
            Edit::Assign(assignee) => task.assignee = local_assignee(unit, assignee.as_str())?,
            Edit::AssignPeer(assignee, peers) => {
                task.assignee = Some(peer_assignee(unit, assignee.as_str(), peers?)?);
            }
            Edit::Fields(fields) => update_fields(&mut task, fields)?,
            Edit::Definition(definition, input) => {
                let fields = task_definition(&task, &definition, &input?)?;
                let before = task.clone();
                update_fields(&mut task, fields)?;
                if task == before {
                    return Ok(reply(&task, revision)?);
                }
                check_definition_write_size(task.as_ref()).map_err(super::service_error)?;
            }
            Edit::Approve => {
                require_unleased(unit, id)?;
                if task.status == TaskStatus::Todo && task.awaits_approval() {
                    task.labels.retain(|label| label != AWAITING_APPROVAL_LABEL);
                } else {
                    transition(&mut task, TaskStatus::Done)?;
                }
            }
            Edit::ReviewComplete => {
                require_unleased(unit, id)?;
                transition(&mut task, TaskStatus::Done)?;
            }
            Edit::Reject(feedback) => {
                require_unleased(unit, id)?;
                if task.status != TaskStatus::Review {
                    return Err(invalid_transition(&task, TaskStatus::Todo).into());
                }
                task.status = TaskStatus::Todo;
                task.attempts = 0;
                task.feedback = feedback;
            }
            Edit::Retry => {
                require_unleased(unit, id)?;
                if !matches!(task.status, TaskStatus::Failed | TaskStatus::Cancelled) {
                    return Err(invalid_transition(&task, TaskStatus::Todo).into());
                }
                task.status = TaskStatus::Todo;
                task.attempts = 0;
            }
            Edit::Delete => {
                // 1.0 refuses a running task; a standing lease is that too.
                if task.status == TaskStatus::InProgress || unit.get_lease(id)?.is_some() {
                    return Err(refuse("Cannot delete a running task. Cancel it first.").into());
                }
                unit.delete_retry(id)?;
                unit.delete(EntityKind::Task, id, revision)?;
                return Ok("null".to_owned());
            }
        }
        task.updated_at = SystemClock.now_iso();
        let written = unit.update(Entity::Task(task), revision)?;
        let Entity::Task(task) = written.entity else {
            return Err(StoreError::Unrepresentable.into());
        };
        Ok(reply(&task, written.revision)?)
    }
}

fn current_task(
    unit: &dyn UnitOfWork,
    id: &str,
    expected: Option<Revision>,
) -> Result<(Box<Task>, store::Revision), EditError> {
    let row = unit.get(EntityKind::Task, id)?;
    let actual = row.as_ref().map(|row| row.revision);
    if let Some(expected) = expected {
        let expected: store::Revision = serde_json::from_value(Value::from(expected.get()))
            .map_err(|_| refuse("revision is out of range"))?;
        if actual != Some(expected) {
            return Err(StoreError::StaleRevision {
                kind: EntityKind::Task,
                id: id.to_owned(),
                expected,
                actual,
            }
            .into());
        }
    }
    let row = row.ok_or_else(|| {
        ErrorBody::from_domain(
            &orch_domain::DomainError::TaskNotFound(id.to_owned()),
            Execution::NotExecuted,
        )
    })?;
    let Entity::Task(task) = row.entity else {
        return Err(StoreError::Unrepresentable.into());
    };
    Ok((task, row.revision))
}

fn fields_from_args(args: &orch_proto::ops::args::TaskUpdateFieldsArgs) -> UpdateTaskFields {
    UpdateTaskFields {
        title: args.title.clone().map(|value| value.into_inner()),
        description: args.description.clone().map(|value| value.into_inner()),
        priority: args.priority,
        labels: args.labels.clone().map(|labels| {
            labels
                .into_inner()
                .into_iter()
                .map(|label| label.into_inner())
                .collect()
        }),
        attachments: None,
    }
}

pub(super) fn attached_edit(
    unit: &dyn UnitOfWork,
    args: &orch_proto::ops::args::TaskUpdateFieldsArgs,
    expected: Option<Revision>,
    names: Vec<String>,
) -> Result<(Box<Task>, store::Revision), EditError> {
    require_own_lease(unit)?;
    let (mut task, revision) = current_task(unit, args.id.as_str(), expected)?;
    update_fields(&mut task, fields_from_args(args))?;
    let mut existing = task.attachments.take().unwrap_or_default();
    for name in &names {
        if existing
            .iter()
            .any(|old| old.to_lowercase() == name.to_lowercase())
        {
            return Err(refuse(&format!("Attachment already exists: {name}")).into());
        }
    }
    existing.extend(names);
    task.attachments = Some(existing);
    task.updated_at = SystemClock.now_iso();
    Ok((task, revision))
}

/// The 1.0 entity with its revision.
pub(super) fn reply(task: &Task, revision: store::Revision) -> Result<String, StoreError> {
    let revision = Revision::new(revision.get()).ok_or(StoreError::Unrepresentable)?;
    serde_json::to_string(&Versioned {
        entity: task,
        revision,
    })
    .map_err(|_| StoreError::Unrepresentable)
}

fn local_assignee(unit: &dyn UnitOfWork, assignee: &str) -> Result<Option<String>, EditError> {
    if assignee.is_empty() {
        return Ok(None);
    }
    if assignee.starts_with("agt_") {
        return match unit.get(EntityKind::Agent, assignee)?.map(|row| row.entity) {
            Some(Entity::Agent(agent)) if agent.remote.is_none() => Ok(Some(agent.id)),
            _ => Err(refuse(&format!(
                "Unknown agent ID: \"{assignee}\". No agent with this ID exists."
            ))
            .into()),
        };
    }
    local_agent_named(unit, assignee)?.map(Some).ok_or_else(|| {
        refuse(&format!(
            "Unknown agent: \"{assignee}\". Use an agent ID (agt_xxx) or an exact agent name."
        ))
        .into()
    })
}

async fn observe_assignee(paths: &Paths, assignee: &str) -> Result<PeerMatches, ErrorBody> {
    RemoteAgentDirectory::new(paths.clone())
        .observe()
        .await
        .map(|agents| PeerMatches::find(agents, assignee))
        .map_err(|_| {
            ErrorBody::new(
                ErrorCode::General,
                "remote agents could not be read",
                Execution::NotExecuted,
            )
        })
}

fn peer_assignee(
    unit: &dyn UnitOfWork,
    assignee: &str,
    matches: PeerMatches,
) -> Result<String, EditError> {
    if let Some(id) = matches.by_id {
        return Ok(id);
    }
    local_agent_named(unit, assignee)?
        .or(matches.by_name)
        .ok_or_else(|| refuse(&format!("Unknown remote agent: {assignee}")).into())
}

fn local_agent_named(unit: &dyn UnitOfWork, assignee: &str) -> store::Result<Option<String>> {
    // The file service takes the first exact match in index order. The
    // port's default agent order is stored position.
    let mut page = PageRequest::default();
    loop {
        let agents = unit.list(&Filter::Agents, &page)?;
        for row in agents.items {
            if let Entity::Agent(agent) = row.entity
                && agent.name == assignee
                && agent.remote.is_none()
                && !agent.id.contains('@')
            {
                return Ok(Some(agent.id));
            }
        }
        let Some(next) = agents.next_cursor else {
            return Ok(None);
        };
        page.cursor = Some(next);
    }
}

/// A standing lease, expired or not, refuses the decision: only cancellation
/// may act on a task some run still holds.
fn require_unleased(unit: &dyn UnitOfWork, task: &str) -> Result<(), EditError> {
    if unit.get_lease(task)?.is_some() {
        return Err(ErrorBody::new(ErrorCode::Conflict, LEASED, Execution::NotExecuted).into());
    }
    Ok(())
}

/// Admission judged the lease the server knew of. A task caller writes only
/// while that lease is still the stored one.
fn require_own_lease(unit: &dyn UnitOfWork) -> Result<(), StoreError> {
    let Principal::Task {
        task,
        run,
        lineage,
        epoch,
        ..
    } = &unit.caller().principal
    else {
        return Ok(());
    };
    let held = unit.get_lease(task)?.is_some_and(|lease| {
        lease.run == *run && lease.lineage == *lineage && lease.epoch == *epoch
    });
    if held {
        Ok(())
    } else {
        Err(StoreError::StaleEpoch)
    }
}

fn invalid_transition(task: &Task, to: TaskStatus) -> ErrorBody {
    ErrorBody::from_domain(
        &DomainError::InvalidTransition {
            task_id: task.id.clone(),
            from: task.status,
            to,
        },
        Execution::NotExecuted,
    )
}

fn transition(task: &mut Task, to: TaskStatus) -> Result<(), ErrorBody> {
    if !can_transition(task.status, to) {
        return Err(invalid_transition(task, to));
    }
    task.status = to;
    Ok(())
}

/// A stored setting, or `default` when the project never set it.
pub(super) fn setting<T, E>(unit: &dyn UnitOfWork, name: &str, default: T) -> Result<T, E>
where
    T: DeserializeOwned,
    E: From<StoreError> + From<ErrorBody>,
{
    let Some(row) = unit.get(EntityKind::Config, name)? else {
        return Ok(default);
    };
    if let Entity::Config(entry) = row.entity
        && let Ok(value) = serde_json::from_str(&entry.value)
    {
        return Ok(value);
    }
    Err(ErrorBody::new(
        ErrorCode::General,
        &format!("the stored setting {name} is not valid"),
        Execution::NotExecuted,
    )
    .into())
}

/// Ids drawn before a creation gives up on a colliding generator.
const ID_ATTEMPTS: usize = 9;

/// `task.create` inside the local cut.
#[derive(Clone)]
pub(super) struct LocalTaskCreate {
    args: TaskCreateArgs,
    peers: Option<Result<PeerMatches, ErrorBody>>,
}

impl LocalTaskCreate {
    /// `None` for a request outside the cut: attachments, a peer assignee and
    /// the labels reserved for worker mirrors.
    pub(super) fn prepare(request: &Request, allow_peer: bool) -> Option<Self> {
        let Request::TaskCreate(args) = request else {
            return None;
        };
        if args
            .attachments
            .as_ref()
            .is_some_and(|paths| !paths.is_empty())
        {
            return None;
        }
        Self::with_assignee(args, allow_peer)
    }

    pub(super) fn with_assignee(args: &TaskCreateArgs, allow_peer: bool) -> Option<Self> {
        let reserved = args.labels.as_ref().is_some_and(|labels| {
            labels.iter().any(|label| {
                label.as_str().starts_with("remote-ctl:") || label.as_str().starts_with("exec:")
            })
        });
        let peer = args
            .assignee
            .as_ref()
            .is_some_and(|id| id.as_str().contains('@'));
        (!reserved && (!peer || allow_peer)).then(|| Self {
            args: args.clone(),
            peers: None,
        })
    }

    /// Gather only a qualified assignee's remote facts. The writer decides
    /// whether to use the result after key replay and task validation.
    pub(super) async fn observe_peer(&mut self, paths: Option<&Paths>) {
        if let Some((paths, assignee)) = paths.zip(self.args.assignee.as_ref())
            && assignee.as_str().contains('@')
        {
            self.peers = Some(observe_assignee(paths, assignee.as_str()).await);
        }
    }

    /// The 1.0 rules in 1.0 order, every fact read in this unit.
    pub(super) fn apply(
        self,
        unit: &mut dyn UnitOfWork,
        ids: &dyn IdGenerator,
    ) -> Result<String, EditError> {
        self.apply_with_names(unit, ids, Vec::new())
            .map(|(_, reply)| reply)
    }

    pub(super) fn prepare_task(
        self,
        unit: &dyn UnitOfWork,
        names: Vec<String>,
    ) -> Result<Task, EditError> {
        require_own_lease(unit)?;
        let Self { args, peers } = self;
        let title = args.title.as_str().trim().to_owned();
        if title.is_empty() {
            return Err(refuse("Task title is required").into());
        }
        let defaults = default_config().defaults.task;
        let priority = match args.priority {
            Some(priority) => priority,
            None => setting::<_, EditError>(unit, "defaults.task.priority", defaults.priority)?,
        };
        if !(1..=4).contains(&priority) {
            return Err(refuse("Priority must be an integer between 1 and 4").into());
        }
        let depends_on: Vec<String> = args.depends_on.map_or_else(Vec::new, |list| {
            list.into_inner()
                .into_iter()
                .map(|id| id.into_inner())
                .collect()
        });
        let mut missing = Vec::new();
        for dependency in &depends_on {
            if unit.get(EntityKind::Task, dependency)?.is_none() {
                missing.push(dependency.as_str());
            }
        }
        if !missing.is_empty() {
            return Err(refuse(&format!(
                "Unknown depends_on task ID(s): {}",
                missing.join(", ")
            ))
            .into());
        }
        let assignee = match (&args.assignee, peers) {
            (Some(assignee), Some(peers)) => Some(peer_assignee(unit, assignee.as_str(), peers?)?),
            (Some(assignee), None) => local_assignee(unit, assignee.as_str())?,
            (None, _) => None,
        };
        let max_attempts = match args.max_attempts {
            Some(attempts) => attempts,
            None => {
                setting::<_, EditError>(unit, "defaults.task.max_attempts", defaults.max_attempts)?
            }
        };
        let now = SystemClock.now_iso();
        Ok(Task {
            id: String::new(),
            title,
            description: args
                .description
                .as_ref()
                .map_or("", |text| text.as_str().trim())
                .to_owned(),
            status: TaskStatus::Todo,
            priority,
            assignee,
            labels: args.labels.map_or_else(Vec::new, |labels| {
                labels
                    .into_inner()
                    .into_iter()
                    .map(|label| label.into_inner())
                    .collect()
            }),
            depends_on,
            created_at: now.clone(),
            updated_at: now,
            attempts: 0,
            max_attempts,
            workspace_mode: args.workspace_mode,
            workspace: None,
            proof: None,
            review_criteria: args.review_criteria.map(|criteria| criteria.into_inner()),
            review_results: None,
            scope: args.scope.map(|scope| {
                scope
                    .into_inner()
                    .into_iter()
                    .map(|path| path.into_inner())
                    .collect()
            }),
            feedback: None,
            goal_id: args.goal_id.map(|id| id.into_inner()),
            attachments: (!names.is_empty()).then_some(names),
        })
    }

    pub(super) fn apply_with_names(
        self,
        unit: &mut dyn UnitOfWork,
        ids: &dyn IdGenerator,
        names: Vec<String>,
    ) -> Result<(String, String), EditError> {
        let mut task = self.prepare_task(unit, names)?;
        // The store refuses a taken id before it writes, so the same unit can
        // try another.
        let mut drawn = 0;
        let written = loop {
            drawn += 1;
            task.id = ids.generate("tsk");
            match unit.create(Entity::Task(Box::new(task.clone()))) {
                Err(StoreError::AlreadyExists { .. } | StoreError::IdAlias { .. })
                    if drawn < ID_ATTEMPTS => {}
                other => break other?,
            }
        };
        let Entity::Task(task) = written.entity else {
            return Err(StoreError::Unrepresentable.into());
        };
        Ok((task.id.clone(), reply(&task, written.revision)?))
    }
}

fn remote_controlled(task: &Task) -> bool {
    task.labels
        .iter()
        .any(|label| label.starts_with("remote-ctl:"))
}

fn update_fields(task: &mut Task, fields: UpdateTaskFields) -> Result<(), ErrorBody> {
    if let Some(title) = fields.title {
        if title.trim().is_empty() {
            return Err(refuse("Task title cannot be empty"));
        }
        task.title = title.trim().to_owned();
    }
    if let Some(description) = fields.description {
        task.description = if remote_controlled(task) {
            description
        } else {
            description.trim().to_owned()
        };
    }
    if let Some(priority) = fields.priority {
        if !(1..=4).contains(&priority) {
            return Err(refuse("Priority must be an integer between 1 and 4"));
        }
        task.priority = priority;
    }
    if let Some(labels) = fields.labels {
        task.labels = labels;
    }
    Ok(())
}

#[derive(serde::Deserialize)]
struct AuthoredFields {
    title: String,
    description: String,
    priority: i64,
    #[serde(default)]
    labels: Vec<String>,
}

fn task_definition(
    task: &Task,
    definition: &DefinitionInput,
    input: &Value,
) -> Result<UpdateTaskFields, ErrorBody> {
    let authored = task_authored(task);
    let full = serde_json::to_value(task).map_err(|_| refuse("task could not be encoded"))?;
    // Check the authored base and apply RFC 7396 using the same primitives as
    // the file handler. An update may echo an unchanged read-only field.
    let candidate = definition_candidate(&authored, input, definition)?;
    for (key, value) in input
        .as_object()
        .ok_or_else(|| refuse("document root: expected an object"))?
    {
        if AUTHORED.contains(&key.as_str()) {
            continue;
        }
        if !READ_ONLY.contains(&key.as_str()) {
            return Err(refuse(&format!("{key}: unknown field")));
        }
        if definition.kind == MutationKind::Patch || full.get(key) != Some(value) {
            return Err(refuse(&format!("{key}: read-only field")));
        }
    }
    let fields: AuthoredFields = serde_json::from_value(candidate)
        .map_err(|_| refuse("expected title, description, priority and valid labels"))?;
    if fields.title.trim().is_empty() {
        return Err(refuse("title: cannot be blank"));
    }
    if !(1..=4).contains(&fields.priority) {
        return Err(refuse("priority: required integer between 1 and 4"));
    }
    if task.status == TaskStatus::InProgress || remote_controlled(task) {
        return Err(refuse(
            "cannot mutate a running or remote-controlled task definition",
        ));
    }
    if fields
        .labels
        .iter()
        .any(|label| label.starts_with("remote-ctl:") || label.starts_with("exec:"))
    {
        return Err(refuse(
            "labels: remote-ctl: and exec: prefixes are reserved for worker mirrors",
        ));
    }
    // The file service skips normalization only if all authored fields match.
    if fields.title == task.title
        && fields.description == task.description
        && fields.priority == task.priority
        && fields.labels == task.labels
    {
        return Ok(UpdateTaskFields::default());
    }
    Ok(UpdateTaskFields {
        title: Some(fields.title),
        description: Some(fields.description),
        priority: Some(fields.priority),
        labels: Some(fields.labels),
        attachments: None,
    })
}
