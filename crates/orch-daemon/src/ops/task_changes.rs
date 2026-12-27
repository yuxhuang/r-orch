//! Task field edits for the inactive joined writer.

use orch_core::clock::Clock;
use orch_core::store::{self, Entity, EntityKind, Filter, PageRequest, StoreError, UnitOfWork};
use orch_domain::{Task, TaskStatus};
use orch_engine::task_service::UpdateTaskFields;
use orch_infra::{clock::SystemClock, storage::fs_utils::check_definition_write_size};
use orch_proto::bounded::Id;
use orch_proto::error::{ErrorBody, Execution};
use orch_proto::ops::{
    Request,
    args::{DefinitionInput, MutationKind},
};
use orch_proto::v3::revision::{Revision, Versioned};
use serde_json::Value;

use super::authored::{definition_candidate, parse_document, task_authored};
use super::protocol3::refuse;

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
    Fields(UpdateTaskFields),
    Definition(DefinitionInput, Result<Value, ErrorBody>),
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
                (
                    args.id.clone(),
                    Edit::Fields(UpdateTaskFields {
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
                    }),
                )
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
            _ => return None,
        };
        Some(Self { id, edit })
    }

    pub(super) fn apply(
        self,
        unit: &mut dyn UnitOfWork,
        expected: Option<Revision>,
    ) -> Result<String, EditError> {
        let id = self.id.as_str();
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
        let Entity::Task(mut task) = row.entity else {
            return Err(StoreError::Unrepresentable.into());
        };
        match self.edit {
            Edit::Assign(assignee) => task.assignee = local_assignee(unit, assignee.as_str())?,
            Edit::Fields(fields) => update_fields(&mut task, fields)?,
            Edit::Definition(definition, input) => {
                let fields = task_definition(&task, &definition, &input?)?;
                let before = task.clone();
                update_fields(&mut task, fields)?;
                if task == before {
                    return reply(&task, row.revision);
                }
                check_definition_write_size(task.as_ref()).map_err(super::service_error)?;
            }
        }
        task.updated_at = SystemClock.now_iso();
        let written = unit.update(Entity::Task(task), row.revision)?;
        let Entity::Task(task) = written.entity else {
            return Err(StoreError::Unrepresentable.into());
        };
        reply(&task, written.revision)
    }
}

fn reply(task: &Task, revision: store::Revision) -> Result<String, EditError> {
    let revision = Revision::new(revision.get()).ok_or(StoreError::Unrepresentable)?;
    serde_json::to_string(&Versioned {
        entity: task,
        revision,
    })
    .map_err(|_| StoreError::Unrepresentable.into())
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
            return Err(refuse(&format!(
                "Unknown agent: \"{assignee}\". Use an agent ID (agt_xxx) or an exact agent name."
            ))
            .into());
        };
        page.cursor = Some(next);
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
