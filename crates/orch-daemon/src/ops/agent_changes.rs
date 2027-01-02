//! Inactive owner-only agent edits. W0 admits and settles each change, and the
//! candidate uses only the rows available in its write unit.

use std::future::Future;

use orch_core::ids::IdGenerator;
use orch_core::store::{
    self, Caller, Entity, EntityKind, Filter, PageRequest, Record, StoreError, UnitOfWork,
    WriteWork,
};
use orch_domain::effort::{AgentDiagnostic, agent_effort_diagnostics};
use orch_domain::{
    Agent, AgentConfig, AgentStatus, ApprovalPolicy, DomainError, OrchestratorConfig,
    default_config,
};
use orch_engine::NativeReadError;
use orch_engine::agent_service::{
    AgentService, check_shell_effort, normalize_summary, project_local_capability,
};
use orch_infra::ids::NanoIdGenerator;
use orch_infra::sqlite::WriteAttempt;
use orch_infra::storage::fs_utils::check_definition_write_size;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::Request;
use orch_proto::ops::args::{AgentCreateArgs, AgentUpdateFieldsArgs, DefinitionInput, FieldPatch};
use orch_proto::ops::results;
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::revision::{Revision, Versioned};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use super::{AdmittedChange, Authenticated, OpContext, Served};
use crate::ops::authored::{agent_authored, agent_candidate, definition_document, parse_document};
use crate::ops::invalid;
use crate::ops::protocol3::{Executed, store_error_with_execution};

const REMOTE_AGENT: &str = "id: remote agents cannot be mutated";

/// A refusal authored by this leaf can be returned verbatim once W0 confirms
/// rollback. Storage failures stay classified by W0 and expose no raw detail.
enum ChangeError {
    Storage(StoreError),
    Refused(ErrorBody),
}

type ChangeResult<T> = Result<T, ChangeError>;

impl From<StoreError> for ChangeError {
    fn from(error: StoreError) -> Self {
        Self::Storage(error)
    }
}

impl From<ErrorBody> for ChangeError {
    fn from(error: ErrorBody) -> Self {
        Self::Refused(error)
    }
}

impl From<orch_core::Error> for ChangeError {
    fn from(error: orch_core::Error) -> Self {
        match error {
            orch_core::Error::Domain(error) => {
                Self::Refused(ErrorBody::from_domain(&error, Execution::NotExecuted))
            }
            error => Self::Storage(error.into()),
        }
    }
}

pub(in crate::ops::authorization) async fn run<F>(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    request: &RequestFrame3,
    write: impl FnOnce(Caller, WriteWork) -> F,
) -> Result<Executed, ErrorBody>
where
    F: Future<Output = Result<WriteAttempt, NativeReadError>>,
{
    run_with_staging(served, connection, authenticated, request, None, write).await
}

pub(in crate::ops::authorization) async fn run_with_staging<F>(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    request: &RequestFrame3,
    staging: Option<&super::staging::StagingChanges>,
    write: impl FnOnce(Caller, WriteWork) -> F,
) -> Result<Executed, ErrorBody>
where
    F: Future<Output = Result<WriteAttempt, NativeReadError>>,
{
    let admitted = AdmittedChange::admit(served, connection, authenticated, request)?;
    let expected = request.expected_revision;
    let change = match request.req.clone() {
        Request::AgentCreate(args) => Change::Create(args),
        Request::AgentUpdateFields(args) => Change::Update(args),
        Request::AgentDefinitionApply(args) => {
            // Keep an inline parse refusal for the unit so
            // that W0's key check, including the transfer rule, still wins. An
            // upload takes no key, so it is checked and read before the writer.
            let input = &args.definition.input;
            let document = match (&input.document, &input.input_transfer, staging) {
                (Some(text), None, _) => parse_document(input.format, text.as_str().as_bytes())
                    .await
                    .map_err(super::documents::not_executed),
                (_, Some(_), Some(staging)) => {
                    crate::ops::protocol3::change_key(&admitted.caller, request)?;
                    // 1.0 refuses a peer address before it reads the upload.
                    if args.id.contains('@') {
                        return Err(invalid(REMOTE_AGENT));
                    }
                    let session = connection.session_id;
                    Ok(
                        super::documents::read(staging, session, &admitted.cancelled, input)
                            .await?,
                    )
                }
                _ => Err(invalid("supply an inline definition document")),
            };
            Change::Apply(args.id.into_inner(), args.definition, document)
        }
        Request::AgentEnable(args) => Change::Status(args.id.into_inner(), AgentStatus::Idle),
        Request::AgentDisable(args) => Change::Status(args.id.into_inner(), AgentStatus::Disabled),
        Request::AgentAutonomous(args) => Change::Autonomous(args.id.into_inner(), args.enabled),
        Request::AgentRemove(args) => Change::Remove(args.id.into_inner()),
        _ => return Err(invalid("this operation is not an agent edit")),
    };
    let (refusal, mut refused) = tokio::sync::oneshot::channel();
    let result = admitted
        .run(write, move |unit| match change.apply(unit, expected) {
            Ok(reply) => Ok(reply),
            Err(ChangeError::Storage(error)) => Err(error),
            Err(ChangeError::Refused(error)) => {
                let _ = refusal.send(error);
                Err(StoreError::Unrepresentable)
            }
        })
        .await;
    match result {
        Err(error)
            if error
                == store_error_with_execution(
                    &StoreError::Unrepresentable,
                    Execution::NotExecuted,
                ) =>
        {
            Err(refused.try_recv().unwrap_or(error))
        }
        result => result,
    }
}

enum Change {
    Create(AgentCreateArgs),
    Update(AgentUpdateFieldsArgs),
    Apply(String, DefinitionInput, Result<Value, ErrorBody>),
    Status(String, AgentStatus),
    Autonomous(String, Option<bool>),
    Remove(String),
}

impl Change {
    fn apply(self, unit: &mut dyn UnitOfWork, expected: Option<Revision>) -> ChangeResult<String> {
        match self {
            Self::Create(args) => create(unit, args),
            Self::Update(args) => update_fields(unit, args, expected),
            Self::Apply(id, definition, document) => {
                reject_remote_id(&id)?;
                apply_definition(unit, &id, &definition, &document?, expected)
            }
            Self::Status(id, status) => set_status(unit, &id, expected, status),
            Self::Autonomous(id, enabled) => set_autonomous(unit, &id, expected, enabled),
            Self::Remove(id) => remove(unit, &id, expected),
        }
    }
}

#[cfg(test)]
pub(in crate::ops::authorization) fn standalone_lease_change(
    request: &RequestFrame3,
) -> impl FnOnce(&mut dyn UnitOfWork) -> store::Result<String> + Send + 'static {
    let expected = request.expected_revision;
    let change = match request.req.clone() {
        Request::AgentEnable(args) => Change::Status(args.id.into_inner(), AgentStatus::Idle),
        Request::AgentDisable(args) => Change::Status(args.id.into_inner(), AgentStatus::Disabled),
        Request::AgentAutonomous(args) => Change::Autonomous(args.id.into_inner(), args.enabled),
        Request::AgentRemove(args) => Change::Remove(args.id.into_inner()),
        _ => panic!("the standalone comparator requires a lease-aware agent operation"),
    };
    move |unit| match change.apply(unit, expected) {
        Ok(reply) => Ok(reply),
        Err(ChangeError::Storage(error)) => Err(error),
        Err(ChangeError::Refused(error)) => panic!("the fixture operation was refused: {error:?}"),
    }
}

fn set_status(
    unit: &mut dyn UnitOfWork,
    id: &str,
    expected: Option<Revision>,
    status: AgentStatus,
) -> ChangeResult<String> {
    reject_remote_id(id)?;
    let (mut agent, revision) = current(unit, id, expected)?;
    if unit.get_agent_lease(id)?.is_some() {
        return Err(ErrorBody::new(
            ErrorCode::Conflict,
            "Agent has a standing lease. Stop it first.",
            Execution::NotExecuted,
        )
        .into());
    }
    if agent.status == status && agent.current_task.is_none() {
        return encode_versioned(agent, revision);
    }
    agent.current_task = None;
    agent.status = status;
    encode_updated(unit.update(Entity::Agent(agent), revision)?)
}

fn set_autonomous(
    unit: &mut dyn UnitOfWork,
    id: &str,
    expected: Option<Revision>,
    enabled: Option<bool>,
) -> ChangeResult<String> {
    reject_remote_id(id)?;
    let (mut agent, revision) = current(unit, id, expected)?;
    agent.autonomous = Some(enabled.unwrap_or(!agent.autonomous.unwrap_or(false)));
    encode_updated(unit.update(Entity::Agent(agent), revision)?)
}

fn remove(unit: &mut dyn UnitOfWork, id: &str, expected: Option<Revision>) -> ChangeResult<String> {
    reject_remote_id(id)?;
    let (_, revision) = current(unit, id, expected)?;
    if unit.get_agent_lease(id)?.is_some() {
        return Err(invalid("Cannot remove a running agent. Stop it first.").into());
    }
    unit.delete(EntityKind::Agent, id, revision)?;
    Ok("null".into())
}

fn encode_updated(row: Record) -> ChangeResult<String> {
    let Entity::Agent(agent) = row.entity else {
        return Err(StoreError::Unrepresentable.into());
    };
    encode_versioned(agent, row.revision)
}

fn encode_versioned(agent: Box<Agent>, revision: store::Revision) -> ChangeResult<String> {
    serde_json::to_string(&versioned(agent, revision))
        .map_err(|_| StoreError::Unrepresentable.into())
}

fn versioned(mut agent: Box<Agent>, revision: store::Revision) -> Versioned<Box<Agent>> {
    project_local_capability(&mut agent);
    Versioned {
        entity: agent,
        revision: Revision::new(revision.get()).expect("stored revisions are positive"),
    }
}

fn create(unit: &mut dyn UnitOfWork, args: AgentCreateArgs) -> ChangeResult<String> {
    let name = args.name.as_str().trim();
    if name.is_empty() {
        return Err(invalid("Agent name is required").into());
    }
    let mut project = project_config(unit)?;
    let defaults = &mut project.defaults.agent;
    defaults.adapter = setting(
        unit,
        "defaults.agent.adapter",
        std::mem::take(&mut defaults.adapter),
    )?;
    defaults.approval_policy = setting(
        unit,
        "defaults.agent.approval_policy",
        defaults.approval_policy,
    )?;
    defaults.max_turns = setting(unit, "defaults.agent.max_turns", defaults.max_turns)?;
    defaults.timeout_ms = setting(unit, "defaults.agent.timeout_ms", defaults.timeout_ms)?;
    defaults.stall_timeout_ms = setting(
        unit,
        "defaults.agent.stall_timeout_ms",
        defaults.stall_timeout_ms,
    )?;
    let adapter = match args.adapter.as_str().trim() {
        "" => defaults.adapter.clone(),
        given => given.to_owned(),
    };
    let is_shell = adapter == "shell";
    let command = args
        .command
        .map(|text| text.as_str().trim().to_owned())
        .filter(|text| !text.is_empty());
    require_shell_command(&adapter, command.as_deref())?;
    require_unique_name(
        unit,
        name,
        None,
        &format!("Agent \"{name}\" already exists"),
    )?;
    let mut agent = Agent {
        id: NanoIdGenerator::new().generate("agt"),
        name: name.to_owned(),
        adapter,
        role: args.role.map(|text| text.into_inner()),
        config: AgentConfig {
            command,
            model: args
                .model
                .map(|model| model.into_inner())
                .filter(|_| !is_shell),
            effort: args.effort,
            approval_policy: Some(args.approval_policy.unwrap_or(if is_shell {
                ApprovalPolicy::Auto
            } else {
                defaults.approval_policy
            })),
            max_turns: Some(args.max_turns.unwrap_or(defaults.max_turns)),
            timeout_ms: Some(args.timeout_ms.unwrap_or(defaults.timeout_ms)),
            stall_timeout_ms: Some(args.stall_timeout_ms.unwrap_or(defaults.stall_timeout_ms)),
            env: args.env.map(|entries| {
                entries
                    .into_inner()
                    .into_iter()
                    .map(|entry| (entry.name.into_inner(), entry.value.into_inner()))
                    .collect()
            }),
            system_prompt: args.system_prompt.map(|text| text.into_inner()),
            workspace_mode: args.workspace_mode,
            skills: args.skills.map(|skills| {
                skills
                    .into_inner()
                    .into_iter()
                    .map(|skill| skill.into_inner())
                    .collect()
            }),
            prompt_mode: args.prompt_mode,
            role_summary: args
                .role_summary
                .as_ref()
                .map(|text| normalize_summary(text.as_str()))
                .transpose()?,
        },
        status: AgentStatus::Idle,
        current_task: None,
        autonomous: None,
        stats: Default::default(),
        last_error: None,
        capabilities: Vec::new(),
        remote: None,
    };
    let diagnostics = validate(&project, &mut agent, None)?;
    reply(unit.create(Entity::Agent(Box::new(agent)))?, diagnostics)
}

fn update_fields(
    unit: &mut dyn UnitOfWork,
    args: AgentUpdateFieldsArgs,
    expected: Option<Revision>,
) -> ChangeResult<String> {
    let id = args.id.as_str();
    reject_remote_id(id)?;
    let (mut agent, revision) = current(unit, id, expected)?;
    let was_shell = agent.adapter == "shell";
    let stored_shell_effort = was_shell.then_some(agent.config.effort).flatten();
    if let Some(adapter) = args.adapter {
        agent.adapter = adapter.as_str().trim().to_owned();
    }
    if agent.adapter.is_empty() {
        return Err(invalid("Agent adapter cannot be empty").into());
    }
    let entering_shell = agent.adapter == "shell" && !was_shell;
    if let Some(command) = args.command {
        agent.config.command =
            Some(command.as_str().trim().to_owned()).filter(|text| !text.is_empty());
    }
    require_shell_command(&agent.adapter, agent.config.command.as_deref())?;
    if let Some(summary) = args.role_summary {
        agent.config.role_summary = field_patch(summary)
            .as_ref()
            .map(|text| normalize_summary(text.as_str()))
            .transpose()?;
    }
    let name = args
        .name
        .as_ref()
        .map_or(agent.name.as_str(), |name| name.as_str());
    if name.trim().is_empty() {
        return Err(invalid("Agent name cannot be empty").into());
    }
    require_unique_name(
        unit,
        name.trim(),
        Some(id),
        &format!("Agent \"{name}\" already exists"),
    )?;
    if args.name.is_some() {
        agent.name = name.trim().to_owned();
    }
    if let Some(role) = args.role {
        agent.role = Some(role.into_inner()).filter(|text| !text.is_empty());
    }
    if let Some(model) = args.model {
        agent.config.model = field_patch(model)
            .map(|model| model.into_inner())
            .filter(|model| !model.is_empty());
    }
    if let Some(effort) = args.effort {
        agent.config.effort = field_patch(effort);
    }
    if let Some(mode) = args.prompt_mode {
        agent.config.prompt_mode = field_patch(mode);
    }
    if entering_shell {
        agent.config.model = None;
    }
    if let Some(policy) = args
        .approval_policy
        .or(entering_shell.then_some(ApprovalPolicy::Auto))
    {
        agent.config.approval_policy = Some(policy);
    }
    let diagnostics = validate(&project_config(unit)?, &mut agent, stored_shell_effort)?;
    reply(unit.update(Entity::Agent(agent), revision)?, diagnostics)
}

fn apply_definition(
    unit: &mut dyn UnitOfWork,
    id: &str,
    definition: &DefinitionInput,
    document: &Value,
    expected: Option<Revision>,
) -> ChangeResult<String> {
    let (current, revision) = current(unit, id, expected)?;
    if current.status == AgentStatus::Running {
        return Err(invalid("cannot mutate a running or remote agent definition").into());
    }
    if let Some(digest) = &definition.base_digest
        && *digest != definition_document(&agent_authored(&current))?.digest
    {
        return Err(ErrorBody::new(
            ErrorCode::Conflict,
            "authored definition changed; fetch it again before applying",
            Execution::NotExecuted,
        )
        .into());
    }

    let mut shown = current.clone();
    project_local_capability(&mut shown);
    let full = serde_json::to_value(&shown).map_err(|_| invalid("agent could not be encoded"))?;
    let definition = agent_candidate(&full, document, definition.kind)?;
    let mut candidate = current.clone();
    candidate.name = definition["name"]
        .as_str()
        .expect("validated name")
        .to_owned();
    candidate.adapter = definition["adapter"]
        .as_str()
        .expect("validated adapter")
        .to_owned();
    candidate.role = definition["role"].as_str().map(str::to_owned);
    candidate.config = serde_json::from_value(definition["config"].clone())
        .map_err(|_| invalid("config: invalid definition"))?;
    check_definition_write_size(&candidate)?;
    require_unique_name(
        unit,
        candidate.name.trim(),
        Some(id),
        "name: another agent already has this name",
    )?;
    require_shell_command(
        candidate.adapter.trim(),
        candidate.config.command.as_deref(),
    )?;
    if candidate.config.max_turns == Some(0)
        || candidate.config.timeout_ms == Some(0)
        || candidate.config.stall_timeout_ms == Some(0)
    {
        return Err(invalid("config: runtime limits must be positive").into());
    }
    if let Some(summary) = candidate.config.role_summary.as_deref() {
        candidate.config.role_summary = Some(normalize_summary(summary)?);
    }
    if candidate == current {
        let diagnostics = agent_effort_diagnostics(std::slice::from_ref(current.as_ref()));
        return encode_reply(current, revision, diagnostics);
    }
    candidate.name = candidate.name.trim().to_owned();
    candidate.adapter = candidate.adapter.trim().to_owned();
    if candidate.adapter == "shell" {
        candidate.config.command = candidate
            .config
            .command
            .take()
            .map(|command| command.trim().to_owned());
        candidate.config.model = None;
    }
    let stored_shell_effort = (current.adapter == "shell")
        .then_some(current.config.effort)
        .flatten();
    let diagnostics = validate(&project_config(unit)?, &mut candidate, stored_shell_effort)?;
    if candidate == current {
        return encode_reply(current, revision, diagnostics);
    }
    reply(
        unit.update(Entity::Agent(candidate), revision)?,
        diagnostics,
    )
}

fn current(
    unit: &dyn UnitOfWork,
    id: &str,
    expected: Option<Revision>,
) -> ChangeResult<(Box<Agent>, store::Revision)> {
    let row = unit.get(EntityKind::Agent, id)?;
    let actual = row.as_ref().map(|row| row.revision);
    if let Some(expected) = expected
        && Some(expected.get()) != actual.map(store::Revision::get)
    {
        return Err(StoreError::StaleRevision {
            kind: EntityKind::Agent,
            id: id.to_owned(),
            expected: serde_json::from_value(Value::from(expected.get()))
                .map_err(|_| StoreError::Unrepresentable)?,
            actual,
        }
        .into());
    }
    let row =
        row.ok_or_else(|| orch_core::Error::Domain(DomainError::AgentNotFound(id.to_owned())))?;
    let Entity::Agent(agent) = row.entity else {
        return Err(StoreError::Unrepresentable.into());
    };
    if agent.remote.is_some() {
        return Err(invalid("Remote agents cannot be mutated locally").into());
    }
    Ok((agent, row.revision))
}

fn require_unique_name(
    unit: &dyn UnitOfWork,
    name: &str,
    own: Option<&str>,
    message: &str,
) -> ChangeResult<()> {
    let mut page = PageRequest::default();
    loop {
        let rows = unit.list(&Filter::Agents, &page)?;
        if rows.items.into_iter().any(|row| {
            matches!(row.entity, Entity::Agent(agent) if agent.name == name && Some(agent.id.as_str()) != own)
        }) {
            return Err(invalid(message).into());
        }
        let Some(next) = rows.next_cursor else {
            return Ok(());
        };
        page.cursor = Some(next);
    }
}

fn require_shell_command(adapter: &str, command: Option<&str>) -> ChangeResult<()> {
    if adapter == "shell" && command.is_none_or(|text| text.trim().is_empty()) {
        return Err(invalid("Shell agents require a command").into());
    }
    Ok(())
}

fn reject_remote_id(id: &str) -> ChangeResult<()> {
    if id.contains('@') {
        return Err(invalid(REMOTE_AGENT).into());
    }
    Ok(())
}

fn field_patch<T>(patch: FieldPatch<T>) -> Option<T> {
    match patch {
        FieldPatch::Set(value) => Some(value),
        FieldPatch::Clear => None,
    }
}

fn validate(
    project: &OrchestratorConfig,
    agent: &mut Agent,
    stored_shell_effort: Option<orch_domain::ReasoningEffort>,
) -> ChangeResult<Vec<AgentDiagnostic>> {
    if agent.adapter == "shell" {
        check_shell_effort(&agent.id, agent.config.effort, stored_shell_effort)?;
    }
    let diagnostics = agent_effort_diagnostics(std::slice::from_ref(agent));
    if agent.adapter == "shell" {
        agent.config.effort = None;
    }
    AgentService::validate_candidate_with(
        project,
        &agent.id,
        &agent.name,
        &agent.adapter,
        &agent.config,
    )?;
    Ok(diagnostics)
}

fn project_config(unit: &dyn UnitOfWork) -> ChangeResult<OrchestratorConfig> {
    let mut config = default_config();
    config.defaults.agent.prompt_mode = setting(
        unit,
        "defaults.agent.prompt_mode",
        config.defaults.agent.prompt_mode,
    )?;
    let mut prompt = config.prompt.take().unwrap_or_default();
    prompt.template = setting(unit, "prompt.template", prompt.template)?;
    prompt.system_template = setting(unit, "prompt.system_template", prompt.system_template)?;
    prompt.user_template = setting(unit, "prompt.user_template", prompt.user_template)?;
    config.prompt = Some(prompt);
    Ok(config)
}

fn setting<T: DeserializeOwned>(unit: &dyn UnitOfWork, name: &str, default: T) -> ChangeResult<T> {
    crate::ops::task_changes::setting(unit, name, default)
}

#[derive(Serialize)]
struct AgentReply {
    agent: Versioned<Box<Agent>>,
    diagnostics: Vec<results::AgentDiagnostic>,
}

fn reply(row: Record, diagnostics: Vec<AgentDiagnostic>) -> ChangeResult<String> {
    let Entity::Agent(agent) = row.entity else {
        return Err(StoreError::Unrepresentable.into());
    };
    encode_reply(agent, row.revision, diagnostics)
}

fn encode_reply(
    agent: Box<Agent>,
    revision: store::Revision,
    diagnostics: Vec<AgentDiagnostic>,
) -> ChangeResult<String> {
    let reply = AgentReply {
        agent: versioned(agent, revision),
        diagnostics: diagnostics
            .into_iter()
            .map(|diagnostic| results::AgentDiagnostic {
                agent_id: diagnostic.agent_id,
                agent_name: diagnostic.agent_name,
                message: diagnostic.message,
            })
            .collect(),
    };
    serde_json::to_string(&reply).map_err(|_| StoreError::Unrepresentable.into())
}
