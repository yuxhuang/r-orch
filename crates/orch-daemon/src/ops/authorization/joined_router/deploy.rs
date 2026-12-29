//! Inactive joined `org.deploy` handler (contract 5D).
//!
//! Loads and checks the template outside storage, then creates every agent,
//! the team and the optional goal (with lead autonomy) in one unit of work.
//! Any refusal or mid-unit storage failure rolls the entire organization back
//! so no partial set of entities can survive.

use std::collections::BTreeSet;
use std::future::Future;

use orch_core::clock::iso_from_epoch_ms;
use orch_core::ids::IdGenerator;
use orch_core::store::{
    self, Caller, Entity, EntityKind, Filter, PageRequest, StoreError, UnitOfWork, WriteWork,
};
use orch_domain::org_templates::Bundle;
use orch_domain::{
    Agent, AgentConfig, AgentStats, AgentStatus, ApprovalPolicy, CreateAgentInput, Goal,
    GoalStatus, OrchestratorConfig, PartialTeamConfig, Team, TeamMember, TeamMemberRole,
    TeamStatus, default_config,
};
use orch_engine::NativeReadError;
use orch_engine::agent_service::{AgentService, check_shell_effort, normalize_summary};
use orch_engine::org_templates::{resolve_inputs, validate_input};
use orch_infra::blob::{INLINE_TEXT_MAX_BYTES, MAX_BLOB_BYTES};
use orch_infra::ids::NanoIdGenerator;
use orch_infra::sqlite::WriteAttempt;
use orch_infra::storage::org_templates::validate_record_size;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::Request;
use orch_proto::ops::args::OrgDeployArgs;
use orch_proto::ops::results::Deployment;
use serde::Serialize;
use serde_json::{Value, json};

use super::{AdmittedChange, Call, Host, Reply, Runtime, change_reply};
use crate::ops::authorization::joined_changes::controls;
use crate::ops::invalid;
use crate::ops::peripheral::load_template;
use crate::ops::protocol3::{Executed, store_error_with_execution};

/// Maximum rows one unit of work may write (R27).
const MAX_UNIT_ROWS: usize = 1_000;

enum DeployError {
    Storage(StoreError),
    Refused(ErrorBody),
}

type DeployResult<T> = Result<T, DeployError>;

impl From<StoreError> for DeployError {
    fn from(error: StoreError) -> Self {
        Self::Storage(error)
    }
}

impl From<ErrorBody> for DeployError {
    fn from(error: ErrorBody) -> Self {
        Self::Refused(error)
    }
}

impl From<orch_core::Error> for DeployError {
    fn from(error: orch_core::Error) -> Self {
        match error {
            orch_core::Error::Domain(domain) => {
                Self::Refused(ErrorBody::from_domain(&domain, Execution::NotExecuted))
            }
            other => Self::Storage(other.into()),
        }
    }
}

pub(super) async fn run(
    call: &Call<'_>,
    runtime: &impl Runtime,
    _host: &impl Host,
) -> Result<Reply, ErrorBody> {
    let settled = controls::with_write_hints(
        call.boundary,
        Box::pin(execute(call, |caller, work| runtime.write(caller, work))),
    )
    .await;
    Ok(Reply::Change(change_reply(
        &call.request,
        settled.value,
        settled.commit_seq,
    )))
}

async fn execute<F>(
    call: &Call<'_>,
    write: impl FnOnce(Caller, WriteWork) -> F,
) -> Result<Executed, ErrorBody>
where
    F: Future<Output = Result<WriteAttempt, NativeReadError>>,
{
    let admitted = AdmittedChange::admit(
        &call.served,
        call.context(),
        Some(call.authenticated),
        &call.request,
    )?;
    let Request::OrgDeploy(args) = &call.request.req else {
        return Err(invalid("this operation is not org.deploy"));
    };
    if call.context().is_cancelled() {
        return Err(ErrorBody::new(
            ErrorCode::Conflict,
            "request cancelled before execution",
            Execution::NotExecuted,
        ));
    }
    let loaded = load_template(&args.selector).await.map_err(not_executed)?;
    loaded.bundle.validate().map_err(|msg| invalid(&msg))?;
    let plan = DeployPlan::from_args(loaded.bundle, args, call.served.now_ms);
    run_plan(admitted, plan, write).await
}

struct DeployPlan {
    bundle: Bundle,
    adapter: Option<String>,
    model: Option<String>,
    goal: Option<String>,
    now: String,
}

impl DeployPlan {
    fn from_args(bundle: Bundle, args: &OrgDeployArgs, now_ms: i64) -> Self {
        Self {
            bundle,
            adapter: args.adapter.as_ref().map(|value| value.as_str().to_owned()),
            model: args.model.as_ref().map(|value| value.as_str().to_owned()),
            goal: args.goal_id.as_ref().map(|value| value.as_str().to_owned()),
            now: iso_from_epoch_ms(now_ms),
        }
    }
}

async fn run_plan<F>(
    admitted: AdmittedChange,
    plan: DeployPlan,
    write: impl FnOnce(Caller, WriteWork) -> F,
) -> Result<Executed, ErrorBody>
where
    F: Future<Output = Result<WriteAttempt, NativeReadError>>,
{
    let (refusal, mut refused) = tokio::sync::oneshot::channel();
    let (mutation, mut mutation_started) = tokio::sync::oneshot::channel();
    let outcome = admitted
        .run(write, move |unit| {
            let mut writing = false;
            let result = deploy_in_unit(unit, &plan, &NanoIdGenerator::new(), &mut writing);
            if writing {
                let _ = mutation.send(());
            }
            match result {
                Ok(reply) => Ok(reply),
                Err(DeployError::Storage(error)) => Err(error),
                Err(DeployError::Refused(error)) => {
                    let _ = refusal.send(error);
                    Err(StoreError::Unrepresentable)
                }
            }
        })
        .await;
    outcome.map_err(|error| {
        if error == store_error_with_execution(&StoreError::Unrepresentable, Execution::NotExecuted)
            && let Ok(detail) = refused.try_recv()
        {
            return not_executed(detail);
        }
        if error.execution == Execution::NotExecuted && mutation_started.try_recv().is_ok() {
            return with_rollback_note(error);
        }
        error
    })
}

fn deploy_in_unit(
    unit: &mut dyn UnitOfWork,
    plan: &DeployPlan,
    ids: &dyn IdGenerator,
    writing: &mut bool,
) -> DeployResult<String> {
    let project = project_config(unit)?;
    let inputs = resolve_inputs(
        &plan.bundle,
        &project,
        plan.adapter.as_deref(),
        plan.model.as_deref(),
        validate_record_size,
    )?;
    let existing_agents = matching_agent_names(unit, &inputs)?;
    for input in &inputs {
        validate_input(input)?;
        if existing_agents.contains(input.name.trim()) {
            return Err(invalid(&format!(
                "Agent {:?} already exists; no agents created",
                input.name
            ))
            .into());
        }
    }

    if plan.goal.as_deref().is_some_and(|s| s.trim().is_empty()) {
        return Err(invalid("Goal title must not be blank; no agents created").into());
    }

    let lead_index = plan
        .bundle
        .agents
        .iter()
        .position(|agent| agent.name == plan.bundle.org.lead)
        .ok_or_else(|| invalid(&format!("Lead {} is missing", plan.bundle.org.lead)))?;

    let mut agents = Vec::with_capacity(inputs.len());
    for input in inputs {
        agents.push(build_agent(&project, input, ids)?);
    }
    let raw_team = plan.bundle.org.name.as_str();
    let team_name = raw_team.trim();
    if team_name.is_empty() {
        return Err(invalid("Team name is required").into());
    }
    if team_name_exists(unit, team_name)? {
        return Err(invalid(&format!(
            "Team \"{raw_team}\" already exists; no organization created"
        ))
        .into());
    }

    let agent_ids: Vec<String> = agents.iter().map(|agent| agent.id.clone()).collect();
    let lead_id = agent_ids[lead_index].clone();

    let team = build_team(
        team_name,
        &plan.bundle.org.description,
        &lead_id,
        &agent_ids,
        &plan.now,
        ids,
    );
    let goal = plan
        .goal
        .as_deref()
        .map(|title| build_goal(title, &lead_id, &plan.now, ids));

    check_row_budget(&agents, &team, goal.as_ref(), lead_index)?;

    *writing = true;
    for agent in agents {
        unit.create(Entity::Agent(Box::new(agent)))?;
    }
    unit.create(Entity::Team(Box::new(team.clone())))?;
    let goal_id = if let Some(goal) = goal {
        let id = goal.id.clone();
        unit.create(Entity::Goal(Box::new(goal)))?;
        enable_lead_autonomy(unit, &lead_id)?;
        Some(id)
    } else {
        None
    };

    let deployment = Deployment {
        team,
        agent_ids,
        goal_id,
    };
    serde_json::to_string(&deployment).map_err(|_| StoreError::Unrepresentable.into())
}

fn check_row_budget(
    agents: &[Agent],
    team: &Team,
    goal: Option<&Goal>,
    lead_index: usize,
) -> DeployResult<()> {
    // An insert changes the entity, detail and position counter. Team members
    // have their own rows. Each chunk changes its registration and reference
    // even if another slot or agent has already published the same bytes.
    let (team_detail, team_chunks) = rendered_detail(team)?;
    let mut rows = 3 + team.members.len() + 2 * detail_chunks(&team_detail, team_chunks)?;
    for (index, agent) in agents.iter().enumerate() {
        let (mut detail, slot_chunks) = rendered_detail(agent)?;
        let chunks = detail_chunks(&detail, slot_chunks)?;
        rows += 3 + 2 * chunks;
        if goal.is_some() && index == lead_index {
            // Updating the lead changes the entity, deletes the old detail
            // and references, then installs the new detail and references.
            // The new autonomy field can also push the root over the inline limit.
            detail["autonomous"] = Value::Bool(true);
            rows += 3 + chunks + 2 * detail_chunks(&detail, slot_chunks)?;
        }
    }
    if let Some(goal) = goal {
        let (detail, slot_chunks) = rendered_detail(goal)?;
        rows += 3 + 2 * detail_chunks(&detail, slot_chunks)?;
    }
    if rows > MAX_UNIT_ROWS {
        return Err(invalid(&format!(
            "Organization deployment requires {rows} rows, exceeding the single-unit budget of {MAX_UNIT_ROWS}; no organization created"
        )).into());
    }
    Ok(())
}

// Match the SQLite agent/team and goal detail formats without publishing
// blobs. All variable strings in these deployment records are text slots.
// Agent environment keys are text slots too, encoded as a list of pairs.
fn rendered_detail(entity: &impl Serialize) -> DeployResult<(Value, usize)> {
    let mut detail = serde_json::to_value(entity).map_err(|_| StoreError::Unrepresentable)?;
    if let Some(env) = detail.pointer_mut("/config/env") {
        let pairs = env.as_object().ok_or(StoreError::Unrepresentable)?;
        *env = Value::Array(
            pairs
                .iter()
                .map(|(key, value)| json!([key, value]))
                .collect(),
        );
    }
    let chunks = replace_indirect_text(&mut detail);
    Ok((detail, chunks))
}

fn replace_indirect_text(value: &mut Value) -> usize {
    match value {
        Value::String(text) if text.len() > INLINE_TEXT_MAX_BYTES => {
            let bytes = text.len();
            let chunks = bytes.div_ceil(MAX_BLOB_BYTES as usize);
            // The hash always occupies 64 ASCII characters in the encoded tag.
            *value = json!({"$blob": {"sha256": "0".repeat(64), "bytes": bytes, "chunks": chunks}});
            chunks
        }
        Value::Array(items) => items.iter_mut().map(replace_indirect_text).sum(),
        Value::Object(fields) => fields.values_mut().map(replace_indirect_text).sum(),
        _ => 0,
    }
}

fn detail_chunks(detail: &Value, slot_chunks: usize) -> DeployResult<usize> {
    let bytes = serde_json::to_vec(detail)
        .map_err(|_| StoreError::Unrepresentable)?
        .len();
    let root_chunks = if bytes > INLINE_TEXT_MAX_BYTES {
        bytes.div_ceil(MAX_BLOB_BYTES as usize)
    } else {
        0
    };
    Ok(slot_chunks + root_chunks)
}

fn project_config(unit: &dyn UnitOfWork) -> DeployResult<OrchestratorConfig> {
    let mut config = default_config();
    let defaults = &mut config.defaults.agent;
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
    defaults.prompt_mode = setting(unit, "defaults.agent.prompt_mode", defaults.prompt_mode)?;
    let mut prompt = config.prompt.take().unwrap_or_default();
    prompt.template = setting(unit, "prompt.template", prompt.template)?;
    prompt.system_template = setting(unit, "prompt.system_template", prompt.system_template)?;
    prompt.user_template = setting(unit, "prompt.user_template", prompt.user_template)?;
    config.prompt = Some(prompt);
    Ok(config)
}

fn setting<T: serde::de::DeserializeOwned>(
    unit: &dyn UnitOfWork,
    name: &str,
    default: T,
) -> DeployResult<T> {
    crate::ops::task_changes::setting(unit, name, default)
}

fn matching_agent_names<'a>(
    unit: &dyn UnitOfWork,
    inputs: &'a [CreateAgentInput],
) -> store::Result<BTreeSet<&'a str>> {
    let candidates: BTreeSet<_> = inputs.iter().map(|input| input.name.trim()).collect();
    let mut page = PageRequest::default();
    let mut names = BTreeSet::new();
    loop {
        let rows = unit.list(&Filter::Agents, &page)?;
        for row in rows.items {
            if let Entity::Agent(agent) = row.entity
                && let Some(&name) = candidates.get(agent.name.as_str())
            {
                names.insert(name);
            }
        }
        let Some(cursor) = rows.next_cursor else {
            return Ok(names);
        };
        page.cursor = Some(cursor);
    }
}

fn team_name_exists(unit: &dyn UnitOfWork, name: &str) -> store::Result<bool> {
    let mut page = PageRequest::default();
    let mut found = false;
    loop {
        let rows = unit.list(&Filter::Teams, &page)?;
        for row in rows.items {
            if let Entity::Team(team) = row.entity {
                found |= team.name == name;
            }
        }
        let Some(cursor) = rows.next_cursor else {
            return Ok(found);
        };
        page.cursor = Some(cursor);
    }
}

fn build_agent(
    project: &OrchestratorConfig,
    input: CreateAgentInput,
    ids: &dyn IdGenerator,
) -> DeployResult<Agent> {
    let name = input.name.trim();
    if name.is_empty() {
        return Err(invalid("Agent name is required").into());
    }
    let adapter = match input.adapter.trim() {
        "" => project.defaults.agent.adapter.clone(),
        given => given.to_owned(),
    };
    let is_shell = adapter == "shell";
    let command = input
        .command
        .as_deref()
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .map(str::to_owned);
    if is_shell && command.is_none() {
        return Err(invalid("Shell agents require a command").into());
    }
    let role_summary = input
        .role_summary
        .as_deref()
        .map(normalize_summary)
        .transpose()?;

    let mut agent = Agent {
        id: ids.generate("agt"),
        name: name.to_owned(),
        adapter,
        role: input.role,
        config: AgentConfig {
            command,
            model: if is_shell { None } else { input.model },
            effort: input.effort,
            approval_policy: Some(input.approval_policy.unwrap_or(if is_shell {
                ApprovalPolicy::Auto
            } else {
                project.defaults.agent.approval_policy
            })),
            max_turns: Some(input.max_turns.unwrap_or(project.defaults.agent.max_turns)),
            timeout_ms: Some(
                input
                    .timeout_ms
                    .unwrap_or(project.defaults.agent.timeout_ms),
            ),
            stall_timeout_ms: Some(
                input
                    .stall_timeout_ms
                    .unwrap_or(project.defaults.agent.stall_timeout_ms),
            ),
            env: input.env,
            system_prompt: input.system_prompt,
            workspace_mode: input.workspace_mode,
            skills: input.skills,
            prompt_mode: input.prompt_mode,
            role_summary,
        },
        status: AgentStatus::Idle,
        current_task: None,
        autonomous: None,
        stats: AgentStats::default(),
        last_error: None,
        capabilities: Vec::new(),
        remote: None,
    };

    if is_shell {
        check_shell_effort(&agent.id, agent.config.effort, None)?;
        agent.config.effort = None;
    }
    AgentService::validate_candidate_with(
        project,
        &agent.id,
        &agent.name,
        &agent.adapter,
        &agent.config,
    )?;
    Ok(agent)
}

fn build_team(
    name: &str,
    description: &str,
    lead_id: &str,
    agent_ids: &[String],
    now: &str,
    ids: &dyn IdGenerator,
) -> Team {
    let mut members = Vec::with_capacity(agent_ids.len());
    members.push(TeamMember {
        agent_id: lead_id.to_owned(),
        role: TeamMemberRole::Lead,
        joined_at: now.to_owned(),
    });
    for agent_id in agent_ids {
        if agent_id != lead_id {
            members.push(TeamMember {
                agent_id: agent_id.clone(),
                role: TeamMemberRole::Member,
                joined_at: now.to_owned(),
            });
        }
    }
    Team {
        id: ids.generate("team"),
        name: name.to_owned(),
        description: Some(description.to_owned()),
        status: TeamStatus::Active,
        members,
        task_pool: Vec::new(),
        lead_agent_id: lead_id.to_owned(),
        created_at: now.to_owned(),
        updated_at: now.to_owned(),
        config: PartialTeamConfig::default().resolve(),
    }
}

fn build_goal(title: &str, lead_id: &str, now: &str, ids: &dyn IdGenerator) -> Goal {
    Goal {
        id: ids.generate("goal"),
        title: title.trim().to_owned(),
        description: String::new(),
        status: GoalStatus::Active,
        assignee: Some(lead_id.to_owned()),
        created_at: now.to_owned(),
        updated_at: Some(now.to_owned()),
    }
}

fn enable_lead_autonomy(unit: &mut dyn UnitOfWork, lead_id: &str) -> store::Result<()> {
    if let Some(row) = unit.get(EntityKind::Agent, lead_id)?
        && let Entity::Agent(mut agent) = row.entity
        && agent.autonomous != Some(true)
    {
        agent.autonomous = Some(true);
        unit.update(Entity::Agent(agent), row.revision)?;
    }
    Ok(())
}

fn not_executed(mut error: ErrorBody) -> ErrorBody {
    error.execution = Execution::NotExecuted;
    error
}

fn with_rollback_note(error: ErrorBody) -> ErrorBody {
    let message = format!(
        "{}; deployment rolled back; no organization created",
        error.message.as_str()
    );
    let body = ErrorBody::new(error.code, &message, error.execution);
    match error.hint {
        Some(hint) => body.with_hint(hint.as_str()),
        None => body,
    }
}

#[cfg(test)]
mod tests;
