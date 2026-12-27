//! Team changes for the inactive joined writer, with 1.0's rules, each in one
//! unit of work. A team's task pool is only stored: nothing here gives out work.

use std::future::Future;

use orch_core::clock::iso_from_epoch_ms;
use orch_core::ids::IdGenerator;
use orch_core::store::{
    self, Caller, Entity, EntityKind, Filter, PageRequest, StoreError, UnitOfWork, WriteWork,
};
use orch_domain::{DomainError, PartialTeamConfig, Team, TeamMember, TeamMemberRole, TeamStatus};
use orch_engine::NativeReadError;
use orch_infra::ids::NanoIdGenerator;
use orch_infra::sqlite::WriteAttempt;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::Request;
use orch_proto::ops::args::TeamCreateArgs;
use orch_proto::v3::revision::{Revision, Versioned};

use super::AdmittedChange;
use super::goal_changes::Refusal;
use crate::ops::protocol3::{Executed, refuse};

impl AdmittedChange {
    /// Run one admitted change under a handler's own rules. The handler's
    /// diagnostic is reported only once the rollback is proven.
    pub(super) async fn run_ruled<F>(
        self,
        write: impl FnOnce(Caller, WriteWork) -> F,
        change: impl FnOnce(&mut dyn UnitOfWork) -> Result<String, Refusal> + Send + 'static,
    ) -> Result<Executed, ErrorBody>
    where
        F: Future<Output = Result<WriteAttempt, NativeReadError>>,
    {
        let (refused, mut detail) = tokio::sync::oneshot::channel();
        let outcome = self
            .run(write, move |unit| match change(unit) {
                Ok(result) => Ok(result),
                Err(Refusal::Store(error)) => Err(error),
                Err(Refusal::Handler(error)) => {
                    let _ = refused.send(error);
                    Err(StoreError::Unrepresentable)
                }
            })
            .await;
        match outcome {
            Err(error)
                if error.execution == Execution::NotExecuted
                    && error.code == ErrorCode::InvalidArguments =>
            {
                Err(detail.try_recv().unwrap_or(error))
            }
            other => other,
        }
    }

    /// Run one admitted team change. A result of `None` leaves a request
    /// outside this cut: it opens no writer.
    pub(in crate::ops::authorization) async fn run_team_change<F>(
        self,
        write: impl FnOnce(Caller, WriteWork) -> F,
    ) -> Result<Option<Executed>, ErrorBody>
    where
        F: Future<Output = Result<WriteAttempt, NativeReadError>>,
    {
        let change = match &self.request.req {
            Request::TeamCreate(args) => Change::Create(args.clone()),
            Request::TeamJoin(args) => Change::edit(&args.team_id, Edit::join(&args.agent_id)),
            Request::TeamLeave(args) => Change::edit(&args.team_id, Edit::leave(&args.agent_id)),
            Request::TeamAddTask(args) => {
                Change::edit(&args.team_id, Edit::add_task(&args.task_id))
            }
            Request::TeamRemoveTask(args) => {
                Change::edit(&args.team_id, Edit::remove_task(&args.task_id))
            }
            Request::TeamSetLead(args) => {
                Change::edit(&args.team_id, Edit::set_lead(&args.agent_id))
            }
            Request::TeamDisband(args) => Change::edit(&args.id, Edit::Disband),
            _ => return Ok(None),
        };
        let expected = self.request.expected_revision;
        let now = iso_from_epoch_ms(self.now_ms);
        self.run_ruled(write, move |unit| match change {
            Change::Create(args) => create(unit, args, now),
            Change::Edit(team, edit) => apply(unit, &team, edit, expected, now),
        })
        .await
        .map(Some)
    }
}

enum Change {
    Create(TeamCreateArgs),
    Edit(String, Edit),
}

impl Change {
    fn edit(team: &str, edit: Edit) -> Self {
        Self::Edit(team.to_owned(), edit)
    }
}

enum Edit {
    Join(String),
    Leave(String),
    AddTask(String),
    RemoveTask(String),
    SetLead(String),
    Disband,
}

impl Edit {
    fn join(agent: &str) -> Self {
        Self::Join(agent.to_owned())
    }

    fn leave(agent: &str) -> Self {
        Self::Leave(agent.to_owned())
    }

    fn add_task(task: &str) -> Self {
        Self::AddTask(task.to_owned())
    }

    fn remove_task(task: &str) -> Self {
        Self::RemoveTask(task.to_owned())
    }

    fn set_lead(agent: &str) -> Self {
        Self::SetLead(agent.to_owned())
    }
}

/// Every row of `filter`, in the store's order.
pub(super) fn all(unit: &dyn UnitOfWork, filter: &Filter) -> store::Result<Vec<Entity>> {
    let mut page = PageRequest::default();
    let mut rows = Vec::new();
    loop {
        let next = unit.list(filter, &page)?;
        rows.extend(next.items.into_iter().map(|row| row.entity));
        let Some(cursor) = next.next_cursor else {
            return Ok(rows);
        };
        page.cursor = Some(cursor);
    }
}

fn create(unit: &mut dyn UnitOfWork, args: TeamCreateArgs, now: String) -> Result<String, Refusal> {
    let raw = args.name.as_str();
    let name = raw.trim();
    if name.is_empty() {
        return Err(refuse("Team name is required").into());
    }
    let lead = args.lead_agent_id.as_str();
    if unit.get(EntityKind::Agent, lead)?.is_none() {
        return Err(refuse(&format!("Lead agent not found: {lead}")).into());
    }
    // The port has no name index of its own. The message quotes the raw input,
    // as in 1.0.
    let taken = all(unit, &Filter::Teams)?
        .iter()
        .any(|entity| matches!(entity, Entity::Team(team) if team.name == name));
    if taken {
        return Err(refuse(&format!("Team \"{raw}\" already exists")).into());
    }
    let member = |agent_id: &str, role| TeamMember {
        agent_id: agent_id.to_owned(),
        role,
        joined_at: now.clone(),
    };
    let mut members = vec![member(lead, TeamMemberRole::Lead)];
    // As in 1.0, a repeat is dropped only when it names the lead.
    for agent in args
        .member_agent_ids
        .iter()
        .flat_map(|ids| ids.iter())
        .map(|id| id.as_str())
        .filter(|agent| *agent != lead)
    {
        if unit.get(EntityKind::Agent, agent)?.is_none() {
            return Err(refuse(&format!("Member agent not found: {agent}")).into());
        }
        members.push(member(agent, TeamMemberRole::Member));
    }
    let config = PartialTeamConfig {
        max_concurrent_tasks: args.max_concurrent_tasks,
        auto_claim: args.auto_claim,
        message_ttl_ms: args.message_ttl_ms,
    };
    let team = Team {
        id: NanoIdGenerator::new().generate("team"),
        name: name.to_owned(),
        description: args
            .description
            .as_ref()
            .map(|text| text.as_str().to_owned()),
        status: TeamStatus::Active,
        members,
        task_pool: Vec::new(),
        lead_agent_id: lead.to_owned(),
        created_at: now.clone(),
        updated_at: now,
        config: config.resolve(),
    };
    let record = unit.create(Entity::Team(Box::new(team.clone())))?;
    reply(&team, record.revision)
}

/// One change to a stored team, after the revision the request named (R48).
fn apply(
    unit: &mut dyn UnitOfWork,
    id: &str,
    edit: Edit,
    expected: Option<Revision>,
    now: String,
) -> Result<String, Refusal> {
    let (mut team, revision) = current(unit, id, expected)?;
    let disband = matches!(edit, Edit::Disband);
    match edit {
        Edit::Join(agent) => {
            if team.members.iter().any(|member| member.agent_id == agent) {
                return Err(
                    refuse(&format!("Agent {agent} is already a member of team {id}")).into(),
                );
            }
            if unit.get(EntityKind::Agent, &agent)?.is_none() {
                return Err(refuse(&format!("Agent not found: {agent}")).into());
            }
            team.members.push(TeamMember {
                agent_id: agent,
                role: TeamMemberRole::Member,
                joined_at: now.clone(),
            });
        }
        // As in 1.0, leaving a team one is not in still saves it.
        Edit::Leave(agent) => {
            if agent == team.lead_agent_id {
                return Err(refuse(
                    "Lead cannot leave team. Disband the team or transfer lead first.",
                )
                .into());
            }
            team.members.retain(|member| member.agent_id != agent);
        }
        Edit::AddTask(task) => {
            if unit.get(EntityKind::Task, &task)?.is_none() {
                return Err(refuse(&format!("Task not found: {task}")).into());
            }
            // A task already pooled writes nothing.
            if team.task_pool.contains(&task) {
                return reply(&team, revision);
            }
            team.task_pool.push(task);
        }
        Edit::RemoveTask(task) => team.task_pool.retain(|pooled| *pooled != task),
        Edit::SetLead(agent) => {
            if !team.members.iter().any(|member| member.agent_id == agent) {
                return Err(refuse(&format!("Agent {agent} is not a member of team {id}")).into());
            }
            // Demotion first, so that naming the present lead keeps it.
            for member in &mut team.members {
                if member.agent_id == team.lead_agent_id {
                    member.role = TeamMemberRole::Member;
                }
            }
            for member in &mut team.members {
                if member.agent_id == agent {
                    member.role = TeamMemberRole::Lead;
                }
            }
            team.lead_agent_id = agent;
        }
        // The record is kept, with its members and pool.
        Edit::Disband => team.status = TeamStatus::Disbanded,
    }
    team.updated_at = now;
    let record = unit.update(Entity::Team(team.clone()), revision)?;
    if disband {
        return Ok("null".into());
    }
    reply(&team, record.revision)
}

fn current(
    unit: &dyn UnitOfWork,
    id: &str,
    expected: Option<Revision>,
) -> Result<(Box<Team>, store::Revision), Refusal> {
    let row = unit.get(EntityKind::Team, id)?;
    let actual = row.as_ref().map(|row| row.revision);
    if let Some(expected) = expected
        && actual.map(store::Revision::get) != Some(expected.get())
    {
        // Both revision types encode a positive u64.
        let expected = serde_json::from_value(expected.get().into())
            .map_err(|_| refuse("revision is out of range"))?;
        return Err(StoreError::StaleRevision {
            kind: EntityKind::Team,
            id: id.to_owned(),
            expected,
            actual,
        }
        .into());
    }
    let row = row.ok_or_else(|| DomainError::TeamNotFound(id.to_owned()))?;
    let Entity::Team(team) = row.entity else {
        return Err(StoreError::Unrepresentable.into());
    };
    Ok((team, row.revision))
}

fn reply(team: &Team, revision: store::Revision) -> Result<String, Refusal> {
    let revision = Revision::new(revision.get()).ok_or(StoreError::Unrepresentable)?;
    serde_json::to_string(&Versioned {
        entity: team,
        revision,
    })
    .map_err(|_| StoreError::Unrepresentable.into())
}
