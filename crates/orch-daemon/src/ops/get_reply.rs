//! Inactive protocol 3 replies for reads of one result. `goal.get` and
//! `agent.get` keep the shape protocol 2 gives them, and so do `goal.progress`,
//! `team.for_agent`, `task.definition.get`, `agent.definition.get`,
//! `config.prompt_mode.get`, `config.global.get` and `config.global.show`.
//! `config.get` and `config.definition.get` answer from the known settings only
//! (the `config` module), so their results differ from protocol 2. Each stored
//! read is answered from one snapshot. The global config is not stored: its two
//! reads answer from a value the caller supplies.

pub(super) mod config;

use std::borrow::Cow;

use super::authored::{agent_authored, definition_document, global_value, task_authored};
use super::authorization::Authority;
use super::protocol3::{display_entity_id, permit, read_error, readable_agent, refuse, versioned};
use super::read_reply::{ReadReply, too_large};
use crate::session::MAX_STREAMED_RESULT_BYTES;
use orch_core::clock::Clock;
use orch_core::store::{
    Cursor, Entity, EntityKind, Filter, Page, PageRequest, Principal, ReadSnapshot, Record, Sort,
    Storage,
};
use orch_domain::{
    DomainError, GlobalConfig, PromptMode, PromptModeSource, TeamStatus, default_config,
};
use orch_infra::clock::SystemClock;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::RequestId;
use orch_proto::ops::Request;
use orch_proto::ops::results::{ConfigValue, DefinitionDocument, EffectiveConfig};
use orch_proto::v3::page::MAX_LIMIT;
use orch_proto::v3::revision::Versioned;
use orch_proto::v3::{request::RequestFrame3, response::OkFrame3};
use serde::Serialize;
use serde_json::Value;
use serde_json::value::RawValue;

/// `goal.get`: the goal, all of its tasks and its progress note.
#[derive(Serialize)]
struct GoalView {
    goal: Versioned<Value>,
    tasks: Vec<Versioned<Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    progress: Option<String>,
}

/// `agent.get`; `effective_config` only when requested.
#[derive(Serialize)]
struct AgentView {
    agent: Versioned<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    effective_config: Option<EffectiveConfig>,
}

/// Read the one stored preference used by the remote status report.
#[cfg(target_os = "linux")]
#[allow(dead_code, reason = "the joined registry is inactive until T24")]
pub(super) async fn peer_listen(snapshot: &dyn ReadSnapshot) -> Result<ConfigValue, ErrorBody> {
    let stored = config::value(snapshot, "peer.listen").await?;
    Ok(ConfigValue {
        key: stored.key,
        value: stored.value,
    })
}

/// Answer a stored read using the caller and commit ordinal observed by the
/// dispatcher. A remote agent id is not resolved: only stored rows are read.
pub async fn get_reply<S: Storage + ?Sized>(
    storage: &S,
    authority: &Authority<'_>,
    request: &RequestFrame3,
    observed_commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    match &request.req {
        Request::GoalGet(_) | Request::GoalProgress(_) => {
            permit(authority, request)?;
            let snapshot = storage
                .read(authority.caller.clone())
                .await
                .map_err(|e| read_error(&e))?;
            goal_reply(
                snapshot.as_ref(),
                &authority.caller.principal,
                request,
                observed_commit_seq,
                None,
            )
            .await
        }
        Request::ConfigGet(args) => {
            permit(authority, request)?;
            let snapshot = storage
                .read(authority.caller.clone())
                .await
                .map_err(|e| read_error(&e))?;
            let view = config::value(snapshot.as_ref(), &args.key).await?;
            entity_reply(
                request.id,
                encode(&view)?,
                observed_commit_seq,
                "config",
                &args.key,
            )
        }
        Request::ConfigDefinitionGet(_) => {
            permit(authority, request)?;
            let snapshot = storage
                .read(authority.caller.clone())
                .await
                .map_err(|e| read_error(&e))?;
            let view = config::definition(snapshot.as_ref()).await?;
            let body = encode(&view)?;
            ReadReply::new(
                OkFrame3::applied(request.id, body, observed_commit_seq),
                || "project config definition".into(),
            )
        }
        // Unlike protocol 2, the rest of the project config is not validated.
        Request::ConfigPromptModeGet(_) => {
            permit(authority, request)?;
            let snapshot = storage
                .read(authority.caller.clone())
                .await
                .map_err(|e| read_error(&e))?;
            let body = encode(&project_prompt_mode(snapshot.as_ref()).await?)?;
            ReadReply::new(
                OkFrame3::applied(request.id, body, observed_commit_seq),
                || "project prompt mode".into(),
            )
        }
        Request::TeamForAgent(args) => {
            permit(authority, request)?;
            let snapshot = storage
                .read(authority.caller.clone())
                .await
                .map_err(|e| read_error(&e))?;
            team_reply(
                snapshot.as_ref(),
                &authority.caller.principal,
                &args.agent_id,
                request.id,
                observed_commit_seq,
            )
            .await
        }
        _ => {
            permit(authority, request)?;
            // Another operation is refused before storage is read.
            point_target(&request.req)?;
            let snapshot = storage
                .read(authority.caller.clone())
                .await
                .map_err(|e| read_error(&e))?;
            let reader = &authority.caller.principal;
            let now = SystemClock.now_iso();
            point_reply(
                snapshot.as_ref(),
                reader,
                request,
                observed_commit_seq,
                &now,
            )
            .await
        }
    }
}

/// The row a point read names, and the family a refusal calls it.
fn point_target(request: &Request) -> Result<(EntityKind, &'static str, &str), ErrorBody> {
    Ok(match request {
        Request::TaskGet(args) => (EntityKind::Task, "task", &args.id),
        Request::TaskDefinitionGet(args) => (EntityKind::Task, "task", &args.id),
        Request::AgentGet(args) => (EntityKind::Agent, "agent", &args.id),
        Request::AgentDefinitionGet(args) => (EntityKind::Agent, "agent", &args.id),
        Request::TeamGet(args) => (EntityKind::Team, "team", &args.id),
        Request::RunGet(args) => (EntityKind::Run, "run", &args.id),
        Request::ContextGet(args) => (EntityKind::Context, "context", &args.key),
        _ => return Err(refuse("this operation does not read one entity")),
    })
}

/// Answer an authorized task, agent, team, run, context or goal point read,
/// or `team.for_agent`, from one snapshot. A context row or progress note that
/// expired before `now` is absent.
pub(super) async fn point_reply(
    snapshot: &dyn ReadSnapshot,
    reader: &Principal,
    request: &RequestFrame3,
    observed_commit_seq: u64,
    now: &str,
) -> Result<ReadReply, ErrorBody> {
    if matches!(request.req, Request::GoalGet(_) | Request::GoalProgress(_)) {
        return goal_reply(snapshot, reader, request, observed_commit_seq, Some(now)).await;
    }
    if let Request::TeamForAgent(args) = &request.req {
        return team_reply(
            snapshot,
            reader,
            &args.agent_id,
            request.id,
            observed_commit_seq,
        )
        .await;
    }
    let (kind, family, id) = point_target(&request.req)?;
    let body = match &request.req {
        Request::AgentGet(args) => {
            encode(&agent_view(snapshot, id, args.effective, reader).await?)?
        }
        Request::TaskDefinitionGet(_) | Request::AgentDefinitionGet(_) => {
            encode(&definition(snapshot, kind, id, reader).await?)?
        }
        _ => {
            let mut result = stored(snapshot, kind, id, reader).await?;
            // Match the context point read's cutoff without purging the stored row.
            if kind == EntityKind::Context
                && result.as_ref().is_some_and(|row| expired(&row.entity, now))
            {
                result = None;
            }
            // Only run.get and context.get represent absence as a successful null.
            if result.is_none() && !matches!(kind, EntityKind::Run | EntityKind::Context) {
                return Err(not_found(kind, id));
            }
            encode(&result)?
        }
    };
    entity_reply(request.id, body, observed_commit_seq, family, id)
}

/// The project's name: its config row, or the default when it has none. The
/// reader of `config.get project.name`, so that there is one default and one
/// type check.
pub(super) async fn project_name(snapshot: &dyn ReadSnapshot) -> Result<String, ErrorBody> {
    match config::value(snapshot, "project.name").await?.value {
        Some(Value::String(name)) => Ok(name),
        _ => Err(ErrorBody::new(
            ErrorCode::General,
            "the stored setting project.name is not valid",
            Execution::NotExecuted,
        )),
    }
}

/// Joined callers supply their served cutoff. Standalone callers keep sampling
/// the clock when a progress row is found.
async fn goal_reply(
    snapshot: &dyn ReadSnapshot,
    reader: &Principal,
    request: &RequestFrame3,
    observed_commit_seq: u64,
    now: Option<&str>,
) -> Result<ReadReply, ErrorBody> {
    let (body, id) = match &request.req {
        Request::GoalGet(args) => (
            encode(&goal_view(snapshot, &args.id, reader, now).await?)?,
            &args.id,
        ),
        Request::GoalProgress(args) => (
            encode(&progress_note(snapshot, &args.id, reader, now).await?)?,
            &args.id,
        ),
        _ => return Err(refuse("this operation does not read one goal result")),
    };
    entity_reply(request.id, body, observed_commit_seq, "goal", id)
}

/// `team.for_agent` from one snapshot: the first active team of `agent`, or
/// null.
async fn team_reply(
    snapshot: &dyn ReadSnapshot,
    reader: &Principal,
    agent: &str,
    request: RequestId,
    observed_commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    let team = team_of(agent, reader, |page| async move {
        snapshot.list(&Filter::Teams, &page).await
    })
    .await?;
    // A refusal names the team that was found, not the agent asked about.
    let id = team
        .as_ref()
        .and_then(|team| team.entity.get("id")?.as_str())
        .map(str::to_owned);
    let body = encode(&team)?;
    ReadReply::new(
        OkFrame3::applied(request, body, observed_commit_seq),
        || {
            format!(
                "team {}",
                display_entity_id(id.as_deref().unwrap_or_default())
            )
        },
    )
}

pub(super) fn entity_reply(
    request: RequestId,
    body: Box<RawValue>,
    observed_commit_seq: u64,
    family: &str,
    id: &str,
) -> Result<ReadReply, ErrorBody> {
    ReadReply::new(
        OkFrame3::applied(request, body, observed_commit_seq),
        || format!("{family} {}", display_entity_id(id)),
    )
}

/// `config.global.get` and `config.global.show` in the shape protocol 2 gives
/// them, from a `config` the caller supplies. The host file is not read here.
pub(super) fn global_config_reply(
    authority: &Authority<'_>,
    request: &RequestFrame3,
    config: &GlobalConfig,
    observed_commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    permit(authority, request)?;
    let (body, name) = match &request.req {
        Request::ConfigGlobalGet(args) => {
            let view = ConfigValue {
                key: args.key.as_str().to_owned(),
                value: global_value(config, args.key.as_str()),
            };
            let name = format!("global config {}", display_entity_id(&args.key));
            (encode(&view)?, name)
        }
        Request::ConfigGlobalShow(_) => (encode(config)?, "global config".to_owned()),
        _ => {
            return Err(ErrorBody::new(
                ErrorCode::InvalidArguments,
                "this operation does not read the global config",
                Execution::NotExecuted,
            ));
        }
    };
    ReadReply::new(
        OkFrame3::applied(request.id, body, observed_commit_seq),
        || name,
    )
}

async fn goal_view(
    snapshot: &dyn ReadSnapshot,
    id: &str,
    reader: &Principal,
    now: Option<&str>,
) -> Result<GoalView, ErrorBody> {
    let goal = stored(snapshot, EntityKind::Goal, id, reader)
        .await?
        .ok_or_else(|| not_found(EntityKind::Goal, id))?;
    // Every linked task, in the order the list of protocol 2 gives them.
    let filter = Filter::Tasks {
        status: None,
        goal: Some(id.to_owned()),
    };
    let tasks = linked_tasks(id, reader, |page| {
        let filter = &filter;
        async move { snapshot.list(filter, &page).await }
    })
    .await?;
    let progress = progress_note(snapshot, id, reader, now).await?;
    Ok(GoalView {
        goal,
        tasks,
        progress,
    })
}

/// The live context note `<id>-progress`. Protocol 2 did not look up the goal.
async fn progress_note(
    snapshot: &dyn ReadSnapshot,
    id: &str,
    reader: &Principal,
    now: Option<&str>,
) -> Result<Option<String>, ErrorBody> {
    let key = format!("{id}-progress");
    Ok(stored(snapshot, EntityKind::Context, &key, reader)
        .await?
        .filter(|row| {
            let now = now.map_or_else(|| Cow::Owned(SystemClock.now_iso()), Cow::Borrowed);
            !expired(&row.entity, &now)
        })
        .and_then(|row| row.entity.get("value")?.as_str().map(str::to_owned)))
}

/// The first active team that has `agent`, in the default order of the team
/// list: creation text, then id. 1.0 took the first in directory order, which
/// no contract fixes, so an agent in several active teams gets this one.
/// `list` reads one page from the reply's snapshot.
async fn team_of<F>(
    agent: &str,
    reader: &Principal,
    mut list: impl FnMut(PageRequest) -> F,
) -> Result<Option<Versioned<Value>>, ErrorBody>
where
    F: Future<Output = orch_core::store::Result<Page<Record>>>,
{
    let mut page = PageRequest {
        limit: MAX_LIMIT as usize,
        cursor: None,
        sort: Sort::Default,
        with_count: false,
    };
    let mut guard = CycleGuard::default();
    loop {
        let found = list(page.clone()).await.map_err(|e| read_error(&e))?;
        // Such a page names no row for the guard to watch.
        if found.items.is_empty() && found.next_cursor.is_some() {
            return Err(ErrorBody::new(
                ErrorCode::General,
                "the team list returned an empty page with a cursor",
                Execution::NotExecuted,
            ));
        }
        let member = found.items.iter().find(|record| {
            matches!(&record.entity, Entity::Team(team)
                if team.status == TeamStatus::Active
                    && team.members.iter().any(|m| m.agent_id == agent))
        });
        if let Some(record) = member {
            return versioned(record, reader).map(Some);
        }
        let Some(next) = found.next_cursor else {
            return Ok(None);
        };
        if !guard.advances(&found.items, &next) {
            return Err(ErrorBody::new(
                ErrorCode::General,
                "the team list repeated a cursor or a team",
                Execution::NotExecuted,
            ));
        }
        page.cursor = Some(next);
    }
}

/// Tells a cursor walk which has come round from one which goes on, keeping two
/// pages' marks however long the walk is: the one before, so a page given twice
/// running is caught at once, and one taken at pages 1, 2, 4, 8 and so on, which
/// a cycle of any length meets again (Brent's method). A mark is a page's cursor
/// and its first row id; either coming back counts, since a store may issue new
/// cursor text for the same place. A walk whose cursors and rows are all new is
/// not caught.
#[derive(Default)]
pub(super) struct CycleGuard {
    last: Option<(Cursor, String)>,
    kept: Option<(Cursor, String)>,
    pages: u64,
}

impl CycleGuard {
    /// Take a page of `rows` which continues at `next`. False if the cursor or
    /// a row of a mark is among them.
    pub(super) fn advances(&mut self, rows: &[Record], next: &Cursor) -> bool {
        let met = [&self.last, &self.kept]
            .into_iter()
            .flatten()
            .any(|(cursor, id)| cursor == next || rows.iter().any(|row| row.entity.id() == id));
        if met {
            return false;
        }
        self.pages += 1;
        self.last = rows
            .first()
            .map(|row| (next.clone(), row.entity.id().to_owned()));
        if self.pages.is_power_of_two() {
            self.kept.clone_from(&self.last);
        }
        true
    }
}

/// All pages of a goal's tasks. `list` reads one page from the reply's snapshot.
async fn linked_tasks<F>(
    id: &str,
    reader: &Principal,
    mut list: impl FnMut(PageRequest) -> F,
) -> Result<Vec<Versioned<Value>>, ErrorBody>
where
    F: Future<Output = orch_core::store::Result<Page<Record>>>,
{
    let mut page = PageRequest {
        limit: MAX_LIMIT as usize,
        cursor: None,
        sort: Sort::Default,
        with_count: false,
    };
    let mut tasks = Vec::new();
    let mut bytes = 0;
    loop {
        let found = list(page.clone()).await.map_err(|e| read_error(&e))?;
        // Such a page adds nothing toward the ceiling, so nothing would end the walk.
        if found.items.is_empty() && found.next_cursor.is_some() {
            return Err(ErrorBody::new(
                ErrorCode::General,
                "the task list returned an empty page with a cursor",
                Execution::NotExecuted,
            ));
        }
        for record in &found.items {
            let task = versioned(record, reader)?;
            bytes += encode(&task)?.get().len();
            // Stop before holding more than any reply could carry.
            if bytes > MAX_STREAMED_RESULT_BYTES {
                return Err(too_large(&format!("goal {}", display_entity_id(id))));
            }
            tasks.push(task);
        }
        match found.next_cursor {
            Some(next) => page.cursor = Some(next),
            None => break,
        }
    }
    Ok(tasks)
}

async fn agent_view(
    snapshot: &dyn ReadSnapshot,
    id: &str,
    effective: bool,
    reader: &Principal,
) -> Result<AgentView, ErrorBody> {
    let record = snapshot
        .get(EntityKind::Agent, id)
        .await
        .map_err(|e| read_error(&e))?
        .ok_or_else(|| not_found(EntityKind::Agent, id))?;
    let effective_config = match &record.entity {
        Entity::Agent(agent) if effective => Some(match agent.config.prompt_mode {
            Some(prompt_mode) => EffectiveConfig {
                prompt_mode,
                prompt_mode_source: PromptModeSource::Agent,
            },
            None => EffectiveConfig {
                prompt_mode: project_prompt_mode(snapshot).await?,
                prompt_mode_source: PromptModeSource::Project,
            },
        }),
        _ => None,
    };
    Ok(AgentView {
        agent: versioned(&record, reader)?,
        effective_config,
    })
}

/// The authored fields of a stored task or agent, projected and digested as
/// protocol 2 does, so that the digest is the `base_digest` which
/// `definition.apply` compares. No runtime field is among them, an agent's host
/// capability included, and the document carries no revision.
async fn definition(
    snapshot: &dyn ReadSnapshot,
    kind: EntityKind,
    id: &str,
    reader: &Principal,
) -> Result<DefinitionDocument, ErrorBody> {
    let record = snapshot
        .get(kind, id)
        .await
        .map_err(|e| read_error(&e))?
        .ok_or_else(|| not_found(kind, id))?;
    let authored = match &record.entity {
        Entity::Task(task) => task_authored(task),
        Entity::Agent(agent) => agent_authored(&readable_agent(agent, reader)),
        _ => return Err(not_found(kind, id)),
    };
    definition_document(&authored)
}

/// The project's prompt mode: its config row, or the default when it has none.
pub(super) async fn project_prompt_mode(
    snapshot: &dyn ReadSnapshot,
) -> Result<PromptMode, ErrorBody> {
    let Some(row) = snapshot
        .get(EntityKind::Config, "defaults.agent.prompt_mode")
        .await
        .map_err(|e| read_error(&e))?
    else {
        return Ok(default_config().defaults.agent.prompt_mode);
    };
    match &row.entity {
        Entity::Config(entry) => serde_json::from_str(&entry.value).ok(),
        _ => None,
    }
    .ok_or_else(|| {
        ErrorBody::new(
            ErrorCode::General,
            "the stored project prompt mode is not valid",
            Execution::NotExecuted,
        )
    })
}

async fn stored(
    snapshot: &dyn ReadSnapshot,
    kind: EntityKind,
    id: &str,
    reader: &Principal,
) -> Result<Option<Versioned<Value>>, ErrorBody> {
    let record = snapshot.get(kind, id).await.map_err(|e| read_error(&e))?;
    record
        .as_ref()
        .map(|record| versioned(record, reader))
        .transpose()
}

fn expired(context: &Value, now: &str) -> bool {
    context
        .get("expires_at")
        .and_then(Value::as_str)
        .is_some_and(|expiry| expiry < now)
}

fn not_found(kind: EntityKind, id: &str) -> ErrorBody {
    let id = display_entity_id(id);
    let error = match kind {
        EntityKind::Task => DomainError::TaskNotFound(id),
        EntityKind::Agent => DomainError::AgentNotFound(id),
        EntityKind::Goal => DomainError::GoalNotFound(id),
        EntityKind::Team => DomainError::TeamNotFound(id),
        _ => {
            return ErrorBody::new(
                ErrorCode::NotFound,
                "entity not found",
                Execution::NotExecuted,
            );
        }
    };
    ErrorBody::from_domain(&error, Execution::NotExecuted)
}

pub(super) fn encode<T: Serialize>(value: &T) -> Result<Box<RawValue>, ErrorBody> {
    serde_json::value::to_raw_value(value).map_err(|_| {
        ErrorBody::new(
            ErrorCode::General,
            "result could not be encoded",
            Execution::NotExecuted,
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ops::OpContext;
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use orch_core::store::{
        Caller, CommitEvidence, Cursor, Entity, EntityKind, Lane, Principal, ReadSnapshot,
        Revision, StorageExt, WriteWork,
    };
    use orch_domain::TuiPaletteName;
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::{SqliteStorage, StorageOptions};
    use orch_proto::bounded::Id;
    use orch_proto::frame::{MAX_FRAME_BYTES, RequestId};
    use orch_proto::handshake::{self, CallerKind, Session, SessionMode};
    use orch_proto::ops::args::{
        AgentGetArgs, ConfigGlobalGetArgs, ConfigGlobalShowArgs, ContextGetArgs, GoalGetArgs,
        RunGetArgs, TaskGetArgs, TaskListArgs, TeamForAgentArgs, TeamGetArgs,
    };
    use orch_proto::v3::key::RequestKey;
    use serde_json::{Value, json};
    use std::collections::VecDeque;
    use std::sync::Arc;

    const PROJECT: &str = "test-project";
    const ID: &str = "test-row";
    const MISSING: &str = "test-Row";
    const AT: &str = "2026-01-10T00:00:00.000Z";
    const OBSERVED: u64 = 73;

    fn owner() -> Caller {
        Caller {
            principal: Principal::Owner {
                identity: "test-owner".into(),
            },
            project: PROJECT.into(),
        }
    }

    fn session() -> OpContext {
        OpContext::new(Session {
            caller: handshake::Caller {
                kind: CallerKind::Cli,
                agent_id: None,
                pid: None,
            },
            mode: SessionMode::Normal,
        })
    }

    fn authority<'a>(caller: &'a Caller, session: &'a OpContext) -> Authority<'a> {
        Authority {
            project: PROJECT,
            caller,
            session: Some(session),
            lease: None,
        }
    }

    fn frame(req: Request) -> RequestFrame3 {
        RequestFrame3 {
            id: RequestId(17_u64.try_into().unwrap()),
            key: Some(RequestKey::new("test-read-key-0001").unwrap()),
            req,
            expected_revision: None,
            page: None,
            agent_limit: Default::default(),
        }
    }

    fn gets(id: &str) -> [Request; 6] {
        let id = Id::try_from(id).unwrap();
        [
            Request::TaskGet(TaskGetArgs { id: id.clone() }),
            Request::GoalGet(GoalGetArgs { id: id.clone() }),
            Request::AgentGet(AgentGetArgs {
                id: id.clone(),
                effective: false,
            }),
            Request::TeamGet(TeamGetArgs { id: id.clone() }),
            Request::RunGet(RunGetArgs { id: id.clone() }),
            Request::ContextGet(ContextGetArgs { key: id }),
        ]
    }

    fn rows() -> [Entity; 6] {
        // The same key in each family makes a wrong family binding observable.
        [
            ("task", json!({
                "id": ID, "title": "test task", "description": "", "status": "todo",
                "priority": 2, "created_at": AT, "updated_at": AT, "attempts": 0, "max_attempts": 3
            })),
            ("goal", json!({
                "id": ID, "title": "test goal", "description": "", "status": "active", "created_at": AT
            })),
            ("agent", json!({
                "id": ID, "name": "test agent", "adapter": "shell", "config": {}, "status": "idle",
                "stats": {"tasks_completed":0, "tasks_failed":0, "total_runs":0, "total_runtime_ms":0}
            })),
            ("team", json!({
                "id": ID, "name": "test team", "status": "active", "members": [], "task_pool": [],
                "lead_agent_id": "test-lead", "created_at": AT, "updated_at": AT,
                "config": {"auto_claim": false}
            })),
            ("run", json!({
                "id": ID, "task_id": "test-task", "agent_id": "test-agent", "attempt": 1,
                "status": "preparing", "started_at": AT, "workspace_path": "test-workspace",
                "prompt": "test prompt"
            })),
            ("context", json!({
                "key": ID, "value": "test context", "created_at": AT, "updated_at": AT
            })),
        ]
        .map(|(kind, value)| serde_json::from_value(json!({"kind": kind, "value": value})).unwrap())
    }

    fn sqlite() -> (tempfile::TempDir, SqliteStorage) {
        let root = tempfile::tempdir().unwrap();
        let data = DataDir::acquire(
            &root.path().join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: AT.into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .unwrap();
        let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
        (root, storage)
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn peer_listen_keeps_the_registry_shape_when_config_get_has_a_revision() {
        use orch_core::store::ConfigEntry;

        const KEY: &str = "peer.listen";
        for (stored, expected) in [
            (None, Some(json!({ "key": KEY }))),
            (Some("null"), Some(json!({ "key": KEY }))),
            (
                Some(r#""127.0.0.1:1""#),
                Some(json!({ "key": KEY, "value": "127.0.0.1:1" })),
            ),
            (Some("42"), None),
        ] {
            let (_root, storage) = sqlite();
            if let Some(stored) = stored {
                storage
                    .transaction(owner(), Lane::Entities, move |unit| {
                        unit.create(Entity::Config(ConfigEntry {
                            key: KEY.into(),
                            value: stored.into(),
                        }))
                    })
                    .await
                    .expect("seed the invented listen row");
            }
            let snapshot = storage.read(owner()).await.expect("read invented settings");
            let registry = peer_listen(snapshot.as_ref()).await;
            let config = config::value(snapshot.as_ref(), KEY).await;
            if let Some(expected) = expected {
                assert_eq!(
                    serde_json::to_value(registry.expect("valid registry setting"))
                        .expect("encode the registry setting"),
                    expected
                );
                assert_eq!(
                    config
                        .expect("valid stored setting")
                        .revision
                        .map(orch_proto::v3::revision::Revision::get),
                    stored.map(|_| 1)
                );
            } else {
                let error = config.expect_err("the standalone reader rejects the same row");
                assert_eq!(error.execution, Execution::NotExecuted);
                assert_eq!(
                    registry.expect_err("the registry rejects damaged settings"),
                    error
                );
            }
            drop(snapshot);
            storage.close().await.expect("close the invented storage");
        }
    }

    // Admit only the storage access the reply can legitimately make.
    struct Reads<'a>(Option<&'a SqliteStorage>);

    #[async_trait::async_trait]
    impl Storage for Reads<'_> {
        async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
            self.0
                .expect("the request must be refused before storage")
                .read(caller)
                .await
        }

        async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> orch_core::store::Result<()> {
            panic!("a single-entity get cannot write")
        }

        async fn write_daemon_owned(
            &self,
            _: Caller,
            _: Lane,
            _: WriteWork,
            _: Arc<dyn CommitEvidence>,
        ) -> orch_core::store::Result<()> {
            panic!("a single-entity get cannot write")
        }
    }

    fn assert_frame(reply: ReadReply, request: &RequestFrame3, payload: Value) {
        let lines: Vec<_> = reply.lines().collect();
        assert_eq!(lines.len(), 1, "a small reply is one frame");
        assert_eq!(
            serde_json::from_slice::<Value>(&lines[0]).unwrap(),
            json!({"id": request.id, "ok": payload, "commit_seq": OBSERVED}),
            "{}",
            request.req.name(),
        );
    }

    #[tokio::test]
    async fn six_gets_return_exact_versioned_rows_without_mutation() {
        let (_root, storage) = sqlite();
        let caller = owner();
        let session = session();
        let authority = authority(&caller, &session);
        for ((req, missing), row) in gets(ID).into_iter().zip(gets(MISSING)).zip(rows()) {
            let kind = row.kind();
            let before = storage
                .transaction(caller.clone(), Lane::Entities, move |unit| {
                    let first = unit.create(row.clone())?;
                    unit.update(row, first.revision)
                })
                .await
                .unwrap();
            assert_eq!(before.revision.get(), 2);

            let mut payload = json!(before.entity)["value"].clone();
            payload["revision"] = json!(2);
            // A local agent is read with the host's capability; its row is not (#1228).
            if kind == EntityKind::Agent {
                let host = orch_infra::storage::agent::host_capability();
                payload["capabilities"] = json!([host]);
            }
            // `goal.get` and `agent.get` keep the shape protocol 2 gives them.
            let payload = match kind {
                EntityKind::Goal => json!({"goal": payload, "tasks": []}),
                EntityKind::Agent => json!({"agent": payload}),
                _ => payload,
            };
            let request = frame(req);
            let reply = get_reply(&Reads(Some(&storage)), &authority, &request, OBSERVED)
                .await
                .unwrap();
            assert_frame(reply, &request, payload);

            let missing = frame(missing);
            let reply = get_reply(&Reads(Some(&storage)), &authority, &missing, OBSERVED).await;
            if matches!(missing.req, Request::RunGet(_) | Request::ContextGet(_)) {
                assert_frame(reply.unwrap(), &missing, Value::Null);
            } else {
                let error = reply.unwrap_err();
                assert_eq!(error.code, ErrorCode::NotFound, "{}", missing.req.name());
                assert_eq!(error.execution, Execution::NotExecuted);
            }
            let snapshot = storage.read(caller.clone()).await.unwrap();
            assert_eq!(snapshot.get(kind, ID).await.unwrap(), Some(before));
            assert_eq!(snapshot.get(kind, MISSING).await.unwrap(), None);
        }
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn expired_context_is_absent_without_purging_the_row() {
        let (_root, storage) = sqlite();
        let [.., mut row] = rows();
        let Entity::Context(entry) = &mut row else {
            panic!("expected a context fixture");
        };
        entry.expires_at = Some("2000-01-01T00:00:00.000Z".into());
        let caller = owner();
        let before = storage
            .transaction(caller.clone(), Lane::Entities, move |unit| unit.create(row))
            .await
            .unwrap();
        let request = frame(Request::ContextGet(ContextGetArgs {
            key: Id::try_from(ID).unwrap(),
        }));
        let reply = get_reply(
            &Reads(Some(&storage)),
            &authority(&caller, &session()),
            &request,
            OBSERVED,
        )
        .await
        .unwrap();
        assert_frame(reply, &request, Value::Null);
        let snapshot = storage.read(caller).await.unwrap();
        assert_eq!(
            snapshot.get(before.entity.kind(), ID).await.unwrap(),
            Some(before)
        );
        drop(snapshot);
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn missing_entities_are_named_in_authorized_gets() {
        let (_root, storage) = sqlite();
        let caller = owner();
        let session = session();
        let authority = authority(&caller, &session);
        let [task, goal, agent, team, ..] = gets(ID);
        for (family, request) in [
            ("Task", task),
            ("Goal", goal),
            ("Agent", agent),
            ("Team", team),
        ] {
            let error = get_reply(&storage, &authority, &frame(request), OBSERVED)
                .await
                .expect_err("the entity was never stored");
            assert_eq!(error.code, ErrorCode::NotFound);
            assert_eq!(error.execution, Execution::NotExecuted);
            assert_eq!(error.message.as_str(), format!("{family} not found: {ID}"));
        }
        storage.close().await.expect("close the fixture");
    }

    #[tokio::test]
    async fn wrong_variant_is_refused_before_storage() {
        let request = frame(Request::TaskList(TaskListArgs {
            status: None,
            goal_id: None,
        }));
        let error = get_reply(
            &Reads(None),
            &authority(&owner(), &session()),
            &request,
            OBSERVED,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArguments);
        assert_eq!(error.execution, Execution::NotExecuted);
    }

    #[tokio::test]
    async fn all_gets_refuse_wrong_project_before_storage() {
        let caller = Caller {
            project: "other-test-project".into(),
            ..owner()
        };
        let session = session();
        let authority = authority(&caller, &session);
        for req in gets(ID) {
            let error = get_reply(&Reads(None), &authority, &frame(req), OBSERVED)
                .await
                .unwrap_err();
            assert_eq!(error.code, ErrorCode::NotPermitted);
            assert_eq!(error.execution, Execution::NotExecuted);
        }
    }

    #[tokio::test]
    async fn closed_sqlite_read_error_is_propagated() {
        let (_root, storage) = sqlite();
        storage.close().await.unwrap();
        let request = frame(Request::ContextGet(ContextGetArgs {
            key: Id::try_from(ID).unwrap(),
        }));
        let error = get_reply(
            &storage,
            &authority(&owner(), &session()),
            &request,
            OBSERVED,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, ErrorCode::General);
        assert_eq!(error.execution, Execution::Unknown);
        assert_eq!(error.message.as_str(), "storage operation failed");
    }

    fn page(ids: &[&str], next: Option<&str>) -> Page<Record> {
        let [template, ..] = rows();
        let items = ids
            .iter()
            .map(|id| {
                let mut entity = template.clone();
                let Entity::Task(task) = &mut entity else {
                    panic!("expected a task fixture");
                };
                task.id = (*id).into();
                Record {
                    entity,
                    revision: Revision::ONE,
                    position: 1,
                }
            })
            .collect();
        Page {
            items,
            next_cursor: next.map(cursor),
            total: None,
        }
    }

    fn cursor(value: &str) -> Cursor {
        Cursor::new(value.into()).unwrap()
    }

    type Walk = Result<Vec<String>, ErrorBody>;

    /// Walk scripted pages. A read past the script fails the test, so a walk
    /// that goes on where it must stop cannot spin.
    async fn walk(script: Vec<Page<Record>>) -> (Walk, Vec<Option<Cursor>>) {
        let mut script = VecDeque::from(script);
        let mut asked = Vec::new();
        let result = linked_tasks(ID, &owner().principal, |request| {
            asked.push(request.cursor);
            std::future::ready(Ok(script.pop_front().expect("a read past the last page")))
        })
        .await;
        assert!(script.is_empty(), "every scripted page is read");
        let ids = result.map(|tasks| {
            tasks
                .iter()
                .map(|task| json!(task)["id"].as_str().unwrap().to_owned())
                .collect()
        });
        (ids, asked)
    }

    #[tokio::test]
    async fn an_empty_page_that_continues_is_refused_without_a_partial_result() {
        let first = vec![page(&[], Some("test-cursor-1"))];
        let after_rows = vec![
            page(&["test-a"], Some("test-cursor-1")),
            page(&[], Some("test-cursor-2")),
        ];
        for (script, expected) in [
            (first, vec![None]),
            (after_rows, vec![None, Some(cursor("test-cursor-1"))]),
        ] {
            let (result, asked) = walk(script).await;
            let error = result.unwrap_err();
            assert_eq!(error.code, ErrorCode::General);
            assert_eq!(error.execution, Execution::NotExecuted);
            assert_eq!(
                error.message.as_str(),
                "the task list returned an empty page with a cursor"
            );
            assert_eq!(asked, expected);
        }
    }

    #[tokio::test]
    async fn an_empty_last_page_ends_the_walk() {
        let (result, asked) = walk(vec![page(&[], None)]).await;
        assert_eq!(result.unwrap(), Vec::<String>::new());
        assert_eq!(asked, [None]);

        let (result, asked) = walk(vec![
            page(&["test-a"], Some("test-cursor-1")),
            page(&[], None),
        ])
        .await;
        assert_eq!(result.unwrap(), ["test-a"]);
        assert_eq!(asked, [None, Some(cursor("test-cursor-1"))]);
    }

    fn nonmatching_team_page(next: &str) -> Page<Record> {
        let entity = rows()
            .into_iter()
            .find(|entity| matches!(entity, Entity::Team(_)))
            .expect("a nonmatching team fixture");
        Page {
            items: vec![Record {
                entity,
                revision: Revision::ONE,
                position: 1,
            }],
            next_cursor: Some(cursor(next)),
            total: None,
        }
    }

    async fn walk_teams(script: Vec<Page<Record>>) -> Result<Option<Versioned<Value>>, ErrorBody> {
        let mut script = VecDeque::from(script);
        let mut expected_cursor = None;
        let result = team_of("test-agent", &owner().principal, |request| {
            assert_eq!(request.cursor, expected_cursor);
            let found = script.pop_front().expect("an unexpected team page fetch");
            expected_cursor = found.next_cursor.clone();
            std::future::ready(Ok(found))
        })
        .await;
        assert!(script.is_empty(), "every scripted team page is read");
        result
    }

    #[tokio::test]
    async fn team_lookup_refuses_an_empty_continued_page() {
        for script in [
            vec![page(&[], Some("test-cursor-1"))],
            vec![
                nonmatching_team_page("test-cursor-1"),
                page(&[], Some("test-cursor-2")),
            ],
        ] {
            let error = walk_teams(script).await.unwrap_err();
            assert_eq!(
                error,
                ErrorBody::new(
                    ErrorCode::General,
                    "the team list returned an empty page with a cursor",
                    Execution::NotExecuted,
                )
            );
        }
    }

    #[tokio::test]
    async fn team_lookup_returns_absence_at_an_empty_terminal_page() {
        for script in [
            vec![page(&[], None)],
            vec![nonmatching_team_page("test-cursor-1"), page(&[], None)],
        ] {
            assert!(walk_teams(script).await.unwrap().is_none());
        }
    }

    /// A team row, with `test-agent` among its members or not.
    fn team(id: &str, status: &str, has_agent: bool) -> Record {
        let members = if has_agent {
            json!([{"agent_id": "test-agent", "role": "member", "joined_at": AT}])
        } else {
            json!([])
        };
        let value = json!({
            "id": id, "name": "test team", "status": status, "members": members,
            "task_pool": [], "lead_agent_id": "test-lead", "created_at": AT,
            "updated_at": AT, "config": {"auto_claim": false}
        });
        Record {
            entity: serde_json::from_value(json!({"kind": "team", "value": value})).unwrap(),
            revision: Revision::ONE,
            position: 1,
        }
    }

    fn team_page(teams: Vec<Record>, next: &str) -> Page<Record> {
        Page {
            items: teams,
            next_cursor: Some(cursor(next)),
            total: None,
        }
    }

    #[tokio::test]
    async fn team_lookup_refuses_a_walk_that_comes_round() {
        // Each page is one team without the agent and the cursor after it. The
        // script ends at the page which must be refused.
        let cases: [&[(&str, &str)]; 6] = [
            // The same page again, at once, after one which no doubling mark holds.
            &[("a", "1"), ("b", "2"), ("c", "3"), ("c", "3")],
            // The same team under a new cursor.
            &[("a", "1"), ("a", "2")],
            // The same cursor over a new team.
            &[("a", "1"), ("b", "1")],
            // Two teams in turn, under new cursors.
            &[("a", "1"), ("b", "2"), ("a", "3"), ("b", "4")],
            // Two cursors in turn, over new teams.
            &[("a", "1"), ("b", "2"), ("c", "1"), ("d", "2")],
            // Three pages round, after one that does not come back.
            &[
                ("x", "0"),
                ("a", "1"),
                ("b", "2"),
                ("c", "3"),
                ("a", "1"),
                ("b", "2"),
                ("c", "3"),
            ],
        ];
        for case in cases {
            let script = case
                .iter()
                .map(|(id, next)| team_page(vec![team(id, "active", false)], next))
                .collect();
            let error = walk_teams(script).await.unwrap_err();
            assert_eq!(
                error,
                ErrorBody::new(
                    ErrorCode::General,
                    "the team list repeated a cursor or a team",
                    Execution::NotExecuted,
                ),
                "{case:?}",
            );
        }
    }

    #[tokio::test]
    async fn team_lookup_takes_the_first_active_team_after_many_pages() {
        let mut script: Vec<_> = (0..40)
            .map(|n| {
                // An inactive team with the agent is passed over.
                let row = team(&format!("test-team-{n:02}"), "disbanded", true);
                team_page(vec![row], &format!("test-cursor-{n}"))
            })
            .collect();
        script.push(team_page(
            vec![
                team("test-other", "active", false),
                team("test-first", "active", true),
                team("test-second", "active", true),
            ],
            "test-cursor-last",
        ));
        let found = walk_teams(script).await.unwrap().expect("a team");
        assert_eq!(json!(found)["id"], "test-first");
    }

    #[tokio::test]
    async fn team_for_agent_walks_more_than_two_sqlite_pages() {
        let (_root, storage) = sqlite();
        let caller = owner();
        let count = 2 * MAX_LIMIT as usize + 1;
        storage
            .transaction(caller.clone(), Lane::Entities, move |unit| {
                for n in 0..count {
                    // Only the last team in list order has the agent.
                    let row = team(&format!("test-team-{n:04}"), "active", n + 1 == count);
                    unit.create(row.entity)?;
                }
                Ok(())
            })
            .await
            .unwrap();
        let request = frame(Request::TeamForAgent(TeamForAgentArgs {
            agent_id: Id::try_from("test-agent").unwrap(),
        }));
        let session = session();
        let authority = authority(&caller, &session);
        let reply = get_reply(&Reads(Some(&storage)), &authority, &request, OBSERVED)
            .await
            .unwrap();
        let lines: Vec<_> = reply.lines().collect();
        assert_eq!(lines.len(), 1);
        let frame: Value = serde_json::from_slice(&lines[0]).unwrap();
        assert_eq!(frame["ok"]["id"], format!("test-team-{:04}", count - 1));
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn continuing_pages_are_walked_in_order_from_each_cursor() {
        let (result, asked) = walk(vec![
            page(&["test-a", "test-b"], Some("test-cursor-1")),
            page(&["test-c"], Some("test-cursor-2")),
            page(&["test-d"], None),
        ])
        .await;
        assert_eq!(result.unwrap(), ["test-a", "test-b", "test-c", "test-d"]);
        assert_eq!(
            asked,
            [
                None,
                Some(cursor("test-cursor-1")),
                Some(cursor("test-cursor-2"))
            ]
        );
    }

    fn global_get(key: &str) -> Request {
        Request::ConfigGlobalGet(ConfigGlobalGetArgs {
            key: Id::try_from(key).unwrap(),
        })
    }

    fn global_show() -> Request {
        Request::ConfigGlobalShow(ConfigGlobalShowArgs {})
    }

    /// A supplied config that differs from the default in every field.
    fn supplied(activity_filter: String) -> GlobalConfig {
        let mut config = GlobalConfig::default();
        config.tui.palette = TuiPaletteName::Nord;
        config.tui.activity_filter = activity_filter;
        config.tui.notifications.toast = false;
        config.tui.notifications.bell = true;
        config
    }

    fn global(request: Request, config: &GlobalConfig) -> Result<ReadReply, ErrorBody> {
        global_config_reply(
            &authority(&owner(), &session()),
            &frame(request),
            config,
            OBSERVED,
        )
    }

    /// The result of a reply, and for a single frame its length without the LF.
    fn decoded(reply: ReadReply) -> (Value, Option<usize>) {
        let mut lines: Vec<_> = reply.lines().collect();
        let last = lines.pop().unwrap();
        assert!(last.len() - 1 <= MAX_FRAME_BYTES);
        let terminal: Value = serde_json::from_slice(&last).unwrap();
        assert_eq!(terminal["commit_seq"], OBSERVED);
        if lines.is_empty() {
            return (terminal["ok"].clone(), Some(last.len() - 1));
        }
        let mut raw = Vec::new();
        for line in &lines {
            assert!(line.len() - 1 <= MAX_FRAME_BYTES);
            let line: Value = serde_json::from_slice(line).unwrap();
            let data = line["part"]["data"].as_str().unwrap();
            raw.extend(STANDARD.decode(data).unwrap());
        }
        assert_eq!(terminal["ok"]["bytes"], raw.len());
        (serde_json::from_slice(&raw).unwrap(), None)
    }

    #[test]
    fn global_config_get_answers_its_two_keys_from_the_supplied_value() {
        let config = supplied("errors".into());
        for (key, expected) in [
            (
                "activity_filter",
                json!({"key": "activity_filter", "value": "errors"}),
            ),
            ("palette", json!({"key": "palette", "value": "nord"})),
            // Any other key has no value, as in protocol 2.
            ("notifications", json!({"key": "notifications"})),
            ("tui.palette", json!({"key": "tui.palette"})),
            ("", json!({"key": ""})),
        ] {
            let reply = global(global_get(key), &config).unwrap();
            assert_eq!(decoded(reply).0, expected);
        }
    }

    #[test]
    fn global_config_show_returns_the_whole_supplied_value() {
        let reply = global(global_show(), &supplied("tools".into())).unwrap();
        assert_eq!(
            decoded(reply).0,
            json!({"tui": {
                "palette": "nord",
                "activity_filter": "tools",
                "notifications": {"toast": false, "bell": true},
            }})
        );
    }

    /// The host reader passes any activity filter through, so both reads are
    /// bounded on encoded bytes: one frame, then parts.
    #[test]
    fn global_config_replies_are_one_frame_up_to_the_bound_and_parts_above_it() {
        const PROBE: usize = 70_000;
        for request in [global_get("activity_filter"), global_show()] {
            let read = |filter: String| {
                let config = supplied(filter.clone());
                let (result, frame) = decoded(global(request.clone(), &config).unwrap());
                let value = if result.get("tui").is_some() {
                    &result["tui"]["activity_filter"]
                } else {
                    &result["value"]
                };
                assert!(value.as_str() == Some(filter.as_str()), "not whole");
                frame
            };
            let edge = PROBE + MAX_FRAME_BYTES - read("a".repeat(PROBE)).unwrap();
            assert_eq!(read("a".repeat(edge)), Some(MAX_FRAME_BYTES));
            assert_eq!(read("a".repeat(edge + 1)), None, "{}", request.name());
            // The bound counts encoded bytes: with a last character that takes
            // two, one character fewer fills the frame.
            let quoted = |plain: usize| format!("{}\"", "a".repeat(plain));
            assert_eq!(read(quoted(edge - 2)), Some(MAX_FRAME_BYTES));
            assert_eq!(read(quoted(edge - 1)), None, "{}", request.name());
            // Short as stored, six times as long on the wire.
            assert_eq!(read("\u{1}".repeat(MAX_FRAME_BYTES / 6 + 1)), None);
        }
    }

    #[test]
    fn global_config_replies_over_the_ceiling_are_refused_by_name() {
        // Six bytes each on the wire, so the value alone reaches the ceiling.
        let config = supplied("\u{1}".repeat(MAX_STREAMED_RESULT_BYTES / 6));
        for (request, name) in [
            (
                global_get("activity_filter"),
                "global config activity_filter",
            ),
            (global_show(), "global config"),
        ] {
            let error = global(request, &config).unwrap_err();
            assert_eq!(error.code, ErrorCode::General);
            assert_eq!(error.execution, Execution::NotExecuted);
            assert_eq!(
                error.message.as_str(),
                format!(
                    "{name}: the result is more than the {MAX_STREAMED_RESULT_BYTES}-byte local transport bound"
                )
            );
        }
    }

    /// Permission is decided first: a refused principal is told nothing of the
    /// supplied value, and another operation is not answered from it.
    #[test]
    fn global_config_replies_refuse_other_principals_and_operations() {
        let config = supplied("all".into());
        let other_project = Caller {
            project: "other-test-project".into(),
            ..owner()
        };
        let worker = Caller {
            principal: Principal::Worker {
                identity: "test-worker".into(),
            },
            project: PROJECT.into(),
        };
        // `authority` holds no lease, without which a task principal has no access.
        let task = Caller {
            principal: Principal::Task {
                identity: "test-task-identity".into(),
                task: "test-task".into(),
                run: "test-run".into(),
                lineage: "test-lineage".into(),
                epoch: 1,
            },
            project: PROJECT.into(),
        };
        let session = session();
        for caller in [other_project, worker, task] {
            for request in [global_get("palette"), global_show()] {
                let error = global_config_reply(
                    &authority(&caller, &session),
                    &frame(request),
                    &config,
                    OBSERVED,
                )
                .unwrap_err();
                assert_eq!(error.code, ErrorCode::NotPermitted, "{caller:?}");
                assert_eq!(error.execution, Execution::NotExecuted);
            }
        }
        let [_, _, _, _, _, stored] = gets(ID);
        let error = global(stored, &config).unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArguments);
        assert_eq!(error.execution, Execution::NotExecuted);
    }

    // The session that will own this reply is a spawned task.
    fn send<T: Send>(future: T) -> T {
        future
    }

    #[tokio::test]
    async fn goal_get_walks_more_than_one_sqlite_page() {
        let (_root, storage) = sqlite();
        let caller = owner();
        let [task, goal, ..] = rows();
        let count = MAX_LIMIT as usize + 1;
        storage
            .transaction(caller.clone(), Lane::Entities, move |unit| {
                unit.create(goal)?;
                for n in 0..count {
                    let mut entity = task.clone();
                    let Entity::Task(row) = &mut entity else {
                        panic!("expected a task fixture");
                    };
                    row.id = format!("test-task-{n:04}");
                    row.goal_id = Some(ID.into());
                    unit.create(entity)?;
                }
                // A task of no goal stays out of the reply.
                unit.create(task)?;
                Ok(())
            })
            .await
            .unwrap();
        let request = frame(Request::GoalGet(GoalGetArgs {
            id: Id::try_from(ID).unwrap(),
        }));
        let session = session();
        let authority = authority(&caller, &session);
        let reads = Reads(Some(&storage));
        let reply = send(get_reply(&reads, &authority, &request, OBSERVED))
            .await
            .unwrap();
        let lines: Vec<_> = reply.lines().collect();
        assert_eq!(lines.len(), 1);
        let frame: Value = serde_json::from_slice(&lines[0]).unwrap();
        let ids: Vec<_> = frame["ok"]["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|task| task["id"].as_str().unwrap())
            .collect();
        let expected: Vec<_> = (0..count).map(|n| format!("test-task-{n:04}")).collect();
        assert_eq!(ids, expected);
        storage.close().await.unwrap();
    }
}
