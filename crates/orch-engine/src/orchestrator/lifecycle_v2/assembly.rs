//! Private normal daemon facade and trusted dispatch inputs. No file-daemon
//! entry point calls this module. Original typed completions remain owned here.
use std::sync::Arc;

use orch_core::{
    clock::Clock,
    ids::IdGenerator,
    process::{HeldProcessManager, SpawnAdmission},
    storage::ConfigStore,
    store::{
        Caller, Entity, EntityKind, Filter, Lane, PageRequest, ReadSnapshot, Record, Storage,
        StorageExt, StoreError,
    },
    template::{GoalContext, GoalTaskRow, RetryContext},
    workspace::TaskWorkspaceManager,
};
use orch_domain::{Agent, AgentConfig, OrchestratorConfig, PromptMode, RunStatus, Task};
use orch_infra::template::{
    BuildPromptOptions, build_eco_prompt_context, build_prompt_context, render_prompt,
};

use super::coordinator::{self, Dependencies};
use crate::container::{
    RetryDiagnosticScratch, finish_spool::port::FinishSpool, held_launch::Factory,
    restart_authority::Authority,
};

pub(crate) struct TrustedNormalSource {
    pub(crate) config: Arc<dyn ConfigStore>,
}

/// A native dispatch request naming stored entities and a request key.
pub struct Request {
    pub task: String,
    pub agent: String,
    pub key: String,
    pub explicit: bool,
}

pub(crate) struct Lifecycle {
    inner: coordinator::Runtime,
}

/// The live original child of one task, as this lifecycle holds it. It exists
/// only in memory, only from the child's release until it is reaped, so a
/// lifecycle that did not launch the child has none and no stored row can
/// stand in for it.
#[derive(Clone)]
pub(crate) struct Supervision {
    /// The run the child belongs to.
    pub run: String,
    /// The fenced lease the child was launched under.
    pub lease: orch_core::store::leases::Lease,
    /// The authority session on the task when the child was launched.
    pub session: Option<String>,
}

impl Supervision {
    /// Whether `lease` is the one the child was launched under, for `task`
    /// and `run`, with the authority session it was launched for. A renewal
    /// may have moved the expiry; identity is what fences.
    pub(crate) fn covers(
        &self,
        task: &str,
        run: &str,
        session: Option<&str>,
        lease: &orch_core::store::leases::Lease,
    ) -> bool {
        self.run == run
            && self.session.as_deref() == session
            && lease.task == task
            && super::start::same_lease(lease, &self.lease)
    }
}
#[derive(Debug)]
/// Retained native dispatch outcome; dropping its waiter does not stop work.
pub struct Completion(Arc<std::result::Result<coordinator::Outcome, coordinator::Error>>);
impl Completion {
    pub fn failed(&self) -> bool {
        self.0.is_err()
    }
    pub fn replayed(&self) -> bool {
        matches!(self.0.as_ref(), Ok(coordinator::Outcome::Replay(_)))
    }
    pub fn blocked(&self) -> bool {
        matches!(self.0.as_ref(), Ok(coordinator::Outcome::Blocked(_)))
    }
    /// Why a request did not start, for an owner that must tell the kinds
    /// apart. `None` when the request was not blocked.
    pub fn block_kind(&self) -> Option<&'static str> {
        match self.0.as_ref() {
            Ok(coordinator::Outcome::Blocked(reason)) => Some(reason.as_str()),
            _ => None,
        }
    }
}
#[derive(Debug)]
pub(crate) struct Report(
    coordinator::Report,
    Vec<crate::peer_facade::runtime::JoinedPhase>,
    Vec<crate::container::assembly::native_facade::JoinedMessage>,
    Vec<Arc<crate::peer_facade::PeerWorkerCleanupFailure>>,
);
impl Report {
    pub(crate) fn include_cleanup(
        &mut self,
        cleanup: Vec<Arc<crate::peer_facade::PeerWorkerCleanupFailure>>,
    ) {
        self.3.extend(cleanup);
    }
    pub(crate) fn include_peer(&mut self, peer: Vec<crate::peer_facade::runtime::JoinedPhase>) {
        self.1.extend(peer);
    }
    pub(crate) fn include_messages(
        &mut self,
        messages: Vec<crate::container::assembly::native_facade::JoinedMessage>,
    ) {
        self.2.extend(messages);
    }
    pub(crate) fn failed(&self) -> usize {
        self.0.failed
            + self
                .2
                .iter()
                .filter(|result| match result {
                    Ok(phase) => phase.is_err(),
                    Err(_) => true,
                })
                .count()
            + self
                .1
                .iter()
                .filter(|result| match result {
                    Ok(phase) => phase.is_err(),
                    Err(_) => true,
                })
                .count()
            + self.3.len()
    }
    pub(crate) fn completed(&self) -> usize {
        self.0.completed
    }
    pub(crate) fn restart_remaining(&self) -> usize {
        self.0.restart_remaining
    }
}
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct Error(#[from] coordinator::Error);
/// Response receiver for work retained by the native lifecycle owner.
pub struct Job(coordinator::Job);
impl Job {
    pub async fn wait(self) -> Result<Completion, Error> {
        Ok(Completion(self.0.wait().await?))
    }
}
impl Lifecycle {
    #[allow(
        clippy::too_many_arguments,
        reason = "one assembly seam supplies the existing typed lifecycle dependencies"
    )]
    pub(crate) async fn assemble(
        storage: Arc<dyn Storage>,
        caller: Caller,
        scratch: Arc<RetryDiagnosticScratch>,
        process: Arc<dyn HeldProcessManager>,
        factory: Arc<Factory>,
        admission: Arc<dyn SpawnAdmission>,
        workspace: Arc<dyn TaskWorkspaceManager>,
        config: OrchestratorConfig,
        normal: Arc<TrustedNormalSource>,
        clock: Arc<dyn Clock>,
        ids: Arc<dyn IdGenerator>,
        events: Arc<crate::events::EventBus>,
        spool: Arc<dyn FinishSpool>,
        authority: Arc<Authority>,
        inbound: Option<std::sync::Weak<crate::peer_facade::inbound::Inbound>>,
    ) -> orch_core::Result<Self> {
        let deps = Dependencies {
            storage,
            caller,
            scratch,
            process,
            factory,
            admission,
            workspace,
            config,
            normal: Some(normal),
            inbound,
            templates: Arc::new(orch_infra::template::LiquidTemplateEngine::new()),
            skills: Arc::new(orch_infra::skills::FileSkillLoader::new()),
            clock,
            ids,
            events,
            #[cfg(test)]
            drop_completion_workspace: false,
        };
        let inner = coordinator::Runtime::new_bound(deps, spool, authority)
            .await
            .map_err(|e| orch_core::Error::other(e.to_string()))?;
        Ok(Self { inner })
    }
    pub(crate) async fn dispatch(&self, request: Request) -> Result<Job, Error> {
        Ok(Job(self
            .inner
            .dispatch(coordinator::Dispatch {
                task: request.task,
                agent: request.agent,
                key: request.key,
                explicit: request.explicit,
            })
            .await?))
    }
    pub(crate) async fn cancel(&self, task: &str) -> bool {
        self.inner.cancel(task).await
    }
    /// The serial claim gate for the outbound path; see the coordinator's `admit_claim`.
    pub(super) async fn admit_claim(
        &self,
    ) -> Result<
        std::result::Result<tokio::sync::OwnedMutexGuard<()>, coordinator::Blocked>,
        coordinator::Error,
    > {
        self.inner.admit_claim().await
    }
    /// What this lifecycle supervises for `task` right now: none before its
    /// child is released, once a cancel has been asked, after the child is
    /// reaped, and always for a child this lifecycle did not launch.
    pub(crate) fn supervision(&self, task: &str) -> Option<Supervision> {
        self.inner.supervision(task)
    }
    pub(crate) fn live_events(
        &self,
        task: &str,
        run: &str,
    ) -> Vec<orch_core::store::events::SequencedEvent> {
        self.inner.live_events(task, run)
    }
    pub(crate) async fn drain(&self) -> Report {
        Report(self.inner.drain().await, vec![], vec![], vec![])
    }
    pub(crate) async fn shutdown(&self) -> Report {
        Report(self.inner.shutdown().await, vec![], vec![], vec![])
    }
    pub(crate) async fn take_errors(&self) -> Vec<Completion> {
        self.inner
            .take_results()
            .await
            .into_iter()
            .map(Completion)
            .collect()
    }
}

pub(super) struct Prepared {
    pub prompt: String,
    pub system_prompt: Option<String>,
    pub config: AgentConfig,
    pub mail: Vec<Record>,
}
async fn rows(view: &dyn ReadSnapshot, filter: Filter) -> Result<Vec<Record>, StoreError> {
    let mut request = PageRequest::default();
    let mut result = Vec::new();
    loop {
        let page = view.list(&filter, &request).await?;
        result.extend(page.items);
        match page.next_cursor {
            Some(cursor) => request.cursor = Some(cursor),
            None => return Ok(result),
        }
    }
}

/// Called after the owned claim freshly binds task and agent, before the held
/// child exists. Reads never acknowledge mail or reconstruct process authority.
pub(super) async fn prepare(
    deps: &Dependencies,
    task: &Task,
    agent: &Agent,
    workspace: &str,
    agents: &[Agent],
) -> Result<Prepared, super::start::StartError> {
    let Some(normal) = &deps.normal else {
        let (prompt, system_prompt) = super::super::dispatch::render_local_prompt(
            deps.templates.as_ref(),
            deps.skills.as_ref(),
            task,
            agent,
            &deps.config,
            workspace,
            agents,
        )
        .await?;
        return Ok(Prepared {
            prompt,
            system_prompt,
            config: agent.config.clone(),
            mail: vec![],
        });
    };
    let mut config = deps.config.clone();
    // Match the existing normal prompt path: capture the current project mode
    // once; other runtime settings retain the startup/refresh snapshot.
    config.defaults.agent.prompt_mode = normal.config.read().await?.defaults.agent.prompt_mode;
    let effective = effective_agent_config(agent, &config);
    if effective.prompt_mode == Some(PromptMode::Eco) {
        crate::prompt_mode::check_agent_candidate(&config, &agent.id, &agent.name, &effective)?;
    }
    let now = deps.clock.now_ms();
    let view = deps.storage.read(deps.caller.clone()).await?;
    let mut context = indexmap::IndexMap::new();
    for row in rows(view.as_ref(), Filter::Context).await? {
        if let Entity::Context(entry) = row.entity {
            let live = match &entry.expires_at {
                Some(at) => orch_core::clock::epoch_ms_from_iso(at).is_some_and(|at| at > now),
                None => true,
            };
            if live {
                context.insert(entry.key, entry.value);
            }
        }
    }
    context.sort_keys();
    let mail = rows(
        view.as_ref(),
        Filter::PendingMessages {
            recipient: agent.id.clone(),
            now: orch_core::clock::iso_from_epoch_ms(now),
        },
    )
    .await?;
    let messages = mail
        .iter()
        .filter_map(|r| {
            if let Entity::Message(m) = &r.entity {
                Some(m.as_ref().clone())
            } else {
                None
            }
        })
        .collect::<Vec<_>>();
    let goal = if let Some(id) = &task.goal_id {
        match view.get(EntityKind::Goal, id).await? {
            Some(Record {
                entity: Entity::Goal(goal),
                ..
            }) => {
                let linked = rows(
                    view.as_ref(),
                    Filter::Tasks {
                        status: None,
                        goal: Some(id.clone()),
                    },
                )
                .await?
                .into_iter()
                .filter_map(|r| {
                    if let Entity::Task(t) = r.entity {
                        Some(*t)
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>();
                Some(GoalContext {
                    id: goal.id.clone(),
                    title: goal.title,
                    description: goal.description,
                    status: goal.status,
                    progress: context.get(&format!("{}-progress", goal.id)).cloned(),
                    task_names: linked
                        .iter()
                        .map(|t| format!("[{}] {}", t.status, t.title))
                        .collect(),
                    task_rows: linked
                        .into_iter()
                        .map(|t| GoalTaskRow {
                            id: t.id,
                            status: t.status,
                            title: t.title,
                        })
                        .collect(),
                })
            }
            _ => None,
        }
    } else {
        None
    };
    let retry_context = if task.attempts > 1 {
        let mut failed = rows(
            view.as_ref(),
            Filter::Runs {
                task: Some(task.id.clone()),
                agent: None,
            },
        )
        .await?
        .into_iter()
        .filter_map(|r| {
            if let Entity::Run(run) = r.entity {
                (run.status == RunStatus::Failed).then_some(*run)
            } else {
                None
            }
        })
        .collect::<Vec<_>>();
        failed.sort_by(|a, b| {
            b.finished_at
                .as_deref()
                .unwrap_or("")
                .cmp(a.finished_at.as_deref().unwrap_or(""))
        });
        if let Some(run) = failed.first() {
            let output = view
                .read_events_tail(&run.id, 50)
                .await?
                .into_iter()
                .filter(|e| {
                    matches!(
                        e.event.event_type,
                        orch_domain::RunEventType::AgentOutput | orch_domain::RunEventType::Error
                    )
                })
                .map(|e| match e.event.data {
                    serde_json::Value::String(s) => s,
                    value => value.to_string(),
                })
                .collect::<Vec<_>>()
                .join("\n");
            // No original collector custody is proven by a terminal row alone.
            Some(RetryContext {
                previous_error: run.error.clone().unwrap_or_else(|| "Unknown error".into()),
                previous_output: output,
                source_run_id: None,
            })
        } else {
            None
        }
    } else {
        None
    };
    drop(view);
    let options = BuildPromptOptions {
        all_agents: agents,
        retry_context,
        shared_context: Some(&context),
        feedback: task.feedback.clone(),
        messages: &messages,
        goal,
    };
    let prompt_context = if effective.prompt_mode == Some(PromptMode::Eco) {
        build_eco_prompt_context(task, agent, task.attempts, workspace, &config, options)
    } else {
        build_prompt_context(task, agent, task.attempts, workspace, &config, options)
    };
    let skills = deps
        .skills
        .load_skills(agent.config.skills.as_deref().unwrap_or_default())
        .await?;
    let prompt = render_prompt(
        deps.templates.as_ref(),
        config.prompt.as_ref(),
        &prompt_context,
        Some(&skills),
    )
    .await?;
    Ok(Prepared {
        prompt: prompt.prompt,
        system_prompt: prompt.system_prompt,
        config: effective,
        mail,
    })
}

/// Invocation-only defaults; definitions and stored agent configuration stay intact.
pub(crate) fn effective_agent_config(agent: &Agent, config: &OrchestratorConfig) -> AgentConfig {
    let mut effective = agent.config.clone();
    effective
        .max_turns
        .get_or_insert(config.defaults.agent.max_turns);
    effective
        .timeout_ms
        .get_or_insert(config.defaults.agent.timeout_ms);
    effective
        .stall_timeout_ms
        .get_or_insert(config.defaults.agent.stall_timeout_ms);
    effective
        .workspace_mode
        .get_or_insert(config.defaults.agent.workspace_mode);
    effective
        .approval_policy
        .get_or_insert(config.defaults.agent.approval_policy);
    effective
        .prompt_mode
        .get_or_insert(config.defaults.agent.prompt_mode);
    effective
}

/// Only the owner of a confirmed released launch acknowledges the exact prompt
/// snapshot. A replaced message or a later arrival belongs to another prompt.
/// Unknown write outcomes stop the lifecycle; never retry a possibly committed
/// acknowledgment or turn it into permission to launch another child.
pub(super) async fn acknowledge(
    deps: &Dependencies,
    run: &Record,
    lease: &orch_core::store::leases::Lease,
    mail: Vec<Record>,
) -> Result<(), StoreError> {
    if mail.is_empty() {
        return Ok(());
    }
    let now = deps.clock.now_iso();
    let run = run.clone();
    let task_id = lease.task.clone();
    let agent_id = lease.agent.clone();
    let lease = lease.clone();
    let delivered = deps.storage.transaction(deps.caller.clone(), Lane::Entities, move |unit| {
        if unit.get(EntityKind::Run, &lease.run)?.as_ref() != Some(&run)
            || unit.get_lease(&lease.task)?.as_ref().is_none_or(|current| !super::start::same_lease(current, &lease))
            || !matches!(unit.get(EntityKind::Task, &lease.task)?, Some(Record {entity:Entity::Task(task),..})
                if task.status == orch_domain::TaskStatus::InProgress && task.assignee.as_deref() == Some(lease.agent.as_str()))
            || !matches!(unit.get(EntityKind::Agent, &lease.agent)?, Some(Record {entity:Entity::Agent(agent),..})
                if agent.current_task.as_deref() == Some(lease.task.as_str()))
        {
            return Err(StoreError::StaleEpoch);
        }
        let mut delivered = Vec::new();
        for expected in mail {
            let Entity::Message(mut message) = expected.entity.clone() else {
                return Err(StoreError::Unrepresentable);
            };
            if message.status != orch_domain::MessageStatus::Pending
                || message.to_agent_id.as_deref() != Some(lease.agent.as_str())
                || message.expires_at.as_ref().is_some_and(|at| at < &now)
                || unit.get(EntityKind::Message, &message.id)?.as_ref() != Some(&expected)
            {
                continue;
            }
            message.status = orch_domain::MessageStatus::Delivered;
            message.delivered_at = Some(now.clone());
            delivered.push(message.id.clone());
            unit.update(Entity::Message(message), expected.revision)?;
        }
        Ok(delivered)
    }).await?;
    for message_id in delivered {
        deps.events
            .emit(orch_domain::OrchestratorEvent::MessageDelivered {
                message_id,
                to_agent_id: agent_id.clone(),
                task_id: task_id.clone(),
            });
    }
    Ok(())
}
