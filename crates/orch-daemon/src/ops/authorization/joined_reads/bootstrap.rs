//! Inactive `ui.bootstrap` for a session admitted to the served project.

use std::future::Future;

use orch_core::store::leases::Lease;
use orch_core::store::{Caller, Entity, EntityKind, Filter, PageRequest, Principal, ReadSnapshot};
use orch_domain::{GlobalConfig, OrchestratorConfig, PromptMode, default_config};
use orch_engine::joined_controls::Sample;
use orch_engine::prompt_mode::{
    AgentDiagnostic, agent_effort_diagnostics, eco_template_diagnostics,
};
use orch_engine::{NativeReadError, SnapshotWork, run_cap};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::RequestId;
use orch_proto::ops::Request;
use orch_proto::path::escape_controls;
use orch_proto::v3::bootstrap::LaunchContext3;
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::response::OkFrame3;
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::super::session::{Authenticated, Served, enter};
use super::super::{Subject, refusal};
use super::daemon_status::dispatch_state;
use super::status::{read_failure, unknown};
use crate::ops::OpContext;
use crate::ops::get_reply::{CycleGuard, config, project_name};
use crate::ops::protocol3::{read_error, refuse};
use crate::ops::read_reply::{ReadReply, too_large};
use crate::ops::{invalid, service_error};
use crate::session::MAX_STREAMED_RESULT_BYTES;

const OP: &str = "ui.bootstrap";

/// The owned project data can leave the one snapshot that supplied it.
pub(in crate::ops::authorization) struct ProjectBootstrap {
    project_name: String,
    default_adapter: String,
    max_concurrent: Option<u32>,
    max_concurrent_default: bool,
    prompt_mode: PromptMode,
    startup_warnings: Vec<String>,
}

pub(in crate::ops::authorization) type BootstrapWork = Box<
    dyn for<'s> FnOnce(
            &'s dyn ReadSnapshot,
        ) -> SnapshotWork<'s, Result<ProjectBootstrap, ErrorBody>>
        + Send,
>;

pub(in crate::ops::authorization) struct AdmittedBootstrap {
    caller: Caller,
    lease: Option<Lease>,
    now_ms: i64,
    id: RequestId,
    commit_seq: u64,
}

impl AdmittedBootstrap {
    pub(in crate::ops::authorization) fn admit(
        served: &Served<'_>,
        connection: &OpContext,
        authenticated: Option<&Authenticated>,
        request: &RequestFrame3,
        commit_seq: u64,
    ) -> Result<Self, ErrorBody> {
        if !matches!(request.req, Request::UiBootstrap(_)) {
            return Err(refuse("this operation has no joined UI bootstrap"));
        }
        enter(
            served,
            connection,
            authenticated,
            Subject::Request(&request.req),
            |authority| {
                let lease = match authority.caller.principal {
                    Principal::Task { .. } => authority.lease.map(|lease| lease.current.clone()),
                    _ => None,
                };
                Self {
                    caller: authority.caller.clone(),
                    lease,
                    now_ms: served.now_ms,
                    id: request.id,
                    commit_seq,
                }
            },
        )
    }

    /// The first supplier returns after its project transaction retires. Only
    /// then may the second supplier load the daemon-wide switch. Integration
    /// must bind a retirement acknowledgement, since dropping a snapshot
    /// handle alone only requests retirement. The host file read follows the
    /// saved-state read. Sample live dispatch authority last.
    pub(in crate::ops::authorization) async fn run<R, S, G>(
        self,
        read_retired: impl FnOnce(Caller, BootstrapWork) -> R,
        saved_dispatch: impl FnOnce(Caller) -> S,
        global: impl FnOnce() -> G,
        live: impl FnOnce() -> Sample,
    ) -> Result<ReadReply, ErrorBody>
    where
        R: Future<Output = Result<Result<ProjectBootstrap, ErrorBody>, NativeReadError>>,
        S: Future<Output = Result<Option<bool>, NativeReadError>>,
        G: Future<Output = orch_core::Result<GlobalConfig>>,
    {
        let caller = self.caller.clone();
        let (id, commit_seq) = (self.id, self.commit_seq);
        let work: BootstrapWork = Box::new(move |snapshot| Box::pin(self.project(snapshot)));
        let project = read_retired(caller.clone(), work)
            .await
            .map_err(|error| not_executed(read_failure(error)))?
            .map_err(not_executed)?;
        saved_dispatch(caller)
            .await
            .map_err(|error| not_executed(read_failure(error)))?;
        let tui = global()
            .await
            .map_err(|error| not_executed(service_error(error)))?
            .tui;
        let reply = LaunchContext3 {
            project_name: project.project_name,
            version: orch_proto::BINARY_VERSION.into(),
            default_adapter: project.default_adapter,
            palette: tui.palette,
            activity_filter: escape_controls(&tui.activity_filter),
            notifications: tui.notifications,
            max_concurrent: project.max_concurrent,
            max_concurrent_default: project.max_concurrent_default,
            dispatch_on: dispatch_state(live()).dispatch_on,
            prompt_mode: project.prompt_mode,
            startup_warnings: project.startup_warnings,
        };
        ReadReply::new(OkFrame3::applied(id, encode(&reply)?, commit_seq), || {
            OP.into()
        })
    }

    async fn project(self, snapshot: &dyn ReadSnapshot) -> Result<ProjectBootstrap, ErrorBody> {
        if *snapshot.caller() != self.caller {
            return Err(refusal());
        }
        if let Some(admitted) = self.lease {
            let actual = snapshot
                .read_lease(&admitted.task)
                .await
                .map_err(|error| read_error(&error))?;
            if !actual.is_some_and(|lease| {
                lease.agent == admitted.agent
                    && lease.run == admitted.run
                    && lease.lineage == admitted.lineage
                    && lease.epoch == admitted.epoch
                    && lease.expires_at >= self.now_ms
            }) {
                return Err(refusal());
            }
        }

        let project_name = project_name(snapshot).await.map_err(unknown)?;
        let default_adapter = setting(snapshot, "defaults.agent.adapter").await?;
        let prompt_mode = setting(snapshot, "defaults.agent.prompt_mode").await?;
        let row = snapshot
            .get(EntityKind::Config, run_cap::KEY)
            .await
            .map_err(|error| read_error(&error))?;
        let cap = run_cap::resolve(row.as_ref())
            .map_err(|_| unknown(config::damaged("scheduling.max_concurrent_agents")))?;
        let max_concurrent = cap
            .limit()
            .map(u32::try_from)
            .transpose()
            .map_err(|_| invalid("configured concurrency exceeds protocol limit"))?;

        let mut diagnostic_config = default_config();
        diagnostic_config.defaults.agent.prompt_mode = prompt_mode;
        diagnostic_config.prompt = optional_setting(snapshot, "prompt").await?;

        let mut remaining = MAX_STREAMED_RESULT_BYTES
            .checked_sub(encode(&(&project_name, &default_adapter))?.get().len())
            .ok_or_else(|| too_large(OP))?;
        let startup_warnings = warnings(snapshot, &diagnostic_config, &mut remaining).await?;
        Ok(ProjectBootstrap {
            project_name,
            default_adapter,
            max_concurrent,
            max_concurrent_default: cap == run_cap::RunCap::Default,
            prompt_mode,
            startup_warnings,
        })
    }
}

async fn optional_setting<T: DeserializeOwned>(
    snapshot: &dyn ReadSnapshot,
    key: &str,
) -> Result<Option<T>, ErrorBody> {
    config::value(snapshot, key)
        .await
        .map_err(unknown)?
        .value
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| unknown(config::damaged(key)))
}

async fn setting<T: DeserializeOwned>(
    snapshot: &dyn ReadSnapshot,
    key: &str,
) -> Result<T, ErrorBody> {
    optional_setting(snapshot, key)
        .await?
        .ok_or_else(|| unknown(config::damaged(key)))
}

async fn warnings(
    snapshot: &dyn ReadSnapshot,
    config: &OrchestratorConfig,
    remaining: &mut usize,
) -> Result<Vec<String>, ErrorBody> {
    let mut page = PageRequest::default();
    let mut guard = CycleGuard::default();
    let mut effort = Vec::new();
    let mut templates = Vec::new();
    loop {
        let found = snapshot
            .list(&Filter::Agents, &page)
            .await
            .map_err(|error| read_error(&error))?;
        for row in &found.items {
            let Entity::Agent(agent) = &row.entity else {
                return Err(unreadable("agent list returned another entity"));
            };
            let agent = std::slice::from_ref(agent.as_ref());
            append(&mut effort, agent_effort_diagnostics(agent), remaining)?;
            append(
                &mut templates,
                eco_template_diagnostics(config, agent),
                remaining,
            )?;
        }
        let Some(next) = found.next_cursor else {
            effort.append(&mut templates);
            return Ok(effort);
        };
        if found.items.is_empty() || !guard.advances(&found.items, &next) {
            return Err(unreadable("the agent list did not advance"));
        }
        page.cursor = Some(next);
    }
}

fn append(
    warnings: &mut Vec<String>,
    diagnostics: Vec<AgentDiagnostic>,
    remaining: &mut usize,
) -> Result<(), ErrorBody> {
    for diagnostic in diagnostics {
        let warning = escape_controls(&format!(
            "{} ({}): {}",
            diagnostic.agent_name, diagnostic.agent_id, diagnostic.message
        ));
        *remaining = remaining
            .checked_sub(encode(&warning)?.get().len() + 1)
            .ok_or_else(|| too_large(OP))?;
        warnings.push(warning);
    }
    Ok(())
}

fn encode<T: Serialize>(value: &T) -> Result<Box<serde_json::value::RawValue>, ErrorBody> {
    serde_json::value::to_raw_value(value).map_err(|_| unreadable("result could not be encoded"))
}

fn unreadable(message: &str) -> ErrorBody {
    ErrorBody::new(ErrorCode::General, message, Execution::NotExecuted)
}

fn not_executed(mut error: ErrorBody) -> ErrorBody {
    error.execution = Execution::NotExecuted;
    error
}
