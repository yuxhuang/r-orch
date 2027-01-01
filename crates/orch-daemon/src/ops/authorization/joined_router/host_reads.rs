//! Inactive joined-router handlers for the eight P2 host and catalogue reads:
//! `config.global.get`, `config.global.show`, `models.catalog`,
//! `org.template.list`, `org.template.show`, `org.template.definition.get`,
//! `org.template.agent.list`, and `org.template.agent.definition.get`.
//!
//! Host preferences and model discovery come from the composed [`Host`];
//! nothing here reads the live process environment or writes any file. Only
//! `org.template.show` with `resolved: true` lazily opens a project snapshot
//! through [`Runtime::read`], projecting the typed `OrchestratorConfig` while
//! tolerating 1.1-only stored settings.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use orch_core::store::ReadSnapshot;
use orch_domain::OrchestratorConfig;
use orch_engine::NativeReadError;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::Request;
use serde::de::DeserializeOwned;
use serde_json::Value;

use super::super::joined_reads::native_error;
use super::super::session::enter;
use super::super::{Authority, Subject};
use super::runtime::{when_pinned, with_snapshot_sequence};
use super::{Call, Host, ReadReply, Runtime};
use crate::ops::get_reply::{self, config};
use crate::ops::peripheral_reply;

/// How often an in-flight catalogue read checks its request cancellation flag.
const CALLED_OFF_POLL: Duration = Duration::from_millis(20);

pub(super) async fn global(
    call: &Call<'_>,
    _runtime: &impl Runtime,
    host: &impl Host,
) -> Result<ReadReply, ErrorBody> {
    let commit = call.boundary.current_commit_seq();
    let ctx = call.context();
    let authority = admit(call)?;
    if ctx.is_cancelled() {
        return Err(cancelled_before_execution());
    }
    let discovery_work = host.discovery_work();
    if discovery_work.as_ref().is_some_and(|work| work.is_sealed()) {
        return Err(shutting_down());
    }
    let config = host.global_config().await.map_err(|error| {
        let mut body = crate::ops::service_error(error);
        body.execution = Execution::NotExecuted;
        body
    })?;
    if discovery_work.as_ref().is_some_and(|work| work.is_sealed()) {
        return Err(shutting_down());
    }
    if ctx.is_cancelled() {
        return Err(cancelled_before_execution());
    }
    get_reply::global_config_reply(&authority, &call.request, &config, commit)
}

pub(super) async fn catalogue(
    call: &Call<'_>,
    runtime: &impl Runtime,
    host: &impl Host,
) -> Result<ReadReply, ErrorBody> {
    let commit = AtomicU64::new(call.boundary.current_commit_seq());
    let commit = &commit;
    let resolved = matches!(&call.request.req, Request::OrgTemplateShow(args) if args.resolved);
    let ctx = call.context();
    let authority = admit(call)?;
    if ctx.is_cancelled() {
        return Err(cancelled_before_execution());
    }
    let discovery_work = host.discovery_work();
    if discovery_work.as_ref().is_some_and(|work| work.is_sealed()) {
        return Err(shutting_down());
    }
    let discovery = host.discovery()?;
    let caller = authority.caller.clone();
    let cancelled_for_config = Arc::clone(&ctx.cancelled);
    let work_for_config = discovery_work.clone();
    let work = peripheral_reply::host::reply(
        &authority,
        &call.request,
        || commit.load(Ordering::Relaxed),
        discovery,
        move || async move {
            if work_for_config
                .as_ref()
                .is_some_and(|work| work.is_sealed())
            {
                return Err(shutting_down());
            }
            with_snapshot_sequence(
                call.boundary,
                cancelled_for_config.clone(),
                |ordinal, pin| async move {
                    if cancelled_for_config.load(Ordering::SeqCst) {
                        return Err(cancelled_before_execution());
                    }
                    commit.store(ordinal, Ordering::Relaxed);
                    runtime
                        .read(
                            caller,
                            when_pinned(pin, |snapshot| Box::pin(project_config(snapshot))),
                        )
                        .await
                        .map_err(read_native_error)?
                },
            )
            .await
        },
    );
    // Resolved templates use their lazy SQLite pin as the cancellation point.
    let reply = match discovery_work.as_ref() {
        Some(spawn_work) => {
            tokio::select! {
                biased;
                () = spawn_work.cancelled() => Err(shutting_down()),
                () = called_off(Arc::clone(&ctx.cancelled)), if !resolved => Err(cancelled_during_execution()),
                reply = work => reply,
            }
        }
        None => {
            tokio::select! {
                biased;
                () = called_off(Arc::clone(&ctx.cancelled)), if !resolved => Err(cancelled_during_execution()),
                reply = work => reply,
            }
        }
    }?;
    if discovery_work.as_ref().is_some_and(|work| work.is_sealed()) {
        return Err(shutting_down());
    }
    if !resolved && ctx.is_cancelled() {
        return Err(cancelled_during_execution());
    }
    Ok(reply)
}

fn admit<'a>(call: &'a Call<'a>) -> Result<Authority<'a>, ErrorBody> {
    enter(
        &call.served,
        call.context(),
        Some(call.authenticated),
        Subject::Request(&call.request.req),
        |authority| authority,
    )
}

async fn called_off(cancelled: Arc<AtomicBool>) {
    while !cancelled.load(Ordering::SeqCst) {
        tokio::time::sleep(CALLED_OFF_POLL).await;
    }
}

fn cancelled_before_execution() -> ErrorBody {
    ErrorBody::new(
        ErrorCode::Conflict,
        "request cancelled before execution",
        Execution::NotExecuted,
    )
}

fn cancelled_during_execution() -> ErrorBody {
    ErrorBody::new(
        ErrorCode::Conflict,
        "request cancelled during observation",
        Execution::NotExecuted,
    )
}

fn shutting_down() -> ErrorBody {
    ErrorBody::new(
        ErrorCode::ShuttingDown,
        "daemon is shutting down",
        Execution::NotExecuted,
    )
}

fn read_native_error(error: NativeReadError) -> ErrorBody {
    let mut body = native_error(error);
    body.execution = Execution::NotExecuted;
    body
}

/// Lazy typed `OrchestratorConfig` projection from a joined project snapshot
/// for `org.template.show` with `resolved: true`. Tolerates 1.1-only rows
/// (`retention.*`, `legacy.config`, `onboarding_completed`, `preapproval`) and
/// an uncapped (`null`) `scheduling.max_concurrent_agents` while still failing
/// closed on damaged stored values.
async fn project_config(snapshot: &dyn ReadSnapshot) -> Result<OrchestratorConfig, ErrorBody> {
    let mut projected = orch_domain::default_config();
    projected.project.name = setting(snapshot, "project.name").await?;
    projected.project.description = optional_setting(snapshot, "project.description").await?;
    projected.defaults.agent.adapter = setting(snapshot, "defaults.agent.adapter").await?;
    projected.defaults.agent.approval_policy =
        setting(snapshot, "defaults.agent.approval_policy").await?;
    projected.defaults.agent.max_turns = setting(snapshot, "defaults.agent.max_turns").await?;
    projected.defaults.agent.timeout_ms = setting(snapshot, "defaults.agent.timeout_ms").await?;
    projected.defaults.agent.stall_timeout_ms =
        setting(snapshot, "defaults.agent.stall_timeout_ms").await?;
    projected.defaults.agent.workspace_mode =
        setting(snapshot, "defaults.agent.workspace_mode").await?;
    projected.defaults.agent.prompt_mode = setting(snapshot, "defaults.agent.prompt_mode").await?;
    projected.defaults.task.max_attempts = setting(snapshot, "defaults.task.max_attempts").await?;
    projected.defaults.task.priority = setting(snapshot, "defaults.task.priority").await?;
    projected.scheduling.poll_interval_ms =
        setting(snapshot, "scheduling.poll_interval_ms").await?;
    if let Some(limit) =
        optional_setting::<usize>(snapshot, "scheduling.max_concurrent_agents").await?
    {
        projected.scheduling.max_concurrent_agents = limit;
    }
    projected.scheduling.retry_base_delay_ms =
        setting(snapshot, "scheduling.retry_base_delay_ms").await?;
    projected.scheduling.retry_max_delay_ms =
        setting(snapshot, "scheduling.retry_max_delay_ms").await?;
    projected.prompt = optional_setting(snapshot, "prompt").await?;
    projected.peer = optional_setting(snapshot, "peer")
        .await?
        .unwrap_or_default();
    Ok(projected)
}

async fn optional_setting<T: DeserializeOwned>(
    snapshot: &dyn ReadSnapshot,
    key: &str,
) -> Result<Option<T>, ErrorBody> {
    match config::value(snapshot, key).await?.value {
        None | Some(Value::Null) => Ok(None),
        Some(value) => serde_json::from_value(value)
            .map(Some)
            .map_err(|_| config::damaged(key)),
    }
}

async fn setting<T: DeserializeOwned>(
    snapshot: &dyn ReadSnapshot,
    key: &str,
) -> Result<T, ErrorBody> {
    optional_setting(snapshot, key)
        .await?
        .ok_or_else(|| config::damaged(key))
}

#[cfg(test)]
mod tests;
