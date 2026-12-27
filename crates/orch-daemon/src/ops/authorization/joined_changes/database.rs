//! Inactive joined database operations. The typed prune request has no key.

use std::future::Future;

use orch_core::store::{Caller, Record};
use orch_engine::{NativeReadError, maintenance::prune::Retention};
use orch_infra::sqlite::{
    EventPruneAdmission, EventPrunePass, FAILED_RETENTION_KEY, SUCCESS_RETENTION_KEY,
};
use orch_proto::{
    bounded::{BoundedString, BoundedVec},
    error::{ErrorBody, ErrorCode, Execution},
    v3::db_prune::{DbPruneFrame, DbPruneRequest, DbPruneResult},
};

use super::OpContext;
use crate::ops::authorization::db_prune::{
    DbPruneBinding,
    reply::{PruneArgs, prune, prune_execution},
};
use crate::ops::get_reply::config;
use crate::ops::protocol3::read_error;

pub(in crate::ops::authorization) async fn prune_events(
    binding: &DbPruneBinding,
    project: &str,
    connection: &OpContext,
    frame: &DbPruneFrame,
    cancelled: impl Future<Output = ()>,
    open: impl FnOnce(Caller) -> Result<EventPrunePass, NativeReadError>,
) -> Result<DbPruneResult, ErrorBody> {
    let DbPruneRequest::Prune(args) = frame.req;
    let reply = binding
        .admit(project, connection, |authority| {
            prune(
                authority.caller.clone(),
                PruneArgs {
                    dry_run: args.dry_run,
                    older_than: args.older_than,
                },
                cancelled,
                open,
                async |pass| retention(pass).await,
            )
        })?
        .await?;
    let encoding_error = || {
        ErrorBody::new(
            ErrorCode::General,
            "could not encode event prune reply",
            prune_execution(args.dry_run),
        )
    };
    let explanations = reply
        .explanations
        .into_iter()
        .map(BoundedString::new)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| encoding_error())?;
    Ok(DbPruneResult {
        runs: reply.pruned.runs,
        events: reply.pruned.events,
        explanations: BoundedVec::new(explanations).map_err(|_| encoding_error())?,
    })
}

async fn retention(pass: &EventPrunePass) -> Result<Retention, ErrorBody> {
    let (success, failed) = pass.retention_rows().await.map_err(|error| {
        if EventPruneAdmission::is_interruption(&error) {
            ErrorBody::new(
                ErrorCode::General,
                "event prune interrupted",
                Execution::NotExecuted,
            )
        } else {
            read_error(&error)
        }
    })?;
    Ok(Retention {
        success_days: days(SUCCESS_RETENTION_KEY, success.as_ref())?,
        failed_days: days(FAILED_RETENTION_KEY, failed.as_ref())?,
    })
}

fn days(key: &str, row: Option<&Record>) -> Result<Option<u32>, ErrorBody> {
    let (key, setting) = config::known(key)?;
    // The same decoder supplies the defaults for missing rows. Its only
    // valid nonnumeric value for a retention row is the explicit "never".
    let value = config::decode(key, setting, row)?;
    if let Some(value) = value {
        if value.as_str() == Some("never") {
            return Ok(None);
        }
        if let Some(days) = value.as_u64().and_then(|days| u32::try_from(days).ok()) {
            return Ok(Some(days));
        }
    }
    Err(ErrorBody::new(
        ErrorCode::StorageUnavailable,
        "event retention is unavailable",
        Execution::NotExecuted,
    ))
}
