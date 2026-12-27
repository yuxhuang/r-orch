//! The **inactive** execution of `db.prune` behind [`DbPruneBinding`] (T22,
//! R62, R79): nothing registers the operation and no connection reaches this.
//! Both inactive entries use the same pass and execution certainty.

use std::future::Future;
use std::ops::AsyncFnOnce;

use orch_core::store::Caller;
use orch_engine::NativeReadError;
use orch_engine::maintenance::prune::{Pruned, Retention};
use orch_infra::sqlite::{EventPruneAdmission, EventPrunePass, SqliteStorage};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};

use super::DbPruneBinding;
use crate::ops::OpContext;
use crate::ops::authorization::refusal;
use crate::ops::protocol3::{read_error, store_error};

#[cfg(all(test, target_os = "linux"))]
pub(in crate::ops::authorization) mod tests;

/// What the owner asked of one invocation.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PruneArgs {
    pub(crate) dry_run: bool,
    /// `--older-than`, in days.
    pub(crate) older_than: Option<u32>,
}

/// The events deleted, or for a dry run those that would be, and why a class is
/// kept for longer than asked.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct PruneReply {
    pub(crate) pruned: Pruned,
    pub(crate) explanations: Vec<String>,
}

/// The inactive daemon's project, opened store and current tick's
/// configured retention. Create a new source with each served runtime.
pub(crate) struct ServedPrune<'a> {
    project: &'a str,
    storage: &'a SqliteStorage,
    tick: Option<u64>,
    retention: Option<Retention>,
}

impl<'a> ServedPrune<'a> {
    pub(crate) fn new(project: &'a str, storage: &'a SqliteStorage) -> Self {
        Self {
            project,
            storage,
            tick: None,
            retention: None,
        }
    }

    /// Invalidate the previous facts when the daemon advances its tick.
    pub(crate) fn advance(&mut self, tick: u64) -> bool {
        if self.tick.is_some_and(|previous| tick <= previous) {
            return false;
        }
        self.tick = Some(tick);
        self.retention = None;
        true
    }

    /// Publish the configured policy once for the tick that produced it.
    pub(crate) fn publish(&mut self, tick: u64, retention: Retention) -> bool {
        if self.tick != Some(tick) || self.retention.is_some() {
            return false;
        }
        self.retention = Some(retention);
        true
    }

    fn retention(&self) -> Result<Retention, ErrorBody> {
        self.retention.ok_or_else(|| {
            ErrorBody::new(
                ErrorCode::StorageUnavailable,
                "event retention is unavailable for the current served tick",
                Execution::NotExecuted,
            )
        })
    }
}

impl DbPruneBinding {
    /// Admit the connection against the daemon's served project before using
    /// its tick facts. The request can only lengthen an age via `args`.
    ///
    /// An error whose execution is not `not_executed` may follow deleted events.
    /// What was committed stays committed, and a later call prunes the rest.
    pub(crate) async fn run(
        &self,
        served: &ServedPrune<'_>,
        connection: &OpContext,
        args: PruneArgs,
        cancelled: impl Future<Output = ()>,
    ) -> Result<PruneReply, ErrorBody> {
        self.admit(served.project, connection, |authority| async move {
            prune(
                authority.caller.clone(),
                args,
                cancelled,
                |caller| {
                    served
                        .storage
                        .begin_event_prune(caller)
                        .map_err(|error| match error {
                            EventPruneAdmission::Stopping => NativeReadError::Stopping,
                            other => NativeReadError::Store(other.into()),
                        })
                },
                async |_| served.retention(),
            )
            .await
        })?
        .await
    }
}

pub(in crate::ops::authorization) async fn prune(
    caller: Caller,
    args: PruneArgs,
    cancelled: impl Future<Output = ()>,
    open: impl FnOnce(Caller) -> Result<EventPrunePass, NativeReadError>,
    policy: impl AsyncFnOnce(&EventPrunePass) -> Result<Retention, ErrorBody>,
) -> Result<PruneReply, ErrorBody> {
    let mut cancelled = std::pin::pin!(cancelled);
    tokio::select! {
        biased;
        () = &mut cancelled => return Err(interrupted(Execution::NotExecuted)),
        () = std::future::ready(()) => {}
    }
    let pass = open(caller).map_err(admission_error)?;
    let configured = tokio::select! {
        biased;
        () = &mut cancelled => return Err(interrupted(Execution::NotExecuted)),
        configured = policy(&pass) => configured?,
    };
    let execution = prune_execution(args.dry_run);
    let cutoff = pass.cutoff();
    let report = tokio::select! {
        biased;
        () = &mut cancelled => return Err(interrupted(execution)),
        report = pass.run_at(
            cutoff,
            configured.success_days,
            configured.failed_days,
            args.older_than,
            args.dry_run,
        ) => report,
    };
    let (runs, events, explanations) = report.map_err(|error| {
        if EventPruneAdmission::is_interruption(&error) {
            interrupted(execution)
        } else if args.dry_run {
            read_error(&error)
        } else {
            // A previous batch can already have committed.
            ErrorBody {
                execution,
                ..store_error(&error)
            }
        }
    })?;
    Ok(PruneReply {
        pruned: Pruned { runs, events },
        explanations,
    })
}

pub(in crate::ops::authorization) fn prune_execution(dry_run: bool) -> Execution {
    if dry_run {
        Execution::NotExecuted
    } else {
        Execution::Unknown
    }
}

fn interrupted(execution: Execution) -> ErrorBody {
    ErrorBody::new(ErrorCode::General, "event prune interrupted", execution)
}

fn admission_error(error: NativeReadError) -> ErrorBody {
    match error {
        NativeReadError::NotPermitted => refusal(),
        NativeReadError::Stopping => ErrorBody::new(
            ErrorCode::ShuttingDown,
            "daemon is stopping",
            Execution::NotExecuted,
        ),
        NativeReadError::Store(error) => ErrorBody {
            execution: Execution::NotExecuted,
            ..store_error(&error)
        },
    }
}
