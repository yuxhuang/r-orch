//! The **inactive** execution of `db.prune` behind [`DbPruneBinding`] (T22,
//! R62, R79): nothing registers the operation and no connection reaches this.
//! It has no wire frame: the catalogue names `db.prune` and gives it no
//! arguments or result yet.

use std::future::Future;

use orch_engine::container::{PrunePreview, PrunePreviewError, PruneSession, preview_event_prune};
use orch_engine::maintenance::prune::{Pruned, Retention};
use orch_infra::sqlite::SqliteStorage;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};

use super::{Authority, DbPruneBinding};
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
                authority,
                args,
                served.storage,
                served.retention()?,
                cancelled,
            )
            .await
        })?
        .await
    }
}

async fn prune(
    authority: Authority<'_>,
    args: PruneArgs,
    storage: &SqliteStorage,
    configured: Retention,
    cancelled: impl Future<Output = ()>,
) -> Result<PruneReply, ErrorBody> {
    let mut cancelled = std::pin::pin!(cancelled);
    // Nothing is read or written for a request that is already cancelled.
    tokio::select! {
        biased;
        () = &mut cancelled => return Err(interrupted(Execution::NotExecuted)),
        () = std::future::ready(()) => {}
    }
    if args.dry_run {
        // Its token stays unset: dropping the future cancels it.
        let unset = Default::default();
        let preview = tokio::select! {
            biased;
            () = &mut cancelled => return Err(interrupted(Execution::NotExecuted)),
            preview = preview_event_prune(
                storage,
                authority.project,
                authority.caller,
                PruneSession::LocalSocket,
                configured,
                args.older_than,
                &unset,
            ) => preview,
        };
        let PrunePreview {
            runs,
            events,
            explanations,
        } = preview.map_err(preview_error)?;
        return Ok(PruneReply {
            pruned: Pruned { runs, events },
            explanations,
        });
    }

    // One pass answers: a read of its own before it would judge ages at another
    // time, and its failure would discard the counts of committed deletions.
    let (runs, events, explanations) = tokio::select! {
        biased;
        () = &mut cancelled => return Err(interrupted(Execution::Unknown)),
        pruned = storage.apply_run_event_prune(
            authority.caller.clone(),
            configured.success_days,
            configured.failed_days,
            args.older_than,
        ) => pruned.map_err(|error| ErrorBody {
            // Earlier transactions of the pass may have committed.
            execution: Execution::Unknown,
            ..store_error(&error)
        })?,
    };
    Ok(PruneReply {
        pruned: Pruned { runs, events },
        explanations,
    })
}

fn interrupted(execution: Execution) -> ErrorBody {
    ErrorBody::new(ErrorCode::General, "event prune interrupted", execution)
}

fn preview_error(error: PrunePreviewError) -> ErrorBody {
    match error {
        PrunePreviewError::NotPermitted => refusal(),
        PrunePreviewError::Interrupted => interrupted(Execution::NotExecuted),
        PrunePreviewError::Store(error) => read_error(&error),
    }
}
