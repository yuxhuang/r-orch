//! Inactive connection controls. The session owner supplies the same output
//! and observation registry used for ordinary requests on the connection.

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use orch_engine::container::commit::CommitSource;
use orch_engine::container::{OperationBoundary, OperationOutcome};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::Request;
use serde_json::value::RawValue;

use super::super::session::{Authenticated, Served, enter};
use super::super::{Subject, refusal};
use crate::hub::{Hub, engine_store};
use crate::ops::protocol3::{Executed, refuse};
use crate::ops::{
    Observations, OpContext, encode, invalidation_store,
    transport::{cancel_observation, register_subscription},
};

pub(in crate::ops::authorization) struct SessionControls<'a> {
    connection: &'a OpContext,
    authenticated: Option<Authenticated>,
    hub: &'a Hub,
    observations: &'a Mutex<Observations>,
    next_subscription: &'a AtomicU64,
}

impl<'a> SessionControls<'a> {
    pub(in crate::ops::authorization) fn new(
        connection: &'a OpContext,
        authenticated: Authenticated,
        hub: &'a Hub,
        observations: &'a Mutex<Observations>,
        next_subscription: &'a AtomicU64,
    ) -> Result<Self, ErrorBody> {
        if connection.session_id != authenticated.session_id || connection.event_output.is_none() {
            return Err(refusal());
        }
        Ok(Self {
            connection,
            authenticated: Some(authenticated),
            hub,
            observations,
            next_subscription,
        })
    }

    pub(in crate::ops::authorization) fn call(
        &self,
        served: &Served<'_>,
        request: Request,
        instance: &str,
        commit_seq: u64,
    ) -> Result<Box<RawValue>, ErrorBody> {
        enter(
            served,
            self.connection,
            self.authenticated.as_ref(),
            Subject::Request(&request),
            |_| match &request {
                Request::Subscribe(args) => encode(register_subscription(
                    self.hub,
                    self.connection,
                    self.next_subscription,
                    instance,
                    commit_seq,
                    args.clone(),
                )?),
                Request::Unsubscribe(args) => {
                    self.hub
                        .remove(self.connection.session_id, args.subscription);
                    encode(())
                }
                Request::RequestCancel(args) => {
                    cancel_observation(self.observations, self.connection.session_id, args.clone());
                    encode(())
                }
                _ => Err(refuse("this operation is not a session control")),
            },
        )?
    }

    /// Called before draining accepted replies and stopping storage. Closing
    /// the outbox's event side also prevents a late acknowledgement from
    /// activating a subscription after retirement.
    pub(in crate::ops::authorization) fn retire(&mut self) {
        if self.authenticated.take().is_none() {
            return;
        }
        if let Some(output) = &self.connection.event_output {
            output.begin_drain();
        }
        let session = self.connection.session_id;
        self.hub.disconnect(session);
        self.observations
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|(id, _), cancelled| {
                if *id != session {
                    return true;
                }
                cancelled.store(true, Ordering::SeqCst);
                false
            });
    }
}

impl Drop for SessionControls<'_> {
    fn drop(&mut self) {
        self.retire();
    }
}

tokio::task_local! {
    static WRITE_HINTS: Arc<OperationBoundary>;
}

/// Install the daemon's publication boundary on the task that owns the write
/// through settlement. The returned sequence is the one this operation saw.
pub(in crate::ops::authorization) async fn with_write_hints<T>(
    boundary: &Arc<OperationBoundary>,
    work: impl Future<Output = T>,
) -> OperationOutcome<T> {
    boundary
        .track(WRITE_HINTS.scope(Arc::clone(boundary), work))
        .await
}

pub(super) async fn settle_with_hint(
    operation: &str,
    cancelled: &AtomicBool,
    write: impl Future<Output = Result<Executed, ErrorBody>>,
) -> Result<Executed, ErrorBody> {
    let write = unless_cancelled(cancelled, write);
    let Ok(boundary) = WRITE_HINTS.try_with(Arc::clone) else {
        return write.await;
    };
    boundary
        .run_from(CommitSource::Rpc, false, async {
            let result = write.await;
            if may_have_written(&result) {
                note_hint(&boundary, operation);
            }
            result
        })
        .await
        .value
}

/// Settle a write that changes no project state and has a lock of its own,
/// which may be held for seconds by another project. It runs without the
/// project gate; only the hint of a finished write passes through it.
pub(in crate::ops::authorization) async fn settle_external_with_hint(
    operation: &str,
    cancelled: &AtomicBool,
    write: impl Future<Output = Result<Executed, ErrorBody>>,
) -> Result<Executed, ErrorBody> {
    let result = unless_cancelled(cancelled, write).await;
    if may_have_written(&result)
        && let Ok(boundary) = WRITE_HINTS.try_with(Arc::clone)
    {
        boundary
            .run_from(CommitSource::Rpc, false, async {
                note_hint(&boundary, operation);
            })
            .await;
    }
    result
}

async fn unless_cancelled(
    cancelled: &AtomicBool,
    write: impl Future<Output = Result<Executed, ErrorBody>>,
) -> Result<Executed, ErrorBody> {
    if cancelled.load(Ordering::SeqCst) {
        return Err(ErrorBody::new(
            ErrorCode::Conflict,
            "request cancelled before execution",
            Execution::NotExecuted,
        ));
    }
    write.await
}

fn may_have_written(result: &Result<Executed, ErrorBody>) -> bool {
    matches!(
        result,
        Ok(Executed::Applied(_))
            | Err(ErrorBody {
                execution: Execution::Completed | Execution::Unknown,
                ..
            })
    )
}

/// Only the shared executor's settlement can advance the sequence. Without
/// entity evidence, tell subscribers to reread the store.
fn note_hint(boundary: &OperationBoundary, operation: &str) {
    boundary.note_store(engine_store(invalidation_store(operation)));
}
