//! `task.cancel` on the inactive joined runtime. It runs the R37 transaction
//! (`lifecycle_v2::cancel`) under this owner's write custody and receipts, so
//! it signals nothing: a recorded process is stopped by the `process.stop`
//! intent the same unit writes.

use std::{
    pin::Pin,
    sync::{Arc, Mutex, OnceLock},
};

use orch_core::store::{Caller, Principal, Revision, StoreError, WriteWork};
use orch_domain::{Task, TaskStatus};
use orch_infra::sqlite::WriteOutcome;

use super::{Inactive, NativeReadError, NativeRuntime};
use crate::orchestrator::lifecycle_v2::cancel;

/// Words the cancelled task for the reply and the key.
type Encode = Box<dyn FnOnce(&Task, Revision) -> Result<String, StoreError> + Send>;
/// Watches the committing unit, for the caller's certainty.
type Watch = Box<dyn FnOnce(WriteWork) -> WriteWork + Send>;
/// What became of a unit handed to the writer: its receipt, `None` while none
/// has come back, or why this owner did not admit it.
type Written = Result<Option<WriteOutcome>, NativeReadError>;
type Submitted = Pin<Box<dyn Future<Output = Result<(), StoreError>> + Send>>;

/// One cancellation asked of the joined runtime.
pub struct CancelTask {
    pub task: String,
    /// `None` applies to the stored revision.
    pub expected: Option<Revision>,
    /// Request key; `None` stores and replays nothing.
    pub key: Option<String>,
    /// What `key` is bound to: the caller's hash of its request.
    pub hash: String,
    pub encode: Encode,
    pub watch: Watch,
}

/// The settled answer to a [`CancelTask`].
#[derive(Debug)]
pub enum TaskCancelled {
    /// The cancellation and any stop intent are stored. A process may still be
    /// running until that intent is carried out.
    Applied(String),
    /// The key had answered already; `None` when its reply was too large.
    Replayed(Option<String>),
    KeyConflict,
    NotFound,
    NotCancellable(TaskStatus),
    /// A run or recovery holds the task. Nothing was changed.
    Busy,
    /// The submitted unit failed. `outcome` is the writer's receipt, `None`
    /// when there is none.
    Failed {
        error: StoreError,
        outcome: Option<WriteOutcome>,
    },
}

impl NativeRuntime {
    /// Cancel one task of the served project for its owner. A lease, expired or
    /// not, ends with its run. A replay is answered before the lifecycle can
    /// refuse. Once the unit is admitted it belongs to the runtime through
    /// settlement, even if the reply is dropped.
    pub async fn cancel_task(
        &self,
        caller: Caller,
        request: CancelTask,
    ) -> Result<TaskCancelled, NativeReadError> {
        if caller.project != self.inner.caller.project
            || !matches!(caller.principal, Principal::Owner { .. })
        {
            return Err(NativeReadError::NotPermitted);
        }
        if self.inner.work.is_sealed() {
            return Err(NativeReadError::Stopping);
        }
        let CancelTask {
            task,
            expected,
            key,
            hash,
            encode,
            watch,
        } = request;
        let reply = Arc::new(OnceLock::new());
        let worded = Arc::clone(&reply);
        let seen = Arc::new(cancel::Seen::default());
        let looked = Arc::default();
        let mut order = cancel::Order {
            task,
            revision: expected,
            key,
            hash: Some(hash),
            caller: Some(caller),
            result: Box::new(move |task: &Task, revision| {
                let encoded = encode(task, revision)?;
                let _ = worded.set(encoded.clone());
                Ok(encoded)
            }),
            writer: Some(writer(Arc::clone(&self.inner), None, Arc::clone(&looked))),
            seen: Arc::clone(&seen),
        };
        match self.inner.lifecycle.cancel_answered(&order).await {
            Ok(None) => {}
            Ok(Some(outcome)) => return Ok(answer(outcome, &seen, &reply)),
            // The lookup changes nothing, whatever became of its unit.
            Err(error) => {
                return Err(match take(&looked) {
                    Some(Err(refused)) => refused,
                    _ => NativeReadError::Store(error),
                });
            }
        }
        let written = Arc::default();
        order.writer = Some(writer(
            Arc::clone(&self.inner),
            Some(watch),
            Arc::clone(&written),
        ));
        match self.inner.lifecycle.cancel_unleased(order).await {
            Ok(outcome) => Ok(answer(outcome, &seen, &reply)),
            Err(error) => {
                let error = match error {
                    cancel::Error::Store(error) => error,
                    cancel::Error::Admission(error) => {
                        StoreError::Backend(orch_core::Error::other(error.to_string()))
                    }
                };
                match take(&written) {
                    Some(Ok(outcome)) => Ok(TaskCancelled::Failed { error, outcome }),
                    Some(Err(refused)) => Err(refused),
                    // No unit was submitted, so nothing was changed.
                    None if self.inner.work.is_sealed() => Err(NativeReadError::Stopping),
                    None => Err(NativeReadError::Store(error)),
                }
            }
        }
    }
}

fn take(written: &Mutex<Option<Written>>) -> Option<Written> {
    written.lock().unwrap_or_else(|e| e.into_inner()).take()
}

/// The order's writer on this owner: the same custody and receipt every other
/// joined change gets.
fn writer(
    inner: Arc<Inactive>,
    watch: Option<Watch>,
    written: Arc<Mutex<Option<Written>>>,
) -> cancel::Writer {
    let watch = Mutex::new(watch);
    Arc::new(move |caller: Caller, work: WriteWork| -> Submitted {
        let inner = Arc::clone(&inner);
        let written = Arc::clone(&written);
        let watch = watch.lock().unwrap_or_else(|e| e.into_inner()).take();
        Box::pin(async move {
            let work = match watch {
                Some(watch) => watch(work),
                None => work,
            };
            // Recorded before the await: a release task cancelled in it must
            // not read as one that submitted nothing.
            *written.lock().unwrap_or_else(|e| e.into_inner()) = Some(Ok(None));
            let (receipt, result) = match inner.write(caller, work).await {
                Ok(attempt) => (Ok(Some(attempt.outcome)), attempt.result),
                Err(NativeReadError::Store(error)) => (Ok(None), Err(error)),
                Err(refused) => {
                    let error = StoreError::Backend(orch_core::Error::other(refused.to_string()));
                    (Err(refused), Err(error))
                }
            };
            *written.lock().unwrap_or_else(|e| e.into_inner()) = Some(receipt);
            result
        })
    })
}

fn answer(
    outcome: cancel::Outcome,
    seen: &cancel::Seen,
    reply: &OnceLock<String>,
) -> TaskCancelled {
    match outcome {
        cancel::Outcome::Cancelled => match reply.get() {
            Some(reply) => TaskCancelled::Applied(reply.clone()),
            None => TaskCancelled::Failed {
                error: StoreError::Unrepresentable,
                outcome: Some(WriteOutcome::Committed),
            },
        },
        cancel::Outcome::Replay => TaskCancelled::Replayed(seen.stored.get().cloned().flatten()),
        cancel::Outcome::KeyConflict => TaskCancelled::KeyConflict,
        cancel::Outcome::Missing => TaskCancelled::NotFound,
        cancel::Outcome::NotCancellable => match seen.status.get() {
            Some(status) => TaskCancelled::NotCancellable(*status),
            None => TaskCancelled::Busy,
        },
        cancel::Outcome::ActiveExecution | cancel::Outcome::RecoveryPending => TaskCancelled::Busy,
    }
}
