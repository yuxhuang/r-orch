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

use super::{Lifecycle, NativeReadError, NativeRuntime, SpawnWork, SqliteStorage, write};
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
        let written = Arc::default();
        let settled = write::settle(
            self.begin_cancel_task(caller, request, Arc::clone(&written)),
            "task cancel receipt lost",
        )
        .await;
        match (settled, take(&written)) {
            // The job that ran this cancellation is gone with its answer. Its
            // writer kept the unit, so what it recorded stands in for the
            // answer: a receipt, or its own refusal, or nothing submitted.
            (Err(NativeReadError::Store(error)), Some(recorded)) => match recorded {
                Ok(outcome) => Ok(TaskCancelled::Failed { error, outcome }),
                Err(refused) => Err(refused),
            },
            (settled, _) => settled,
        }
    }

    pub(super) fn begin_cancel_task(
        &self,
        caller: Caller,
        request: CancelTask,
        written: Arc<Mutex<Option<Written>>>,
    ) -> Result<write::Receipt<TaskCancelled>, NativeReadError> {
        if !matches!(caller.principal, Principal::Owner { .. }) {
            return Err(NativeReadError::NotPermitted);
        }
        self.admit_request(caller, |inner, caller| {
            inner.transitions.start(cancel(
                inner.lifecycle.clone(),
                inner.storage.clone(),
                inner.writes.clone(),
                inner.work.clone(),
                caller,
                request,
                written,
                #[cfg(test)]
                inner
                    .cancel_between_units
                    .lock()
                    .expect("cancel phase")
                    .take(),
            ))
        })
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "the test-only phase is the eighth input of this private order"
)]
async fn cancel(
    lifecycle: Arc<Lifecycle>,
    storage: Arc<SqliteStorage>,
    writes: Arc<write::Writes>,
    work: Arc<SpawnWork>,
    caller: Caller,
    request: CancelTask,
    written: Arc<Mutex<Option<Written>>>,
    #[cfg(test)] between_units: Option<super::stop_tests::CancelPhase>,
) -> Result<TaskCancelled, NativeReadError> {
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
        writer: Some(writer(
            storage.clone(),
            writes.clone(),
            None,
            Arc::clone(&looked),
        )),
        seen: Arc::clone(&seen),
    };
    match lifecycle.cancel_answered(&order).await {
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
    #[cfg(test)]
    if let Some(phase) = between_units {
        phase.wait().await;
    }
    let recorded = Arc::clone(&written);
    order.writer = Some(writer(storage, writes, Some(watch), recorded));
    match lifecycle.cancel_unleased(order).await {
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
                None if work.is_sealed() => Err(NativeReadError::Stopping),
                None => Err(NativeReadError::Store(error)),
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
    storage: Arc<SqliteStorage>,
    writes: Arc<write::Writes>,
    watch: Option<Watch>,
    written: Arc<Mutex<Option<Written>>>,
) -> cancel::Writer {
    let watch = Mutex::new(watch);
    Arc::new(move |caller: Caller, work: WriteWork| -> Submitted {
        let storage = storage.clone();
        let writes = writes.clone();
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
            let receipt = writes.write_job(storage, caller, |mut write| async move {
                write.attempt(work).await
            });
            let (receipt, result) = match write::settle(Ok(receipt), "native write receipt lost")
                .await
            {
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
