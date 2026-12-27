//! `task.cancel` on the inactive joined owner. The one change here that does
//! not run through the shared executor: the engine's own transaction ends the
//! run, so this hands it the request's key, hash and revision and words what
//! it answers as the executor would.

use std::future::Future;
use std::sync::{Arc, OnceLock};

use orch_core::store::{self, Caller};
use orch_domain::{DomainError, TaskStatus};
use orch_engine::NativeReadError;
use orch_engine::container::{CancelTask, TaskCancelled};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::Request;
use serde_json::Value;

use super::{AdmittedChange, controls};
use crate::ops::authorization::refusal;
use crate::ops::protocol3::{Executed, refuse, request_hash, store_error_with_execution};
use crate::ops::task_changes;
use crate::ops::write_evidence::{self, Witness};

impl AdmittedChange {
    /// Run one admitted cancellation. `None` leaves any other request. Success
    /// says the cancellation and its stop intent are stored, not that a
    /// process has ended.
    pub(in crate::ops::authorization) async fn run_task_cancel<F>(
        self,
        cancel: impl FnOnce(Caller, CancelTask) -> F,
    ) -> Result<Option<Executed>, ErrorBody>
    where
        F: Future<Output = Result<TaskCancelled, NativeReadError>>,
    {
        let Request::TaskCancel(args) = &self.request.req else {
            return Ok(None);
        };
        let task = args.id.as_str().to_owned();
        let expected = match self.request.expected_revision {
            None => None,
            Some(revision) => Some(
                serde_json::from_value::<store::Revision>(Value::from(revision.get()))
                    .map_err(|_| refuse("revision is out of range"))?,
            ),
        };
        let witness = Arc::new(OnceLock::<Witness>::new());
        let watched = Arc::clone(&witness);
        let request = CancelTask {
            task: task.clone(),
            expected,
            key: self
                .request
                .effective_key()
                .map(|key| key.as_str().to_owned()),
            hash: request_hash(&self.request)?,
            encode: Box::new(task_changes::reply),
            watch: Box::new(move |work| {
                let (work, witness) = write_evidence::witnessed(work);
                let _ = watched.set(witness);
                work
            }),
        };
        let caller = self.caller;
        let settled = async move {
            match cancel(caller, request).await {
                Ok(TaskCancelled::Applied(reply)) => Ok(Executed::Applied(reply)),
                Ok(TaskCancelled::Replayed(reply)) => Ok(Executed::Replayed(reply)),
                Ok(TaskCancelled::KeyConflict) => Err(not_done(
                    ErrorCode::Conflict,
                    "this request key was used with a different request",
                )),
                Ok(TaskCancelled::NotFound) => Err(ErrorBody::from_domain(
                    &DomainError::TaskNotFound(task),
                    Execution::NotExecuted,
                )),
                Ok(TaskCancelled::NotCancellable(from)) => Err(ErrorBody::from_domain(
                    &DomainError::InvalidTransition {
                        task_id: task,
                        from,
                        to: TaskStatus::Cancelled,
                    },
                    Execution::NotExecuted,
                )),
                Ok(TaskCancelled::Busy) => Err(not_done(
                    ErrorCode::Conflict,
                    "a run or recovery holds this task",
                )),
                Ok(TaskCancelled::Failed { error, outcome }) => {
                    let execution = match (outcome, witness.get()) {
                        (Some(outcome), _) => write_evidence::settled(outcome),
                        (None, Some(witness)) => witness.without_receipt(),
                        (None, None) => Execution::Unknown,
                    };
                    Err(store_error_with_execution(&error, execution))
                }
                Err(NativeReadError::NotPermitted) => Err(refusal()),
                Err(NativeReadError::Stopping) => {
                    Err(not_done(ErrorCode::ShuttingDown, "daemon is stopping"))
                }
                // The runtime answers this way only when it submitted nothing.
                Err(NativeReadError::Store(error)) => {
                    Err(store_error_with_execution(&error, Execution::NotExecuted))
                }
            }
        };
        controls::settle_with_hint("task.cancel", &self.cancelled, settled)
            .await
            .map(Some)
    }
}

fn not_done(code: ErrorCode, message: &str) -> ErrorBody {
    ErrorBody::new(code, message, Execution::NotExecuted)
}
