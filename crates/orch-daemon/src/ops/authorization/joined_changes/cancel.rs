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
    /// confirms the stored cancellation and the exit of its identified worker.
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
        let (notice, committed) = tokio::sync::oneshot::channel();
        let cancel =
            TaskCancelled::with_commit_notice(notice, async move { cancel(caller, request).await });
        let settled = async move {
            match cancel.await {
                Ok(TaskCancelled::Applied(reply)) => Ok(Executed::Applied(reply)),
                Ok(TaskCancelled::Replayed(reply)) => Ok(Executed::Replayed(reply)),
                Ok(TaskCancelled::StopUnconfirmed) => Err(ErrorBody::new(
                    ErrorCode::General,
                    "Cancellation is recorded, but the worker's exit is still unconfirmed",
                    Execution::Completed,
                )),
                Ok(TaskCancelled::KeyConflict) => Err(not_done(
                    ErrorCode::Conflict,
                    "this request key was used with a different request",
                )),
                Ok(TaskCancelled::MergeConflict(message)) => {
                    Err(not_done(ErrorCode::Conflict, &message))
                }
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
        settle_cancel(&self.cancelled, committed, settled)
            .await
            .map(Some)
    }
}

async fn settle_cancel(
    cancelled: &std::sync::atomic::AtomicBool,
    committed: tokio::sync::oneshot::Receiver<TaskCancelled>,
    settled: impl Future<Output = Result<Executed, ErrorBody>>,
) -> Result<Executed, ErrorBody> {
    tokio::pin!(settled);
    let mut waiting_for_exit = false;
    let phase = controls::settle_with_hint("task.cancel", cancelled, async {
        tokio::select! {
            biased;
            notice = committed => match notice {
                Ok(TaskCancelled::Applied(reply)) => {
                    waiting_for_exit = true;
                    Ok(Executed::Applied(reply))
                }
                Ok(TaskCancelled::Replayed(reply)) => {
                    waiting_for_exit = true;
                    Ok(Executed::Replayed(reply))
                }
                _ => settled.as_mut().await,
            },
            answer = settled.as_mut() => answer,
        }
    })
    .await;
    if waiting_for_exit {
        settled.await
    } else {
        phase
    }
}

fn not_done(code: ErrorCode, message: &str) -> ErrorBody {
    ErrorBody::new(code, message, Execution::NotExecuted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_engine::container::operation::OperationBoundary;
    use std::{sync::atomic::AtomicBool, time::Duration};
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn cancel_publishes_before_the_exit_wait_and_leaves_the_gate_open() {
        let boundary = Arc::new(OperationBoundary::new());
        let mut commits = boundary.subscribe_commits();
        let (notice, committed) = oneshot::channel();
        let (exit, reaped) = oneshot::channel();
        let first = tokio::spawn({
            let boundary = Arc::clone(&boundary);
            async move {
                controls::with_write_hints(
                    &boundary,
                    settle_cancel(&AtomicBool::default(), committed, async {
                        notice
                            .send(TaskCancelled::Applied("cancelled".into()))
                            .expect("commit observer");
                        reaped.await.expect("exit released");
                        Ok(Executed::Applied("cancelled".into()))
                    }),
                )
                .await
            }
        });
        let seq = tokio::time::timeout(Duration::from_secs(2), commits.recv())
            .await
            .expect("commit published before exit")
            .expect("commit sequence");
        assert!(!first.is_finished());
        let read = tokio::time::timeout(Duration::from_secs(2), boundary.run(false, async {}))
            .await
            .expect("snapshot acquires the gate while the original caller waits");
        assert_eq!(read.commit_seq, seq);

        let (notice, committed) = oneshot::channel();
        let (entered, joined) = oneshot::channel();
        let duplicate = tokio::spawn({
            let boundary = Arc::clone(&boundary);
            async move {
                controls::with_write_hints(
                    &boundary,
                    settle_cancel(&AtomicBool::default(), committed, async {
                        notice
                            .send(TaskCancelled::Replayed(Some("cancelled".into())))
                            .expect("replay observer");
                        entered.send(()).expect("duplicate reached the wait");
                        std::future::pending().await
                    }),
                )
                .await
            }
        });
        tokio::time::timeout(Duration::from_secs(2), joined)
            .await
            .expect("duplicate enters before exit")
            .expect("duplicate admitted");
        assert!(!duplicate.is_finished());
        duplicate.abort();
        assert!(matches!(duplicate.await, Err(error) if error.is_cancelled()));
        exit.send(()).expect("publish exit");
        let done = first.await.expect("first caller answered");
        assert!(matches!(done.value, Ok(Executed::Applied(reply)) if reply == "cancelled"));
        assert_eq!(done.commit_seq, seq);
        assert!(matches!(
            commits.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));
    }
}
