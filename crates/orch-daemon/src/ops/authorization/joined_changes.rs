//! Inactive admission for a change executed by the joined owner. The caller,
//! request and admission time are fixed before asking the owner for a write.

#[path = "../agent_changes.rs"]
pub(super) mod agent_changes;

use std::future::Future;
use std::sync::{Arc, atomic::AtomicBool};

use orch_core::store::{self, Caller, UnitOfWork, WriteWork};
use orch_engine::NativeReadError;
use orch_infra::sqlite::WriteAttempt;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::OpClass;
use orch_proto::v3::request::RequestFrame3;

use super::session::{Authenticated, Served, enter};
use super::{OpContext, Subject, refusal};
use crate::ops::protocol3::{
    Executed, execute_change_with, refuse, settle_change_attempt, store_error_with_execution,
};
use crate::ops::task_changes::{EditError, LocalTaskChange};
use crate::ops::write_evidence;

mod registry;

pub(super) mod context;
pub(super) mod controls;
pub(super) mod database;
pub(super) mod settings;

#[path = "../goal_changes.rs"]
mod goal_changes;

pub(super) mod maintenance;

#[path = "../message_changes.rs"]
mod message_changes;

#[path = "../team_changes.rs"]
mod team_changes;

pub(super) struct AdmittedChange {
    caller: Caller,
    request: RequestFrame3,
    now_ms: i64,
    cancelled: Arc<AtomicBool>,
}

impl AdmittedChange {
    pub(super) fn admit(
        served: &Served<'_>,
        connection: &OpContext,
        authenticated: Option<&Authenticated>,
        request: &RequestFrame3,
    ) -> Result<Self, ErrorBody> {
        if !matches!(request.req.class(), OpClass::Mutate | OpClass::Destructive) {
            return Err(refuse("this operation is not a change"));
        }
        enter(
            served,
            connection,
            authenticated,
            Subject::Request(&request.req),
            |authority| Self {
                caller: authority.caller.clone(),
                request: request.clone(),
                now_ms: served.now_ms,
                cancelled: Arc::clone(&connection.cancelled),
            },
        )
    }

    /// A result of `None` marks a request outside the private local cut. It
    /// opens no writer and gives the unfinished peer/attachment routes no authority.
    pub(super) async fn run_local_task_edit<F>(
        self,
        write: impl FnOnce(Caller, WriteWork) -> F,
    ) -> Result<Option<Executed>, ErrorBody>
    where
        F: Future<Output = Result<WriteAttempt, NativeReadError>>,
    {
        let Some(change) = LocalTaskChange::prepare(&self.request.req).await else {
            return Ok(None);
        };
        let expected = self.request.expected_revision;
        let (refused, mut detail) = tokio::sync::oneshot::channel();
        let outcome = self
            .run(write, move |unit| match change.apply(unit, expected) {
                Ok(result) => Ok(result),
                Err(EditError::Store(error)) => Err(error),
                Err(EditError::Refused(error)) => {
                    let _ = refused.send(error);
                    Err(store::StoreError::Unrepresentable)
                }
            })
            .await;
        match outcome {
            // Report the handler's diagnostic only after W0 proves rollback.
            Err(error)
                if error.execution == Execution::NotExecuted
                    && error.code == ErrorCode::InvalidArguments =>
            {
                Err(detail.try_recv().map_or(error, |mut detail| {
                    detail.execution = Execution::NotExecuted;
                    detail
                }))
            }
            other => other.map(Some),
        }
    }

    /// The trusted handler supplies its one unit of work. The joined owner
    /// returns settlement evidence through the same executor as other writes.
    pub(super) async fn run<F>(
        self,
        write: impl FnOnce(Caller, WriteWork) -> F,
        change: impl FnOnce(&mut dyn UnitOfWork) -> store::Result<String> + Send + 'static,
    ) -> Result<Executed, ErrorBody>
    where
        F: Future<Output = Result<WriteAttempt, NativeReadError>>,
    {
        let write = execute_change_with(
            |caller, work| async move {
                let (work, witness) = write_evidence::witnessed(work);
                match write(caller, work).await {
                    Ok(attempt) => settle_change_attempt(attempt),
                    Err(NativeReadError::NotPermitted) => Err(refusal()),
                    Err(NativeReadError::Stopping) => Err(ErrorBody::new(
                        ErrorCode::ShuttingDown,
                        "daemon is stopping",
                        Execution::NotExecuted,
                    )),
                    Err(NativeReadError::Store(error)) => Err(store_error_with_execution(
                        &error,
                        witness.without_receipt(),
                    )),
                }
            },
            self.caller,
            |_| Ok(()), // The session matrix already admitted this owned request.
            &self.request,
            self.now_ms,
            change,
        );
        controls::settle_with_hint(self.request.req.name(), &self.cancelled, write).await
    }
}
