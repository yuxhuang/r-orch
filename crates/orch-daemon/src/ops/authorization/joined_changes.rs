//! Inactive admission for a change executed by the joined owner. The caller,
//! request and admission time are fixed before asking the owner for a write.

use std::future::Future;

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
use crate::ops::write_evidence;

#[path = "../goal_changes.rs"]
mod goal_changes;

pub(super) struct AdmittedChange {
    caller: Caller,
    request: RequestFrame3,
    now_ms: i64,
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
            },
        )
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
        execute_change_with(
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
        )
        .await
    }
}
