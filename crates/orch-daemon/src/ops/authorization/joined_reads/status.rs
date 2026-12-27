//! `state.get` and `status.get` answered while the joined owner runs,
//! **inactive** (T24).
//!
//! The daemon decides here, once, as [`super::AdmittedRead`] does. The supplier
//! lends one snapshot together with the claims it holds, and nothing comes from
//! any other read.

use std::future::Future;

use orch_core::store::{Caller, Principal, ReadSnapshot, StoreError};
use orch_engine::{NativeReadError, SnapshotWork};
use orch_infra::sqlite::ActiveClaim;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::handshake::CallerKind;
use orch_proto::ops::Request;
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::response::OkFrame3;
use serde::Serialize;

use super::super::session::{Authenticated, Served, enter};
use super::super::{Subject, refusal};
use super::native_error;
use crate::ops::OpContext;
use crate::ops::protocol3::refuse;
use crate::ops::read_reply::{ReadReply, too_large};
use crate::ops::state_projection::{DaemonProcess, state, status};

/// The work of one admitted state view, for whoever can open its snapshot.
pub(in crate::ops::authorization) type StatusWork = Box<
    dyn for<'s> FnOnce(
            &'s dyn ReadSnapshot,
            Vec<ActiveClaim>,
        ) -> SnapshotWork<'s, Result<ReadReply, ErrorBody>>
        + Send,
>;

/// One state view the matrix admitted, with everything its reply needs.
pub(in crate::ops::authorization) struct AdmittedStatus {
    caller: Caller,
    request: RequestFrame3,
    /// The agent of the lease the connection was admitted with.
    agent: Option<String>,
    /// Only the owner's CLI session is told how many records are open.
    count_open: bool,
    commit_seq: u64,
}

impl AdmittedStatus {
    /// Admit `request` from this connection, or refuse it. A refused call asks
    /// nothing of the owner of the storage.
    pub(in crate::ops::authorization) fn admit(
        served: &Served<'_>,
        connection: &OpContext,
        authenticated: Option<&Authenticated>,
        request: &RequestFrame3,
        commit_seq: u64,
    ) -> Result<Self, ErrorBody> {
        if !matches!(request.req, Request::StateGet(_) | Request::StatusGet(_)) {
            return Err(refuse("this operation has no joined state view"));
        }
        let (caller, agent, count_open) = enter(
            served,
            connection,
            authenticated,
            Subject::Request(&request.req),
            |authority| {
                let count_open = matches!(authority.caller.principal, Principal::Owner { .. })
                    && authority
                        .session
                        .is_some_and(|session| session.session.caller.kind == CallerKind::Cli);
                (
                    authority.caller.clone(),
                    authority.lease.map(|lease| lease.current.agent.clone()),
                    count_open,
                )
            },
        )?;
        Ok(Self {
            caller,
            request: request.clone(),
            agent,
            count_open,
            commit_seq,
        })
    }

    /// Answer from the one snapshot and claim list `read` lends to its work.
    /// `daemon` is the serving process, which no row describes. A view which
    /// cannot be read is answered as unknown, as the 1.0 handlers answer it. A
    /// refused admission is answered as not executed, and so is a categorised
    /// storage failure, as `read_error` answers it.
    pub(in crate::ops::authorization) async fn run<F>(
        self,
        daemon: DaemonProcess,
        read: impl FnOnce(Caller, StatusWork) -> F,
    ) -> Result<ReadReply, ErrorBody>
    where
        F: Future<Output = Result<Result<ReadReply, ErrorBody>, NativeReadError>>,
    {
        let caller = self.caller.clone();
        let work: StatusWork =
            Box::new(move |snapshot, claims| Box::pin(self.reply(snapshot, claims, daemon)));
        read(caller, work).await.map_err(read_failure)?
    }

    async fn reply(
        self,
        snapshot: &dyn ReadSnapshot,
        claims: Vec<ActiveClaim>,
        daemon: DaemonProcess,
    ) -> Result<ReadReply, ErrorBody> {
        // Whoever supplied the snapshot must have opened it for the admitted caller.
        if *snapshot.caller() != self.caller {
            return Err(refusal());
        }
        // Storage checked a task's token against its own lease. It cannot name
        // the agent the connection was admitted for, so that is compared here,
        // before anything of any claim is shown.
        if let Principal::Task { task, run, .. } = &self.caller.principal {
            let own = claims.iter().find(|claim| claim.task == *task);
            if !own
                .is_some_and(|claim| claim.run == *run && Some(&claim.agent) == self.agent.as_ref())
            {
                return Err(ErrorBody::new(
                    ErrorCode::General,
                    "the claim of this task differs from its admission",
                    Execution::NotExecuted,
                ));
            }
        }
        if matches!(self.request.req, Request::StateGet(_)) {
            let view = state(snapshot, &claims, &daemon)
                .await
                .map_err(|error| view_failure(error, "state"))?;
            return self.encoded(&view, "state");
        }
        let view = status(
            snapshot,
            &claims,
            &daemon,
            &self.caller.principal,
            self.count_open,
        )
        .await
        .map_err(|error| view_failure(error, "status"))?;
        self.encoded(&view, "status")
    }

    fn encoded<T: Serialize>(&self, view: &T, name: &str) -> Result<ReadReply, ErrorBody> {
        let body = serde_json::value::to_raw_value(view).map_err(|_| {
            ErrorBody::new(
                ErrorCode::General,
                "result could not be encoded",
                Execution::NotExecuted,
            )
        })?;
        ReadReply::new(
            OkFrame3::applied(self.request.id, body, self.commit_seq),
            || name.into(),
        )
    }
}

/// A failed read of one of the views the 1.0 handlers also answer. What the
/// owner of the storage did not admit, a lost lease included, stays not
/// executed; no 1.0 handler has that failure.
pub(super) fn read_failure(error: NativeReadError) -> ErrorBody {
    match error {
        NativeReadError::NotPermitted
        | NativeReadError::Stopping
        | NativeReadError::Store(StoreError::StaleEpoch) => native_error(error),
        NativeReadError::Store(_) => unknown(native_error(error)),
    }
}

/// A 1.0 handler answers every failure of its read as unknown. The code and the
/// sanitized text are kept. A categorised storage failure has no 1.0
/// counterpart and stays as `read_error` answered it; only such a failure has
/// one of these codes.
pub(super) fn unknown(mut error: ErrorBody) -> ErrorBody {
    if !matches!(
        error.code,
        ErrorCode::StorageUnavailable
            | ErrorCode::SnapshotExpired
            | ErrorCode::Overloaded
            | ErrorCode::QuotaExceeded
    ) {
        error.execution = Execution::Unknown;
    }
    error
}

/// The reply ceiling bounds the reply and is not a failure to read, so its
/// refusal stays as it is.
fn view_failure(error: ErrorBody, view: &str) -> ErrorBody {
    if error == too_large(view) {
        error
    } else {
        unknown(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ops::protocol3::read_error;

    /// The supplier's failure and the same failure met inside a view.
    #[test]
    fn only_a_generic_storage_failure_of_a_view_is_unknown() {
        for (token, code, execution) in [
            (
                "storage_unavailable",
                ErrorCode::StorageUnavailable,
                Execution::NotExecuted,
            ),
            (
                "snapshot_expired",
                ErrorCode::SnapshotExpired,
                Execution::NotExecuted,
            ),
            ("overloaded", ErrorCode::Overloaded, Execution::NotExecuted),
            (
                "quota_exceeded",
                ErrorCode::QuotaExceeded,
                Execution::NotExecuted,
            ),
            ("invented failure", ErrorCode::General, Execution::Unknown),
        ] {
            let failure = StoreError::Backend(orch_core::Error::other(token));
            let read = read_error(&failure);
            assert_eq!((read.code, read.execution), (code, execution), "{token}");
            assert_eq!(view_failure(read.clone(), "state"), read, "{token}");
            assert_eq!(unknown(read.clone()), read, "{token}");
            assert_eq!(read_failure(NativeReadError::Store(failure)), read);
        }
    }

    #[test]
    fn only_the_reply_ceiling_of_a_view_stays_not_executed() {
        for view in ["state", "status"] {
            assert_eq!(view_failure(too_large(view), view), too_large(view));
            let read = ErrorBody::new(
                ErrorCode::General,
                "invented view failure",
                Execution::NotExecuted,
            );
            assert_eq!(view_failure(read, view).execution, Execution::Unknown);
        }
    }
}
