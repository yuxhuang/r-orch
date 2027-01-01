//! `state.get` and `status.get` answered while the joined owner runs,
//! **inactive** (T24).
//!
//! The daemon decides here, once, as [`super::AdmittedRead`] does. The supplier
//! lends one snapshot together with the claims it holds, and nothing stored
//! comes from any other read. The owner's CLI session is also told the storage
//! health, which [`AdmittedStatus::run_with_health`] samples from memory once
//! the snapshot is gone.

use std::future::Future;

use orch_core::store::{Caller, Principal, ReadSnapshot, StoreError};
use orch_domain::OrchestratorState;
use orch_engine::{NativeReadError, SnapshotWork};
use orch_infra::sqlite::ActiveClaim;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::RequestId;
use orch_proto::ops::Request;
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::response::OkFrame3;
use orch_proto::v3::storage_health::StorageHealth;
use serde::Serialize;
use serde_json::Value;

use super::super::session::{Authenticated, Served, enter};
use super::super::{Subject, refusal};
use super::{RetiredRead, disclosed_health, is_owner_cli_session, native_error};
use crate::ops::OpContext;
use crate::ops::protocol3::refuse;
use crate::ops::read_reply::{ReadReply, too_large};
use crate::ops::state_projection::{DaemonProcess, StatusView, state, status};

/// The work of one admitted state view, for whoever can open its snapshot.
pub(in crate::ops::authorization) type StatusWork = Box<
    dyn for<'s> FnOnce(
            &'s dyn ReadSnapshot,
            Vec<ActiveClaim>,
        ) -> SnapshotWork<'s, Result<ReadReply, ErrorBody>>
        + Send,
>;

/// What one view holds, owned, so that it can leave the snapshot before it is
/// encoded.
pub(in crate::ops::authorization) enum Viewed {
    State(OrchestratorState),
    Status(StatusView),
}

/// [`StatusWork`] for a reply which is encoded after the snapshot is gone.
pub(in crate::ops::authorization) type ViewWork = Box<
    dyn for<'s> FnOnce(
            &'s dyn ReadSnapshot,
            Vec<ActiveClaim>,
        ) -> SnapshotWork<'s, Result<Viewed, ErrorBody>>
        + Send,
>;

/// The status view with the member only its owner audience has.
#[derive(Serialize)]
struct Diagnosed<'a> {
    #[serde(flatten)]
    view: &'a StatusView,
    health: &'a StorageHealth,
}

/// One state view the matrix admitted, with everything its reply needs.
pub(in crate::ops::authorization) struct AdmittedStatus {
    caller: Caller,
    request: RequestFrame3,
    /// The agent of the lease the connection was admitted with.
    agent: Option<String>,
    /// Only the owner's CLI session is told how many records are open and how
    /// the storage is.
    owner_cli: bool,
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
        let (caller, agent, owner_cli) = enter(
            served,
            connection,
            authenticated,
            Subject::Request(&request.req),
            |authority| {
                (
                    authority.caller.clone(),
                    authority.lease.map(|lease| lease.current.agent.clone()),
                    is_owner_cli_session(&authority),
                )
            },
        )?;
        Ok(Self {
            caller,
            request: request.clone(),
            agent,
            owner_cli,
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
        let (id, commit_seq) = (self.request.id, self.commit_seq);
        let work: StatusWork = Box::new(move |snapshot, claims| {
            Box::pin(async move {
                let viewed = self.view(snapshot, claims, daemon).await?;
                encoded(id, commit_seq, &viewed, None)
            })
        });
        read(caller, work).await.map_err(read_failure)?
    }

    /// [`Self::run`] with the `health` member of `status.get`. `health` is asked
    /// once, and only after a `status.get` view was read for the owner's CLI
    /// session: a failed read keeps its error, and `state.get` has no such
    /// member. The sample is taken outside the snapshot, which `read` has then
    /// dropped.
    pub(in crate::ops::authorization) async fn run_with_health<F, H>(
        self,
        daemon: DaemonProcess,
        read: impl FnOnce(Caller, ViewWork) -> F,
        health: impl FnOnce(Caller) -> H,
    ) -> Result<ReadReply, ErrorBody>
    where
        F: Future<Output = Result<Result<Viewed, ErrorBody>, NativeReadError>>,
        H: Future<Output = Result<Value, NativeReadError>>,
    {
        let caller = self.caller.clone();
        let (id, commit_seq) = (self.request.id, self.commit_seq);
        let wanted = self.owner_cli && matches!(self.request.req, Request::StatusGet(_));
        let work: ViewWork =
            Box::new(move |snapshot, claims| Box::pin(self.view(snapshot, claims, daemon)));
        let viewed = read(caller.clone(), work).await.map_err(read_failure)??;
        let health = disclosed_health(wanted, caller, health).await?;
        encoded(id, commit_seq, &viewed, health.as_ref())
    }

    async fn view(
        self,
        snapshot: &dyn ReadSnapshot,
        claims: Vec<ActiveClaim>,
        daemon: DaemonProcess,
    ) -> Result<Viewed, ErrorBody> {
        // Whoever supplied the snapshot must have opened it for the admitted caller.
        if *snapshot.caller() != self.caller {
            return Err(refusal());
        }
        check_task_claim(&self.caller.principal, self.agent.as_ref(), &claims)?;
        if matches!(self.request.req, Request::StateGet(_)) {
            let view = state(snapshot, &claims, &daemon)
                .await
                .map_err(|error| view_failure(error, "state"))?;
            return Ok(Viewed::State(view));
        }
        let view = status(
            snapshot,
            &claims,
            &daemon,
            &self.caller.principal,
            self.owner_cli,
        )
        .await
        .map_err(|error| view_failure(error, "status"))?;
        Ok(Viewed::Status(view))
    }
}

/// Storage checked a task's token against its own lease. It cannot name the
/// agent the connection was admitted for, so that is compared here, before
/// anything of any claim is shown.
pub(super) fn check_task_claim(
    reader: &Principal,
    agent: Option<&String>,
    claims: &[ActiveClaim],
) -> Result<(), ErrorBody> {
    if let Principal::Task { task, run, .. } = reader {
        let own = claims.iter().find(|claim| claim.task == *task);
        if !own.is_some_and(|claim| claim.run == *run && Some(&claim.agent) == agent) {
            return Err(ErrorBody::new(
                ErrorCode::General,
                "the claim of this task differs from its admission",
                Execution::NotExecuted,
            ));
        }
    }
    Ok(())
}

fn encoded(
    id: RequestId,
    commit_seq: u64,
    viewed: &Viewed,
    health: Option<&StorageHealth>,
) -> Result<ReadReply, ErrorBody> {
    let (body, name) = match viewed {
        Viewed::State(view) => (serde_json::value::to_raw_value(view), "state"),
        Viewed::Status(view) => (
            match health {
                Some(health) => serde_json::value::to_raw_value(&Diagnosed { view, health }),
                None => serde_json::value::to_raw_value(view),
            },
            "status",
        ),
    };
    let body = body.map_err(|_| {
        ErrorBody::new(
            ErrorCode::General,
            "result could not be encoded",
            Execution::NotExecuted,
        )
    })?;
    ReadReply::new(OkFrame3::applied(id, body, commit_seq), || name.into())
}

/// A failed read of one of the views the 1.0 handlers also answer. What the
/// owner of the storage did not admit, a lost lease included, stays not
/// executed; no 1.0 handler has that failure.
pub(super) fn read_failure(error: NativeReadError) -> ErrorBody {
    match error {
        NativeReadError::NotPermitted
        | NativeReadError::Stopping
        | NativeReadError::Store(StoreError::StaleEpoch) => native_error(error),
        NativeReadError::Store(ref source) if RetiredRead::caused(source) => native_error(error),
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
    use orch_core::store::leases::Lease;
    use orch_proto::handshake::{CallerKind, SessionMode};

    use super::*;
    use crate::ops::authorization::tests::{PROJECT, owner, session, task, worker};
    use crate::ops::protocol3::read_error;

    /// Every principal and client the daemon can record, asking `status.get`:
    /// the open count is for the owner's CLI session in each mode and for
    /// nobody else the matrix admits, a task at its lease's deadline included.
    #[test]
    fn only_the_owners_cli_session_is_told_the_open_count() {
        const KINDS: [CallerKind; 5] = [
            CallerKind::Cli,
            CallerKind::Tui,
            CallerKind::Web,
            CallerKind::Mcp,
            CallerKind::Agent,
        ];
        const MODES: [SessionMode; 3] = [
            SessionMode::Normal,
            SessionMode::ReadOnly,
            SessionMode::AllowDestructive,
        ];
        let request = RequestFrame3::decode(br#"{"id":1,"req":{"op":"status.get","args":{}}}"#)
            .expect("a status.get request");
        let held = Lease {
            task: "tsk_1".into(),
            agent: "agt_1".into(),
            run: "run_1".into(),
            lineage: "lineage".into(),
            epoch: 1,
            expires_at: 1,
        };
        let (mut admitted, mut told) = (Vec::new(), Vec::new());
        for (name, caller, lease) in [
            ("owner", owner(PROJECT), None),
            ("task", task(), Some(&held)),
            ("worker", worker(), None),
        ] {
            for kind in KINDS {
                for mode in MODES {
                    let connection = session(kind, mode);
                    let record = Authenticated {
                        session_id: connection.session_id,
                        caller: caller.clone(),
                        lease: lease.cloned(),
                    };
                    let served = Served {
                        project: PROJECT,
                        lease,
                        now_ms: held.expires_at,
                    };
                    match AdmittedStatus::admit(&served, &connection, Some(&record), &request, 0) {
                        Ok(view) => {
                            admitted.push(name);
                            if view.owner_cli {
                                told.push((name, kind, mode));
                            }
                        }
                        Err(error) => {
                            assert_eq!((name, error.code), ("worker", ErrorCode::NotPermitted));
                        }
                    }
                }
            }
        }
        assert_eq!(admitted, [["owner"; 15], ["task"; 15]].concat());
        assert_eq!(told, MODES.map(|mode| ("owner", CallerKind::Cli, mode)));
    }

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
