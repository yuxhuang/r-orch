//! Inactive `daemon.status` on protocol 3 (contracts 2D and 4A).
//!
//! The daemon decides here, once. What it holds in memory is always answered.
//! The running tasks and the saved dispatch switch come from storage: when
//! either cannot be read, both are marked unreadable and the reply is still a
//! success. A refusal is never turned into that mark.

use std::future::Future;

use orch_core::store::{Caller, ReadSnapshot, StoreError};
use orch_engine::joined_controls::Sample;
use orch_engine::{NativeReadError, SnapshotWork};
use orch_infra::sqlite::ActiveClaim;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::RequestId;
use orch_proto::ops::Request;
use orch_proto::ops::results::{DaemonStatus, DispatchState};
use orch_proto::v3::daemon_status::{DaemonStatus3, Dispatch3, Unreadable};
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::response::OkFrame3;
use serde_json::Value;

use super::super::Subject;
use super::super::session::{Authenticated, Served, enter};
use super::status::check_task_claim;
use super::{RetiredRead, disclosed_health, is_owner_cli_session, native_error};
use crate::ops::OpContext;
use crate::ops::protocol3::refuse;
use crate::ops::read_reply::ReadReply;
use crate::ops::state_projection::{DaemonProcess, state};

const OP: &str = "daemon.status";

/// Project both live fields from the same book sample, after any required
/// saved read has established readability.
pub(in crate::ops::authorization) fn dispatch_state(sample: Sample) -> DispatchState {
    DispatchState {
        dispatch_on: sample.dispatch_on,
        batch_active: sample.batch_active,
    }
}

/// The running tasks of one snapshot. `Ok(None)`: the view could not be read.
/// `Err`: the caller may not have it.
pub(in crate::ops::authorization) type RunningWork = Box<
    dyn for<'s> FnOnce(
            &'s dyn ReadSnapshot,
            Vec<ActiveClaim>,
        ) -> SnapshotWork<'s, Result<Option<Vec<String>>, ErrorBody>>
        + Send,
>;

pub(in crate::ops::authorization) struct AdmittedDaemonStatus {
    caller: Caller,
    /// The agent of the lease the connection was admitted with.
    agent: Option<String>,
    owner_cli: bool,
    id: RequestId,
    commit_seq: u64,
}

impl AdmittedDaemonStatus {
    /// Admit `request` from this connection, or refuse it. A refused call asks
    /// nothing of any supplier.
    pub(in crate::ops::authorization) fn admit(
        served: &Served<'_>,
        connection: &OpContext,
        authenticated: Option<&Authenticated>,
        request: &RequestFrame3,
        commit_seq: u64,
    ) -> Result<Self, ErrorBody> {
        if !matches!(request.req, Request::DaemonStatus(_)) {
            return Err(refuse("this operation has no joined daemon status"));
        }
        enter(
            served,
            connection,
            authenticated,
            Subject::Request(&request.req),
            |authority| Self {
                caller: authority.caller.clone(),
                agent: authority.lease.map(|lease| lease.current.agent.clone()),
                owner_cli: is_owner_cli_session(&authority),
                id: request.id,
                commit_seq,
            },
        )
    }

    /// Answer from `memory`, the daemon's own record, whose dispatch and running
    /// tasks are replaced. `read` lends one snapshot and its claims, `saved`
    /// reads the daemon-wide switch after that snapshot is gone, and `live`
    /// samples the dispatch book only after those reads succeed. `health` is
    /// sampled last, so that it sees what a failed read latched.
    pub(in crate::ops::authorization) async fn run<R, S, H>(
        self,
        memory: DaemonStatus,
        process: DaemonProcess,
        read: impl FnOnce(Caller, RunningWork) -> R,
        saved: impl FnOnce(Caller) -> S,
        live: impl FnOnce() -> Sample,
        health: impl FnOnce(Caller) -> H,
    ) -> Result<ReadReply, ErrorBody>
    where
        R: Future<Output = Result<Result<Option<Vec<String>>, ErrorBody>, NativeReadError>>,
        S: Future<Output = Result<Option<bool>, NativeReadError>>,
        H: Future<Output = Result<Value, NativeReadError>>,
    {
        let caller = self.caller.clone();
        let (owner_cli, id, commit_seq) = (self.owner_cli, self.id, self.commit_seq);
        let work: RunningWork =
            Box::new(move |snapshot, claims| Box::pin(self.running(snapshot, claims, process)));
        let running = match read(caller.clone(), work).await {
            Ok(running) => running?,
            Err(error) => unread(error)?,
        };
        let running = match running {
            Some(running) => match saved(caller.clone()).await {
                Ok(_) => Some(running),
                Err(error) => unread(error)?,
            },
            None => None,
        };
        let dispatch = if running.is_some() {
            Dispatch3::Read(dispatch_state(live()))
        } else {
            Dispatch3::Unread(Unreadable::Unreadable)
        };
        let health = disclosed_health(owner_cli, caller, health).await?;
        let reply = DaemonStatus3 {
            pid: memory.pid,
            project_root: memory.project_root,
            socket: memory.socket,
            protocol: memory.protocol,
            binary: memory.binary,
            instance: memory.instance,
            executable: memory.executable,
            started_at: memory.started_at,
            dispatch,
            running_tasks: running,
            sessions: memory.sessions,
            session_cap: memory.session_cap,
            busy_rejections: memory.busy_rejections,
            ownership: memory.ownership,
            removed_env: memory.removed_env,
            health,
        };
        let body = serde_json::value::to_raw_value(&reply).map_err(|_| {
            ErrorBody::new(
                ErrorCode::General,
                "result could not be encoded",
                Execution::NotExecuted,
            )
        })?;
        ReadReply::new(OkFrame3::applied(id, body, commit_seq), || OP.into())
    }

    async fn running(
        self,
        snapshot: &dyn ReadSnapshot,
        claims: Vec<ActiveClaim>,
        process: DaemonProcess,
    ) -> Result<Option<Vec<String>>, ErrorBody> {
        // Whoever supplied the snapshot must have opened it for the admitted caller.
        if *snapshot.caller() != self.caller {
            return Err(super::super::refusal());
        }
        check_task_claim(&self.caller.principal, self.agent.as_ref(), &claims)?;
        match state(snapshot, &claims, &process).await {
            Ok(view) => Ok(Some(view.running.keys().cloned().collect())),
            Err(error)
                if matches!(
                    error.code,
                    ErrorCode::NotPermitted | ErrorCode::ShuttingDown
                ) =>
            {
                Err(error)
            }
            Err(_) => Ok(None),
        }
    }
}

/// A read storage could not serve. A refusal, a stop and a lost lease stay
/// errors.
fn unread<T>(error: NativeReadError) -> Result<Option<T>, ErrorBody> {
    match error {
        NativeReadError::NotPermitted
        | NativeReadError::Stopping
        | NativeReadError::Store(StoreError::StaleEpoch) => Err(native_error(error)),
        NativeReadError::Store(ref source) if RetiredRead::caused(source) => {
            Err(native_error(error))
        }
        NativeReadError::Store(_) => Ok(None),
    }
}
