//! Inactive `doctor.run` on protocol 3 (contracts 2E and 4A).
//!
//! The daemon decides here, once. Every admitted caller gets the probes. The
//! owner's CLI session also gets the storage health, sampled from memory after
//! the probes. The attention part of the report is not built here.

use std::future::Future;

use orch_core::store::Caller;
use orch_engine::NativeReadError;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::RequestId;
use orch_proto::ops::Request;
use orch_proto::ops::results::DoctorReport;
use orch_proto::v3::doctor_run::DoctorReport3;
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::response::OkFrame3;
use serde_json::Value;

use super::super::Subject;
use super::super::session::{Authenticated, Served, enter};
use super::{disclosed_health, is_owner_cli_session, native_error};
use crate::ops::OpContext;
use crate::ops::protocol3::refuse;
use crate::ops::read_reply::ReadReply;

const OP: &str = "doctor.run";

pub(in crate::ops::authorization) struct AdmittedDoctor {
    caller: Caller,
    owner_cli: bool,
    id: RequestId,
    commit_seq: u64,
}

impl AdmittedDoctor {
    /// Admit `request` from this connection, or refuse it. A refused call runs
    /// no probe and asks for no sample.
    pub(in crate::ops::authorization) fn admit(
        served: &Served<'_>,
        connection: &OpContext,
        authenticated: Option<&Authenticated>,
        request: &RequestFrame3,
        commit_seq: u64,
    ) -> Result<Self, ErrorBody> {
        if !matches!(request.req, Request::DoctorRun(_)) {
            return Err(refuse("this operation has no joined doctor"));
        }
        enter(
            served,
            connection,
            authenticated,
            Subject::Request(&request.req),
            |authority| Self {
                caller: authority.caller.clone(),
                owner_cli: is_owner_cli_session(&authority),
                id: request.id,
                commit_seq,
            },
        )
    }

    /// Check the runtime before any probe, independently of health disclosure.
    pub(in crate::ops::authorization) async fn run<P, H>(
        self,
        admit_runtime: impl FnOnce(&Caller) -> Result<(), NativeReadError>,
        probes: impl FnOnce() -> P,
        health: impl FnOnce(Caller) -> H,
    ) -> Result<ReadReply, ErrorBody>
    where
        P: Future<Output = Result<DoctorReport, ErrorBody>>,
        H: Future<Output = Result<Value, NativeReadError>>,
    {
        admit_runtime(&self.caller).map_err(native_error)?;
        let report = probes().await?;
        let health = disclosed_health(self.owner_cli, self.caller, health).await?;
        let body =
            serde_json::value::to_raw_value(&DoctorReport3 { report, health }).map_err(|_| {
                ErrorBody::new(
                    ErrorCode::General,
                    "result could not be encoded",
                    Execution::NotExecuted,
                )
            })?;
        ReadReply::new(OkFrame3::applied(self.id, body, self.commit_seq), || {
            OP.into()
        })
    }
}
