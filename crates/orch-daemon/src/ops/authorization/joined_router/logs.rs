use std::future::pending;

use orch_proto::error::ErrorBody;
use orch_proto::v3::response::OkFrame3;

use super::super::Subject;
use super::super::joined_reads::logs::{admit, run_stream};
use super::super::session::{Authenticated, Served, enter};
use super::{Call, Host, ReadReply, Runtime};
use crate::ops::encode;
use crate::session::until_set;

fn check_joined_stream(
    call: &Call<'_>,
    served: &Served<'_>,
    authenticated: Option<&Authenticated>,
) -> Result<(), ErrorBody> {
    enter(
        served,
        call.context(),
        authenticated,
        Subject::JoinedLogsFollow {
            request: &call.request.req,
            bound_lease: call.authenticated.lease.is_some(),
            served_lease: served.lease.is_some(),
        },
        |_| (),
    )
}

pub(super) async fn run(
    call: &Call<'_>,
    runtime: &impl Runtime,
    host: &impl Host,
) -> Result<ReadReply, ErrorBody> {
    // Call::run has already checked cancellation, before stream admission.
    check_joined_stream(call, &call.served, Some(call.authenticated))?;
    let admitted = admit(
        &call.served,
        call.context(),
        Some(call.authenticated),
        &call.request.req,
        |caller| runtime.follow_events(caller),
    )?;
    let stopping = async {
        match call.stopping.clone() {
            Some(mut drain) => until_set(&mut drain).await,
            None => pending().await,
        }
    };
    run_stream(
        admitted,
        |caller, work| runtime.read(caller, work),
        || {
            let live = host.log_authority(call.authenticated, &call.served);
            let served = Served {
                project: call.served.project,
                lease: live.lease.as_ref(),
                now_ms: live.now_ms,
            };
            let record = live.authenticated.then_some(call.authenticated);
            // The stream treats a failed recheck as absent authority and
            // returns its usual NotExecuted refusal.
            let record = record.filter(|_| check_joined_stream(call, &served, record).is_ok());
            (live.lease, record, live.now_ms)
        },
        stopping,
    )
    .await?;
    let body = encode(())?;
    ReadReply::new(
        OkFrame3::applied(call.request.id, body, call.boundary.current_commit_seq()),
        || call.request.req.name().to_owned(),
    )
}

#[cfg(test)]
mod tests;
