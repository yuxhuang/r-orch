use std::future::pending;

use orch_core::store::Principal;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::handshake::CallerKind;
use orch_proto::v3::response::OkFrame3;

use super::super::joined_reads::logs::{admit, run_stream};
use super::super::session::{Authenticated, Served};
use super::{Call, Host, OpContext, ReadReply, Runtime};
use crate::ops::encode;
use crate::session::until_set;

/// Fixed refusal for non-local-owner callers on the dormant P5 `logs.follow`
/// route while live task lease and session authority remain held for P6.
pub(super) const OWNER_ONLY_REFUSAL: &str =
    "logs.follow is restricted to the local owner session until live authority is wired";

fn is_local_owner_session(
    authenticated: &Authenticated,
    served: &Served<'_>,
    connection: &OpContext,
) -> bool {
    matches!(authenticated.caller.principal, Principal::Owner { .. })
        && authenticated.lease.is_none()
        && served.lease.is_none()
        && connection.session.caller.kind == CallerKind::Cli
}

pub(super) async fn run(
    call: &Call<'_>,
    runtime: &impl Runtime,
    host: &impl Host,
) -> Result<ReadReply, ErrorBody> {
    if !is_local_owner_session(call.authenticated, &call.served, call.context()) {
        return Err(ErrorBody::new(
            ErrorCode::NotPermitted,
            OWNER_ONLY_REFUSAL,
            Execution::NotExecuted,
        ));
    }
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
            let local_owner = live.authenticated
                && live.lease.is_none()
                && is_local_owner_session(call.authenticated, &call.served, call.context());
            (None, local_owner.then_some(call.authenticated), live.now_ms)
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
