//! The peer registry routes, over the served project's own files and its
//! stored listen preference. No link is opened, no listener is
//! bound and no peer is asked.

use orch_proto::ops::Request;

use super::{
    AdmittedChange, AdmittedRead, Call, ErrorBody, Executed, Host, ReadReply, Reply, Runtime,
    change_reply, controls,
};

pub(super) async fn read(
    call: &Call<'_>,
    _runtime: &impl Runtime,
    host: &impl Host,
) -> Result<ReadReply, ErrorBody> {
    AdmittedRead::admit(
        &call.served,
        call.context(),
        Some(call.authenticated),
        &call.request,
        call.boundary.current_commit_seq(),
    )?
    .run_remote_list(|| host.remote_registry())
    .await
}

pub(super) async fn write(
    call: &Call<'_>,
    runtime: &impl Runtime,
    host: &impl Host,
) -> Result<Reply, ErrorBody> {
    let settled =
        controls::with_write_hints(call.boundary, Box::pin(change(call, runtime, host))).await;
    Ok(Reply::Change(change_reply(
        &call.request,
        settled.value,
        settled.commit_seq,
    )))
}

async fn change(
    call: &Call<'_>,
    runtime: &impl Runtime,
    host: &impl Host,
) -> Result<Executed, ErrorBody> {
    let admitted = AdmittedChange::admit(
        &call.served,
        call.context(),
        Some(call.authenticated),
        &call.request,
    )?;
    match &call.request.req {
        Request::RemoteListen(_) => {
            admitted
                .run_remote_listen(|caller, work| runtime.write(caller, work))
                .await
        }
        Request::RemoteAdd(_) => admitted.run_remote_add(|| host.remote_registry()).await,
        Request::RemoteRemove(_) => {
            // The association is read before the registry lock is taken, so
            // the two are not one step. No joined route makes an association;
            // whatever does must order itself against this removal.
            admitted
                .run_remote_remove(
                    |caller, alias| host.peer_alias_in_use(caller, alias),
                    || host.remote_registry(),
                )
                .await
        }
        _ => unreachable!("only the three registry writes select this route"),
    }
}

#[cfg(test)]
mod tests;
