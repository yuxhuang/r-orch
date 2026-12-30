use super::{
    AdmittedChange, AdmittedRead, Call, ErrorBody, Executed, Host, ReadReply, Runtime,
    joined_changes,
};

pub(super) async fn read_agent(
    read: AdmittedRead,
    runtime: &impl Runtime,
    pin: Option<super::runtime::SnapshotPin>,
) -> Result<ReadReply, ErrorBody> {
    read.run(|caller, work| runtime.read(caller, super::runtime::when_pinned(pin, work)))
        .await
}

#[expect(
    clippy::redundant_closure,
    reason = "the closure adapts the host's FnMut sampler to AsyncFnMut"
)]
pub(super) async fn create_task(
    call: &Call<'_>,
    runtime: &impl Runtime,
    host: &impl Host,
) -> Result<Option<Executed>, ErrorBody> {
    // The existing attachment preparation has precedence over the local
    // create path, including its registry observation.
    if joined_changes::attaches(&call.request.req) {
        return Box::pin(call.attach(call.context(), runtime, host)).await;
    }
    let change = AdmittedChange::admit(
        &call.served,
        call.context(),
        Some(call.authenticated),
        &call.request,
    )?;
    let ids = host.task_ids();
    let mut sample = host.disk_sampler();
    change
        .with_peer_paths(host.peer_paths())
        .run_local_task_create(
            ids,
            move |subject| sample(subject),
            |caller, work| runtime.write(caller, work),
        )
        .await
}

pub(super) async fn assign_task(
    change: AdmittedChange,
    runtime: &impl Runtime,
    host: &impl Host,
) -> Result<Option<Executed>, ErrorBody> {
    change
        .run_complete_task_assignment(&host.peer_paths(), |caller, work| {
            runtime.write(caller, work)
        })
        .await
}

pub(super) async fn send_message(
    change: AdmittedChange,
    runtime: &impl Runtime,
    host: &impl Host,
) -> Result<Option<Executed>, ErrorBody> {
    change
        .with_peer_paths(host.peer_paths())
        .run_message_change(|caller, work| runtime.write(caller, work))
        .await
}

pub(super) async fn stop_agent(
    change: AdmittedChange,
    runtime: &impl Runtime,
) -> Result<Executed, ErrorBody> {
    change
        .run_agent_stop(|caller, agent, work| runtime.stop_agent(caller, agent, work))
        .await
}

#[cfg(test)]
mod tests;
