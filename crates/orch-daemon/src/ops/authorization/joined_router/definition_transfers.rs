use super::{AdmittedChange, Call, ErrorBody, Executed, Host, Runtime, agent_changes};

pub(super) async fn apply_task(
    change: AdmittedChange,
    runtime: &impl Runtime,
    host: &impl Host,
) -> Result<Option<Executed>, ErrorBody> {
    change
        .run_task_definition_transfer(&host.staging(), |caller, work| runtime.write(caller, work))
        .await
}

pub(super) async fn apply_agent(
    call: &Call<'_>,
    runtime: &impl Runtime,
    host: &impl Host,
) -> Result<Executed, ErrorBody> {
    agent_changes::run_with_staging(
        &call.served,
        call.context(),
        Some(call.authenticated),
        &call.request,
        Some(&host.staging()),
        |caller, work| runtime.write(caller, work),
    )
    .await
}

#[cfg(test)]
mod tests;
