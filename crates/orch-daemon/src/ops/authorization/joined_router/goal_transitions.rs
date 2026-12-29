use super::{AdmittedChange, ErrorBody, Executed, Host, Runtime};

#[expect(
    clippy::redundant_closure,
    reason = "the closure adapts the host's FnMut sampler to AsyncFnMut"
)]
pub(super) async fn run(
    change: AdmittedChange,
    runtime: &impl Runtime,
    host: &impl Host,
) -> Result<Option<Executed>, ErrorBody> {
    let mut sample = host.disk_sampler();
    change
        .run_goal_change(
            move |subject| sample(subject),
            |caller, work| runtime.write(caller, work),
        )
        .await
}

#[cfg(test)]
mod tests;
