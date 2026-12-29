use super::{AdmittedRead, ErrorBody, Host, ReadReply, Runtime};

pub(super) async fn run(
    admitted: AdmittedRead,
    runtime: &impl Runtime,
    host: &impl Host,
) -> Result<ReadReply, ErrorBody> {
    admitted
        .run_remote_status(
            |caller, work| runtime.read(caller, work),
            || host.remote_files(),
            // The inactive front owns no peer transport or live links.
            |_| false,
        )
        .await
}

#[cfg(test)]
mod tests;
