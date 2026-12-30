use super::runtime::{SnapshotPin, when_pinned};
use super::{AdmittedRead, ErrorBody, Host, ReadReply, Runtime};

pub(super) async fn run(
    admitted: AdmittedRead,
    runtime: &impl Runtime,
    host: &impl Host,
    pin: Option<SnapshotPin>,
) -> Result<ReadReply, ErrorBody> {
    admitted
        .run_remote_status_with(
            |caller, work| runtime.read(caller, when_pinned(pin, work)),
            || host.remote_status_files(),
            // The inactive front owns no peer transport or live links.
            |_| false,
        )
        .await
}

#[cfg(test)]
mod tests;
