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
            |alias| runtime.peer_online(alias),
            |alias| runtime.peer_link_fault(alias),
            || runtime.peer_listener(),
        )
        .await
}

#[cfg(test)]
mod tests;
