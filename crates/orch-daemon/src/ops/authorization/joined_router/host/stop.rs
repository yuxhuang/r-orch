use super::{ErrorBody, JoinedHost, StopOutcome, unavailable};

pub(super) async fn run(_host: &JoinedHost) -> Result<StopOutcome, ErrorBody> {
    Err(unavailable(
        "daemon.stop",
        "a session cannot stop this daemon; use `orch daemon stop`",
    ))
}

#[cfg(test)]
mod tests;
