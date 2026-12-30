use super::{ErrorBody, JoinedHost, StopOutcome};
use crate::ops::authorization::joined_controls::stop;

pub(super) async fn run(host: &JoinedHost) -> Result<StopOutcome, ErrorBody> {
    stop::answer(&*host.facts.stop).await
}

#[cfg(test)]
mod tests;
