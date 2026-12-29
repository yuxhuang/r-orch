use super::{DispatchSetArgs, DispatchState, ErrorBody, JoinedHost, unavailable};

pub(super) async fn run(
    _host: &JoinedHost,
    _setting: &DispatchSetArgs,
) -> Result<DispatchState, ErrorBody> {
    Err(unavailable(
        "dispatch.set",
        "this daemon cannot switch dispatch",
    ))
}

#[cfg(test)]
mod tests;
