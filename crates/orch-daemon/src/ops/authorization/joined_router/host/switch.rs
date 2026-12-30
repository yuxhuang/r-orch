use super::{Caller, DispatchSetArgs, DispatchState, ErrorBody, JoinedHost, NativeReadError};
use crate::ops::authorization::{joined_controls::switch, joined_reads::native_error};

pub(super) async fn run(
    host: &JoinedHost,
    caller: &Caller,
    setting: &DispatchSetArgs,
) -> Result<DispatchState, ErrorBody> {
    let handle = host
        .facts
        .requests
        .as_deref()
        .ok_or_else(|| native_error(NativeReadError::NotPermitted))?;
    let end = handle
        .set_dispatch(caller, switch::setting(setting))
        .await
        .map_err(native_error)?;
    switch::settled(end)
}

#[cfg(test)]
mod tests;
