use super::{Call, ErrorBody, Host, ReadReply, Reply, Runtime, unavailable};

pub(super) async fn read(
    call: &Call<'_>,
    _runtime: &impl Runtime,
    _host: &impl Host,
) -> Result<ReadReply, ErrorBody> {
    Err(unavailable(
        call.request.req.name(),
        "joined peer transport is not composed",
    ))
}

pub(super) async fn write(
    call: &Call<'_>,
    _runtime: &impl Runtime,
    _host: &impl Host,
) -> Result<Reply, ErrorBody> {
    Err(unavailable(
        call.request.req.name(),
        "joined peer transport is not composed",
    ))
}

#[cfg(test)]
mod tests;
