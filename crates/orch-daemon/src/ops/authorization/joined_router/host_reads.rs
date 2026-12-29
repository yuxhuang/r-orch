use super::{Call, ErrorBody, Host, ReadReply, Runtime, unavailable};

pub(super) async fn global(
    call: &Call<'_>,
    _runtime: &impl Runtime,
    _host: &impl Host,
) -> Result<ReadReply, ErrorBody> {
    Err(unavailable(
        call.request.req.name(),
        "joined host settings are not composed",
    ))
}

pub(super) async fn catalogue(
    call: &Call<'_>,
    _runtime: &impl Runtime,
    _host: &impl Host,
) -> Result<ReadReply, ErrorBody> {
    Err(unavailable(
        call.request.req.name(),
        "joined catalogue and host operations are not composed",
    ))
}

#[cfg(test)]
mod tests;
