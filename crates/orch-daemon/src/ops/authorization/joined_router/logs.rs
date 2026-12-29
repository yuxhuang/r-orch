use super::{Call, ErrorBody, Host, ReadReply, Runtime, unavailable};

pub(super) async fn run(
    call: &Call<'_>,
    _runtime: &impl Runtime,
    _host: &impl Host,
) -> Result<ReadReply, ErrorBody> {
    Err(unavailable(
        call.request.req.name(),
        "joined log observation and disconnect are not composed",
    ))
}

#[cfg(test)]
mod tests;
