use super::{Call, ErrorBody, Host, Reply, Runtime, unavailable};

pub(super) async fn run(
    call: &Call<'_>,
    _runtime: &impl Runtime,
    _host: &impl Host,
) -> Result<Reply, ErrorBody> {
    Err(unavailable(
        call.request.req.name(),
        "joined catalogue and host operations are not composed",
    ))
}

#[cfg(test)]
mod tests;
