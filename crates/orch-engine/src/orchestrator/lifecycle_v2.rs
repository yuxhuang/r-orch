//! Inactive SQLite lifecycle consumer. No file-daemon dispatch calls this module.

#[cfg(target_os = "linux")]
#[allow(dead_code, reason = "inactive T12 assembly awaits full acceptance")]
pub(crate) mod assembly;
#[cfg(target_os = "linux")]
#[allow(
    dead_code,
    reason = "inactive R37 entry awaits native cancellation admission"
)]
pub(crate) mod cancel;
#[cfg(target_os = "linux")]
mod completion;
#[cfg(target_os = "linux")]
mod coordinator;
#[cfg(target_os = "linux")]
mod criteria;
#[cfg(test)]
mod exhaustion_tests;
mod finish;
pub(crate) use finish::evaluate as evaluate_finish;
#[cfg(target_os = "linux")]
#[allow(
    dead_code,
    reason = "inactive T12 outbound entry awaits full acceptance"
)]
pub(crate) mod outbound;
#[cfg(target_os = "linux")]
#[allow(
    dead_code,
    reason = "inactive R38 entry awaits wire and first-use admission"
)]
pub(crate) mod pause;
mod permanent_failure;
#[cfg(target_os = "linux")]
#[allow(
    dead_code,
    reason = "inactive R28 replay awaits restart ownership acceptance"
)]
pub(crate) mod process_stop;
#[cfg(target_os = "linux")]
pub(crate) mod read_open;
mod session;
#[allow(
    dead_code,
    reason = "inactive start transactions await first-use acceptance"
)]
mod start;

use std::{io::Read, sync::Arc};

use orch_core::store::retries::stream::{Result, RetryStreamError, RetryTextRead};
use tokio_util::sync::CancellationToken;

use crate::container::RetryDiagnosticScratch;
use session::DiagnosticSession;

/// The lifecycle owns output until its synchronous consumer returns and the
/// blocking job drops the file. Only then may the next page await admission.
/// The consumer borrows a reader and cannot keep the charged file owner.
/// It must read to EOF; leaving bytes unread is a Corrupt contract violation.
#[allow(dead_code, reason = "inactive lifecycle awaits first-use acceptance")]
async fn consume_retry_diagnostics<F>(
    scratch: Arc<RetryDiagnosticScratch>,
    snapshot: &dyn RetryTextRead,
    limit: usize,
    cancellation: CancellationToken,
    mut consume: F,
) -> Result<()>
where
    F: FnMut(&mut dyn Read) -> Result<()> + Send + 'static,
{
    let mut session = DiagnosticSession::new(scratch, snapshot, limit)?;
    while let Some(page) = session.next(cancellation.clone()).await? {
        let token = cancellation.clone();
        consume = tokio::task::spawn_blocking(move || {
            let mut output = page.output;
            orch_core::store::retries::stream::check_cancel(&token)?;
            consume(&mut output)?;
            let mut trailing = [0];
            if output.read(&mut trailing).map_err(|error| {
                RetryStreamError::Store(orch_core::store::StoreError::Backend(
                    orch_core::Error::other(error.to_string()),
                ))
            })? != 0
            {
                return Err(RetryStreamError::Corrupt);
            }
            drop(output);
            Ok::<_, RetryStreamError>(consume)
        })
        .await
        .map_err(|error| {
            RetryStreamError::Store(orch_core::store::StoreError::Backend(
                orch_core::Error::other(format!("retry diagnostic consumer: {error}")),
            ))
        })??;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
