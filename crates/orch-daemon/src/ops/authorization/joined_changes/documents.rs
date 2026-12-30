//! The document of a change whose effect is a file, and how sure a reply is
//! about that effect. No unit of work witnesses a file write.

use std::sync::atomic::{AtomicBool, Ordering};

use orch_domain::DomainError;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::args::DocumentInput;
use serde_json::Value;

use super::staging::StagingChanges;
use crate::ops::authored::parse_document;
use crate::ops::protocol3::refuse;
use crate::ops::service_error;

#[cfg(test)]
mod tests;

/// The inline document, or the one this session uploaded, which is taken once
/// and only while its request is live. Every failure ran nothing.
pub(super) async fn read(
    staging: &StagingChanges,
    session: u64,
    cancelled: &AtomicBool,
    input: &DocumentInput,
) -> Result<Value, ErrorBody> {
    let bytes = match (&input.document, &input.input_transfer) {
        (Some(text), None) => text.as_str().as_bytes().to_vec(),
        (None, Some(token)) => staging.take_live_document(session, token, cancelled)?,
        _ => return Err(refuse("supply exactly one document or input_transfer")),
    };
    parse_document(input.format, &bytes)
        .await
        .map_err(not_executed)
}

/// The last look before a file write. One that has started is not called off.
pub(in crate::ops::authorization) fn check_live(cancelled: &AtomicBool) -> Result<(), ErrorBody> {
    if cancelled.load(Ordering::SeqCst) {
        return Err(ErrorBody::new(
            ErrorCode::Conflict,
            "request cancelled before execution",
            Execution::NotExecuted,
        ));
    }
    Ok(())
}

/// A failure of the preparation, before anything could be written.
pub(in crate::ops::authorization) fn not_executed(mut error: ErrorBody) -> ErrorBody {
    error.execution = Execution::NotExecuted;
    error
}

/// A failure of the publication itself. Only a refused argument and a document
/// that does not parse are sure to precede the write. An I/O failure can follow
/// the rename, and a lost publication task says nothing, so both stay unknown.
pub(in crate::ops::authorization) fn publication_error(error: orch_core::Error) -> ErrorBody {
    let unwritten = matches!(
        error,
        orch_core::Error::Domain(DomainError::InvalidArguments(_)) | orch_core::Error::Serde { .. }
    );
    let error = service_error(error);
    if unwritten {
        not_executed(error)
    } else {
        error
    }
}
