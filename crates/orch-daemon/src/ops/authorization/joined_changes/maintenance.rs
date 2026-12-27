//! Inactive context expiry. Each admitted sweep owns a series of writes.

use std::future::Future;

use orch_core::clock::iso_from_epoch_ms;
use orch_core::store::Caller;
use orch_engine::NativeReadError;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::{Request, results::ExpiryReport};
use orch_proto::v3::request::RequestFrame3;

use super::{AdmittedChange, Authenticated, OpContext, Served, controls, refusal};
use crate::ops::protocol3::{Executed, refuse, store_error_with_execution};

pub(in crate::ops::authorization) async fn expire_context<F>(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    request: &RequestFrame3,
    sweep: impl FnOnce(Caller, String) -> F,
) -> Result<Executed, ErrorBody>
where
    F: Future<Output = Result<(usize, Option<NativeReadError>), NativeReadError>>,
{
    if !matches!(request.req, Request::MaintenanceExpireContext(_)) {
        return Err(refuse("this operation does not expire context"));
    }
    let admitted = AdmittedChange::admit(served, connection, authenticated, request)?;
    let write = async {
        // A series has no request-key lookup or receipt to replay.
        let (removed, interruption) = sweep(admitted.caller, iso_from_epoch_ms(admitted.now_ms))
            .await
            .map_err(|error| expiry_error(error, Execution::NotExecuted))?;
        if let Some(error) = interruption {
            return Err(expiry_error(error, Execution::Unknown));
        }
        serde_json::to_string(&ExpiryReport {
            removed: removed as u64,
        })
        .map(Executed::Applied)
        .map_err(|_| {
            ErrorBody::new(
                ErrorCode::General,
                "could not encode context expiry reply",
                Execution::Unknown,
            )
        })
    };
    controls::settle_with_hint("maintenance.expire_context", &admitted.cancelled, write).await
}

fn expiry_error(error: NativeReadError, execution: Execution) -> ErrorBody {
    match error {
        NativeReadError::NotPermitted => ErrorBody {
            execution,
            ..refusal()
        },
        NativeReadError::Stopping => {
            ErrorBody::new(ErrorCode::ShuttingDown, "daemon is stopping", execution)
        }
        // The caller knows whether a write was submitted, which the error does
        // not: the code and sanitized text are the same either way.
        NativeReadError::Store(error) => store_error_with_execution(&error, execution),
    }
}
