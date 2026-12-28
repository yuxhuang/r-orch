//! Read-only retrieval of a stored request receipt (R139). It reads a committed
//! snapshot, which the writer's drain cutoff does not close, and writes nothing.
use super::*;
use crate::sqlite::request_keys::RequestKeys;
use orch_core::store::request_keys::{KeyCheck, RequestScope};

impl SqliteStorage {
    /// The receipt committed under `scope`, checked against `op` and
    /// `req_sha256` as the writer checks it. [`KeyCheck::New`] says only that
    /// this view holds no live receipt: it does not prove that none is being
    /// written, or that the request did not run.
    pub async fn request_receipt(
        &self,
        caller: Caller,
        scope: RequestScope,
        op: &'static str,
        req_sha256: String,
        now_ms: i64,
    ) -> store::Result<KeyCheck> {
        self.snapshot(caller)
            .await?
            .call(move |view| {
                RequestKeys::new(view.tx, view.caller).check_request_key(
                    &scope,
                    op,
                    &req_sha256,
                    now_ms,
                )
            })
            .await
    }
}
