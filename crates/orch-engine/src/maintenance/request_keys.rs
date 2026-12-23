//! One inactive request-key expiry step (R47).

use std::num::NonZeroU64;

use orch_core::store::{Caller, Lane, Result, Storage, StorageExt};

pub const PERIOD_MS: NonZeroU64 = NonZeroU64::new(5 * 60 * 1_000).expect("five minutes is nonzero");

const MAX_ROWS: usize = 1_000;

/// Delete at most one batch of keys due at `now_ms` in the caller's project.
/// Returns the committed count. The caller owns scheduling the next step.
pub async fn expire(storage: &dyn Storage, caller: Caller, now_ms: i64) -> Result<usize> {
    storage
        .transaction(caller, Lane::Maintenance, move |unit| {
            unit.delete_expired_request_keys(now_ms, MAX_ROWS)
        })
        .await
}
