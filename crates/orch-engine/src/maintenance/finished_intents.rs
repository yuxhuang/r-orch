//! The retention step of `intents.perform`: finished intents are deleted after
//! seven days. It reads, performs and completes nothing, so pending replay
//! neither delays it nor is delayed by it beyond its one write.

use orch_core::store::intents::MAX_ROWS;
use orch_core::store::{Caller, Lane, Result, Storage, StorageExt};

/// Deletes intents of the caller's project that finished seven days or more
/// before `now_ms`, in one write on the maintenance lane, and returns how many.
///
/// A pass takes at most [`MAX_ROWS`] (R27), lowest id first; a longer backlog
/// leaves over later passes, and a return of `MAX_ROWS` says more may be due.
/// The seven days run from completion on the wall clock: `now_ms` must come
/// from the clock that stamped it, and a step of that clock moves the cutoff.
/// Pending intents are kept however old they are. After an error the pass may
/// simply be run again: it only ever takes what is still old enough.
pub async fn delete(storage: &dyn Storage, caller: Caller, now_ms: i64) -> Result<usize> {
    storage
        .transaction(caller, Lane::Maintenance, move |unit| {
            unit.delete_finished_intents(now_ms, MAX_ROWS)
        })
        .await
}
