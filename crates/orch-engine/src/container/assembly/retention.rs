//! SQLite binding for the inactive daily event prune handler.

use std::sync::Arc;

use orch_core::{clock::Clock, store::Caller};
use orch_infra::sqlite::SqliteStorage;
pub(super) use orch_infra::sqlite::{FAILED_RETENTION_KEY, SUCCESS_RETENTION_KEY};

use crate::maintenance::{
    handlers::{DueTimes, Handlers, LeaseExpiry},
    jobs::wal::WalCheckpoint,
    prune::{EventPruner, Retention},
};

/// The timer supplies the served project owner. The pruner reads that
/// project's retention at each pass, using these defaults for absent rows.
pub(super) fn handlers(
    storage: Arc<SqliteStorage>,
    owner: Caller,
    clock: Arc<dyn Clock>,
    pruner: Arc<dyn EventPruner>,
    expiry: Arc<dyn LeaseExpiry>,
    wal: WalCheckpoint,
    due: Arc<dyn DueTimes>,
) -> Handlers {
    Handlers {
        pruner,
        storage,
        caller: owner,
        clock,
        retention: Retention::default(),
        expiry,
        wal,
        due,
    }
}

#[cfg(test)]
#[path = "retention_tests.rs"]
mod tests;
