//! SQLite binding for the inactive daily event prune handler.

use std::sync::Arc;

use async_trait::async_trait;
use orch_core::{
    clock::Clock,
    store::{self, Caller},
};
use orch_infra::sqlite::SqliteStorage;

use crate::maintenance::{
    handlers::{DueTimes, Handlers, LeaseExpiry},
    jobs::wal::WalCheckpoint,
    prune::{EventPruner, Pruned, Retention},
};

struct SqliteEventPruner(Arc<SqliteStorage>);

#[async_trait]
impl EventPruner for SqliteEventPruner {
    async fn prune(&self, caller: Caller, retention: Retention) -> store::Result<Pruned> {
        let (runs, events) = self
            .0
            .prune_retained_run_events(caller, retention.success_days, retention.failed_days)
            .await?;
        Ok(Pruned { runs, events })
    }
}

/// Build the handlers using the served project's trusted owner and configured
/// retention. A daily pass takes neither value from a request.
pub(super) fn handlers(
    storage: Arc<SqliteStorage>,
    owner: Caller,
    clock: Arc<dyn Clock>,
    configured: Retention,
    expiry: Arc<dyn LeaseExpiry>,
    wal: WalCheckpoint,
    due: Arc<dyn DueTimes>,
) -> Handlers {
    Handlers {
        pruner: Arc::new(SqliteEventPruner(storage.clone())),
        storage,
        caller: owner,
        clock,
        retention: configured,
        expiry,
        wal,
        due,
    }
}

#[cfg(test)]
#[path = "retention_tests.rs"]
mod tests;
