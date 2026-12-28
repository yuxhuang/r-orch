use orch_core::store::{self, Caller, Record, StoreError};

use super::super::retention::{FAILED_RETENTION_KEY, SUCCESS_RETENTION_KEY};
use super::{Fenced, SqliteStorage, Timers};
use crate::maintenance::prune::{EventPruner, Pruned, Retention};
use async_trait::async_trait;
use futures::FutureExt;
use std::sync::Arc;

impl Timers {
    pub(in crate::container::assembly) fn event_pruner(
        &self,
        storage: Arc<SqliteStorage>,
    ) -> Arc<dyn EventPruner> {
        Arc::new(Fenced::new(storage, &self.handover))
    }
}

#[async_trait]
impl EventPruner for Fenced<SqliteStorage> {
    async fn prune(&self, caller: Caller, defaults: Retention) -> store::Result<Pruned> {
        // The pass owns the per-project fence through policy selection and
        // pruning. Dropping it on Stop closes submission while SQLite retains
        // any accepted batch. Native shutdown seals and drains that same gate.
        let port = self.port.clone();
        let (pass, (success, failed)) = self
            .handover
            .admit(
                async move {
                    let pass = port.begin_event_prune(caller)?;
                    let rows = pass.retention_rows().await?;
                    Ok((pass, rows))
                }
                .boxed(),
            )
            .await?;
        let success = days(
            SUCCESS_RETENTION_KEY,
            success.as_ref(),
            defaults.success_days,
        )?;
        let failed = days(FAILED_RETENTION_KEY, failed.as_ref(), defaults.failed_days)?;
        let (runs, events, _) = pass.run(success, failed, None, false).await?;
        Ok(Pruned { runs, events })
    }
}

fn days(key: &str, row: Option<&Record>, default: Option<u32>) -> store::Result<Option<u32>> {
    Retention::decode_row(row, default).ok_or_else(|| {
        StoreError::Backend(orch_core::error::Error::other(format!(
            "the stored setting {key} is not valid"
        )))
    })
}
