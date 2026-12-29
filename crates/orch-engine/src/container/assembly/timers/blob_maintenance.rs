//! Storage submissions for the timer's sweep.

use async_trait::async_trait;
use futures::FutureExt;
use orch_core::store::{self, Caller};

use super::{super::sweep::SqliteBlobSweeper, Fenced};
use crate::maintenance::handlers::{BlobSweeper, Retirement, Temporaries};

#[async_trait]
impl BlobSweeper for Fenced<SqliteBlobSweeper> {
    async fn retire_page(
        &self,
        caller: Caller,
        after: Option<String>,
        now_ms: i64,
    ) -> store::Result<Retirement> {
        let port = self.port.clone();
        self.handover
            .admit(async move { port.retire_page(caller, after, now_ms).await }.boxed())
            .await
    }

    async fn clear_temporaries(&self, now_ms: i64) -> store::Result<Temporaries> {
        let port = self.port.clone();
        self.handover
            .admit(async move { port.clear_temporaries(now_ms).await }.boxed())
            .await
    }
}
