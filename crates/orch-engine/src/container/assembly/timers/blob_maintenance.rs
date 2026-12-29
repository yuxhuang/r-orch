//! Storage submissions for the timer's sweep and deletion walks.

use async_trait::async_trait;
use futures::FutureExt;
use orch_core::store::{self, Caller};
use orch_infra::sqlite::SqliteStorage;

use super::{super::sweep::SqliteBlobSweeper, Fenced};
use crate::maintenance::{
    handlers::{BlobSweeper, Retirement, Temporaries},
    pending_blobs::{PendingBlobPages, PendingPage},
};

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

#[async_trait]
impl PendingBlobPages for Fenced<SqliteStorage> {
    async fn highest_pending(&self, caller: Caller) -> store::Result<Option<u64>> {
        let port = self.port.clone();
        self.handover
            .admit(async move { port.highest_pending_intent(caller).await }.boxed())
            .await
    }

    async fn replay_page(
        &self,
        caller: Caller,
        after: u64,
        through: u64,
        now_ms: i64,
    ) -> store::Result<PendingPage> {
        let port = self.port.clone();
        // Once handed over, a page settles before storage closes. Every next
        // page (including a re-check of this cursor) crosses this fence again.
        let page = self
            .handover
            .admit(
                async move {
                    port.replay_pending_blob_page(caller, after, through, now_ms)
                        .await
                }
                .boxed(),
            )
            .await?;
        Ok(PendingPage {
            checking: page.checking,
            incomplete: page.incomplete,
            scanned: page.scanned,
            settled: page.settled,
            deferred: page.deferred,
            refused: page.refused,
            unconfirmed: page.unconfirmed,
            next: page.next,
        })
    }
}
