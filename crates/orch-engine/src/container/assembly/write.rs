//! Custody of a joined interactive write until its SQLite receipt settles.

use std::time::{Duration, Instant};

use orch_core::store::Lane;
use tokio::sync::{Mutex, oneshot};
use tokio::task::JoinSet;

use super::{Caller, Error, Inactive, NativeReadError, StoreError, WriteAttempt, WriteWork};

#[derive(Default)]
pub(super) struct Writes(Mutex<JoinSet<()>>);

impl Writes {
    pub(super) async fn drain(&self) {
        // Leave the set in the owner if the shutdown waiter goes away.
        let mut jobs = self.0.lock().await;
        while jobs.join_next().await.is_some() {}
    }
}

impl Inactive {
    pub(super) async fn write(
        &self,
        caller: Caller,
        work: WriteWork,
    ) -> Result<WriteAttempt, NativeReadError> {
        if caller.project != self.caller.project {
            return Err(NativeReadError::NotPermitted);
        }
        // Refuse without waiting for a drain already holding the job set.
        if self.work.is_sealed() {
            return Err(NativeReadError::Stopping);
        }
        let (reply, receipt) = oneshot::channel();
        {
            let mut jobs = self.writes.0.lock().await;
            // Stop seals before taking this lock. If admission wins the seal
            // check, the drain cannot take the set until the job is registered.
            if self.work.is_sealed() {
                return Err(NativeReadError::Stopping);
            }
            while jobs.try_join_next().is_some() {}
            let storage = self.storage.clone();
            let deadline = Instant::now() + Duration::from_millis(200);
            jobs.spawn(async move {
                let mut write = storage.retained_write(caller, Lane::Entities, Some(deadline));
                let result = write.attempt(work).await;
                let _ = reply.send(result);
            });
        }
        Ok(receipt
            .await
            .map_err(|_| StoreError::Backend(Error::other("native write receipt lost")))??)
    }
}
