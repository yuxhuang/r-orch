//! Database inspection by the inactive owner.

use super::{DatabaseOwner, DatabaseRecords, NativeReadError, VerifiedStatus, VerifyOptions};
use orch_core::store::{
    Caller, StoreError,
    wal::{WalBacklog, WalStore},
};

impl DatabaseOwner {
    /// Read the WAL facts before pinning the served project's records. This
    /// does not open a CHECK-capable connection or run any verification.
    pub fn database_records(
        &self,
        caller: Caller,
    ) -> impl Future<Output = Result<(WalBacklog, DatabaseRecords), NativeReadError>> + Send + use<>
    {
        self.admit_read(caller, |storage, caller| async move {
            let wal = storage.wal_backlog(caller.clone())?;
            let records = storage.database_records(caller).await?;
            Ok((wal, records))
        })
    }

    /// Verify on a connection owned by this read. Stop signals cancellation at
    /// the seal, and the job holds the verify/query slot through worker exit.
    pub fn verify_database(
        &self,
        caller: Caller,
        options: VerifyOptions,
    ) -> impl Future<Output = Result<VerifiedStatus, NativeReadError>> + Send + use<> {
        let slot = self.inner.database_walk.clone();
        let work = self.inner.work.clone();
        self.admit_read(caller, move |storage, caller| async move {
            let _slot = slot
                .try_acquire_owned()
                .map_err(|_| StoreError::Backend(orch_core::Error::other("overloaded")))?;
            let project = caller.project.clone();
            storage
                .verified_status_cancellable(caller, &project, options, work.cancelled())
                .await
        })
    }
}
