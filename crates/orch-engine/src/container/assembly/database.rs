//! Database inspection by the inactive owner.

use std::time::Instant;

use super::{
    DatabaseOwner, DatabaseRecords, NativeReadError, QueryError, QuerySink, SpawnWork,
    VerifiedStatus, VerifyOptions, WalFigures,
};
use orch_core::store::{
    Caller, StoreError,
    wal::{WalBacklog, WalStore},
};

/// A read that holds no permit: not begun once Stop has sealed the owner, and
/// its answer, value or error, is dropped if Stop sealed it during the read.
fn while_unsealed<T>(
    work: &SpawnWork,
    read: impl FnOnce() -> Result<T, StoreError>,
) -> Result<T, NativeReadError> {
    if work.is_sealed() {
        return Err(NativeReadError::Stopping);
    }
    let answer = read();
    if work.is_sealed() {
        return Err(NativeReadError::Stopping);
    }
    answer.map_err(Into::into)
}

impl DatabaseOwner {
    /// Use the same single walk slot as verification. The read ledger owns the
    /// blocking query through settlement even if the session drops its answer.
    pub(super) fn query_database<S: QuerySink>(
        &self,
        caller: Caller,
        statement: String,
        limit: Option<u32>,
        deadline: Instant,
        sink: S,
    ) -> impl Future<Output = Result<Result<S, QueryError<S::Error>>, NativeReadError>> + Send + use<S>
    {
        let slot = self.inner.database_walk.clone();
        let work = self.inner.work.clone();
        let read = self.admit_read(caller, move |storage, caller| async move {
            let _slot = slot
                .try_acquire_owned()
                .map_err(|_| StoreError::Backend(orch_core::Error::other("overloaded")))?;
            let project = caller.project.clone();
            let result = storage
                .query(caller, &project, statement, limit, deadline, sink)
                .await;
            // Wait for the worker before recording Stop and releasing its slot.
            let result = if work.is_sealed() {
                Err(NativeReadError::Stopping)
            } else {
                Ok(result)
            };
            Ok(result)
        });
        async move { read.await? }
    }

    /// The writer's and its log's figures for `metrics.get` (R126). Read from
    /// memory and the log file's metadata: no snapshot is opened. The caller is
    /// already authorized; as for `last_tick`, this checks its project and that
    /// the runtime is not sealed.
    pub fn wal_figures(&self, caller: &Caller) -> Result<WalFigures, NativeReadError> {
        if caller.project != self.inner.caller.project {
            return Err(NativeReadError::NotPermitted);
        }
        while_unsealed(&self.inner.work, || {
            self.inner.storage.wal_figures(caller.clone())
        })
    }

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

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    fn refusal() -> StoreError {
        StoreError::Backend(orch_core::Error::other("synthetic storage refusal"))
    }

    #[test]
    fn a_sealed_owner_never_reaches_storage() {
        let work = SpawnWork::default();
        work.seal();
        let reads = Cell::new(0);
        let answer = while_unsealed(&work, || {
            reads.set(reads.get() + 1);
            Ok(())
        });
        assert!(matches!(answer, Err(NativeReadError::Stopping)));
        assert_eq!(reads.get(), 0);
    }

    #[test]
    fn a_seal_during_the_read_drops_its_value_and_its_error() {
        for read in [Ok(()), Err(refusal())] {
            let work = SpawnWork::default();
            let answer = while_unsealed(&work, || {
                work.seal();
                read
            });
            assert!(matches!(answer, Err(NativeReadError::Stopping)));
        }
    }

    #[test]
    fn an_unsealed_owner_keeps_what_storage_answered() {
        let work = SpawnWork::default();
        assert!(matches!(while_unsealed(&work, || Ok(7)), Ok(7)));
        let answer = while_unsealed(&work, || Err::<(), _>(refusal()));
        let Err(NativeReadError::Store(StoreError::Backend(error))) = answer else {
            panic!("a storage refusal must stay a backend error");
        };
        assert_eq!(error.to_string(), "synthetic storage refusal");
    }
}
