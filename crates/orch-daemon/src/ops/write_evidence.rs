//! What one write attempt proves about its change (spec R51, "Write evidence"),
//! for the **inactive** protocol-3 executor ([`super::protocol3`]).
//!
//! `not_executed` needs proof that this attempt was refused before effects or
//! rolled back. An error category carries none, so the answer comes from the
//! SQLite adapter's receipt, or, where there is no receipt, from what became of
//! the change's callback. Anything else is `unknown`.

use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use orch_core::store::{StoreError, WriteWork};
use orch_infra::sqlite::WriteOutcome;
use orch_proto::error::Execution;

/// What a settled receipt of the current attempt says.
pub(super) fn settled(outcome: WriteOutcome) -> Execution {
    match outcome {
        WriteOutcome::NotStarted | WriteOutcome::RolledBack => Execution::NotExecuted,
        WriteOutcome::Committed => Execution::Completed,
        WriteOutcome::Unknown => Execution::Unknown,
    }
}

const ENTERED: u8 = 1;
const FAILED: u8 = 2;
const DESTROYED: u8 = 4;

/// Lives inside one attempt's callback, so that its end is seen.
struct Callback(Arc<AtomicU8>);

impl Callback {
    // A method, so that the closure takes the whole value and not its field.
    fn mark(&self, bit: u8) {
        self.0.fetch_or(bit, Ordering::SeqCst);
    }
}

impl Drop for Callback {
    fn drop(&mut self) {
        self.mark(DESTROYED);
    }
}

/// What became of one attempt's callback.
pub(super) struct Witness(Arc<AtomicU8>);

/// `work`, watched. The witness speaks for this attempt's callback only.
pub(super) fn witnessed(work: WriteWork) -> (WriteWork, Witness) {
    let state = Arc::new(AtomicU8::new(0));
    let callback = Callback(Arc::clone(&state));
    let watched: WriteWork = Box::new(move |unit| {
        callback.mark(ENTERED);
        let result = work(unit);
        if result.is_err() {
            callback.mark(FAILED);
        }
        result
    });
    (watched, Witness(state))
}

impl Witness {
    /// The callback was destroyed without being called, so it never can be. A
    /// callback that is merely not entered yet may still run.
    fn never_runs(&self) -> bool {
        self.0.load(Ordering::SeqCst) & (ENTERED | DESTROYED) == DESTROYED
    }

    /// The retained write returned no receipt. Only a callback that can never
    /// run proves a refusal. One that was entered may have committed.
    pub(super) fn without_receipt(&self) -> Execution {
        if self.never_runs() {
            Execution::NotExecuted
        } else {
            Execution::Unknown
        }
    }

    /// [`Storage::write`](orch_core::store::Storage::write) returned `error` and
    /// has no receipt. A callback that failed is rolled back with its unit of
    /// work, unless the port answers with a backend failure: that may be the
    /// rollback itself. A callback that succeeded leaves the commit unproven.
    pub(super) fn after_port_error(&self, error: &StoreError) -> Execution {
        let failed = self.0.load(Ordering::SeqCst) & FAILED != 0;
        if failed && !matches!(error, StoreError::Backend(_)) {
            Execution::NotExecuted
        } else {
            self.without_receipt()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_core::store::{Caller, Lane, Principal, Storage};
    use orch_infra::storage::v2::FileStorage;

    /// A typed port error, and a backend failure that carries only a category.
    fn typed() -> StoreError {
        StoreError::CounterExhausted
    }
    fn backend() -> StoreError {
        StoreError::Backend(orch_core::Error::other("storage_unavailable"))
    }

    fn succeeding() -> WriteWork {
        Box::new(|_| Ok(()))
    }

    /// Run a watched callback in a unit of work of the reference storage.
    async fn run(work: WriteWork) -> orch_core::store::Result<()> {
        let root = tempfile::tempdir().unwrap();
        let caller = Caller {
            project: "synthetic".into(),
            principal: Principal::Owner {
                identity: "test".into(),
            },
        };
        FileStorage::new(root.path())
            .write(caller, Lane::Entities, work)
            .await
    }

    #[test]
    fn write_evidence_each_receipt_outcome_has_one_disposition() {
        assert_eq!(
            [
                WriteOutcome::NotStarted,
                WriteOutcome::RolledBack,
                WriteOutcome::Committed,
                WriteOutcome::Unknown,
            ]
            .map(settled),
            [
                Execution::NotExecuted,
                Execution::NotExecuted,
                Execution::Completed,
                Execution::Unknown,
            ]
        );
    }

    #[test]
    fn write_evidence_a_callback_destroyed_unentered_proves_refusal() {
        let (work, witness) = witnessed(succeeding());
        drop(work);
        assert_eq!(witness.without_receipt(), Execution::NotExecuted);
        assert_eq!(witness.after_port_error(&backend()), Execution::NotExecuted);
    }

    #[test]
    fn write_evidence_a_callback_still_held_is_unknown() {
        let (work, witness) = witnessed(succeeding());
        assert_eq!(witness.without_receipt(), Execution::Unknown);
        assert_eq!(witness.after_port_error(&backend()), Execution::Unknown);
        drop(work);
    }

    #[tokio::test]
    async fn write_evidence_an_entered_callback_that_succeeded_is_unknown() {
        let (work, witness) = witnessed(succeeding());
        run(work).await.unwrap();
        assert_eq!(witness.without_receipt(), Execution::Unknown);
        assert_eq!(witness.after_port_error(&backend()), Execution::Unknown);
    }

    #[tokio::test]
    async fn write_evidence_a_failed_callback_is_rolled_back_only_by_the_port_contract() {
        let (work, witness) = witnessed(Box::new(|_| Err(typed())));
        run(work).await.unwrap_err();
        // A retained write reports a rollback in its receipt, not through this.
        assert_eq!(witness.without_receipt(), Execution::Unknown);
        assert_eq!(witness.after_port_error(&typed()), Execution::NotExecuted);
        assert_eq!(witness.after_port_error(&backend()), Execution::Unknown);
    }
}
