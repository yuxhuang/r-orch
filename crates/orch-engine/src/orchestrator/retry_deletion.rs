//! Deleting a retry row whose diagnostic was not proved readable leaves one
//! `retry_diagnostic_deleted` attention fact in the same unit (#876). Claims,
//! exhaustion and finish closure delete through here. Cancel, pause and restore
//! remove rows on the owner's order and report nothing.
//!
//! Both calls belong to the caller's unit: any error from either must abort it,
//! so that no row goes without its fact and no fact stands without its delete.

use orch_core::store::attention::{
    AttentionFacts, DeadlineGate, DiagnosticClass, RetryDeletionRoute, RetryOperation, check_id,
};
use orch_core::store::{Result, StoreError, UnitOfWork};
use sha2::{Digest, Sha256};

/// What one deletion lost, still to be recorded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Lost {
    pub(crate) due_at: i64,
    class: DiagnosticClass,
}

/// Delete `task`'s retry row. `Some` when a row went and its diagnostic was not
/// proved readable: the caller then records it in this unit.
pub(crate) fn delete_retry(unit: &mut dyn UnitOfWork, task: &str) -> Result<Option<Lost>> {
    // Read here, directly before the delete, so no write can fall between them.
    let point = unit.retry_point(task)?;
    if unit.delete_retry(task)? != point.is_some() {
        return Err(StoreError::InvalidRetry(
            "the retry row changed while it was deleted".into(),
        ));
    }
    Ok(point.and_then(|(due_at, unproved)| unproved.map(|class| Lost { due_at, class })))
}

/// How a fact names a task or a run: a checked id of at most 64 bytes as it is,
/// otherwise its digest. The store refuses any other form.
fn reference(id: &str) -> String {
    if id.len() <= 64 && check_id(id).is_ok() {
        id.into()
    } else {
        format!("sha256:{:x}", Sha256::digest(id.as_bytes()))
    }
}

/// Record one lost diagnostic at `at`, UTC milliseconds. `task` and the ids in
/// `operation` are the stored ids; the fact holds their references.
pub(crate) fn record(
    unit: &mut dyn UnitOfWork,
    task: &str,
    lost: Lost,
    route: RetryDeletionRoute,
    gate: DeadlineGate,
    mut operation: RetryOperation,
    at: i64,
) -> Result<()> {
    match &mut operation {
        RetryOperation::Claim { run: id, .. }
        | RetryOperation::Finish { run: id, .. }
        | RetryOperation::Exhaustion { root: id, .. } => *id = reference(id),
    }
    let facts = AttentionFacts::RetryDiagnosticDeleted {
        task: reference(task),
        route,
        due_at: lost.due_at,
        gate,
        class: lost.class,
        operation,
    };
    unit.open_attention(&facts, at)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::reference;

    #[test]
    fn a_reference_is_a_short_checked_id_or_its_digest() {
        for id in ["tsk_1".to_owned(), "t".repeat(64)] {
            assert_eq!(reference(&id), id);
        }
        // SHA-256 of the empty string.
        assert_eq!(
            reference(""),
            "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        for id in ["t".repeat(65), "../tsk".into(), "a\nb".into()] {
            let digest = reference(&id);
            assert_eq!(digest.len(), 71, "{id:?}");
            assert!(digest.starts_with("sha256:"), "{id:?}");
        }
    }
}
