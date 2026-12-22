//! Durable step evidence and due time for the project-scoped lease expiry job.

use async_trait::async_trait;

use super::{Result, StoreError};

/// The effect committed with the evidence for one roster member.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpiryEffect {
    ReleaseTerminal,
    CancelOwned,
    CancelUnowned,
}

/// A committed roster member or the separate completion of its pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExpiryStepKind {
    Row {
        task: String,
        run: String,
        agent: String,
        epoch: u64,
        effect: ExpiryEffect,
        /// Attention finding committed in this same unit, if any.
        finding: Option<u64>,
    },
    Complete,
}

/// The latest expiry step in the caller's project.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpiryJob {
    /// Foreign-lineage evidence is history and carries no current due time.
    pub lineage: String,
    /// Absent until a pass completes in this lineage. Row steps preserve it.
    pub due_at: Option<i64>,
    /// The step's positive sequence number within this project and lineage.
    pub submission: u64,
    /// The due time at the beginning of this pass, absent for a first pass.
    pub pass_due: Option<i64>,
    pub step: ExpiryStepKind,
    /// UTC milliseconds sampled inside the serialized writer.
    pub at: i64,
}

#[async_trait]
pub trait ExpiryRead: Send + Sync {
    /// Read the job within this committed snapshot. Only a supported backend
    /// may report that the row is absent.
    async fn read_expiry_job(&self) -> Result<Option<ExpiryJob>> {
        Err(StoreError::Unrepresentable)
    }
}

pub trait ExpiryWrite {
    /// Read the job in this write unit's project, including staged changes.
    fn get_expiry_job(&self) -> Result<Option<ExpiryJob>> {
        Err(StoreError::Unrepresentable)
    }

    /// Stage evidence atomically with any roster member effects.
    ///
    /// An absent or foreign-lineage row admits submission 1 with no usable
    /// due time. A current-lineage row requires the next submission number.
    /// Both row and completion steps compare the stored due to the original
    /// pass due, including absence.
    /// Row steps supply no next due and preserve the current lineage's due.
    /// Completion records the supplied next due with the completion evidence.
    /// Its due is checked `max(D, at) + 10_000` or checked `at + 10_000` for a
    /// first pass. A failed comparison is a typed noncommit.
    fn record_expiry_step(
        &mut self,
        _submission: u64,
        _pass_due: Option<i64>,
        _step: &ExpiryStepKind,
        _next_due: Option<i64>,
        _at: i64,
    ) -> Result<()> {
        Err(StoreError::Unrepresentable)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Unsupported;

    impl ExpiryRead for Unsupported {}
    impl ExpiryWrite for Unsupported {}

    #[tokio::test]
    async fn unsupported_snapshot_cannot_report_an_absent_job() {
        let snapshot: &dyn ExpiryRead = &Unsupported;

        assert!(matches!(
            snapshot.read_expiry_job().await,
            Err(StoreError::Unrepresentable)
        ));
    }

    #[test]
    fn unsupported_unit_refuses_reads_row_evidence_and_completion() {
        let unit: &mut dyn ExpiryWrite = &mut Unsupported;
        let row = ExpiryStepKind::Row {
            task: "task".into(),
            run: "run".into(),
            agent: "agent".into(),
            epoch: 1,
            effect: ExpiryEffect::ReleaseTerminal,
            finding: Some(1),
        };

        assert!(matches!(
            unit.get_expiry_job(),
            Err(StoreError::Unrepresentable)
        ));
        assert!(matches!(
            unit.record_expiry_step(1, None, &row, None, 100),
            Err(StoreError::Unrepresentable)
        ));
        assert!(matches!(
            unit.record_expiry_step(1, None, &ExpiryStepKind::Complete, Some(10_100), 100),
            Err(StoreError::Unrepresentable)
        ));
    }
}
