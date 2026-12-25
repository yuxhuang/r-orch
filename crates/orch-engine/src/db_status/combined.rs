//! Inactive composition of the owner's status with the outcome of one database
//! verification (R72, R73). Nothing calls it.
//!
//! No port reports a verification: SQLite's walk is private to its module and
//! covers the retry rows alone. The caller therefore supplies the outcome, and
//! only tests do so, with synthetic values.

use std::future::Future;

use orch_core::store::wal::WalStore;
use orch_core::store::{self, Caller, StoreError};

use super::{DatabaseFacts, DbStatus, DbStatusError, Origin, execute, permit};

/// A check of R73 that a walk which reached its end did not make.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unchecked {
    /// The read checks of every entity but the retry rows.
    OtherRows,
    ForeignKeys,
    /// The invariants listed under "`orch db` commands" in the spec.
    Invariants,
    /// The size and hash of every blob (`--blobs`).
    Blobs,
}

/// What one verification established. Counts only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verification {
    /// No verification ran.
    NotRun,
    /// SQLite's own damage check failed, and nothing else was checked.
    Damaged,
    /// The walk stopped at its limit: there is one more fault than it counted.
    FindingLimit { findings: u64 },
    /// Keys too long to read were passed over, so what they name is unknown.
    KeyLimit { findings: u64 },
    /// An error or an interruption ended the walk.
    Unfinished { findings: u64 },
    /// The walk reached its end. `unchecked` names the checks it did not make.
    Finished {
        findings: u64,
        unchecked: &'static [Unchecked],
    },
}

/// The status part of a report.
#[derive(Debug)]
pub enum Facts {
    /// The verification found damage, so the status was not read.
    NotRead,
    Read(DbStatus),
    Failed(StoreError),
}

/// The summary of a report. Only [`Outcome::Clean`] is success.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Damaged,
    /// At least one fault was found, whether or not the walk ended.
    Faulty,
    /// No fault was found, but something was not established.
    Incomplete,
    Clean,
}

/// A verification and the status read after it. They are separate reads: nothing
/// here shows that they saw one state of the database. A change or a new failure
/// can land between them, so no outcome says that the database is healthy now.
#[derive(Debug)]
pub struct Report {
    pub verification: Verification,
    pub status: Facts,
}

impl Report {
    pub fn outcome(&self) -> Outcome {
        match self.verification {
            Verification::Damaged => Outcome::Damaged,
            // Reaching the limit proves a fault, even with a limit of zero.
            Verification::FindingLimit { .. } => Outcome::Faulty,
            Verification::KeyLimit { findings }
            | Verification::Unfinished { findings }
            | Verification::Finished { findings, .. }
                if findings > 0 =>
            {
                Outcome::Faulty
            }
            Verification::Finished { unchecked: [], .. }
                if matches!(&self.status, Facts::Read(status)
                    if status.missing.is_empty() && status.wal_backlog_bytes.is_some()) =>
            {
                Outcome::Clean
            }
            _ => Outcome::Incomplete,
        }
    }
}

/// Runs `verify` and then reads the status, for the local owner alone: anyone
/// else is refused before `verify` is called. Damage ends the report before the
/// log is sampled and before `read` is called. A status read that fails is kept
/// in the report, so that it does not discard what the verification found.
pub async fn execute_verified<V, F>(
    wal: &dyn WalStore,
    caller: Caller,
    origin: Origin,
    verify: impl FnOnce() -> V,
    read: impl FnOnce(Caller) -> F,
) -> Result<Report, DbStatusError>
where
    V: Future<Output = Verification>,
    F: Future<Output = store::Result<DatabaseFacts>>,
{
    permit(&caller, origin)?;
    let verification = verify().await;
    let status = if verification == Verification::Damaged {
        Facts::NotRead
    } else {
        match execute(wal, caller, origin, read).await {
            Ok(status) => Facts::Read(status),
            Err(DbStatusError::Store(error)) => Facts::Failed(error),
            Err(refusal @ DbStatusError::NotPermitted) => return Err(refusal),
        }
    };
    Ok(Report {
        verification,
        status,
    })
}
