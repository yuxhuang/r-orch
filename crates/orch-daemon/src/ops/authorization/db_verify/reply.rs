//! The **inactive** reply of `db.verify` behind [`DbVerifyBinding`] (T22, R73):
//! nothing registers the operation and no connection reaches this.
//!
//! The daemon sets the bounds. The closed wire result says what the walk
//! established. A record that could not be read leaves its check unfinished.
//! The wire has no reason of its own for that, and the result gives
//! `read_failed`, as it does for any incomplete coverage without a reason. That
//! wording is due before first use.

use std::time::{Duration, Instant};

use orch_core::store::Caller;

use serde::{Deserialize, de::value::StrDeserializer};

use orch_infra::sqlite::{
    EpochSource as StoredSource, FindingName, RetryCheck as StoredRetryCheck, VerifiedStatus,
    VerifyCheck, VerifyFinding, VerifyOptions, VerifyReport, VerifyStop,
};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::RequestId;
use orch_proto::v3::db_export::Sha256Hex;
use orch_proto::v3::db_verify::{
    Checks, DbVerifyArgs, DbVerifyFrame, DbVerifyRequest, DbVerifyResult, DiagnosticId,
    EpochSource, Finding, Findings, Name, PositionTable, RetryCheck, Stop,
};
use orch_proto::v3::response::OkFrame3;

use super::super::refusal;
use super::DbVerifyBinding;
use crate::ops::OpContext;

#[cfg(all(test, target_os = "linux"))]
pub(crate) mod tests;

const MAX_VERIFY_TIME: Duration = Duration::from_secs(60);
const ROWS_PER_WALK: u64 = 1_000_000;

/// The daemon's own bounds on one verification. The request names neither.
#[derive(Debug, Clone, Copy)]
pub(crate) struct VerifyLimits {
    pub(crate) deadline: Instant,
    pub(crate) rows_per_walk: u64,
}

impl DbVerifyBinding {
    /// The supplier verifies as the admitted owner. A bounded walk that ended
    /// with a report keeps its findings and its unchecked groups.
    pub(crate) async fn reply<F>(
        &self,
        project: &str,
        connection: &OpContext,
        request: DbVerifyFrame,
        verify: impl FnOnce(Caller, VerifyOptions) -> F,
        commit_seq: impl FnOnce() -> u64,
    ) -> Result<OkFrame3, ErrorBody>
    where
        F: Future<Output = Result<VerifiedStatus, ErrorBody>>,
    {
        self.reply_with_limits(
            project,
            connection,
            request,
            verify,
            || VerifyLimits {
                deadline: Instant::now() + MAX_VERIFY_TIME,
                rows_per_walk: ROWS_PER_WALK,
            },
            commit_seq,
        )
        .await
    }

    async fn reply_with_limits<F>(
        &self,
        project: &str,
        connection: &OpContext,
        request: DbVerifyFrame,
        verify: impl FnOnce(Caller, VerifyOptions) -> F,
        limits: impl FnOnce() -> VerifyLimits,
        commit_seq: impl FnOnce() -> u64,
    ) -> Result<OkFrame3, ErrorBody>
    where
        F: Future<Output = Result<VerifiedStatus, ErrorBody>>,
    {
        let DbVerifyRequest::Verify(args) = request.req;
        let (ordinal, read) = self.admit(project, connection, |authority| {
            // Take the ordinal before the supplier can pin its transaction.
            let ordinal = commit_seq();
            let limits = limits();
            let options = VerifyOptions {
                quick: args.quick,
                blobs: args.blobs,
                deadline: limits.deadline,
                rows_per_walk: limits.rows_per_walk,
            };
            (ordinal, verify(authority.caller.clone(), options))
        })?;
        let read = read.await?;
        frame(request.id, ordinal, &result(args, &read.verification)?)
    }
}

fn frame(id: RequestId, commit_seq: u64, result: &DbVerifyResult) -> Result<OkFrame3, ErrorBody> {
    let body = serde_json::value::to_raw_value(result).map_err(|_| unreportable())?;
    Ok(OkFrame3::applied(id, body, commit_seq))
}

fn result(args: DbVerifyArgs, report: &VerifyReport) -> Result<DbVerifyResult, ErrorBody> {
    let mut findings = Findings::default();
    for finding in report.findings() {
        // The sink keeps the overflow and settles the report as incomplete.
        if findings.push(wire_finding(finding)?).is_break() {
            break;
        }
    }
    DbVerifyResult::finish(
        args,
        checks(args, report.pending()),
        findings,
        wire_stop(report.stop())?,
    )
    .map_err(|_| unreportable())
}

/// The groups of the wire in which every check of the walk finished.
fn checks(args: DbVerifyArgs, pending: &[VerifyCheck]) -> Checks {
    let mut checks = Checks {
        integrity: true,
        foreign_keys: true,
        invariants: true,
        blobs: args.blobs,
    };
    for check in pending {
        match check {
            VerifyCheck::Integrity => checks.integrity = false,
            VerifyCheck::ForeignKeys => checks.foreign_keys = false,
            VerifyCheck::Leases
            | VerifyCheck::LandingState
            | VerifyCheck::Retries
            | VerifyCheck::Positions
            | VerifyCheck::BlobRegistrations
            | VerifyCheck::TaskFoldIndexAndKeys
            | VerifyCheck::TaskRecordsAndOrphans
            | VerifyCheck::EntityRecordsAndOrphans => checks.invariants = false,
            VerifyCheck::BlobNames | VerifyCheck::BlobBytes => checks.blobs = false,
        }
    }
    checks
}

/// `None` leaves the result to say why its coverage is incomplete.
fn wire_stop(stop: Option<VerifyStop>) -> Result<Option<Stop>, ErrorBody> {
    Ok(match stop {
        None | Some(VerifyStop::ChecksMissing) => None,
        // Admission comes first, so a walk that refused its caller is no report.
        Some(VerifyStop::Refused) => return Err(refusal()),
        Some(VerifyStop::SnapshotUnavailable) => Some(Stop::SnapshotUnavailable),
        Some(VerifyStop::SnapshotExpired) => Some(Stop::SnapshotExpired),
        Some(VerifyStop::Cancelled) => Some(Stop::Cancelled),
        Some(VerifyStop::IntegrityDamage) => Some(Stop::IntegrityDamage),
        Some(VerifyStop::ReadFailed) => Some(Stop::ReadFailed),
        Some(VerifyStop::RowLimit) => Some(Stop::RowLimit),
        Some(VerifyStop::IndirectCounterLimit) => Some(Stop::IndirectCounterLimit),
        Some(VerifyStop::RetryKeyLimit) => Some(Stop::RetryKeyLimit),
        Some(VerifyStop::FindingLimit) => Some(Stop::FindingLimit),
    })
}

/// A key that the wire cannot carry is unavailable and never echoed.
fn wire_name(name: &FindingName) -> Name {
    match name {
        FindingName::Id(id) => {
            DiagnosticId::try_from(id.clone()).map_or(Name::Unavailable, Name::Id)
        }
        FindingName::Sha256(hash) => {
            Sha256Hex::try_from(hash.clone()).map_or(Name::Unavailable, Name::Sha256)
        }
        FindingName::Unavailable => Name::Unavailable,
    }
}

fn wire_source(source: &StoredSource) -> EpochSource {
    match source {
        StoredSource::Lease => EpochSource::Lease,
        StoredSource::Run => EpochSource::Run,
        StoredSource::Counter => EpochSource::Counter,
    }
}

fn wire_retry_check(check: &StoredRetryCheck) -> RetryCheck {
    use StoredRetryCheck as Stored;
    match check {
        Stored::ColumnValue => RetryCheck::ColumnValue,
        Stored::TaskKeySize => RetryCheck::TaskKeySize,
        Stored::TaskId => RetryCheck::TaskId,
        Stored::Attempt => RetryCheck::Attempt,
        Stored::Deadline => RetryCheck::Deadline,
        Stored::DocumentSize => RetryCheck::DocumentSize,
        Stored::MissingDiagnostic => RetryCheck::MissingDiagnostic,
        Stored::FormatVersion => RetryCheck::FormatVersion,
        Stored::InlineSize => RetryCheck::InlineSize,
        Stored::DocumentMembers => RetryCheck::DocumentMembers,
        Stored::DocumentSyntax => RetryCheck::DocumentSyntax,
        Stored::WholeHashSyntax => RetryCheck::WholeHashSyntax,
        Stored::IndirectSize => RetryCheck::IndirectSize,
        Stored::ChunkCount => RetryCheck::ChunkCount,
        Stored::ChunkOrder => RetryCheck::ChunkOrder,
        Stored::ChunkSize => RetryCheck::ChunkSize,
        Stored::ChunkHashSyntax => RetryCheck::ChunkHashSyntax,
        Stored::BlobRegistration => RetryCheck::BlobRegistration,
        Stored::Other => RetryCheck::Other,
    }
}

fn wire_position_table(name: &str) -> Result<PositionTable, ErrorBody> {
    PositionTable::deserialize(StrDeserializer::<serde::de::value::Error>::new(name))
        .map_err(|_| unreportable())
}

fn wire_finding(finding: &VerifyFinding) -> Result<Finding, ErrorBody> {
    use VerifyFinding as Stored;
    Ok(match finding {
        Stored::IntegrityDamage {} => Finding::IntegrityDamage {},
        Stored::ForeignKey {
            table,
            row,
            constraint,
        } => Finding::ForeignKey {
            table: wire_name(table),
            row: wire_name(row),
            constraint: *constraint,
        },
        Stored::NoMatchingRun { lease } => Finding::NoMatchingRun {
            lease: wire_name(lease),
        },
        Stored::FinishedRun { lease } => Finding::FinishedRun {
            lease: wire_name(lease),
        },
        Stored::UnreadableRunStatus { lease } => Finding::UnreadableRunStatus {
            lease: wire_name(lease),
        },
        Stored::CounterBelowOne { task, next_epoch } => Finding::CounterBelowOne {
            task: wire_name(task),
            next_epoch: *next_epoch,
        },
        Stored::EpochBelowMinimum { source, row, epoch } => Finding::EpochBelowMinimum {
            source: wire_source(source),
            row: wire_name(row),
            epoch: *epoch,
        },
        Stored::EpochAtOrAboveNext {
            source,
            row,
            epoch,
            next_epoch,
        } => Finding::EpochAtOrAboveNext {
            source: wire_source(source),
            row: wire_name(row),
            epoch: *epoch,
            next_epoch: *next_epoch,
        },
        Stored::UnreadableIdentity { source, row } => Finding::UnreadableIdentity {
            source: wire_source(source),
            row: wire_name(row),
        },
        Stored::UnreadableEpoch { source, row } => Finding::UnreadableEpoch {
            source: wire_source(source),
            row: wire_name(row),
        },
        Stored::DuplicatePosition { table, position } => Finding::DuplicatePosition {
            table: wire_position_table(table.as_str())?,
            position: *position,
        },
        Stored::NonpositivePosition {
            table,
            row,
            position,
        } => Finding::NonpositivePosition {
            table: wire_position_table(table.as_str())?,
            row: wire_name(row),
            position: *position,
        },
        Stored::MissingPositionCounter { table } => Finding::MissingPositionCounter {
            table: wire_position_table(table.as_str())?,
        },
        Stored::NegativePositionCounter { table, counter } => Finding::NegativePositionCounter {
            table: wire_position_table(table.as_str())?,
            counter: *counter,
        },
        Stored::PositionBeyondCounter {
            table,
            row,
            position,
            counter,
        } => Finding::PositionBeyondCounter {
            table: wire_position_table(table.as_str())?,
            row: wire_name(row),
            position: *position,
            counter: *counter,
        },
        Stored::DoneWithoutLandingState { task } => Finding::DoneWithoutLandingState {
            task: wire_name(task),
        },
        Stored::InvalidRetryRow {
            task,
            check,
            key_bytes,
        } => Finding::InvalidRetryRow {
            task: wire_name(task),
            check: wire_retry_check(check),
            key_bytes: *key_bytes,
        },
        Stored::HeaderlessRetryChunk { task, ordinal } => Finding::HeaderlessRetryChunk {
            task: wire_name(task),
            ordinal: *ordinal,
        },
        Stored::OrphanRetryChunk { task, ordinal } => Finding::OrphanRetryChunk {
            task: wire_name(task),
            ordinal: *ordinal,
        },
        Stored::OversizedRetryChunkKey { bytes, ordinal } => Finding::OversizedRetryChunkKey {
            // A stored length, so never negative.
            bytes: bytes.unsigned_abs(),
            ordinal: *ordinal,
        },
        Stored::StrayBlobName {} => Finding::StrayBlobName {},
        Stored::MissingBlobRegistration { blob } => Finding::MissingBlobRegistration {
            blob: wire_name(blob),
        },
        Stored::DuplicateTaskFoldKey { task } => Finding::DuplicateTaskFoldKey {
            task: wire_name(task),
        },
        Stored::MissingTaskFoldIndex {} => Finding::MissingTaskFoldIndex {},
        Stored::InvalidTaskRecord { task } => Finding::InvalidTaskRecord {
            task: wire_name(task),
        },
        Stored::OrphanTaskDetail { task } => Finding::OrphanTaskDetail {
            task: wire_name(task),
        },
        Stored::OrphanTaskBlobRef { task } => Finding::OrphanTaskBlobRef {
            task: wire_name(task),
        },
        Stored::InvalidEntityRecord { row } => Finding::InvalidEntityRecord {
            row: wire_name(row),
        },
        Stored::OrphanEntityDetail { row } => Finding::OrphanEntityDetail {
            row: wire_name(row),
        },
        Stored::OrphanEntityBlobRef { row } => Finding::OrphanEntityBlobRef {
            row: wire_name(row),
        },
        Stored::OrphanMember { row } => Finding::OrphanMember {
            row: wire_name(row),
        },
        Stored::MissingBlob { hash } => Finding::MissingBlob {
            hash: wire_digest(hash)?,
        },
        Stored::UnreadableBlob { hash } => Finding::UnreadableBlob {
            hash: wire_digest(hash)?,
        },
        Stored::BlobSizeMismatch { hash } => Finding::BlobSizeMismatch {
            hash: wire_digest(hash)?,
        },
        Stored::BlobHashMismatch { hash } => Finding::BlobHashMismatch {
            hash: wire_digest(hash)?,
        },
    })
}

/// The walk names an object only by a digest that it has parsed.
fn wire_digest(hash: &str) -> Result<Sha256Hex, ErrorBody> {
    Sha256Hex::try_from(hash.to_owned()).map_err(|_| unreportable())
}

/// A report that the closed result cannot carry.
fn unreportable() -> ErrorBody {
    ErrorBody::new(
        ErrorCode::General,
        "database verification cannot be reported",
        Execution::NotExecuted,
    )
}
