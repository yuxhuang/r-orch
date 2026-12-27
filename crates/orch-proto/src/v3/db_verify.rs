//! Inactive R73 verification messages (plan T22).
//! The caller owns authorization, the pinned snapshot and every check. Only
//! [`DbVerifyFrame::decode`] reads this request. Replies use [`super::response`].

use super::{decode_standalone, deserialize_object, request::RequestError};
use crate::bounded::BoundedVec;
use crate::frame::RequestId;
use serde::de::{self, Deserializer};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::ops::ControlFlow;

pub const OP: &str = "db.verify";
pub const MAX_FINDINGS: usize = 100;
/// E559: encoded JSON bytes, including the array brackets and commas.
pub const MAX_FINDING_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DbVerifyArgs {
    /// Selects quick_check in place of integrity_check. Other checks still apply.
    pub quick: bool,
    /// Also check each registered blob's physical size and hash.
    pub blobs: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "op", content = "args")]
pub enum DbVerifyRequest {
    #[serde(rename = "db.verify")]
    Verify(DbVerifyArgs),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct DbVerifyFrame {
    pub id: RequestId,
    pub req: DbVerifyRequest,
}

impl DbVerifyFrame {
    /// Decode one line without its LF. Errors describe the rule, not the input.
    pub fn decode(line: &[u8]) -> Result<Self, RequestError> {
        let (id, args) = decode_standalone(line, OP)?;
        Ok(Self {
            id,
            req: DbVerifyRequest::Verify(args),
        })
    }
}

/// The same diagnostic-ID alphabet and length as the T22 storage walks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct DiagnosticId(String);

impl TryFrom<String> for DiagnosticId {
    type Error = &'static str;

    fn try_from(id: String) -> Result<Self, Self::Error> {
        if !id.is_empty()
            && id.len() <= 128
            && id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        {
            Ok(Self(id))
        } else {
            Err("invalid diagnostic identifier")
        }
    }
}

/// Database keys enter the reply only as admitted identifiers or SHA-256
/// digests. A name can be unavailable when its stored representation is broken.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Name {
    Id(DiagnosticId),
    Sha256(super::db_export::Sha256Hex),
    Unavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EpochSource {
    Lease,
    Run,
    Counter,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PositionTable {
    Agents,
    ContextEntries,
    Goals,
    Messages,
    ProjectConfig,
    Runs,
    Tasks,
    Teams,
    Templates,
}

/// The retry invariant that failed. Native diagnostics are never serialized.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetryCheck {
    ColumnValue,
    TaskKeySize,
    TaskId,
    Attempt,
    Deadline,
    DocumentSize,
    MissingDiagnostic,
    FormatVersion,
    InlineSize,
    DocumentMembers,
    DocumentSyntax,
    WholeHashSyntax,
    IndirectSize,
    ChunkCount,
    ChunkOrder,
    ChunkSize,
    ChunkHashSyntax,
    BlobRegistration,
    Other,
}

/// R73 faults retain their check and a safe locator where one is available.
/// No member carries native SQLite text, a path or stored diagnostic prose.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Finding {
    IntegrityDamage {},
    ForeignKey {
        table: Name,
        row: Name,
        constraint: u32,
    },
    NoMatchingRun {
        lease: Name,
    },
    FinishedRun {
        lease: Name,
    },
    UnreadableRunStatus {
        lease: Name,
    },
    CounterBelowOne {
        task: Name,
        next_epoch: i64,
    },
    EpochBelowMinimum {
        source: EpochSource,
        row: Name,
        epoch: i64,
    },
    EpochAtOrAboveNext {
        source: EpochSource,
        row: Name,
        epoch: i64,
        next_epoch: i64,
    },
    UnreadableIdentity {
        source: EpochSource,
        row: Name,
    },
    UnreadableEpoch {
        source: EpochSource,
        row: Name,
    },
    DuplicatePosition {
        table: PositionTable,
        position: i64,
    },
    NonpositivePosition {
        table: PositionTable,
        row: Name,
        position: i64,
    },
    MissingPositionCounter {
        table: PositionTable,
    },
    NegativePositionCounter {
        table: PositionTable,
        counter: i64,
    },
    PositionBeyondCounter {
        table: PositionTable,
        row: Name,
        position: i64,
        counter: i64,
    },
    DoneWithoutLandingState {
        task: Name,
    },
    MissingBlobRegistration {
        blob: Name,
    },
    DuplicateTaskFoldKey {
        task: Name,
    },
    MissingTaskFoldIndex {},
    InvalidTaskRecord {
        task: Name,
    },
    OrphanTaskDetail {
        task: Name,
    },
    OrphanTaskBlobRef {
        task: Name,
    },
    InvalidEntityRecord {
        row: Name,
    },
    OrphanEntityDetail {
        row: Name,
    },
    OrphanEntityBlobRef {
        row: Name,
    },
    OrphanMember {
        row: Name,
    },
    InvalidRetryRow {
        task: Name,
        check: RetryCheck,
        key_bytes: Option<u64>,
    },
    HeaderlessRetryChunk {
        task: Name,
        ordinal: i64,
    },
    OrphanRetryChunk {
        task: Name,
        ordinal: i64,
    },
    OversizedRetryChunkKey {
        bytes: u64,
        ordinal: i64,
    },
    MissingBlob {
        hash: super::db_export::Sha256Hex,
    },
    UnreadableBlob {
        hash: super::db_export::Sha256Hex,
    },
    BlobSizeMismatch {
        hash: super::db_export::Sha256Hex,
    },
    BlobHashMismatch {
        hash: super::db_export::Sha256Hex,
    },
    StrayBlobName {},
}

impl Finding {
    fn requires_blobs(&self) -> bool {
        matches!(
            self,
            Self::MissingBlob { .. }
                | Self::UnreadableBlob { .. }
                | Self::BlobSizeMismatch { .. }
                | Self::BlobHashMismatch { .. }
                | Self::StrayBlobName {}
        )
    }
}

/// Coverage of checks on the requested snapshot. A check can finish and find
/// faults. A false value means the check did not finish, or was not requested.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Checks {
    pub integrity: bool,
    pub foreign_keys: bool,
    pub invariants: bool,
    pub blobs: bool,
}

impl Checks {
    fn complete(self, args: DbVerifyArgs) -> bool {
        self.integrity && self.foreign_keys && self.invariants && self.blobs == args.blobs
    }
}

/// A check or the report stopped early. Storage makes its decision about
/// native result codes before mapping them to these reasons.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stop {
    SnapshotUnavailable,
    SnapshotExpired,
    Cancelled,
    IntegrityDamage,
    ReadFailed,
    RowLimit,
    IndirectCounterLimit,
    RetryKeyLimit,
    FindingLimit,
}

/// Collect findings in scan order. A break tells the producer to stop its
/// walk. The sink retains the prefix and keeps rejecting further findings.
pub struct Findings {
    items: Vec<Finding>,
    bytes: usize,
    overflow: bool,
}

impl Default for Findings {
    fn default() -> Self {
        Self {
            items: Vec::new(),
            bytes: 2,
            overflow: false,
        }
    }
}

fn within_byte_limit(bytes: usize) -> bool {
    bytes <= MAX_FINDING_BYTES
}

impl Findings {
    pub fn push(&mut self, finding: Finding) -> ControlFlow<()> {
        if !self.overflow && self.items.len() < MAX_FINDINGS {
            // A single finding has a closed shape and bounded string fields.
            let bytes = serde_json::to_vec(&finding).expect("finding is JSON").len();
            let total = self.bytes + usize::from(!self.items.is_empty()) + bytes;
            if within_byte_limit(total) {
                self.bytes = total;
                self.items.push(finding);
                return ControlFlow::Continue(());
            }
        }
        self.overflow = true;
        ControlFlow::Break(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DbVerifyResult {
    requested: DbVerifyArgs,
    checks: Checks,
    findings: Vec<Finding>,
    stop: Option<Stop>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("verification reported unrequested blob checks")]
pub struct UnrequestedBlobChecks;

impl DbVerifyResult {
    /// Settle a report with the coverage the verifier actually attained.
    /// An omitted stop reason on incomplete coverage becomes a read failure.
    pub fn finish(
        args: DbVerifyArgs,
        checks: Checks,
        findings: Findings,
        stop: Option<Stop>,
    ) -> Result<Self, UnrequestedBlobChecks> {
        if unexpected_blob_checks(args, checks, &findings.items) {
            return Err(UnrequestedBlobChecks);
        }
        let stop = if findings.overflow {
            Some(Stop::FindingLimit)
        } else if findings.items.contains(&Finding::IntegrityDamage {}) {
            Some(Stop::IntegrityDamage)
        } else if !checks.complete(args) {
            Some(stop.unwrap_or(Stop::ReadFailed))
        } else {
            stop
        };
        Ok(Self {
            requested: args,
            checks,
            findings: findings.items,
            stop,
        })
    }

    /// The options echoed by the verifier for the report's request.
    pub fn requested(&self) -> DbVerifyArgs {
        self.requested
    }

    pub fn checks(&self) -> Checks {
        self.checks
    }

    pub fn findings(&self) -> &[Finding] {
        &self.findings
    }

    pub fn stop(&self) -> Option<Stop> {
        self.stop
    }

    /// Verify that the evidence covers exactly the request being answered.
    pub fn is_clean_for(&self, args: DbVerifyArgs) -> bool {
        self.requested == args
            && self.checks.complete(args)
            && self.stop.is_none()
            && self.findings.is_empty()
    }
}

fn unexpected_blob_checks(args: DbVerifyArgs, checks: Checks, findings: &[Finding]) -> bool {
    !args.blobs && (checks.blobs || findings.iter().any(Finding::requires_blobs))
}

impl<'de> Deserialize<'de> for DbVerifyResult {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire<'a> {
            #[serde(deserialize_with = "deserialize_object")]
            requested: DbVerifyArgs,
            #[serde(deserialize_with = "deserialize_object")]
            checks: Checks,
            #[serde(borrow)]
            findings: &'a RawValue,
            #[serde(deserialize_with = "Option::deserialize")]
            stop: Option<Stop>,
        }
        #[derive(Deserialize)]
        struct FindingObject(#[serde(deserialize_with = "deserialize_object")] Finding);

        let Wire {
            requested,
            checks,
            findings,
            stop,
        } = deserialize_object(deserializer)
            .map_err(|_| de::Error::custom("invalid verification report"))?;
        // Charge the actual wire spelling (escapes and whitespace included)
        // before materializing any finding. BoundedVec stops on item 101.
        if !within_byte_limit(findings.get().len()) {
            return Err(de::Error::custom(
                "verification findings exceed the byte limit",
            ));
        }
        let findings: BoundedVec<FindingObject, MAX_FINDINGS> =
            serde_json::from_str(findings.get())
                .map_err(|_| de::Error::custom("invalid verification findings"))?;
        let mut bounded = Findings::default();
        for FindingObject(item) in findings.into_inner() {
            // The compact output must fit too, even for alternate input spellings.
            if bounded.push(item).is_break() {
                return Err(de::Error::custom(
                    "encoded verification findings exceed the limit",
                ));
            }
        }
        if unexpected_blob_checks(requested, checks, &bounded.items)
            || (stop.is_none()
                && (!checks.complete(requested)
                    || bounded.items.contains(&Finding::IntegrityDamage {})))
        {
            return Err(de::Error::custom(
                "verification evidence and stop state disagree",
            ));
        }
        Ok(Self {
            requested,
            checks,
            findings: bounded.items,
            stop,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn output_byte_limit_charges_the_next_finding_and_comma() {
        let finding = Finding::MissingTaskFoldIndex {};
        let next_bytes = 1 + serde_json::to_vec(&finding).unwrap().len();
        // Model an already charged prefix near the byte limit. The current
        // compact finding types reach the item limit first.
        let mut exact = Findings {
            items: vec![Finding::IntegrityDamage {}],
            bytes: MAX_FINDING_BYTES - next_bytes,
            overflow: false,
        };
        let mut over = Findings {
            items: exact.items.clone(),
            bytes: exact.bytes + 1,
            overflow: false,
        };
        assert!(exact.push(finding.clone()).is_continue());
        assert_eq!(exact.bytes, MAX_FINDING_BYTES);
        assert!(over.push(finding).is_break());
        assert!(over.overflow);
        assert_eq!(over.items, [Finding::IntegrityDamage {}]);
    }
}
