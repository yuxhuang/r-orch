use std::{ffi::OsStr, ops::ControlFlow, os::unix::ffi::OsStrExt};

use orch_core::store::attention::check_id;
use rusqlite::types::ValueRef;
use serde::Serialize;

use super::{Bounds, RetryFinding, Stop, TaskName, leases, positions::PositionTable, tasks};
use crate::{
    blob::BlobHash,
    data_dir::{DataDir, confined::ConfinedDir},
};

const MAX_FINDINGS: usize = 100;
const MAX_BYTES: usize = 64 * 1024;

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Name {
    Id(String),
    Sha256(String),
    Unavailable,
}

impl Name {
    fn digest(hash: BlobHash) -> Self {
        Self::Sha256(hash.to_string())
    }

    pub(super) fn from_value(value: ValueRef<'_>) -> Self {
        let ValueRef::Text(bytes) = value else {
            return Self::Unavailable;
        };
        match std::str::from_utf8(bytes) {
            Ok(id) if check_id(id).is_ok() => Self::Id(id.into()),
            _ => Self::digest(BlobHash::of(bytes)),
        }
    }
}

impl From<TaskName> for Name {
    fn from(name: TaskName) -> Self {
        match name {
            TaskName::Id(id) => Self::Id(id),
            TaskName::Sha256(hash) => Self::digest(hash),
            TaskName::Oversized(_) => Self::Unavailable,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    Lease,
    Run,
    Counter,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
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

impl From<&'static str> for RetryCheck {
    fn from(label: &'static str) -> Self {
        match label {
            "column value" => Self::ColumnValue,
            "task key size" => Self::TaskKeySize,
            "task id" => Self::TaskId,
            "attempt" => Self::Attempt,
            "deadline" => Self::Deadline,
            "document size" => Self::DocumentSize,
            "missing diagnostic" => Self::MissingDiagnostic,
            "format version" => Self::FormatVersion,
            "inline size" => Self::InlineSize,
            "document members" => Self::DocumentMembers,
            "document syntax" => Self::DocumentSyntax,
            "whole hash syntax" => Self::WholeHashSyntax,
            "indirect size" => Self::IndirectSize,
            "chunk count" => Self::ChunkCount,
            "chunk order" => Self::ChunkOrder,
            "chunk size" => Self::ChunkSize,
            "chunk hash syntax" => Self::ChunkHashSyntax,
            "blob registration" => Self::BlobRegistration,
            _ => Self::Other,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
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
        source: Source,
        row: Name,
        epoch: i64,
    },
    EpochAtOrAboveNext {
        source: Source,
        row: Name,
        epoch: i64,
        next_epoch: i64,
    },
    UnreadableIdentity {
        source: Source,
        row: Name,
    },
    UnreadableEpoch {
        source: Source,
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
        bytes: i64,
        ordinal: i64,
    },
    StrayBlobName {},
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
    MissingBlob {
        hash: String,
    },
    UnreadableBlob {
        hash: String,
    },
    BlobSizeMismatch {
        hash: String,
    },
    BlobHashMismatch {
        hash: String,
    },
}

impl From<leases::Finding> for Finding {
    fn from(finding: leases::Finding) -> Self {
        use leases::Problem;
        let row = match finding.name {
            Some(leases::Name::Id(id)) => Name::Id(id),
            Some(leases::Name::Digest(hash)) => Name::digest(hash),
            None => Name::Unavailable,
        };
        let source = match finding.source {
            leases::Source::Lease => Source::Lease,
            leases::Source::Run => Source::Run,
            leases::Source::Counter => Source::Counter,
        };
        match finding.problem {
            Problem::NoMatchingRun => Self::NoMatchingRun { lease: row },
            Problem::FinishedRun => Self::FinishedRun { lease: row },
            Problem::UnreadableStatus => Self::UnreadableRunStatus { lease: row },
            Problem::CounterBelowOne(next_epoch) => Self::CounterBelowOne {
                task: row,
                next_epoch,
            },
            Problem::EpochBelowMinimum(epoch) => Self::EpochBelowMinimum { source, row, epoch },
            Problem::EpochAtOrAboveNext { epoch, next_epoch } => Self::EpochAtOrAboveNext {
                source,
                row,
                epoch,
                next_epoch,
            },
            Problem::UnreadableIdentity => Self::UnreadableIdentity { source, row },
            Problem::UnreadableEpoch => Self::UnreadableEpoch { source, row },
        }
    }
}

impl From<tasks::Finding> for Finding {
    fn from(tasks::Finding::DoneWithoutLandingState(task): tasks::Finding) -> Self {
        let task = match task {
            tasks::TaskName::Id(id) => Name::Id(id),
            tasks::TaskName::Digest(hash) => Name::digest(hash),
            tasks::TaskName::Unavailable => Name::Unavailable,
        };
        Self::DoneWithoutLandingState { task }
    }
}

impl From<RetryFinding> for Finding {
    fn from(finding: RetryFinding) -> Self {
        match finding {
            RetryFinding::Row { task, check } => {
                let key_bytes = match task {
                    TaskName::Oversized(bytes) => u64::try_from(bytes).ok(),
                    _ => None,
                };
                Self::InvalidRetryRow {
                    task: task.into(),
                    check: check.into(),
                    key_bytes,
                }
            }
            RetryFinding::HeaderlessChunk { task, ordinal } => Self::HeaderlessRetryChunk {
                task: task.into(),
                ordinal,
            },
            RetryFinding::OrphanChunk { task, ordinal } => Self::OrphanRetryChunk {
                task: task.into(),
                ordinal,
            },
            RetryFinding::OversizedChunkKey { bytes, ordinal } => {
                Self::OversizedRetryChunkKey { bytes, ordinal }
            }
        }
    }
}

#[derive(Debug)]
pub(super) struct Findings {
    pub(super) items: Vec<Finding>,
    /// At most this many findings, [`MAX_FINDINGS`] outside tests.
    pub(super) limit: usize,
    bytes: usize,
    overflow: bool,
}

impl Default for Findings {
    fn default() -> Self {
        Self {
            items: Vec::new(),
            limit: MAX_FINDINGS,
            bytes: 2,
            overflow: false,
        }
    }
}

impl Findings {
    pub(super) fn push(&mut self, finding: Finding) -> Result<(), Stop> {
        let bytes = serde_json::to_vec(&finding)
            .map_err(|_| Stop::ReadFailed)?
            .len();
        let total = self.bytes + usize::from(!self.items.is_empty()) + bytes;
        if self.overflow || self.items.len() >= self.limit || total > MAX_BYTES {
            self.overflow = true;
            return Err(Stop::FindingLimit);
        }
        self.bytes = total;
        self.items.push(finding);
        Ok(())
    }

    pub(super) fn emit(&mut self, finding: Finding, bounds: &Bounds) -> ControlFlow<()> {
        if bounds.check().and_then(|()| self.push(finding)).is_err() {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }

    pub(super) fn stopped(&self, bounds: &Bounds) -> Stop {
        if self.overflow {
            Stop::FindingLimit
        } else {
            bounds.check().err().unwrap_or(Stop::ReadFailed)
        }
    }
}

/// Only well-formed shard names may select a directory; leaf entries are
/// inspected by name only. An arbitrary name is never opened or removed.
pub(super) fn blob_names(
    data: &DataDir,
    bounds: &Bounds,
    findings: &mut Findings,
) -> Result<(), Stop> {
    let root = data
        .root()
        .open_dir_no_mount("blobs")
        .and_then(|dir| dir.open_dir_no_mount("sha256"))
        .map_err(|_| Stop::ReadFailed)?;
    let mut remaining = bounds.rows_per_walk;
    visit_names(&root, bounds, &mut remaining, |ab, remaining| {
        if !shard(ab) {
            return findings.push(Finding::StrayBlobName {});
        }
        let first = root
            .open_dir_no_mount(OsStr::from_bytes(ab))
            .map_err(|_| Stop::ReadFailed)?;
        visit_names(&first, bounds, remaining, |cd, remaining| {
            if !shard(cd) {
                return findings.push(Finding::StrayBlobName {});
            }
            let second = first
                .open_dir_no_mount(OsStr::from_bytes(cd))
                .map_err(|_| Stop::ReadFailed)?;
            visit_names(&second, bounds, remaining, |name, _| {
                let canonical =
                    std::str::from_utf8(name).is_ok_and(|text| text.parse::<BlobHash>().is_ok());
                if !canonical || &name[..2] != ab || &name[2..4] != cd {
                    findings.push(Finding::StrayBlobName {})?;
                }
                Ok(())
            })
        })
    })
}

fn shard(name: &[u8]) -> bool {
    name.len() == 2
        && name
            .iter()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn visit_names(
    dir: &ConfinedDir,
    bounds: &Bounds,
    remaining: &mut u64,
    mut visit: impl FnMut(&[u8], &mut u64) -> Result<(), Stop>,
) -> Result<(), Stop> {
    for entry in dir.entries().map_err(|_| Stop::ReadFailed)? {
        bounds.check()?;
        let entry = entry.map_err(|_| Stop::ReadFailed)?;
        let name = entry.file_name().to_bytes();
        if name != b"." && name != b".." {
            *remaining = remaining.checked_sub(1).ok_or(Stop::RowLimit)?;
            visit(name, remaining)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_report_holds_65536_encoded_bytes_and_not_one_more() {
        let finding = || Finding::StrayBlobName {};
        let size = serde_json::to_vec(&finding()).unwrap().len();
        // The first finding, then a second one that also pays for its separator.
        for (held, separator) in [(Vec::new(), 0), (vec![finding()], 1)] {
            for (over, accepted) in [(0, true), (1, false)] {
                let mut findings = Findings {
                    items: held.iter().map(|_| finding()).collect(),
                    bytes: 65_536 - size - separator + over,
                    ..Findings::default()
                };
                assert_eq!(findings.push(finding()).is_ok(), accepted);
                assert_eq!(findings.items.len(), held.len() + usize::from(accepted));
                assert_eq!(findings.overflow, !accepted);
            }
        }
    }
}
