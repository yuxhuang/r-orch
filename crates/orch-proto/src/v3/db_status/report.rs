//! Closed result of the inactive db.status v3 report.

use serde::de::{MapAccess, Visitor, value::MapAccessDeserializer};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;

use crate::bounded::{BoundedVec, Id};
use crate::path::WirePath;

use super::{JournalMode, SyncMode};

// Serde derives for structs also accept positional arrays. Each nested record
// in this report has a named object shape even when it is inside a list.
macro_rules! object_record {
    ($record:ident) => {
        impl Serialize for $record {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                $record::serialize(self, serializer)
            }
        }

        impl<'de> Deserialize<'de> for $record {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                struct Record;

                impl<'de> Visitor<'de> for Record {
                    type Value = $record;

                    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                        formatter.write_str("a status record object")
                    }

                    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
                        $record::deserialize(MapAccessDeserializer::new(map))
                    }
                }

                deserializer.deserialize_map(Record)
            }
        }
    };
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Fact<T, Reason> {
    Value(T),
    Unavailable(Reason),
}

macro_rules! reasons {
    ($(#[$meta:meta])* $name:ident { $($variant:ident => $text:literal),+ $(,)? }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        $(#[$meta])*
        pub enum $name {
            $(#[serde(rename = $text)] $variant),+
        }

        impl $name {
            pub fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $text),+
                }
            }
        }
    };
}

reasons!(PathReason { Unrepresentable => "unrepresentable" });
reasons!(SizeReason {
    ReadFailed => "read_failed",
    TimedOut => "timed_out",
    LimitReached => "limit_reached",
});
reasons!(WalSizeReason {
    Absent => "absent",
    ReadFailed => "read_failed",
    TimedOut => "timed_out",
    LimitReached => "limit_reached",
});
reasons!(GenerationReason { NotRecorded => "not_recorded" });
reasons!(SpaceReason {
    ReadFailed => "read_failed",
    TimedOut => "timed_out",
});
reasons!(JobReason { NoneSinceStart => "none_since_start" });
reasons!(LegacyReason {
    NoImport => "no_import",
    UnsafeEntry => "unsafe_entry",
    RootChanged => "root_changed",
    ReadFailed => "read_failed",
    TimedOut => "timed_out",
    LimitReached => "limit_reached",
});

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Sizes {
    pub database_bytes: Fact<u64, SizeReason>,
    pub blob_bytes: Fact<u64, SizeReason>,
    pub wal_file_bytes: Fact<u64, WalSizeReason>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Space {
    pub data: Fact<SpaceValue, SpaceReason>,
    pub workspaces: Fact<SpaceValue, SpaceReason>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(remote = "Self", deny_unknown_fields)]
pub struct SpaceValue {
    pub free_bytes: u64,
    pub floor_bytes: u64,
}
object_record!(SpaceValue);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RowCounts {
    pub project: BoundedVec<RowCount, 64>,
    pub daemon: BoundedVec<RowCount, 64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(remote = "Self", deny_unknown_fields)]
pub struct RowCount {
    pub table: Id,
    pub rows: u64,
}
object_record!(RowCount);

reasons!(JobName {
    LeaseExpiry => "leases.expire",
    PerformIntents => "intents.perform",
    EvaluateAttention => "attention.evaluate",
    ExpireRequestKeys => "request_keys.expire",
    ExpireContext => "context.expire",
    ExpireMessages => "messages.expire",
    CheckpointWal => "wal.checkpoint",
    PruneEvents => "events.prune",
    SweepBlobs => "blobs.sweep",
    ExpireAttention => "attention.expire",
    OptimizeDb => "db.optimize",
});

pub const JOBS: [JobName; 11] = [
    JobName::LeaseExpiry,
    JobName::PerformIntents,
    JobName::EvaluateAttention,
    JobName::ExpireRequestKeys,
    JobName::ExpireContext,
    JobName::ExpireMessages,
    JobName::CheckpointWal,
    JobName::PruneEvents,
    JobName::SweepBlobs,
    JobName::ExpireAttention,
    JobName::OptimizeDb,
];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobRuns {
    pub since_daemon_started: [JobRun; JOBS.len()],
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(remote = "Self", deny_unknown_fields)]
pub struct JobRun {
    pub job: JobName,
    pub completed_at_ms: Fact<i64, JobReason>,
}
object_record!(JobRun);

// Declaration order matches the importer's LEGACY_PATHS. These are wire
// names, so decoding never accepts a path supplied by a stored record.
reasons!(#[derive(PartialOrd, Ord)]
LegacyName {
    Agents => "agents/_index.json",
    Context => "context/_index.json",
    Goals => "goals/_index.json",
    Messages => "messages/_index.json",
    State => "state.json",
    Tasks => "tasks/_index.json",
});

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImportRecord {
    None,
    Imported(CompletedImport),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(remote = "Self", deny_unknown_fields)]
pub struct CompletedImport {
    pub completed_at_ms: i64,
    pub files: BoundedVec<LegacyName, 6>,
}
object_record!(CompletedImport);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    remote = "Self",
    tag = "state",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum LegacyEntry {
    Unchanged { name: LegacyName, bytes: u64 },
    Changed { name: LegacyName, bytes: u64 },
    Absent { name: LegacyName },
}
object_record!(LegacyEntry);

impl LegacyEntry {
    pub fn name(&self) -> LegacyName {
        match *self {
            Self::Unchanged { name, .. } | Self::Changed { name, .. } | Self::Absent { name } => {
                name
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReportFields {
    pub tasks: u64,
    pub schema_version: u32,
    pub journal_mode: JournalMode,
    pub writer_sync: SyncMode,
    /// Uncheckpointed bytes, independent of the WAL file length.
    #[serde(deserialize_with = "Option::deserialize")]
    pub wal_backlog_bytes: Option<u64>,
    /// Age of the oldest read before the status snapshot opened.
    #[serde(deserialize_with = "Option::deserialize")]
    pub oldest_read_ms: Option<u64>,
    pub database_path: Fact<WirePath, PathReason>,
    #[serde(deserialize_with = "super::super::deserialize_object")]
    pub sizes: Sizes,
    pub generation: Fact<Id, GenerationReason>,
    #[serde(deserialize_with = "super::super::deserialize_object")]
    pub space: Space,
    #[serde(deserialize_with = "super::super::deserialize_object")]
    pub row_counts: RowCounts,
    #[serde(deserialize_with = "super::super::deserialize_object")]
    pub job_runs: JobRuns,
    pub import_record: ImportRecord,
    pub legacy_changes: Fact<BoundedVec<LegacyEntry, 6>, LegacyReason>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct Report(ReportFields);

impl Report {
    pub fn new(fields: ReportFields) -> Result<Self, &'static str> {
        if fields
            .row_counts
            .project
            .iter()
            .chain(fields.row_counts.daemon.iter())
            .any(|entry| entry.table.as_str() == "tasks")
        {
            return Err("tasks has a separate count");
        }
        if fields
            .job_runs
            .since_daemon_started
            .each_ref()
            .map(|run| run.job)
            != JOBS
        {
            return Err("maintenance jobs are missing or out of order");
        }
        match (&fields.import_record, &fields.legacy_changes) {
            (ImportRecord::None, Fact::Unavailable(LegacyReason::NoImport)) => {}
            (ImportRecord::None, _) | (_, Fact::Unavailable(LegacyReason::NoImport)) => {
                return Err("legacy comparison does not match import presence");
            }
            (ImportRecord::Imported(import), comparison) => {
                if !import.files.is_sorted_by(|left, right| left < right) {
                    return Err("import files are repeated or out of order");
                }
                if let Fact::Value(entries) = comparison
                    && !entries
                        .iter()
                        .map(LegacyEntry::name)
                        .eq(import.files.iter().copied())
                {
                    return Err("legacy comparison does not match the recorded files");
                }
            }
        }
        Ok(Self(fields))
    }

    pub fn fields(&self) -> &ReportFields {
        &self.0
    }
}

impl<'de> Deserialize<'de> for Report {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let fields = super::super::deserialize_object(deserializer)?;
        Self::new(fields).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests;
