//! `db.status` on protocol 3, **inactive** (SQLite storage spec R72; plan T22).
//!
//! The closed argument and result types of one read. Nothing registers it: it is
//! not in [`crate::ops::CATALOGUE`], neither [`crate::frame::RequestFrame`] nor
//! [`RequestFrame3`](super::request::RequestFrame3) decodes it, and
//! [`crate::LOCAL_PROTOCOL`] is still 2.
//!
//! The request is `{"id":1,"req":{"op":"db.status","args":{}}}`. It has no
//! argument and no request key. A reply travels in the `ok` or `err` frame of
//! protocol 3 ([`super::response`]).
//!
//! The result is not yet the report of R72: it carries the six facts there are
//! and names the eight there are not. It carries no verification and no
//! comparison with the 1.0 files (R121).

use super::request::RequestError;
use crate::bounded::BoundedString;
use crate::frame::{MAX_DEPTH, MAX_FRAME_BYTES, RequestId};
use crate::ndjson::check_depth;
use serde::de::{self, Deserializer};
use serde::{Deserialize, Serialize, Serializer};
use serde_json::value::RawValue;
use std::borrow::Cow;

/// The name of the operation, one of [`super::FUTURE_OPERATIONS`].
pub const OP: &str = "db.status";

/// No argument: the project is the session's.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DbStatusArgs {}

/// `{"op":"db.status","args":{}}`: the only request of this module.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "op", content = "args")]
pub enum DbStatusRequest {
    #[serde(rename = "db.status")]
    Status(DbStatusArgs),
}

/// One request frame. It is read by [`DbStatusFrame::decode`] and nothing else.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct DbStatusFrame {
    pub id: RequestId,
    pub req: DbStatusRequest,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FrameWire<'a> {
    id: RequestId,
    #[serde(borrow)]
    req: &'a RawValue,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReqWire<'a> {
    #[serde(borrow)]
    op: Cow<'a, str>,
    #[serde(borrow)]
    args: &'a RawValue,
}

/// `text` as a JSON object and nothing else: serde's derived struct would also
/// read an array in field order.
fn object<'a, T: Deserialize<'a>>(text: &'a [u8]) -> Option<T> {
    if text.trim_ascii_start().first() != Some(&b'{') {
        return None;
    }
    serde_json::from_slice(text).ok()
}

impl DbStatusFrame {
    /// Decode one frame from the bytes of a line, without its LF, held to the
    /// limits of the transport. The error names the rule, never the content.
    pub fn decode(line: &[u8]) -> Result<Self, RequestError> {
        if line.len() > MAX_FRAME_BYTES {
            return Err(RequestError::TooLarge);
        }
        check_depth(line, MAX_DEPTH).map_err(|_| RequestError::TooDeep)?;
        let frame: FrameWire = object(line).ok_or(RequestError::Shape)?;
        let req: ReqWire = object(frame.req.get().as_bytes()).ok_or(RequestError::Shape)?;
        if req.op != OP {
            return Err(RequestError::Arguments);
        }
        let args = object(req.args.get().as_bytes()).ok_or(RequestError::Arguments)?;
        Ok(DbStatusFrame {
            id: frame.id,
            req: DbStatusRequest::Status(args),
        })
    }
}

/// The longest journal mode a result carries; SQLite's names are shorter.
pub const MAX_JOURNAL_MODE_BYTES: usize = 16;

/// The journal mode, as the database names it.
pub type JournalMode = BoundedString<MAX_JOURNAL_MODE_BYTES>;

/// Whether a report holds everything R72 lists. This one never does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Completeness {
    Incomplete,
}

/// The `synchronous` of the writer's connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncMode {
    Normal,
    Full,
}

/// An R72 field, or one R121 and R126 add to it, that is not reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Missing {
    DatabasePath,
    /// Database, blob and log file lengths.
    Sizes,
    Generation,
    FreeSpaceAndFloor,
    /// Every table but tasks.
    OtherRowCounts,
    /// The last run of each job.
    MaintenanceJobRuns,
    ImportRecord,
    /// The comparison of the import record with the 1.0 files (R121).
    LegacyChanges,
}

/// Every field a result leaves out, in the order the engine names them.
pub const MISSING: [Missing; 8] = [
    Missing::DatabasePath,
    Missing::Sizes,
    Missing::Generation,
    Missing::FreeSpaceAndFloor,
    Missing::OtherRowCounts,
    Missing::MaintenanceJobRuns,
    Missing::ImportRecord,
    Missing::LegacyChanges,
];

/// The `missing` member of a result: [`MISSING`], whole and in order. A reply
/// that names more, fewer or other fields does not decode.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AllMissing;

impl Serialize for AllMissing {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        MISSING.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for AllMissing {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        if <[Missing; MISSING.len()]>::deserialize(deserializer)? == MISSING {
            Ok(AllMissing)
        } else {
            Err(de::Error::custom("not the list of unreported fields"))
        }
    }
}

/// What `db.status` answers. The facts are not one state of the database, and
/// none of them says that it is healthy.
///
/// Every member is required. A `null` says there is no value: it is not zero,
/// and an absent member is not read as one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DbStatusResult {
    pub completeness: Completeness,
    /// Tasks of the caller's project.
    pub tasks: u64,
    /// The number of the last applied migration (R21).
    pub schema_version: u32,
    pub journal_mode: JournalMode,
    pub writer_sync: SyncMode,
    /// Frames of the log not yet copied, in bytes (R126); not a file length.
    /// `null` while nothing has reported it.
    #[serde(deserialize_with = "Option::deserialize")]
    pub wal_backlog_bytes: Option<u64>,
    /// Age in milliseconds of the oldest read open before this one (R127).
    /// `null` when there is none.
    #[serde(deserialize_with = "Option::deserialize")]
    pub oldest_read_ms: Option<u64>,
    pub missing: AllMissing,
}
