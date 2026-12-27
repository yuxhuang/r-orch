use super::{DbOutput, escaped, structured, unencodable, unreadable};
use crate::output::StructuredFormat;
use orch_proto::error::ErrorBody;
use orch_proto::frame::{MAX_DEPTH, MAX_FRAME_BYTES};
use orch_proto::ndjson::check_depth;
use orch_proto::v3::db_status::{self, DbStatusResult, MISSING, Missing, SyncMode};
use orch_proto::v3::db_verify::{self, DbVerifyArgs, DbVerifyResult, Stop};
use serde::Deserialize;
use serde_json::value::RawValue;

fn decode<'a, T: Deserialize<'a>>(raw: &'a RawValue, op: &str) -> Result<T, ErrorBody> {
    let text = raw.get().as_bytes();
    if text.len() > MAX_FRAME_BYTES
        || text.trim_ascii_start().first() != Some(&b'{')
        || check_depth(text, MAX_DEPTH).is_err()
    {
        return Err(unreadable(op));
    }
    serde_json::from_slice(text).map_err(|_| unreadable(op))
}

pub(super) fn status(
    raw: &RawValue,
    format: Option<StructuredFormat>,
) -> Result<String, ErrorBody> {
    let result: DbStatusResult = decode(raw, db_status::OP)?;
    if let Some(format) = format {
        return structured(format, &result);
    }

    let sync = match result.writer_sync {
        SyncMode::Normal => "normal",
        SyncMode::Full => "full",
    };
    let measurement = |value: Option<u64>, unit| {
        value.map_or_else(|| "unavailable".to_owned(), |n| format!("{n} {unit}"))
    };
    let missing = MISSING.map(|field| match field {
        Missing::DatabasePath => "database path",
        Missing::Sizes => "database, blob and log sizes",
        Missing::Generation => "generation",
        Missing::FreeSpaceAndFloor => "free space and floor",
        Missing::OtherRowCounts => "other row counts",
        Missing::MaintenanceJobRuns => "maintenance job runs",
        Missing::ImportRecord => "import record",
        Missing::LegacyChanges => "legacy changes",
    });
    Ok(format!(
        "  Database status is incomplete.\n  Tasks: {}\n  Schema version: {}\n  Journal mode: {}\n  Writer sync: {sync}\n  WAL backlog: {}\n  Oldest read: {}\n  Unreported: {}\n",
        result.tasks,
        result.schema_version,
        escaped(result.journal_mode.as_str()),
        measurement(result.wal_backlog_bytes, "bytes"),
        result
            .oldest_read_ms
            .map_or_else(|| "none".to_owned(), |n| format!("{n} ms")),
        missing.join(", "),
    ))
}

pub(super) fn verify(
    args: DbVerifyArgs,
    raw: &RawValue,
    format: Option<StructuredFormat>,
) -> Result<DbOutput, ErrorBody> {
    let result: DbVerifyResult = decode(raw, db_verify::OP)?;
    if result.requested() != args {
        return Err(unreadable(db_verify::OP));
    }
    let stdout = match format {
        Some(format) => structured(format, &result)?,
        None => verification_report(args, &result)?,
    };
    Ok(DbOutput {
        stdout,
        exit_code: u8::from(!result.is_clean_for(args)),
    })
}

fn verification_report(args: DbVerifyArgs, result: &DbVerifyResult) -> Result<String, ErrorBody> {
    let checks = result.checks();
    let state = |finished| if finished { "complete" } else { "incomplete" };
    let integrity = if args.quick {
        "Quick check"
    } else {
        "Integrity check"
    };
    let blobs = if args.blobs {
        state(checks.blobs)
    } else {
        "not requested"
    };
    let mut output = format!(
        "  {integrity}: {}\n  Foreign keys: {}\n  Storage invariants: {}\n  Blob files: {blobs}\n",
        state(checks.integrity),
        state(checks.foreign_keys),
        state(checks.invariants),
    );
    if let Some(stop) = result.stop() {
        let reason = match stop {
            Stop::SnapshotUnavailable => "snapshot unavailable",
            Stop::SnapshotExpired => "snapshot expired",
            Stop::Cancelled => "cancelled",
            Stop::IntegrityDamage => "integrity damage",
            Stop::ReadFailed => "read failed",
            Stop::RowLimit => "row limit reached",
            Stop::IndirectCounterLimit => "indirect counter limit reached",
            Stop::RetryKeyLimit => "retry key limit reached",
            Stop::FindingLimit => "finding limit reached",
        };
        output.push_str(&format!("  Verification stopped: {reason}.\n"));
    }
    if result.is_clean_for(args) {
        output.push_str("  No faults found.\n");
    }
    for finding in result.findings() {
        // Keep every typed locator and detail together on one line.
        let detail = serde_json::to_string(finding).map_err(|_| unencodable())?;
        output.push_str(&format!("  Finding: {detail}\n"));
    }
    Ok(output)
}
