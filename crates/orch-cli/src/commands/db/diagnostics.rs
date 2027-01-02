use super::{DbOutput, escaped, structured, unencodable, unreadable};
use crate::output::StructuredFormat;
use orch_proto::error::ErrorBody;
use orch_proto::frame::{MAX_DEPTH, MAX_FRAME_BYTES};
use orch_proto::ndjson::check_depth;
use orch_proto::v3::db_status::{
    self, SyncMode,
    report::{
        Fact, GenerationReason, ImportRecord, JobReason, LegacyEntry, LegacyReason, PathReason,
        Report, SizeReason, SpaceReason, WalSizeReason,
    },
};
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
    let report: Report = decode(raw, db_status::OP)?;
    if let Some(format) = format {
        return structured(format, &report);
    }

    let result = report.fields();
    let sync = match result.writer_sync {
        SyncMode::Normal => "normal",
        SyncMode::Full => "full",
    };
    let measurement = |value: Option<u64>, unit| {
        value.map_or_else(|| "unavailable".to_owned(), |n| format!("{n} {unit}"))
    };
    let mut output = format!(
        "  Tasks: {}\n  Schema version: {}\n  Journal mode: {}\n  Writer sync: {sync}\n  WAL backlog: {}\n  Oldest read: {}\n",
        result.tasks,
        result.schema_version,
        escaped(result.journal_mode.as_str()),
        measurement(result.wal_backlog_bytes, "bytes"),
        result
            .oldest_read_ms
            .map_or_else(|| "none".to_owned(), |n| format!("{n} ms")),
    );
    let path = fact(
        &result.database_path,
        |path| escaped(&path.as_path().to_string_lossy()),
        PathReason::as_str,
    );
    let bytes = |value: &u64| format!("{value} bytes");
    let database = fact(&result.sizes.database_bytes, bytes, SizeReason::as_str);
    let blobs = fact(&result.sizes.blob_bytes, bytes, SizeReason::as_str);
    let wal = fact(&result.sizes.wal_file_bytes, bytes, WalSizeReason::as_str);
    let generation = fact(
        &result.generation,
        |id| escaped(id.as_str()),
        GenerationReason::as_str,
    );
    output.push_str(&format!(
        "  Database path: {path}\n  Database size: {database}\n  Blob size: {blobs}\n  WAL file size: {wal}\n  Generation: {generation}\n"
    ));
    for (label, space) in [
        ("Data", &result.space.data),
        ("Workspaces", &result.space.workspaces),
    ] {
        let space = fact(
            space,
            |value| {
                format!(
                    "{} bytes free, {} bytes floor",
                    value.free_bytes, value.floor_bytes
                )
            },
            SpaceReason::as_str,
        );
        output.push_str(&format!("  {label} space: {space}\n"));
    }
    for (label, entries) in [
        ("Project", &result.row_counts.project),
        ("Daemon", &result.row_counts.daemon),
    ] {
        output.push_str(&format!("  {label} row counts\n"));
        for row in entries.iter() {
            output.push_str(&format!(
                "    {}: {}\n",
                escaped(row.table.as_str()),
                row.rows
            ));
        }
    }
    output.push_str("  Job runs since the daemon started\n");
    for run in &result.job_runs.since_daemon_started {
        let time = fact(
            &run.completed_at_ms,
            |time| format!("{time} ms"),
            JobReason::as_str,
        );
        output.push_str(&format!("    {}: {time}\n", run.job.as_str()));
    }
    match &result.import_record {
        ImportRecord::None => output.push_str("  Import record: none\n"),
        ImportRecord::Imported(record) => output.push_str(&format!(
            "  Import record: {} ms, {} recorded files\n",
            record.completed_at_ms,
            record.files.len(),
        )),
    }
    output.push_str("  Recorded 1.0 state files\n");
    match &result.legacy_changes {
        Fact::Unavailable(LegacyReason::NoImport) => output.push_str("    no import recorded\n"),
        Fact::Unavailable(reason) => {
            output.push_str(&format!("    not compared ({})\n", reason.as_str()));
        }
        Fact::Value(entries) if entries.is_empty() => output.push_str("    none recorded\n"),
        Fact::Value(entries) => {
            for entry in entries.iter() {
                let name = entry.name().as_str();
                let state = match entry {
                    LegacyEntry::Unchanged { bytes, .. } => format!("unchanged, {bytes} bytes"),
                    LegacyEntry::Changed { bytes, .. } => format!("changed, {bytes} bytes"),
                    LegacyEntry::Absent { .. } => "absent".to_owned(),
                };
                output.push_str(&format!("    {name}: {state}\n"));
            }
        }
    }
    Ok(output)
}

fn fact<T, R: Copy>(
    fact: &Fact<T, R>,
    display: impl FnOnce(&T) -> String,
    reason: impl FnOnce(R) -> &'static str,
) -> String {
    match fact {
        Fact::Value(value) => display(value),
        Fact::Unavailable(value) => format!("unavailable ({})", reason(*value)),
    }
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
