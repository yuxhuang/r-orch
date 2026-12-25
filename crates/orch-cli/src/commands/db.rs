//! `orch db status`: one read of the status-only trial server.
//!
//! It is protocol 3, which no installed daemon serves, so the socket is always
//! named: nothing here falls back to the project daemon's.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::{Args, Subcommand};
use orch_client::ClientConfig;
use orch_core::error::{Error, Result};
use orch_proto::v3::db_status::{DbStatusResult, MISSING, Missing, SyncMode};

use crate::commands::rpc::client_error;
use crate::tree::Cli;

#[derive(Debug, Args)]
pub struct DbCmd {
    #[command(subcommand)]
    pub command: Option<DbSub>,
}

#[derive(Debug, Subcommand)]
pub enum DbSub {
    /// Read the database status from a trial status server
    Status {
        #[arg(long, value_name = "path", help = "Socket of the trial server")]
        socket: PathBuf,
    },
}

pub async fn status(cli: &Cli, cwd: &Path, socket: &Path) -> Result<ExitCode> {
    // As `orch import`: no agent identity reads the database.
    if cli.agent.is_some() {
        return Err(Error::invalid_arguments("db is owner-only"));
    }
    let mut config = ClientConfig::from_env(cwd.to_path_buf()).map_err(client_error)?;
    if let Some(project) = &cli.project {
        config.project_root = Some(project.clone());
    }
    // The client takes an absolute socket path only.
    config.socket = Some(std::path::absolute(socket).map_err(|error| {
        Error::invalid_arguments(format!("cannot resolve the socket path: {error}"))
    })?);
    let report = orch_client::protocol3::db_status::invoke(&config)
        .await
        .map_err(client_error)?;
    match cli.output() {
        Some(format) => format.print(&report)?,
        None => print!("{}", render(&report)),
    }
    Ok(ExitCode::SUCCESS)
}

/// The report in words. It starts by saying that it is incomplete, and a value
/// nothing reported is `unknown`, never zero.
fn render(report: &DbStatusResult) -> String {
    let measured = |value: Option<u64>, unit: &str| {
        value.map_or_else(|| "unknown".to_owned(), |value| format!("{value} {unit}"))
    };
    let sync = match report.writer_sync {
        SyncMode::Normal => "normal",
        SyncMode::Full => "full",
    };
    let missing = MISSING
        .iter()
        .map(|field| name(*field))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "Incomplete: this report does not hold every database fact.\n\
         Tasks: {}\n\
         Schema version: {}\n\
         Journal mode: {}\n\
         Writer sync mode: {sync}\n\
         WAL backlog: {}\n\
         Oldest read: {}\n\
         Not reported: {missing}\n",
        report.tasks,
        report.schema_version,
        report.journal_mode.as_str(),
        measured(report.wal_backlog_bytes, "bytes"),
        measured(report.oldest_read_ms, "ms"),
    )
}

fn name(field: Missing) -> &'static str {
    match field {
        Missing::DatabasePath => "database path",
        Missing::Sizes => "sizes",
        Missing::Generation => "generation",
        Missing::FreeSpaceAndFloor => "free space and floor",
        Missing::OtherRowCounts => "other row counts",
        Missing::MaintenanceJobRuns => "maintenance runs",
        Missing::ImportRecord => "import record",
        Missing::LegacyChanges => "legacy changes",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_proto::v3::db_status::{AllMissing, Completeness, JournalMode};

    #[test]
    fn an_unknown_value_is_not_rendered_as_zero() {
        let mut report = DbStatusResult {
            completeness: Completeness::Incomplete,
            tasks: 0,
            schema_version: 7,
            journal_mode: JournalMode::new("wal").unwrap(),
            writer_sync: SyncMode::Full,
            wal_backlog_bytes: None,
            oldest_read_ms: None,
            missing: AllMissing,
        };
        assert_eq!(
            render(&report),
            "Incomplete: this report does not hold every database fact.\n\
             Tasks: 0\n\
             Schema version: 7\n\
             Journal mode: wal\n\
             Writer sync mode: full\n\
             WAL backlog: unknown\n\
             Oldest read: unknown\n\
             Not reported: database path, sizes, generation, free space and floor, \
             other row counts, maintenance runs, import record, legacy changes\n"
        );
        report.wal_backlog_bytes = Some(0);
        report.oldest_read_ms = Some(0);
        let measured = render(&report);
        assert!(measured.contains("WAL backlog: 0 bytes\n"), "{measured}");
        assert!(measured.contains("Oldest read: 0 ms\n"), "{measured}");
    }
}
