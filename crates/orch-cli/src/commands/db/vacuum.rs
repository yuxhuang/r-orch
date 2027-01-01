//! The offline form of `orch db vacuum`: the agent-context refusal, the typed
//! call and its output. No command reaches it yet.

use super::{escaped, escaped_in_strings};
use crate::output::StructuredFormat;
use orch_daemon::VacuumOutcome;
use orch_daemon::VacuumPlace;
use orch_daemon::vacuum_offline;
use serde::Serialize;
use std::{
    ffi::OsString,
    io::{self, Write},
    path::{Path, PathBuf},
    process::ExitCode,
};

/// Nothing dispatches to it: the group is not registered.
pub(super) fn run(cli: &crate::tree::Cli, cwd: &Path) -> ExitCode {
    run_with(
        cli,
        cwd,
        |name| std::env::var_os(name),
        &mut io::stdout(),
        &mut io::stderr(),
    )
}

fn run_with(
    cli: &crate::tree::Cli,
    cwd: &Path,
    var: impl Fn(&str) -> Option<OsString>,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> ExitCode {
    // R54: an agent context is refused before any path is read.
    if cli.agent.is_some() || var("ORCH_AGENT_ID").is_some() || var("ORCH_TASK_ID").is_some() {
        return usage(stderr, "db vacuum is owner-only");
    }
    let home = var("ORCH_DATA_HOME")
        .map(PathBuf::from)
        .or_else(|| var("HOME").map(|p| PathBuf::from(p).join(".orchestry/daemons")));
    let Some(data_home) = home else {
        return usage(stderr, "db vacuum needs HOME or ORCH_DATA_HOME");
    };
    let outcome = vacuum_offline(VacuumPlace {
        project: cwd.to_owned(),
        data_home,
        data_dir: var("ORCH_DATA_DIR").map(PathBuf::from),
    });
    let format = StructuredFormat::from_flags(cli.json, cli.yaml);
    match report(&outcome, format, stdout, stderr) {
        Ok(()) => ExitCode::from(outcome.exit_code),
        Err(_) => ExitCode::from(1),
    }
}

fn usage(stderr: &mut dyn Write, reason: &str) -> ExitCode {
    // The status carries the refusal when stderr cannot be written.
    let _ = writeln!(stderr, "{reason}");
    ExitCode::from(2)
}

#[derive(Serialize)]
struct Report<'a> {
    exit_code: u8,
    quota_exceeded: bool,
    detail: &'a str,
}

/// A structured stdout holds the outcome whether or not the vacuum ran. In
/// text a refusal goes to stderr.
fn report(
    outcome: &VacuumOutcome,
    format: Option<StructuredFormat>,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> io::Result<()> {
    match format {
        Some(format) => {
            let encoded = format
                .render(&Report {
                    exit_code: outcome.exit_code,
                    quota_exceeded: outcome.quota_exceeded,
                    detail: &outcome.detail,
                })
                .map_err(|_| io::Error::other("cannot encode the vacuum outcome"))?;
            stdout.write_all(escaped_in_strings(&encoded).as_bytes())?;
            stdout.flush()
        }
        None if outcome.exit_code == 0 => line(stdout, &outcome.detail),
        None => line(stderr, &outcome.detail),
    }
}

fn line(output: &mut dyn Write, detail: &str) -> io::Result<()> {
    writeln!(output, "{}", escaped(detail))?;
    output.flush()
}

#[cfg(test)]
mod tests;
