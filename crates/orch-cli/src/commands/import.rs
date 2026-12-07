//! The CLI passes typed offline inputs, signals cancellation and renders output.
use clap::Args;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

#[derive(Debug, Args)]
pub struct ImportCmd {
    #[arg(long, value_name = "PROJECT")]
    pub from: Option<PathBuf>,
    #[arg(long)]
    pub dry_run: bool,
    #[arg(long)]
    pub resume: bool,
    /// Confirm implicit trust of agents when importing an automatic policy.
    #[arg(long)]
    pub yes: bool,
    #[arg(long, value_name = "RUN_ID")]
    pub assume_stopped: Vec<String>,
    /// Upper limit on the import's accounted memory, in bytes: one ASCII decimal
    /// integer from 1 to 9223372036854775807, no sign, unit or separator; the default
    /// is 1073741824 (1 GiB). Applies to a dry run, an import and a resume alike and
    /// is not remembered between runs. Work the limit cannot admit is refused, never
    /// run over it: before the first write the command exits 2 with nothing changed;
    /// after writes began it exits 1 and the import stays resumable with a larger limit.
    // A `Vec` is clap's append action: a repeat is collected for `single_selection`
    // to refuse with exit 2, not a parse error (exit 1).
    #[arg(
        long,
        value_name = "BYTES",
        num_args = 0..=1,
        default_missing_value = "",
        allow_negative_numbers = true
    )]
    pub memory_limit_bytes: Vec<String>,
}

/// The one raw selection the importer parses, or `Err` when the option was repeated.
/// clap would end any usage error in exit 1 (`routing::report_parse_error`), where
/// an invalid selection must exit 2, so the option reaches here without clap
/// refusing it: repeated, valueless (empty text) or a negative number (the
/// importer's parser then refuses an empty value or a sign). A switch or any other
/// option after a missing value is still its own argument. The value is never parsed here.
fn single_selection(values: &[String]) -> Result<Option<String>, ()> {
    match values {
        [] => Ok(None),
        [one] => Ok(Some(one.clone())),
        _ => Err(()),
    }
}

pub async fn run(cli: &crate::tree::Cli, args: &ImportCmd, cwd: &Path) -> ExitCode {
    // A usage error, so it comes first, as the clap refusal it replaces did.
    let Ok(memory_limit) = single_selection(&args.memory_limit_bytes) else {
        eprintln!("--memory-limit-bytes cannot be used multiple times");
        return ExitCode::from(2);
    };
    let home = std::env::var_os("ORCH_DATA_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|p| PathBuf::from(p).join(".orchestry/daemons")));
    let Some(data_home) = home else {
        eprintln!("import needs HOME or ORCH_DATA_HOME");
        return ExitCode::from(2);
    };
    if cli.agent.is_some() {
        eprintln!("import is owner-only");
        return ExitCode::from(2);
    }
    let request = orch_daemon::ImportRequest {
        source: args.from.clone().unwrap_or_else(|| cwd.to_owned()),
        data_home,
        data_dir: std::env::var_os("ORCH_DATA_DIR").map(PathBuf::from),
        tmp_dir: std::env::temp_dir(),
        socket: std::env::var_os("ORCH_SOCKET").map(PathBuf::from),
        dry_run: args.dry_run,
        resume: args.resume,
        confirm_preapproval: args.yes,
        assume_stopped: args.assume_stopped.clone(),
        memory_limit,
    };
    let cancel = Arc::new(AtomicBool::new(false));
    let operation = orch_daemon::import_offline(request, cancel.clone());
    tokio::pin!(operation);
    let mut terminate =
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(signal) => signal,
            Err(_) => {
                eprintln!("cannot install import termination handler");
                return ExitCode::from(2);
            }
        };
    let outcome: orch_daemon::ImportOutcome = tokio::select! {
        answer = &mut operation => answer,
        _ = tokio::signal::ctrl_c() => { cancel.store(true, Ordering::Relaxed); operation.await },
        _ = terminate.recv() => { cancel.store(true, Ordering::Relaxed); operation.await },
    };
    let mut report = serde_json::from_str::<serde_json::Value>(&outcome.report_json)
        .unwrap_or(serde_json::Value::Null);
    let memory_budget = report
        .as_object_mut()
        .and_then(|r| r.remove("memory_budget"));
    let mut rendered = serde_json::json!({"preflight": report, "imported": outcome.imported,
        "unfinished": outcome.unfinished, "procedural_exclusion": outcome.procedural_exclusion,
        "detail": outcome.detail, "exit_code": outcome.exit_code});
    if let Some(memory_budget) = memory_budget {
        rendered["memory_budget"] = memory_budget;
    }
    if cli.json {
        println!("{rendered}");
    } else {
        // Source paths and names are untrusted terminal text.
        println!("{}", outcome.detail.escape_debug());
        println!("{rendered}");
    }
    ExitCode::from(outcome.exit_code)
}
