//! The CLI passes typed offline inputs, signals cancellation and renders output.
#[cfg(target_os = "linux")]
use crate::commands::db::restore::{Disclosure, PreviewWriter};
#[cfg(target_os = "linux")]
use crate::output::StructuredFormat;
use clap::Args;
#[cfg(target_os = "linux")]
use orch_daemon::RestorePreview;
use std::io::Write;
use std::os::fd::AsFd;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::signal::unix::{Signal, SignalKind, signal};

#[cfg(target_os = "linux")]
mod consent;
mod source;

#[derive(Debug, Args)]
pub struct ImportCmd {
    #[arg(long, value_name = "PROJECT")]
    pub from: Option<PathBuf>,
    #[arg(long)]
    pub dry_run: bool,
    #[arg(long)]
    pub resume: bool,
    /// Confirm two things: implicit trust of agents when importing an automatic
    /// policy, and each local run named with --assume-stopped whose process or
    /// process group still exists. One --yes does both. It names no run and clears
    /// no refusal.
    #[arg(long)]
    pub yes: bool,
    /// State that a recorded run has ended; give it once for each run. A remote run,
    /// and a local run whose process or process group still exists, is refused
    /// without it. A live local run also needs the terminal's fixed confirmation
    /// phrase or --yes. Confirm again when resuming an unfinished import if asked.
    /// No process is stopped. If a run is still working, its task can be dispatched
    /// again and the work done twice.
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

async fn select_source(
    args: &ImportCmd,
    cwd: &Path,
) -> Result<source::ImportSource, orch_daemon::ImportOutcome> {
    source::select(args, cwd)
        .await
        .map_err(|detail| refusal(&detail))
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
    let data_dir = std::env::var_os("ORCH_DATA_DIR").map(PathBuf::from);
    let tmp_dir = std::env::temp_dir();
    let socket = std::env::var_os("ORCH_SOCKET").map(PathBuf::from);
    let source = args.from.as_deref().unwrap_or(cwd);
    let request = |confirmed| orch_daemon::ImportRequest {
        source: source.to_owned(),
        data_home: data_home.clone(),
        data_dir: data_dir.clone(),
        tmp_dir: tmp_dir.clone(),
        socket: socket.clone(),
        dry_run: args.dry_run,
        resume: args.resume,
        confirm_preapproval: confirmed,
        assume_stopped: args.assume_stopped.clone(),
        memory_limit: memory_limit.clone(),
    };
    let (Ok(mut interrupt), Ok(mut terminate)) = (
        signal(SignalKind::interrupt()),
        signal(SignalKind::terminate()),
    ) else {
        eprintln!("cannot install import signal handlers");
        return ExitCode::from(2);
    };
    let cancel = Arc::new(AtomicBool::new(false));
    let outcome = import(request(args.yes), &cancel, &mut interrupt, &mut terminate).await;
    #[cfg(target_os = "linux")]
    let outcome = if !args.dry_run
        && !args.yes
        && !args.assume_stopped.is_empty()
        && !cancel.load(Ordering::Relaxed)
        && outcome.exit_code == 2
        && outcome.imported == 0
        && outcome.detail == "source refused; no import batches admitted"
    {
        // The first worker has returned, including its source and destination
        // guards. The prompt borrows only its serialized report.
        let accepted = tokio::select! {
            biased;
            _ = stop(&cancel, &mut interrupt, &mut terminate) => false,
            accepted = consent::ask(&outcome.report_json) => accepted,
        };
        if !accepted {
            outcome
        } else {
            drop(outcome);
            // Both passes pass the original selection and the same attempt token.
            // The importer alone resolves it and retains the reported identity.
            import(request(true), &cancel, &mut interrupt, &mut terminate).await
        }
    } else {
        outcome
    };
    let exit_code = outcome.exit_code;
    let json = cli.json;
    let write = move || -> std::io::Result<()> {
        // Use an owned descriptor so the pending write has no shared stdout
        // buffer or lock for process-exit cleanup to flush or acquire.
        let mut output = std::fs::File::from(std::io::stdout().as_fd().try_clone_to_owned()?);
        if !json {
            // Source paths and names are untrusted terminal text.
            writeln!(output, "{}", outcome.detail.escape_debug())?;
        }
        write_outcome(&mut output, &outcome)
    };
    finish(exit_code, write, &cancel, &mut interrupt, &mut terminate).await
}

/// Write the outcome, and end at once on a signal even if the output is blocked.
async fn finish(
    exit_code: u8,
    write: impl FnOnce() -> std::io::Result<()> + Send + 'static,
    cancel: &AtomicBool,
    interrupt: &mut Signal,
    terminate: &mut Signal,
) -> ExitCode {
    let write = tokio::task::spawn_blocking(write);
    tokio::select! {
        biased;
        // The importer has joined and released its guards. Exiting directly
        // also skips Tokio shutdown, which would wait for the output worker.
        _ = stop(cancel, interrupt, terminate) => std::process::exit(exit_code.into()),
        result = write => match result {
            Ok(Ok(())) => ExitCode::from(exit_code),
            _ => ExitCode::from(1),
        },
    }
}

/// The private route: a regular file goes to the held archive session and a
/// directory to [`run`], unchanged. No command reaches it: `orch import` calls
/// [`run`] until stopped archive import is admitted.
#[cfg(target_os = "linux")]
#[allow(
    dead_code,
    reason = "archive selection has no public caller until stopped archive import is admitted"
)]
async fn route(cli: &crate::tree::Cli, args: &ImportCmd, cwd: &Path) -> ExitCode {
    let environment = Environment {
        home: std::env::var_os("HOME").map(PathBuf::from),
        data_home: std::env::var_os("ORCH_DATA_HOME").map(PathBuf::from),
        data_dir: std::env::var_os("ORCH_DATA_DIR").map(PathBuf::from),
        tmp_dir: std::env::temp_dir(),
        socket: std::env::var_os("ORCH_SOCKET").map(PathBuf::from),
        agent_context: std::env::var_os("ORCH_TASK_ID").is_some()
            || std::env::var_os("ORCH_AGENT_ID").is_some(),
    };
    let format = StructuredFormat::from_flags(cli.json, cli.yaml);
    let request = match select_route(cli, args, cwd, environment).await {
        Routed::Offline => return run(cli, args, cwd).await,
        Routed::Archive(request) => request,
        Routed::Refused(refusal) => return report_archive(format, &refusal),
    };
    let (Ok(mut interrupt), Ok(mut terminate)) = (
        signal(SignalKind::interrupt()),
        signal(SignalKind::terminate()),
    ) else {
        eprintln!("cannot install import signal handlers");
        return ExitCode::from(2);
    };
    let cancel = Arc::new(AtomicBool::new(false));
    let observed = cancel.clone();
    let operation = tokio::task::spawn_blocking(move || {
        let runtime = tokio::runtime::Handle::current();
        disclose_and_import(
            request,
            format,
            &mut std::io::stdout(),
            &mut |cancel| runtime.block_on(consent::confirm_archive(cancel)),
            &observed,
        )
    });
    tokio::pin!(operation);
    // A signal asks the session to stop. It is still awaited, so that it
    // releases its locks or leaves its marker before the process ends.
    let joined = tokio::select! {
        joined = &mut operation => joined,
        _ = stop(&cancel, &mut interrupt, &mut terminate) => operation.await,
    };
    let Ok(outcome) = joined else {
        eprintln!("offline import worker failed; write outcome unknown");
        return ExitCode::from(1);
    };
    let exit_code = outcome.exit_code;
    let write = move || {
        let (mut stdout, mut stderr) = (std::io::stdout(), std::io::stderr());
        write_archive_report(format, &outcome, &mut stdout, &mut stderr)
    };
    finish(exit_code, write, &cancel, &mut interrupt, &mut terminate).await
}

/// A refusal before the signal handlers are installed.
#[cfg(target_os = "linux")]
fn report_archive(
    format: Option<StructuredFormat>,
    outcome: &orch_daemon::ImportOutcome,
) -> ExitCode {
    let (mut stdout, mut stderr) = (std::io::stdout(), std::io::stderr());
    match write_archive_report(format, outcome, &mut stdout, &mut stderr) {
        Ok(()) => ExitCode::from(outcome.exit_code),
        Err(_) => ExitCode::from(1),
    }
}

/// A structured stdout stays the one document of the preview, so the outcome
/// goes to stderr beside it, as it does for a failure. It is the envelope for
/// `--json` and text otherwise.
#[cfg(target_os = "linux")]
fn write_archive_report(
    format: Option<StructuredFormat>,
    outcome: &orch_daemon::ImportOutcome,
    stdout: &mut impl Write,
    stderr: &mut impl Write,
) -> std::io::Result<()> {
    if format == Some(StructuredFormat::Json) {
        write_outcome(stderr, outcome)
    } else if format.is_none() && outcome.exit_code == 0 {
        write_archive_text(stdout, outcome)
    } else {
        write_archive_text(stderr, outcome)
    }
}

#[cfg(target_os = "linux")]
fn write_archive_text(
    output: &mut impl Write,
    outcome: &orch_daemon::ImportOutcome,
) -> std::io::Result<()> {
    writeln!(output, "{}", outcome.detail.escape_debug())?;
    // R31: the owner is told when no lock kept 1.0 out.
    if outcome.procedural_exclusion {
        writeln!(
            output,
            "The project has no .daemon-owner.lock: 1.0 was kept out by procedure, not by a lock."
        )?;
    }
    output.flush()
}

/// What the CLI reads from its environment before it enters the archive route.
#[cfg(target_os = "linux")]
#[derive(Default)]
struct Environment {
    home: Option<PathBuf>,
    data_home: Option<PathBuf>,
    data_dir: Option<PathBuf>,
    tmp_dir: PathBuf,
    socket: Option<PathBuf>,
    /// `ORCH_TASK_ID` or `ORCH_AGENT_ID` is set.
    agent_context: bool,
}

#[cfg(target_os = "linux")]
enum Routed {
    /// [`run`] answers it.
    Offline,
    Archive(orch_daemon::ArchiveImportRequest),
    Refused(orch_daemon::ImportOutcome),
}

/// Which of the two importers the command line names.
#[cfg(target_os = "linux")]
async fn select_route(
    cli: &crate::tree::Cli,
    args: &ImportCmd,
    cwd: &Path,
    environment: Environment,
) -> Routed {
    // What [`run`] refuses before it looks at a source stays its refusal, so
    // that the order and the streams are the same ones.
    if single_selection(&args.memory_limit_bytes).is_err()
        || (environment.home.is_none() && environment.data_home.is_none())
        || cli.agent.is_some()
        || environment.agent_context
    {
        return Routed::Offline;
    }
    let archive = match select_source(args, cwd).await {
        Ok(source::ImportSource::Legacy { .. }) => return Routed::Offline,
        Ok(source::ImportSource::Archive { path }) => path,
        Err(refusal) => return Routed::Refused(refusal),
    };
    match archive_request(cli, args, cwd, archive, environment) {
        Ok(request) => Routed::Archive(request),
        Err(refusal) => Routed::Refused(refusal),
    }
}

/// The owner's request. The destination is the project that the command runs in;
/// the archive chooses none of it.
#[cfg(target_os = "linux")]
fn archive_request(
    cli: &crate::tree::Cli,
    args: &ImportCmd,
    cwd: &Path,
    archive: PathBuf,
    environment: Environment,
) -> Result<orch_daemon::ArchiveImportRequest, orch_daemon::ImportOutcome> {
    if cli.agent.is_some() {
        return Err(refusal("import is owner-only"));
    }
    let data_home = environment
        .data_home
        .or_else(|| environment.home.map(|p| p.join(".orchestry/daemons")))
        .ok_or_else(|| refusal("import needs HOME or ORCH_DATA_HOME"))?;
    Ok(orch_daemon::ArchiveImportRequest {
        archive,
        place: orch_daemon::OfflinePlace {
            project: cwd.to_owned(),
            data_home,
            data_dir: environment.data_dir,
            tmp_dir: environment.tmp_dir,
            socket: environment.socket,
        },
        yes: args.yes,
        assume_stopped: args.assume_stopped.clone(),
    })
}

#[cfg(target_os = "linux")]
const NO_TERMINAL: &str = "no terminal to confirm at";

/// The session, with the restore's typed preview in front of its one question.
/// `ask` answers that question once the whole preview is written; `None` says
/// that there is no terminal to ask at.
#[cfg(target_os = "linux")]
fn disclose_and_import(
    request: orch_daemon::ArchiveImportRequest,
    format: Option<StructuredFormat>,
    output: &mut dyn Write,
    ask: &mut dyn FnMut(&AtomicBool) -> Option<bool>,
    cancel: &AtomicBool,
) -> orch_daemon::ImportOutcome {
    let mut disclosure = Disclosure::new(PreviewWriter::new(output, format));
    let mut unasked = false;
    let mut outcome = orch_daemon::import_archive_stopped(
        request,
        &mut |preview| {
            if !matches!(preview, RestorePreview::Question) {
                return disclosure.take(preview);
            }
            disclosure.shown()?;
            ask(cancel).ok_or_else(|| {
                unasked = true;
                std::io::Error::other(NO_TERMINAL)
            })
        },
        cancel,
    );
    // R78. The session reports anything that went wrong after the question,
    // such as a scratch cleanup, behind this cause: that report and its status
    // stand.
    if unasked && outcome.detail.ends_with(NO_TERMINAL) {
        outcome.exit_code = 2;
        outcome.detail = format!("{NO_TERMINAL}: --yes is needed");
    }
    outcome
}

fn refusal(detail: &str) -> orch_daemon::ImportOutcome {
    orch_daemon::ImportOutcome {
        exit_code: 2,
        report_json: "null".into(),
        imported: 0,
        unfinished: false,
        procedural_exclusion: false,
        detail: detail.into(),
    }
}

async fn stop(cancel: &AtomicBool, interrupt: &mut Signal, terminate: &mut Signal) {
    tokio::select! {
        _ = interrupt.recv() => {}
        _ = terminate.recv() => {}
    }
    cancel.store(true, Ordering::Relaxed);
}

async fn import(
    request: orch_daemon::ImportRequest,
    cancel: &Arc<AtomicBool>,
    interrupt: &mut Signal,
    terminate: &mut Signal,
) -> orch_daemon::ImportOutcome {
    // A signal queued at the end of the question must not start another worker.
    tokio::select! {
        biased;
        _ = stop(cancel, interrupt, terminate) => return refusal("cancelled before import started"),
        _ = std::future::ready(()) => {}
    }
    let operation = orch_daemon::import_offline(request, cancel.clone());
    tokio::pin!(operation);
    tokio::select! {
        answer = &mut operation => answer,
        _ = stop(cancel, interrupt, terminate) => operation.await,
    }
}

/// The facade already serialized the report. Validate without constructing its
/// tree, then stream the envelope so output does not clone the report's live set.
fn write_outcome(
    output: &mut impl std::io::Write,
    outcome: &orch_daemon::ImportOutcome,
) -> std::io::Result<()> {
    let report = if serde_json::from_str::<ReportSyntax>(&outcome.report_json).is_ok() {
        outcome.report_json.as_str()
    } else {
        "null"
    };
    output.write_all(b"{\"preflight\":")?;
    output.write_all(report.as_bytes())?;
    write!(
        output,
        ",\"imported\":{},\"unfinished\":{},\"procedural_exclusion\":{},\"detail\":",
        outcome.imported, outcome.unfinished, outcome.procedural_exclusion,
    )?;
    serde_json::to_writer(&mut *output, &outcome.detail)?;
    if let Some(refusal) = memory_refusal(report) {
        output.write_all(b",\"memory_budget\":")?;
        serde_json::to_writer(&mut *output, &refusal)?;
    }
    writeln!(output, ",\"exit_code\":{}}}", outcome.exit_code)
}

/// The `memory_budget` member the importer adds to the report text when the selected
/// budget refused work (`limit`, `observed`, `mechanism`, `phase`, `path`), so the
/// outcome type carries nothing else. Read after `ReportSyntax` accepted the text,
/// so the member is small and bounded; any other member is skipped, not retained.
fn memory_refusal(report: &str) -> Option<serde_json::Value> {
    #[derive(serde::Deserialize)]
    struct Lift {
        memory_budget: Option<serde_json::Value>,
    }
    serde_json::from_str::<Lift>(report).ok()?.memory_budget
}

/// Unlike IgnoredAny, deserialize_any checks numeric ranges and recursion just
/// as Value does. Strings are borrowed or use the deserializer's reusable scratch;
/// maps and arrays retain no per-entry allocations here.
struct ReportSyntax;

impl<'de> serde::Deserialize<'de> for ReportSyntax {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct SyntaxVisitor;
        impl<'de> serde::de::Visitor<'de> for SyntaxVisitor {
            type Value = ReportSyntax;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON report")
            }

            fn visit_unit<E: serde::de::Error>(self) -> Result<ReportSyntax, E> {
                Ok(ReportSyntax)
            }
            fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<ReportSyntax, E> {
                Ok(ReportSyntax)
            }
            fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<ReportSyntax, E> {
                Ok(ReportSyntax)
            }
            fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<ReportSyntax, E> {
                Ok(ReportSyntax)
            }
            fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<ReportSyntax, E> {
                Ok(ReportSyntax)
            }
            fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<ReportSyntax, E> {
                Ok(ReportSyntax)
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut sequence: A,
            ) -> Result<ReportSyntax, A::Error> {
                while sequence.next_element::<ReportSyntax>()?.is_some() {}
                Ok(ReportSyntax)
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<ReportSyntax, A::Error> {
                while map.next_key::<ReportSyntax>()?.is_some() {
                    map.next_value::<ReportSyntax>()?;
                }
                Ok(ReportSyntax)
            }
        }
        deserializer.deserialize_any(SyntaxVisitor)
    }
}

#[cfg(test)]
mod tests {
    use super::source::ImportSource;
    use super::*;

    fn outcome(report: &str) -> orch_daemon::ImportOutcome {
        orch_daemon::ImportOutcome {
            report_json: report.into(),
            imported: u64::MAX,
            unfinished: true,
            procedural_exclusion: false,
            detail: "source \"quoted\"\n\u{1b} 界".into(),
            exit_code: 2,
        }
    }

    #[test]
    fn streamed_outcome_preserves_fields_and_report_fallback() {
        for report in [
            r#"{"notes":{"listed":[{"path":".orchestry/a\nb","detail":"界"}]},"n":18446744073709551615}"#,
            r#"[null,true,false,-1,0,1.25,[],{}]"#,
            r#""escaped\ttext""#,
            "null",
            "{",
            "{} {}",
            "1e400",
            r#"{"a":1,}"#,
            r#"{"a":"\ud800"}"#,
        ] {
            let outcome = outcome(report);
            let mut bytes = Vec::new();
            write_outcome(&mut bytes, &outcome).unwrap();
            let actual: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            let parsed = serde_json::from_str::<serde_json::Value>(report)
                .unwrap_or(serde_json::Value::Null);
            assert_eq!(
                actual,
                serde_json::json!({
                    "preflight": parsed, "imported": outcome.imported,
                    "unfinished": outcome.unfinished,
                    "procedural_exclusion": outcome.procedural_exclusion,
                    "detail": outcome.detail, "exit_code": outcome.exit_code,
                }),
                "{report}"
            );
            assert_eq!(bytes.last(), Some(&b'\n'));
        }
        let too_deep = format!("{}null{}", "[".repeat(200), "]".repeat(200));
        assert!(serde_json::from_str::<ReportSyntax>(&too_deep).is_err());
    }

    fn parse(args: &[&str]) -> Result<ImportCmd, clap::Error> {
        use clap::Parser;
        let argv = ["orch", "import"].into_iter().chain(args.iter().copied());
        match crate::tree::Cli::try_parse_from(argv)?.command {
            Some(crate::tree::Command::Import(cmd)) => Ok(cmd),
            _ => unreachable!("the import subcommand was named"),
        }
    }

    fn selected(args: &[&str]) -> Result<Option<String>, ()> {
        single_selection(&parse(args).unwrap().memory_limit_bytes)
    }

    #[tokio::test]
    async fn selects_a_regular_export_and_preserves_legacy_resume() {
        let root = tempfile::tempdir().expect("create an isolated import fixture");
        let legacy = root.path().join("legacy");
        let archive = root.path().join("export");
        std::fs::create_dir(&legacy).expect("create the legacy source directory");
        std::fs::write(&archive, b"synthetic archive bytes").expect("write the regular file");
        let legacy_alias = root.path().join("legacy-alias");
        std::os::unix::fs::symlink("legacy", &legacy_alias)
            .expect("create a legacy directory alias");
        let relative_archive = parse(&["--from", "export"]).expect("parse an archive import");
        assert_eq!(
            select_source(&relative_archive, root.path())
                .await
                .map_err(|refusal| refusal.detail)
                .expect("select the archive"),
            ImportSource::Archive { path: archive }
        );
        let explicit_legacy =
            parse(&["--from", "legacy", "--resume"]).expect("parse legacy resume");
        let aliased_legacy =
            parse(&["--from", "legacy-alias", "--resume"]).expect("parse an aliased legacy resume");
        let implicit_legacy = parse(&["--resume"]).expect("parse implicit legacy resume");
        for (args, cwd, expected) in [
            (&explicit_legacy, root.path(), &legacy),
            (&aliased_legacy, root.path(), &legacy_alias),
            (&implicit_legacy, legacy.as_path(), &legacy),
        ] {
            assert_eq!(
                select_source(args, cwd)
                    .await
                    .map_err(|refusal| refusal.detail)
                    .expect("select the legacy directory"),
                ImportSource::Legacy {
                    path: expected.clone(),
                    resume: true
                }
            );
        }
    }

    #[tokio::test]
    async fn resume_is_refused_for_an_export_file_before_writes() {
        let root = tempfile::tempdir().expect("create an isolated import fixture");
        let archive = root.path().join("export");
        let destination = root.path().join("destination");
        std::fs::write(&archive, b"synthetic archive bytes").expect("write the regular file");
        std::fs::create_dir(&destination).expect("create the synthetic destination");
        for flags in [&[][..], &["--yes"], &["--dry-run"]] {
            let mut argv = vec!["--from", "export", "--resume"];
            argv.extend_from_slice(flags);
            let args = parse(&argv).expect("parse archive resume");
            let refusal = select_source(&args, root.path())
                .await
                .expect_err("archive resume must not select an offline worker");
            assert_eq!(refusal.exit_code, 2);
            assert_eq!(refusal.detail, "archive import does not support --resume");
            assert_eq!(refusal.imported, 0);
            assert!(!refusal.unfinished);
        }
        assert_eq!(
            std::fs::read(&archive).expect("read back the archive"),
            b"synthetic archive bytes"
        );
        assert_eq!(
            std::fs::read_dir(&destination)
                .expect("read the destination")
                .count(),
            0
        );
        assert_eq!(
            std::fs::read_dir(root.path())
                .expect("read the fixture root")
                .count(),
            2
        );
    }

    #[tokio::test]
    async fn refuses_an_archive_symlink_without_selecting_a_route() {
        let root = tempfile::tempdir().expect("create an isolated import fixture");
        let archive = root.path().join("export");
        std::fs::write(&archive, b"synthetic archive bytes").expect("write the regular file");
        std::os::unix::fs::symlink("export", root.path().join("alias")).expect("create the link");
        for path in ["alias", "alias/"] {
            let args = parse(&["--from", path]).expect("parse a linked source");
            let refusal = select_source(&args, root.path())
                .await
                .expect_err("a link to an archive must not reach either importer");
            assert_eq!(refusal.exit_code, 2);
        }
        assert_eq!(
            std::fs::read(&archive).expect("read back the archive"),
            b"synthetic archive bytes"
        );
        assert_eq!(
            std::fs::read_link(root.path().join("alias")).expect("read back the link"),
            Path::new("export")
        );
    }

    #[test]
    fn the_memory_limit_argument_is_one_optional_value_for_every_mode() {
        assert_eq!(selected(&[]), Ok(None));
        for modes in [&[][..], &["--dry-run"][..], &["--resume"][..]] {
            let mut args = vec!["--memory-limit-bytes", "4096"];
            args.extend_from_slice(modes);
            assert_eq!(selected(&args), Ok(Some("4096".into())));
        }
    }

    #[test]
    fn every_other_shape_reaches_the_importer_or_the_repeat_refusal_never_a_parse_error() {
        // Attached and spaced values, leading zeroes and a sign are all raw text for
        // the importer's parser; the CLI forwards them untouched.
        for (args, text) in [
            (&["--memory-limit-bytes=4096"][..], "4096"),
            (&["--memory-limit-bytes", "0001073741824"], "0001073741824"),
            (&["--memory-limit-bytes", "-1"], "-1"),
            (&["--memory-limit-bytes", "-0"], "-0"),
            (&["--memory-limit-bytes", "-1.5"], "-1.5"),
            (&["--memory-limit-bytes=-1"], "-1"),
            (&["--memory-limit-bytes", "abc"], "abc"),
            (&["--memory-limit-bytes="], ""),
            (&["--memory-limit-bytes", ""], ""),
            // No value at the end, or before a name that is not a value, is empty text.
            (&["--memory-limit-bytes"], ""),
        ] {
            assert_eq!(selected(args), Ok(Some(text.into())), "{args:?}");
        }
        // A value is accepted next to any switch, in either order.
        for args in [
            &["--yes", "--memory-limit-bytes", "4096", "--dry-run"][..],
            &["--memory-limit-bytes", "4096", "--yes"],
            &[
                "--assume-stopped",
                "run_x",
                "--memory-limit-bytes=4096",
                "--yes",
            ],
        ] {
            assert_eq!(selected(args), Ok(Some("4096".into())), "{args:?}");
        }
        let cmd = parse(&["--yes", "--memory-limit-bytes", "4096", "--dry-run"]).unwrap();
        assert!(cmd.yes && cmd.dry_run && !cmd.resume);
        // A switch after a missing value stays a switch; it is not swallowed as the value.
        let cmd = parse(&["--memory-limit-bytes", "--dry-run"]).unwrap();
        assert_eq!(cmd.memory_limit_bytes, [""]);
        assert!(cmd.dry_run);
        let cmd = parse(&["--memory-limit-bytes", "--assume-stopped", "run_x"]).unwrap();
        assert_eq!(
            (cmd.memory_limit_bytes, cmd.assume_stopped),
            ([String::new()].into(), ["run_x".to_owned()].into())
        );
        // Repeats are the CLI's own refusal, whatever the values or the switches between.
        for args in [
            &["--memory-limit-bytes", "1", "--memory-limit-bytes", "2"][..],
            &[
                "--memory-limit-bytes",
                "4096",
                "--memory-limit-bytes",
                "4096",
            ],
            &["--memory-limit-bytes=4096", "--memory-limit-bytes=4096"],
            &[
                "--memory-limit-bytes",
                "4096",
                "--yes",
                "--memory-limit-bytes",
                "4096",
            ],
            &["--memory-limit-bytes", "--memory-limit-bytes", "4096"],
            &[
                "--memory-limit-bytes",
                "4096",
                "--memory-limit-bytes",
                "abc",
            ],
        ] {
            assert_eq!(selected(args), Err(()), "{args:?}");
        }
    }

    #[test]
    fn an_unrelated_parse_error_is_still_a_parse_error() {
        use clap::error::ErrorKind;
        for args in [
            &["--bogus"][..],
            &["--memory-limit-bytes", "4096", "--bogus"],
            &["--memory-limit-bytes", "--bogus"],
            &["--memory-limit-bytes", "-abc"],
            &["--from"],
        ] {
            assert!(parse(args).is_err(), "{args:?}");
        }
        assert_eq!(
            parse(&["--bogus"]).unwrap_err().kind(),
            ErrorKind::UnknownArgument
        );
    }

    #[test]
    fn the_help_states_units_range_default_and_refusal_behaviour() {
        use clap::CommandFactory;
        let mut command = crate::tree::Cli::command();
        let import = command.find_subcommand_mut("import").unwrap();
        let help = import.render_long_help().to_string();
        for needed in [
            "--memory-limit-bytes",
            "bytes",
            "9223372036854775807",
            "1073741824",
            "exits 2",
            "exits 1",
            "never run over",
        ] {
            assert!(help.contains(needed), "{needed} missing from:\n{help}");
        }
    }

    #[test]
    fn a_memory_refusal_is_lifted_beside_the_report_and_only_when_present() {
        let refusal =
            r#"{"limit":1,"observed":"2","mechanism":"orch","phase":"post_write","path":""}"#;
        let with_report = format!(r#"{{"counts":{{}},"memory_budget":{refusal}}}"#);
        for report in [
            with_report.as_str(),
            &format!(r#"{{"memory_budget":{refusal}}}"#),
        ] {
            let mut bytes = Vec::new();
            write_outcome(&mut bytes, &outcome(report)).unwrap();
            let actual: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(
                actual["memory_budget"],
                serde_json::from_str::<serde_json::Value>(refusal).unwrap()
            );
            assert_eq!(
                actual["preflight"]["memory_budget"],
                actual["memory_budget"]
            );
            assert_eq!(actual["exit_code"], 2);
        }
        for report in ["null", r#"{"counts":{}}"#, r#"{"memory_budget":null}"#, "{"] {
            let mut bytes = Vec::new();
            write_outcome(&mut bytes, &outcome(report)).unwrap();
            assert!(
                serde_json::from_slice::<serde_json::Value>(&bytes)
                    .unwrap()
                    .get("memory_budget")
                    .is_none(),
                "{report}"
            );
        }
    }

    #[test]
    fn outcome_writes_existing_report_slice_and_propagates_sink_failure() {
        struct Sink<'a> {
            report: &'a [u8],
            borrowed: bool,
            fail: bool,
        }
        impl std::io::Write for Sink<'_> {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                if self.fail {
                    return Err(std::io::ErrorKind::BrokenPipe.into());
                }
                self.borrowed |= std::ptr::eq(bytes.as_ptr(), self.report.as_ptr())
                    && bytes.len() == self.report.len();
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let outcome = outcome(r#"{"counts":{"tasks":1000}}"#);
        let mut sink = Sink {
            report: outcome.report_json.as_bytes(),
            borrowed: false,
            fail: false,
        };
        write_outcome(&mut sink, &outcome).unwrap();
        assert!(
            sink.borrowed,
            "report must be passed directly to the output sink"
        );
        sink.fail = true;
        assert_eq!(
            write_outcome(&mut sink, &outcome).unwrap_err().kind(),
            std::io::ErrorKind::BrokenPipe
        );
    }

    #[tokio::test]
    async fn an_archive_takes_no_option_of_the_directory_importer() {
        let root = tempfile::tempdir().expect("create an isolated import fixture");
        std::fs::write(root.path().join("export"), b"synthetic archive bytes")
            .expect("write the regular file");
        for (flags, option) in [
            (&["--dry-run"][..], "--dry-run"),
            (&["--dry-run", "--yes"], "--dry-run"),
            (&["--memory-limit-bytes", "4096"], "--memory-limit-bytes"),
            (&["--memory-limit-bytes"], "--memory-limit-bytes"),
        ] {
            let mut argv = vec!["--from", "export"];
            argv.extend_from_slice(flags);
            let args = parse(&argv).expect("parse an ambiguous archive import");
            let refusal = select_source(&args, root.path())
                .await
                .expect_err("the archive route honours neither option");
            assert_eq!(refusal.exit_code, 2);
            assert_eq!(
                refusal.detail,
                format!("archive import does not support {option}")
            );
        }
        assert_eq!(
            std::fs::read_dir(root.path())
                .expect("read the fixture root")
                .count(),
            1
        );
    }

    #[cfg(target_os = "linux")]
    mod archive {
        use super::super::*;
        use orch_core::store::{Caller, Principal};
        use orch_infra::data_dir::confined::ConfinedDir;
        use orch_infra::data_dir::{DataDir, Holder, LockKind};
        use orch_infra::sqlite::{
            ConnectionRole, DeletionExclusion, SqliteStorage, StorageOptions, Synchronous,
            open_connection,
        };
        use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
        use std::sync::Mutex;

        const PROJECT: &str = "synthetic";
        const GENERATION: &str = "Ab_-0Ab_-0Ab_-0Ab_-0z";

        fn private_directory(path: &Path) {
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(path)
                .expect("create a private synthetic directory");
        }

        fn holder() -> Holder {
            Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "2027-01-02T00:00:00Z".into(),
                binary_version: "test".into(),
                executable: "synthetic".into(),
            }
        }

        /// An invented destination, and the product's export of an invented project.
        async fn fixture() -> tempfile::TempDir {
            let root = tempfile::tempdir().expect("an invented project");
            for name in ["home", "project", "project/.orchestry", "out"] {
                private_directory(&root.path().join(name));
            }
            std::fs::write(
                root.path().join("project/.orchestry/.daemon-owner.lock"),
                b"",
            )
            .expect("the 1.0 lock file");
            drop(
                DataDir::acquire(&root.path().join("data"), &holder())
                    .expect("a database-free destination"),
            );

            let source = tempfile::tempdir_in(root.path()).expect("a private source root");
            let data = Arc::new(
                DataDir::acquire(&source.path().join("data"), &holder())
                    .expect("the source data directory"),
            );
            let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
                .expect("the source database opens");
            let writer = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
                .expect("a fixture writer");
            writer
                .execute(
                    "INSERT INTO projects VALUES (?1,?1,'synthetic','active',0,1)",
                    [PROJECT],
                )
                .expect("the project row");
            writer
                .execute(
                    "INSERT INTO daemon_config (key, value, revision) VALUES ('generation', ?1, 1)",
                    [GENERATION],
                )
                .expect("the generation row");
            std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(source.path().join("data/generation"))
                .and_then(|mut file| file.write_all(GENERATION.as_bytes()))
                .expect("the generation file");
            drop(writer);
            let (exporter, workspaces) = (storage.clone(), root.path().to_owned());
            let to = root.path().join("out/export.tar");
            tokio::task::spawn_blocking(move || {
                exporter.export_current_generation(
                    Caller {
                        principal: Principal::Owner {
                            identity: "synthetic".into(),
                        },
                        project: PROJECT.into(),
                    },
                    &DeletionExclusion::default(),
                    move || ConfinedDir::open(&workspaces).map_err(std::io::Error::other),
                    &to,
                    |_| Ok(()),
                )
            })
            .await
            .expect("the export returned")
            .expect("the synthetic project exports");
            storage.close().await.expect("the source closes");
            root
        }

        fn request(root: &Path, archive: &str, yes: bool) -> orch_daemon::ArchiveImportRequest {
            orch_daemon::ArchiveImportRequest {
                archive: root.join(archive),
                place: orch_daemon::OfflinePlace {
                    project: root.join("project"),
                    data_home: root.join("home"),
                    data_dir: Some(root.join("data")),
                    tmp_dir: root.join("out"),
                    socket: None,
                },
                yes,
                assume_stopped: Vec::new(),
            }
        }

        #[derive(Clone, Default)]
        struct Output(Arc<Mutex<Vec<u8>>>);

        impl Write for Output {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().expect("the output").extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        impl Output {
            fn text(&self) -> String {
                String::from_utf8(self.0.lock().expect("the output").clone()).expect("UTF-8")
            }
        }

        /// The outcome, the preview, and the preview as it stood at each question.
        async fn run_route(
            request: orch_daemon::ArchiveImportRequest,
            answer: Option<bool>,
        ) -> (orch_daemon::ImportOutcome, String, Vec<String>) {
            tokio::task::spawn_blocking(move || {
                let mut output = Output::default();
                let seen = output.clone();
                let mut asked = Vec::new();
                let outcome = disclose_and_import(
                    request,
                    Some(StructuredFormat::Json),
                    &mut output,
                    &mut |_| {
                        asked.push(seen.text());
                        answer
                    },
                    &AtomicBool::new(false),
                );
                (outcome, output.text(), asked)
            })
            .await
            .expect("the route returned")
        }

        #[tokio::test]
        async fn the_question_follows_the_whole_typed_preview() {
            let root = fixture().await;
            let (outcome, preview, asked) =
                run_route(request(root.path(), "out/export.tar", false), Some(true)).await;
            assert_eq!(outcome.exit_code, 0, "{}", outcome.detail);
            assert_eq!(asked, std::slice::from_ref(&preview));
            let rows: serde_json::Value =
                serde_json::from_str(&preview).expect("one complete preview document");
            let kinds: Vec<_> = rows
                .as_array()
                .expect("a sequence")
                .iter()
                .map(|row| row["type"].as_str().expect("a typed row"))
                .collect();
            assert_eq!(kinds.first(), Some(&"state"));
            assert!(kinds.contains(&"workspaces") && kinds.contains(&"preapproval"));
            assert!(root.path().join("data/orch.db").is_file());
        }

        #[tokio::test]
        async fn a_refused_consent_publishes_nothing() {
            let root = fixture().await;
            for (answer, exit, detail) in [
                (Some(false), 1, None),
                (None, 2, Some("no terminal to confirm at: --yes is needed")),
            ] {
                let (outcome, _, asked) =
                    run_route(request(root.path(), "out/export.tar", false), answer).await;
                assert_eq!(outcome.exit_code, exit, "{}", outcome.detail);
                assert_eq!(asked.len(), 1);
                if let Some(detail) = detail {
                    assert_eq!(outcome.detail, detail);
                }
                for name in ["data/orch.db", "project/.orch-project", "home/projects"] {
                    assert!(!root.path().join(name).exists(), "{name}");
                }
            }
        }

        #[tokio::test]
        async fn yes_is_not_asked_and_still_shows_the_preview() {
            let root = fixture().await;
            let (outcome, preview, asked) =
                run_route(request(root.path(), "out/export.tar", true), None).await;
            assert_eq!(outcome.exit_code, 0, "{}", outcome.detail);
            assert!(asked.is_empty());
            serde_json::from_str::<serde_json::Value>(&preview).expect("one complete document");
        }

        #[tokio::test]
        async fn a_file_that_is_no_export_is_refused_without_a_directory_import() {
            let root = fixture().await;
            std::fs::write(root.path().join("out/noise"), b"not an export")
                .expect("write the regular file");
            let (outcome, preview, asked) =
                run_route(request(root.path(), "out/noise", true), Some(true)).await;
            assert_ne!(outcome.exit_code, 0);
            assert_eq!(
                (outcome.imported, outcome.report_json.as_str()),
                (0, "null")
            );
            assert!(preview.is_empty() && asked.is_empty(), "{preview}");
            assert!(!root.path().join("data/orch.db").exists());
            assert!(!root.path().join("project/.orch-project").exists());
        }

        #[test]
        fn an_agent_context_and_a_missing_home_are_refused() {
            use clap::Parser;
            let cli = crate::tree::Cli::try_parse_from(["orch", "--agent", "a", "import"])
                .expect("parse an agent context");
            let args = parse_import(&["--from", "export"]);
            let refusal = archive_request(
                &cli,
                &args,
                Path::new("/synthetic/project"),
                PathBuf::from("/synthetic/export"),
                Environment::default(),
            )
            .err()
            .expect("an agent cannot import");
            assert_eq!(
                (refusal.exit_code, refusal.detail.as_str()),
                (2, "import is owner-only")
            );

            let cli = crate::tree::Cli::try_parse_from(["orch", "import"]).expect("parse");
            let refusal = archive_request(
                &cli,
                &args,
                Path::new("/synthetic/project"),
                PathBuf::from("/synthetic/export"),
                Environment::default(),
            )
            .err()
            .expect("no data home");
            assert_eq!(refusal.detail, "import needs HOME or ORCH_DATA_HOME");
        }

        #[tokio::test]
        async fn a_structured_preview_is_the_only_document_on_stdout() {
            for format in [StructuredFormat::Json, StructuredFormat::Yaml] {
                let root = fixture().await;
                let request = request(root.path(), "out/export.tar", true);
                let (stdout, stderr) = tokio::task::spawn_blocking(move || {
                    let (mut stdout, mut stderr) = (Vec::new(), Vec::new());
                    let outcome = disclose_and_import(
                        request,
                        Some(format),
                        &mut stdout,
                        &mut |_| None,
                        &AtomicBool::new(false),
                    );
                    assert_eq!(outcome.exit_code, 0, "{}", outcome.detail);
                    write_archive_report(Some(format), &outcome, &mut stdout, &mut stderr)
                        .expect("write to memory");
                    (stdout, stderr)
                })
                .await
                .expect("the route returned");
                let stdout = String::from_utf8(stdout).expect("UTF-8");
                let stderr = String::from_utf8(stderr).expect("UTF-8");
                let rows: serde_json::Value = match format {
                    StructuredFormat::Json => {
                        serde_json::from_str(&stdout).expect("one JSON document")
                    }
                    StructuredFormat::Yaml => {
                        serde_yaml_ng::from_str(&stdout).expect("one YAML document")
                    }
                };
                let rows = rows.as_array().expect("the preview is a sequence");
                assert!(rows.iter().all(|row| row["type"].is_string()), "{stdout}");
                assert!(stderr.contains("the archive is imported"), "{stderr}");
            }
        }

        #[tokio::test]
        async fn a_failed_scratch_cleanup_survives_the_missing_terminal() {
            let root = fixture().await;
            let scratch = root.path().join("data/archive-recovery");
            let request = request(root.path(), "out/export.tar", false);
            let outcome = tokio::task::spawn_blocking(move || {
                disclose_and_import(
                    request,
                    Some(StructuredFormat::Json),
                    &mut Vec::new(),
                    // An entry that retirement does not know stops the cleanup.
                    &mut |_| {
                        std::fs::write(scratch.join("stray"), b"synthetic")
                            .expect("write into the scratch directory");
                        None
                    },
                    &AtomicBool::new(false),
                )
            })
            .await
            .expect("the route returned");
            assert_eq!(outcome.exit_code, 1, "{}", outcome.detail);
            for part in [
                "no terminal to confirm at",
                "archive import cleanup failed",
                "stray",
            ] {
                assert!(outcome.detail.contains(part), "{}", outcome.detail);
            }
        }

        #[tokio::test]
        async fn run_keeps_its_own_refusals_before_any_look_at_the_source() {
            use clap::Parser;
            let environment = |home: bool, agent_context: bool| Environment {
                home: home.then(|| PathBuf::from("/synthetic/home")),
                agent_context,
                ..Environment::default()
            };
            let repeated = ["--memory-limit-bytes", "1", "--memory-limit-bytes", "2"];
            for (globals, options, home, agent_context) in [
                (&[][..], &repeated[..], true, false),
                (&[], &[], false, false),
                (&["--agent", "a"], &[], true, false),
                (&[], &[], true, true),
            ] {
                let argv = ["orch"]
                    .iter()
                    .chain(globals)
                    .chain(&["import", "--from", "absent"])
                    .chain(options);
                let cli = crate::tree::Cli::try_parse_from(argv).expect("parse");
                let Some(crate::tree::Command::Import(args)) = &cli.command else {
                    unreachable!("the import subcommand was named")
                };
                let routed = select_route(
                    &cli,
                    args,
                    Path::new("/synthetic/project"),
                    environment(home, agent_context),
                )
                .await;
                assert!(
                    matches!(routed, Routed::Offline),
                    "{globals:?} {options:?} home={home} agent_context={agent_context}"
                );
            }
            // With none of them, the source is looked at.
            let cli = crate::tree::Cli::try_parse_from(["orch", "import"]).expect("parse");
            let args = parse_import(&["--from", "absent"]);
            let routed = select_route(
                &cli,
                &args,
                Path::new("/synthetic/project"),
                environment(true, false),
            )
            .await;
            assert!(matches!(
                routed,
                Routed::Refused(refusal) if refusal.detail.starts_with("cannot inspect import source")
            ));
        }

        #[test]
        fn a_procedural_exclusion_is_said_in_text() {
            for procedural in [false, true] {
                let mut outcome = refusal("done \u{1b}");
                outcome.procedural_exclusion = procedural;
                let mut text = Vec::new();
                write_archive_text(&mut text, &outcome).expect("write to memory");
                let text = String::from_utf8(text).expect("UTF-8");
                assert!(text.starts_with("done \\u{1b}\n"), "{text}");
                assert_eq!(text.contains("not by a lock"), procedural, "{text}");
            }
        }

        fn parse_import(args: &[&str]) -> ImportCmd {
            use clap::Parser;
            let argv = ["orch", "import"].into_iter().chain(args.iter().copied());
            match crate::tree::Cli::try_parse_from(argv)
                .expect("parse the import")
                .command
            {
                Some(crate::tree::Command::Import(cmd)) => cmd,
                _ => unreachable!("the import subcommand was named"),
            }
        }
    }
}
