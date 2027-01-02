//! The CLI passes typed offline inputs, signals cancellation and renders output.
use clap::Args;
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

#[allow(
    dead_code,
    reason = "archive selection has no public caller until stopped archive import is admitted"
)]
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
    let write = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
        // Use an owned descriptor so the pending write has no shared stdout
        // buffer or lock for process-exit cleanup to flush or acquire.
        let mut output = std::fs::File::from(std::io::stdout().as_fd().try_clone_to_owned()?);
        if !json {
            // Source paths and names are untrusted terminal text.
            writeln!(output, "{}", outcome.detail.escape_debug())?;
        }
        write_outcome(&mut output, &outcome)
    });
    tokio::select! {
        biased;
        // The importer has joined and released its guards. Exiting directly
        // also skips Tokio shutdown, which would wait for the output worker.
        _ = stop(&cancel, &mut interrupt, &mut terminate) => std::process::exit(exit_code.into()),
        result = write => match result {
            Ok(Ok(())) => ExitCode::from(exit_code),
            _ => ExitCode::from(1),
        },
    }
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
}
