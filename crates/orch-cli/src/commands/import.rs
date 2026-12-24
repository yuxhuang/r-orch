//! The CLI passes typed offline inputs, signals cancellation and renders output.
use clap::Args;
use std::io::Write;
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
    /// Confirm two things: implicit trust of agents when importing an automatic
    /// policy, and each local run named with --assume-stopped whose process or
    /// process group still exists. One --yes does both. It names no run and clears
    /// no refusal.
    #[arg(long)]
    pub yes: bool,
    /// State that a recorded run has ended; give it once for each run. A remote run,
    /// and a local run whose process or process group still exists, is refused
    /// without it; such a local run also needs --yes. Give both again to resume an
    /// unfinished import. No process is stopped: if the run is still working, its
    /// task can be dispatched again and the work done twice.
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
    let stdout = std::io::stdout();
    let mut output = stdout.lock();
    if !cli.json {
        // Source paths and names are untrusted terminal text.
        if writeln!(output, "{}", outcome.detail.escape_debug()).is_err() {
            return ExitCode::from(1);
        }
    }
    if write_outcome(&mut output, &outcome).is_err() {
        return ExitCode::from(1);
    }
    ExitCode::from(outcome.exit_code)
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
