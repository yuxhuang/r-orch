use super::*;
use crate::commands::db::DbSub;
use clap::Parser;
use orch_proto::{error::Execution, frame::RequestId};
use std::num::NonZeroU64;

#[derive(Debug, Parser)]
struct Harness {
    #[command(subcommand)]
    command: DbSub,
}

fn parse(args: &[&str]) -> Result<DbSub, clap::Error> {
    Harness::try_parse_from(["db", "restore"].into_iter().chain(args.iter().copied()))
        .map(|harness| harness.command)
}

#[test]
fn restore_parses_the_offline_forms_without_registering_a_daemon_operation() {
    let command = parse(&[
        "backup",
        "--yes",
        "--stop-runs",
        "--assume-stopped",
        "run_one",
        "--assume-stopped",
        "run_two",
    ])
    .unwrap();
    let request = command.request(RequestId(NonZeroU64::MIN)).unwrap_err();
    assert_eq!(request.execution, Execution::NotExecuted);
    let DbSub::Restore(args) = command else {
        panic!("expected restore");
    };
    assert_eq!(args.backup.as_deref(), Some(std::path::Path::new("backup")));
    assert!(args.yes && args.stop_runs);
    assert_eq!(args.assume_stopped, ["run_one", "run_two"]);

    let DbSub::Restore(args) = parse(&["--continue"]).unwrap() else {
        panic!("expected restore");
    };
    assert!(args.continue_restore);
    let DbSub::Restore(args) = parse(&["--abandon"]).unwrap() else {
        panic!("expected restore");
    };
    assert!(args.abandon);

    for conflict in [
        &[][..],
        &["--yes"],
        &["--continue", "--abandon"],
        &["backup", "--continue"],
        &["backup", "--abandon"],
        &["--continue", "--yes"],
        &["--continue", "--stop-runs"],
        &["--abandon", "--assume-stopped", "run_one"],
    ] {
        assert!(parse(conflict).is_err(), "{conflict:?}");
    }
    assert!(crate::tree::Cli::try_parse_from(["orch", "db", "restore", "backup"]).is_err());
}

#[tokio::test]
async fn offline_restore_refuses_explicit_agent_context_before_resolving_the_project() {
    let root = tempfile::tempdir().expect("create a private restore fixture");
    // The owner reaches project resolution and stops at the absent path,
    // before the backend can open a data directory or probe a socket.
    let project = root.path().join("project");
    let DbSub::Restore(args) =
        parse(&["backup", "--yes"]).expect("parse a valid offline restore request")
    else {
        panic!("expected restore");
    };
    let agent = crate::tree::Cli::try_parse_from(["orch", "--agent", "agt_demo"])
        .expect("parse the explicit agent flag");
    let owner = crate::tree::Cli::try_parse_from(["orch"]).expect("parse the owner context");

    assert_eq!(
        run(&agent, &args, &project).await,
        ExitCode::from(2),
        "the explicit agent must receive the owner-only refusal"
    );
    assert_eq!(
        run(&owner, &args, &project).await,
        ExitCode::from(1),
        "the owner must reach the missing-project error"
    );
    assert_eq!(
        root.path()
            .read_dir()
            .expect("inspect the restore fixture")
            .count(),
        0,
        "neither invocation should create files or directories"
    );
}

fn state(replaced: ReplacedState) -> Preview<'static> {
    Preview::State { replaced }
}

fn warning() -> Preview<'static> {
    Preview::Warning {
        message: HISTORY_WARNING,
    }
}

fn identity(mark: HistoryMark) -> Preview<'static> {
    Preview::Identity {
        id: "identity_demo",
        kind: "service",
        name: "demo",
        mark,
    }
}

fn token<'a>(id: &'a str, mark: HistoryMark) -> Preview<'a> {
    Preview::Token {
        id,
        identity_id: "identity_demo",
        label: Some("example [shortened]"),
        allows_destructive: true,
        expires_at: None,
        mark,
    }
}

#[test]
fn human_preview_lists_complete_ids_and_repeats_the_warning() {
    let id = format!("token_{}-end", "x".repeat(1500));
    let mut output = Vec::new();
    let mut writer = PreviewWriter::new(&mut output, None);
    writer.show(state(ReplacedState::Unreadable)).unwrap();
    writer.show(warning()).unwrap();
    writer.show(identity(HistoryMark::Unknown)).unwrap();
    writer.show(token(&id, HistoryMark::Unknown)).unwrap();
    writer.show(warning()).unwrap();
    let shown = writer.finish().unwrap();
    shown
        .answer(
            false,
            true,
            &mut b"confirm restore\n".as_slice(),
            &mut output,
        )
        .unwrap();
    let text = String::from_utf8(output).unwrap();
    assert_eq!(text.lines().count(), 6);
    assert_eq!(text.lines().nth(1), Some(HISTORY_WARNING));
    assert!(text.contains("Identity \"identity_demo\""));
    assert!(text.contains(&format!("Token \"{id}\" for identity \"identity_demo\"")));
    assert!(text.contains("[shortened]"));
    assert_eq!(text.matches(HistoryMark::Unknown.suffix()).count(), 2);
    assert!(text.ends_with(&format!("{HISTORY_WARNING}\nType {PHRASE:?} to proceed: ")));
}

#[test]
fn structured_preview_preserves_ids_states_and_marks() {
    for format in [StructuredFormat::Json, StructuredFormat::Yaml] {
        for (replaced, mark, state_text, mark_text) in [
            (
                ReplacedState::Read,
                HistoryMark::DisabledOrRevoked,
                "read",
                "disabled_or_revoked",
            ),
            (
                ReplacedState::Absent,
                HistoryMark::Unmarked,
                "absent",
                "unmarked",
            ),
            (
                ReplacedState::Unreadable,
                HistoryMark::Unknown,
                "unreadable",
                "unknown",
            ),
        ] {
            let mut output = Vec::new();
            let mut writer = PreviewWriter::new(&mut output, Some(format));
            writer.show(state(replaced)).unwrap();
            let unknown = replaced == ReplacedState::Unreadable;
            if unknown {
                writer.show(warning()).unwrap();
            }
            writer.show(identity(mark)).unwrap();
            writer.show(token("token_full", mark)).unwrap();
            if unknown {
                writer.show(warning()).unwrap();
            }
            writer.finish().unwrap();

            let decoded: serde_json::Value = match format {
                StructuredFormat::Json => serde_json::from_slice(&output).unwrap(),
                StructuredFormat::Yaml => serde_yaml_ng::from_slice(&output).unwrap(),
            };
            let entries = decoded.as_array().unwrap();
            assert_eq!(entries.len(), if unknown { 5 } else { 3 });
            assert_eq!(entries[0]["replaced"], state_text);
            let offset = 1 + usize::from(unknown);
            assert_eq!(entries[offset]["id"], "identity_demo");
            assert_eq!(entries[offset]["mark"], mark_text);
            let token = &entries[offset + 1];
            assert_eq!(token["id"], "token_full");
            assert_eq!(token["identity_id"], "identity_demo");
            assert_eq!(token["mark"], mark_text);
            assert_eq!(token["allows_destructive"], true);
            assert_eq!(token.as_object().unwrap().len(), 7);
            if unknown {
                assert_eq!(entries[1]["message"], HISTORY_WARNING);
                assert_eq!(entries[4]["message"], HISTORY_WARNING);
            }
        }
    }
}

#[test]
fn text_fields_cannot_drive_the_terminal() {
    let mut output = Vec::new();
    let mut writer = PreviewWriter::new(&mut output, None);
    writer.show(state(ReplacedState::Read)).unwrap();
    writer
        .show(token("token_\n\x1b\u{202e}", HistoryMark::Unmarked))
        .unwrap();
    writer.finish().unwrap();
    let text = String::from_utf8(output).unwrap();
    assert_eq!(text.lines().count(), 2);
    for control in ['\x1b', '\u{202e}'] {
        assert!(!text.contains(control));
    }
}

#[test]
fn missing_or_inconsistent_preview_cannot_reach_consent() {
    let mut output = Vec::new();
    assert!(PreviewWriter::new(&mut output, None).finish().is_err());

    let mut writer = PreviewWriter::new(&mut output, None);
    writer.show(state(ReplacedState::Unreadable)).unwrap();
    writer.show(warning()).unwrap();
    assert!(writer.finish().is_err());

    let mut writer = PreviewWriter::new(&mut output, None);
    writer.show(state(ReplacedState::Unreadable)).unwrap();
    writer.show(warning()).unwrap();
    assert!(writer.show(identity(HistoryMark::Unmarked)).is_err());
    assert!(writer.show(warning()).is_err());
    assert!(writer.finish().is_err());

    let mut writer = PreviewWriter::new(&mut output, None);
    writer.show(state(ReplacedState::Read)).unwrap();
    assert!(writer.show(state(ReplacedState::Absent)).is_err());
    assert!(writer.finish().is_err());
}

struct BrokenOutput;

impl Write for BrokenOutput {
    fn write(&mut self, _: &[u8]) -> io::Result<usize> {
        Err(io::ErrorKind::BrokenPipe.into())
    }

    fn flush(&mut self) -> io::Result<()> {
        Err(io::ErrorKind::BrokenPipe.into())
    }
}

struct BrokenFlush;

impl Write for BrokenFlush {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Err(io::ErrorKind::BrokenPipe.into())
    }
}

#[test]
fn write_and_flush_failures_block_consent() {
    let mut broken_output = BrokenOutput;
    let mut writer = PreviewWriter::new(&mut broken_output, None);
    assert!(writer.show(state(ReplacedState::Read)).is_err());
    assert!(writer.finish().is_err());

    let mut broken_flush = BrokenFlush;
    let mut writer = PreviewWriter::new(&mut broken_flush, None);
    writer.show(state(ReplacedState::Read)).unwrap();
    assert!(writer.finish().is_err());

    let mut output = io::sink();
    let mut input = b"confirm restore\n".as_slice();
    assert!(matches!(
        shown(&mut output).answer(false, true, &mut input, &mut BrokenFlush),
        Err(Refusal::Terminal)
    ));
    assert_eq!(input, b"confirm restore\n");
}

fn shown(output: &mut dyn Write) -> ShownPreview {
    let mut writer = PreviewWriter::new(output, None);
    writer.show(state(ReplacedState::Read)).unwrap();
    writer.finish().unwrap()
}

#[test]
fn only_exact_affirmative_answers_at_a_terminal_are_accepted() {
    let mut output = io::sink();
    for mut answer in [b"confirm restore\n".as_slice(), b"confirm restore\r\n"] {
        assert_eq!(
            shown(&mut output)
                .answer(false, true, &mut answer, &mut io::sink())
                .unwrap(),
            Answer::Typed,
        );
    }
    for mut answer in [
        b"".as_slice(),
        b"no\n",
        b"yes\n",
        b"confirm restore",
        b" confirm restore\n",
        b"confirm restore \n",
        b"CONFIRM RESTORE\n",
        b"confirm restore\0\n",
    ] {
        assert!(matches!(
            shown(&mut output).answer(false, true, &mut answer, &mut io::sink()),
            Err(Refusal::Declined)
        ));
    }

    let mut input = b"confirm restore\n".as_slice();
    let mut prompt = Vec::new();
    let error = shown(&mut output)
        .answer(false, false, &mut input, &mut prompt)
        .unwrap_err();
    assert_eq!(error.exit_code(), 2);
    assert_eq!(
        shown(&mut output)
            .answer(true, false, &mut input, &mut prompt)
            .unwrap(),
        Answer::Flag
    );
    assert_eq!(input, b"confirm restore\n");
    assert!(prompt.is_empty());
}

#[test]
fn answer_read_is_bounded_and_errors_are_refused() {
    let mut output = io::sink();
    let mut input = io::BufReader::new(io::repeat(b'x'));
    assert!(matches!(
        shown(&mut output).answer(false, true, &mut input, &mut io::sink()),
        Err(Refusal::Declined)
    ));
    assert_eq!(input.buffer().len(), input.capacity() - PHRASE.len() - 3);

    struct Unreadable;
    impl Read for Unreadable {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::ErrorKind::BrokenPipe.into())
        }
    }
    let mut input = io::BufReader::new(Unreadable);
    assert!(matches!(
        shown(&mut output).answer(false, true, &mut input, &mut io::sink()),
        Err(Refusal::Terminal)
    ));
}

fn held(finishes: Vec<HeldFinish>, failed_check: u64, unreadable: u64) -> HeldFinishes {
    HeldFinishes::Listed {
        finishes,
        failed_check,
        unreadable,
    }
}

fn several() -> HeldFinishes {
    let finish = |run: &str, effect| HeldFinish {
        project: "demo".into(),
        run: run.into(),
        effect,
    };
    held(
        vec![
            finish(
                "run_one",
                HeldEffect::TaskCancelled {
                    task: "tsk_one".into(),
                },
            ),
            finish("run\u{1b}two", HeldEffect::Absent),
        ],
        1,
        2,
    )
}

/// The disclosure's held finishes and the report's, each as its text.
fn prompt_and_report(found: &HeldFinishes, format: Option<StructuredFormat>) -> (String, String) {
    let mut prompt = Vec::new();
    let mut writer = PreviewWriter::new(&mut prompt, format);
    writer.show(state(ReplacedState::Read)).unwrap();
    writer
        .show(Preview::Workspaces {
            names: &[],
            trust: TRUST,
            risk: RISK,
        })
        .unwrap();
    writer
        .show(row(RestorePreview::HeldFinishes(found)).unwrap())
        .unwrap();
    writer.finish().unwrap();
    let mut written = Vec::new();
    let outcome = RestoreOutcome {
        exit_code: 0,
        detail: "the restore is in place".into(),
        lineage: None,
        generation: None,
        pre_restore: Some("pre-restore-synthetic".into()),
        ended_leases: None,
        held_finishes: Some(found.clone()),
    };
    report(&outcome, true, &mut written).expect("a written report");
    (
        String::from_utf8(prompt).unwrap(),
        String::from_utf8(written).unwrap(),
    )
}

#[test]
fn no_held_finish_reads_the_same_before_consent_and_in_the_report() {
    let (prompt, report) = prompt_and_report(&held(Vec::new(), 0, 0), None);
    assert!(prompt.ends_with("\n0 held finishes\n"), "{prompt}");
    assert!(report.contains("\n0 held finishes\n"), "{report}");
}

/// A continuation lists what it finds at that time. The form that ran says so,
/// not the absence of a count.
#[test]
fn only_a_continuation_labels_its_held_finishes_as_recomputed() {
    let label = "recomputed from the replaced spool";
    for (continued, ended_leases) in [(true, None), (false, Some(1)), (false, None)] {
        let outcome = RestoreOutcome {
            exit_code: 0,
            detail: "the restore is in place".into(),
            lineage: None,
            generation: None,
            pre_restore: Some("pre-restore-synthetic".into()),
            ended_leases,
            held_finishes: Some(several()),
        };
        let mut written = Vec::new();
        report(&outcome, continued, &mut written).expect("a written report");
        let written = String::from_utf8(written).expect("a text report");
        assert_eq!(written.contains(label), continued, "{written}");
    }
}

#[test]
fn held_finishes_are_listed_with_their_effects_and_counts_in_both_places() {
    let (prompt, report) = prompt_and_report(&several(), None);
    let listing = "5 held finishes; the restore applies none of them\n  \
                   run \"run_one\" of project \"demo\": unfinished in the backup; the run \
                   is cancelled and its lease ends; task \"tsk_one\" will be cancelled, no cascade\n  \
                   run \"run\\\\u{1b}two\" of project \"demo\": absent in the backup\n  \
                   failed a check: 1\n  could not be read: 2\n";
    assert!(prompt.ends_with(listing), "{prompt}");
    assert!(report.contains(listing), "{report}");

    let unknown = HeldFinishes::NotListed {
        reason: "synthetic reason".into(),
    };
    let (prompt, report) = prompt_and_report(&unknown, None);
    let listing = "Held finishes could not be listed: \"synthetic reason\"\n";
    assert!(prompt.ends_with(listing), "{prompt}");
    assert!(report.contains(listing), "{report}");
}

/// D-1: an entry that failed a check or could not be read is counted and said
/// to be nothing else, alone as much as beside checked finishes.
#[test]
fn unchecked_entries_alone_are_counted_and_not_classified() {
    for (failed_check, unreadable, listing) in [
        (
            1,
            0,
            "1 held finish; the restore applies none of them\n  failed a check: 1\n",
        ),
        (
            0,
            1,
            "1 held finish; the restore applies none of them\n  could not be read: 1\n",
        ),
        (
            2,
            3,
            "5 held finishes; the restore applies none of them\n  failed a check: 2\n  \
             could not be read: 3\n",
        ),
    ] {
        let (prompt, report) = prompt_and_report(&held(Vec::new(), failed_check, unreadable), None);
        let listing = format!("\n{listing}");
        assert!(prompt.ends_with(&listing), "{prompt}");
        assert!(report.ends_with(&listing), "{report}");
    }
}

#[test]
fn an_owned_task_disposition_discloses_the_cancelled_run_and_the_ended_lease() {
    let finish = |run: &str, effect| HeldFinish {
        project: "demo".into(),
        run: run.into(),
        effect,
    };
    let found = held(
        vec![
            finish(
                "run_one",
                HeldEffect::TaskCancelled {
                    task: "tsk_one".into(),
                },
            ),
            finish(
                "run_two",
                HeldEffect::TaskReturned {
                    task: "tsk_two".into(),
                },
            ),
        ],
        0,
        0,
    );
    let (prompt, report) = prompt_and_report(&found, None);
    let lines = "run \"run_one\" of project \"demo\": unfinished in the backup; the run is \
                 cancelled and its lease ends; task \"tsk_one\" will be cancelled, no cascade\n  \
                 run \"run_two\" of project \"demo\": unfinished in the backup; the run is \
                 cancelled and its lease ends; task \"tsk_two\" returns to todo for its new \
                 assignee\n";
    // A string cannot open with the indent through a line continuation.
    let lines = format!("\n  {lines}");
    assert!(prompt.ends_with(&lines), "{prompt}");
    assert!(report.contains(&lines), "{report}");
}

/// R133: what a restore prints carries the trust statement when the restored
/// policy is on, and nowhere when it is off, whatever the policy is now.
#[test]
fn a_successful_restore_prints_the_trust_statement_only_when_preapproval_is_restored_on() {
    // Spelled out, so that a changed or emptied constant fails here.
    let statement = "Preapproval is implicit trust of the agents: an agent whose approval \
                     policy is auto may complete a task without your review.";
    let nothing_held = held(Vec::new(), 0, 0);
    for (restored, replaced) in [(true, false), (true, true), (false, true), (false, false)] {
        for format in [
            None,
            Some(StructuredFormat::Json),
            Some(StructuredFormat::Yaml),
        ] {
            let case = format!(
                "restored {restored}, replaced {replaced}, structured {}",
                format.is_some()
            );
            let mut output = Vec::new();
            let mut disclosure = Disclosure {
                writer: Some(PreviewWriter::new(&mut output, format)),
                shown: None,
                unasked: None,
            };
            // The backend's order with `--yes`: shown, and no question follows.
            for preview in [
                RestorePreview::ReplacedRead,
                RestorePreview::Workspaces(&[]),
                RestorePreview::Preapproval { restored, replaced },
                RestorePreview::HeldFinishes(&nothing_held),
                RestorePreview::Shown,
            ] {
                assert!(disclosure.take(preview).expect("a written disclosure"));
            }
            assert!(disclosure.shown.is_some(), "{case}");

            if let Some(format) = format {
                let rows: serde_json::Value = match format {
                    StructuredFormat::Json => serde_json::from_slice(&output).unwrap(),
                    StructuredFormat::Yaml => serde_yaml_ng::from_slice(&output).unwrap(),
                };
                let row = rows
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|row| row["type"] == "preapproval")
                    .expect("a preapproval row");
                assert_eq!(row["restored"], restored, "{case}");
                assert_eq!(
                    row["statement"].as_str(),
                    restored.then_some(statement),
                    "{case}"
                );
            } else {
                // Text mode prints the report after the disclosure, on stdout.
                let outcome = RestoreOutcome {
                    exit_code: 0,
                    detail: "the restore is in place".into(),
                    lineage: None,
                    generation: None,
                    pre_restore: Some("pre-restore-synthetic".into()),
                    ended_leases: None,
                    held_finishes: Some(nothing_held.clone()),
                };
                report(&outcome, false, &mut output).expect("a written report");
                let printed = String::from_utf8(output).expect("text output");
                let state = if restored { "on" } else { "off" };
                assert!(
                    printed.contains(&format!("\nPreapproval: {state} after the restore, ")),
                    "{case}: {printed}"
                );
                assert_eq!(
                    printed.matches(statement).count(),
                    usize::from(restored),
                    "{case}: {printed}"
                );
            }
        }
    }
}

#[test]
fn a_structured_disclosure_keeps_every_held_finish_and_count() {
    let (prompt, _) = prompt_and_report(&several(), Some(StructuredFormat::Json));
    assert!(!prompt.contains('\u{1b}'));
    let rows: serde_json::Value = serde_json::from_str(&prompt).unwrap();
    let row = rows.as_array().unwrap().last().unwrap();
    assert_eq!(row["type"], "held_finishes");
    assert_eq!(row["held_finishes"]["listing"], "listed");
    assert_eq!(row["held_finishes"]["failed_check"], 1);
    assert_eq!(row["held_finishes"]["unreadable"], 2);
    assert_eq!(row["held_finishes"]["finishes"][0]["run"], "run_one");
    assert_eq!(
        row["held_finishes"]["finishes"][0]["effect"],
        "task_cancelled"
    );
    assert_eq!(row["held_finishes"]["finishes"][0]["task"], "tsk_one");
    assert_eq!(row["held_finishes"]["finishes"][1]["run"], "run\u{1b}two");
}
