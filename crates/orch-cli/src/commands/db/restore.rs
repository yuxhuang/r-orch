//! Offline restore arguments, the R78 disclosure and consent front end and the
//! typed bootstrap of the offline restore, which no command reaches yet.
//!
//! The offline owner boundary supplies the verified preview from the restore
//! backend. The backend owns the lock, the plan binding and its recheck before
//! staging. This module does not open a backup or grant that authority.

use super::{escaped, escaped_in_strings};
use crate::output::StructuredFormat;
use clap::Args;
use orch_daemon::HeldEffect;
#[cfg(test)]
use orch_daemon::HeldFinish;
use orch_daemon::HeldFinishes;
use orch_daemon::OfflinePlace;
use orch_daemon::RestoreOutcome;
use orch_daemon::RestorePreview;
use orch_daemon::RestoreRequest;
use orch_daemon::restore_offline;
use serde::Serialize;
use std::{
    fmt,
    io::{self, BufRead, IsTerminal, Read, Write},
    path::{Path, PathBuf},
    process::ExitCode,
};

const PHRASE: &str = "confirm restore";
const HISTORY_WARNING: &str =
    "Warning: the replaced database's disabling and revocation history could not be read.";
/// R117: what agreeing to the list of workspaces means.
const TRUST: &str = "A restore trusts the backup as this project's own state: a folder that a \
     restored task's id names exactly becomes that task's workspace.";
const RISK: &str = "Nothing shows who wrote a backup. A backup made elsewhere can name a folder \
     that already stands here; the task's next run enters it and its cleanup removes it.";
/// R133's trust statement.
const PREAPPROVAL: &str = "Preapproval is implicit trust of the agents: an agent whose approval \
     policy is auto may complete a task without your review.";

#[derive(Debug, Args)]
pub struct RestoreArgs {
    /// The directory of the backup to restore.
    #[arg(required_unless_present_any = ["continue_restore", "abandon"])]
    pub backup: Option<PathBuf>,
    /// Consent to the restore after showing its disclosure.
    #[arg(long, requires = "backup")]
    pub yes: bool,
    /// Stop recorded runs belonging to the state being replaced.
    #[arg(long, requires = "backup")]
    pub stop_runs: bool,
    /// State that this recorded run has stopped. Repeat for each run.
    #[arg(long, value_name = "RUN_ID", requires = "backup")]
    pub assume_stopped: Vec<String>,
    /// Finish an interrupted restore using its recorded confirmation.
    #[arg(
        long = "continue",
        conflicts_with_all = ["backup", "abandon", "yes", "stop_runs", "assume_stopped"]
    )]
    pub continue_restore: bool,
    /// Undo an interrupted restore.
    #[arg(long, conflicts_with_all = ["backup", "yes", "stop_runs", "assume_stopped"])]
    pub abandon: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum ReplacedState {
    Read,
    Absent,
    Unreadable,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum HistoryMark {
    Unmarked,
    DisabledOrRevoked,
    Unknown,
}

impl HistoryMark {
    fn suffix(self) -> &'static str {
        match self {
            Self::Unmarked => "",
            Self::DisabledOrRevoked => " (disabled or revoked in the replaced database)",
            Self::Unknown => " (unknown, may have been disabled or revoked)",
        }
    }
}

/// The backend emits escaped display fields, with complete IDs. There is no
/// credential value or hash in this interface.
#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum Preview<'a> {
    State {
        replaced: ReplacedState,
    },
    Warning {
        message: &'static str,
    },
    Identity {
        id: &'a str,
        kind: &'a str,
        name: &'a str,
        mark: HistoryMark,
    },
    Token {
        id: &'a str,
        identity_id: &'a str,
        label: Option<&'a str>,
        allows_destructive: bool,
        expires_at: Option<i64>,
        mark: HistoryMark,
    },
    Workspaces {
        names: &'a [String],
        trust: &'static str,
        risk: &'static str,
    },
    Preapproval {
        restored: bool,
        replaced: bool,
        statement: Option<&'static str>,
    },
    UncheckedRuns {
        runs: u64,
    },
    HeldFinishes {
        held_finishes: &'a HeldFinishes,
    },
}

enum Phase {
    Start,
    FirstWarning,
    Rows(ReplacedState),
    LastWarning,
    /// The identities and tokens are complete.
    More,
}

/// Writes one preview event at a time. JSON and YAML each form one sequence
/// document. A failed write or a malformed sequence cannot complete it.
pub(in crate::commands) struct PreviewWriter<'a> {
    output: &'a mut dyn Write,
    format: Option<StructuredFormat>,
    phase: Option<Phase>,
}

impl<'a> PreviewWriter<'a> {
    pub(in crate::commands) fn new(
        output: &'a mut dyn Write,
        format: Option<StructuredFormat>,
    ) -> Self {
        Self {
            output,
            format,
            phase: Some(Phase::Start),
        }
    }

    pub(super) fn show(&mut self, event: Preview<'_>) -> io::Result<()> {
        let phase = self.phase.take().ok_or_else(malformed)?;
        let next = match (&phase, &event) {
            (Phase::Start, Preview::State { replaced }) => match replaced {
                ReplacedState::Unreadable => Phase::FirstWarning,
                state => Phase::Rows(*state),
            },
            (Phase::FirstWarning, Preview::Warning { message }) if *message == HISTORY_WARNING => {
                Phase::Rows(ReplacedState::Unreadable)
            }
            (Phase::Rows(ReplacedState::Unreadable), Preview::Warning { message })
                if *message == HISTORY_WARNING =>
            {
                Phase::LastWarning
            }
            (Phase::Rows(state), Preview::Identity { mark, .. } | Preview::Token { mark, .. })
                if match state {
                    ReplacedState::Read => *mark != HistoryMark::Unknown,
                    ReplacedState::Absent => *mark == HistoryMark::Unmarked,
                    ReplacedState::Unreadable => *mark == HistoryMark::Unknown,
                } =>
            {
                Phase::Rows(*state)
            }
            (
                Phase::Rows(ReplacedState::Read | ReplacedState::Absent) | Phase::LastWarning,
                Preview::Workspaces { .. },
            )
            | (
                Phase::More,
                Preview::Preapproval { .. }
                | Preview::UncheckedRuns { .. }
                | Preview::HeldFinishes { .. },
            ) => Phase::More,
            _ => return Err(malformed()),
        };

        match self.format {
            Some(StructuredFormat::Json) => {
                let separator = if matches!(phase, Phase::Start) {
                    "[\n"
                } else {
                    ",\n"
                };
                write!(self.output, "{separator}  ")?;
                let row = serde_json::to_string(&event)?;
                self.output.write_all(escaped_in_strings(&row).as_bytes())?;
            }
            Some(StructuredFormat::Yaml) => {
                let row = StructuredFormat::Yaml
                    .render(&[event])
                    .map_err(|_| io::Error::other("cannot encode the restore preview"))?;
                self.output.write_all(escaped_in_strings(&row).as_bytes())?;
            }
            None => show_text(self.output, event)?,
        }
        self.phase = Some(next);
        Ok(())
    }

    /// Call only when the offline producer reports that it has shown all of
    /// step 1. The writer checks the R78 event sequence and flushes the output.
    pub(super) fn finish(mut self) -> io::Result<ShownPreview> {
        if !matches!(
            self.phase.take(),
            Some(
                Phase::Rows(ReplacedState::Read | ReplacedState::Absent)
                    | Phase::LastWarning
                    | Phase::More
            )
        ) {
            return Err(malformed());
        }
        if matches!(self.format, Some(StructuredFormat::Json)) {
            self.output.write_all(b"\n]\n")?;
        }
        self.output.flush()?;
        Ok(ShownPreview(()))
    }
}

fn malformed() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid restore preview")
}

fn show_text(output: &mut dyn Write, event: Preview<'_>) -> io::Result<()> {
    match event {
        Preview::State { replaced } => {
            writeln!(output, "Identities and tokens the backup holds enabled")?;
            if replaced == ReplacedState::Absent {
                writeln!(output, "No replaced database is present.")?;
            }
            Ok(())
        }
        Preview::Warning { message } => writeln!(output, "{message}"),
        Preview::Identity {
            id,
            kind,
            name,
            mark,
        } => writeln!(
            output,
            "  Identity {:?} ({:?}) {:?}{}",
            escaped(id),
            escaped(kind),
            escaped(name),
            mark.suffix(),
        ),
        Preview::Token {
            id,
            identity_id,
            label,
            allows_destructive,
            expires_at,
            mark,
        } => {
            write!(
                output,
                "  Token {:?} for identity {:?}",
                escaped(id),
                escaped(identity_id)
            )?;
            if let Some(label) = label {
                write!(output, " {:?}", escaped(label))?;
            }
            if allows_destructive {
                write!(output, " (allows destructive operations)")?;
            }
            if let Some(expires_at) = expires_at {
                write!(output, " (expires at {expires_at} UTC epoch ms)")?;
            }
            writeln!(output, "{}", mark.suffix())
        }
        Preview::Workspaces { names, trust, risk } => {
            writeln!(output, "Workspaces the backup's tasks would own")?;
            if names.is_empty() {
                writeln!(output, "  none")?;
            }
            for name in names {
                writeln!(output, "  {:?}", escaped(name))?;
            }
            writeln!(output, "{trust}")?;
            writeln!(output, "{risk}")
        }
        Preview::Preapproval {
            restored,
            replaced,
            statement,
        } => {
            let state = |on: bool| if on { "on" } else { "off" };
            writeln!(
                output,
                "Preapproval: {} after the restore, {} now",
                state(restored),
                state(replaced),
            )?;
            if let Some(statement) = statement {
                writeln!(output, "{statement}")?;
            }
            Ok(())
        }
        Preview::UncheckedRuns { runs } => writeln!(
            output,
            "Run records with a process id and no start identity: {runs}. \
             Whether those processes still run cannot be checked."
        ),
        Preview::HeldFinishes { held_finishes } => show_held(output, held_finishes),
    }
}

/// D-1: one text for the disclosure before consent and for the report.
fn show_held(output: &mut dyn Write, held: &HeldFinishes) -> io::Result<()> {
    let (finishes, failed_check, unreadable) = match held {
        HeldFinishes::NotListed { reason } => {
            return writeln!(
                output,
                "Held finishes could not be listed: {:?}",
                escaped(reason)
            );
        }
        HeldFinishes::Listed {
            finishes,
            failed_check,
            unreadable,
        } => (finishes, *failed_check, *unreadable),
    };
    let count = finishes.len() as u64 + failed_check + unreadable;
    if count == 0 {
        return writeln!(output, "0 held finishes");
    }
    let noun = if count == 1 { "finish" } else { "finishes" };
    writeln!(
        output,
        "{count} held {noun}; the restore applies none of them"
    )?;
    for finish in finishes {
        write!(
            output,
            "  run {:?} of project {:?}: ",
            escaped(&finish.run),
            escaped(&finish.project),
        )?;
        match &finish.effect {
            HeldEffect::Absent => writeln!(output, "absent in the backup"),
            HeldEffect::Finished { lease_ends: false } => {
                writeln!(output, "finished in the backup; unchanged")
            }
            HeldEffect::Finished { lease_ends: true } => {
                writeln!(output, "finished in the backup; its lease ends")
            }
            HeldEffect::Unleased => writeln!(
                output,
                "unfinished in the backup with no lease; unchanged by the restore"
            ),
            HeldEffect::RunCancelled => writeln!(
                output,
                "unfinished in the backup; the run is cancelled and its lease ends, \
                 no task changes"
            ),
            HeldEffect::TaskCancelled { task } => writeln!(
                output,
                "unfinished in the backup; the run is cancelled and its lease ends; \
                 task {:?} will be cancelled, no cascade",
                escaped(task)
            ),
            HeldEffect::TaskReturned { task } => writeln!(
                output,
                "unfinished in the backup; the run is cancelled and its lease ends; \
                 task {:?} returns to todo for its new assignee",
                escaped(task)
            ),
            HeldEffect::NotJudged => {
                writeln!(output, "what the restore would do could not be judged")
            }
        }?;
    }
    if failed_check > 0 {
        writeln!(output, "  failed a check: {failed_check}")?;
    }
    if unreadable > 0 {
        writeln!(output, "  could not be read: {unreadable}")?;
    }
    Ok(())
}

pub(super) struct ShownPreview(());

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Answer {
    Flag,
    Typed,
}

#[derive(Debug)]
pub(super) enum Refusal {
    Declined,
    NoTerminal,
    Terminal,
}

impl fmt::Display for Refusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Declined => "the restore was not confirmed",
            Self::NoTerminal => "no terminal to confirm at: --yes is needed",
            Self::Terminal => "the restore confirmation could not be shown or read",
        })
    }
}

impl From<io::Error> for Refusal {
    fn from(_: io::Error) -> Self {
        Self::Terminal
    }
}

impl Refusal {
    pub(super) fn exit_code(&self) -> u8 {
        match self {
            Self::NoTerminal => 2,
            Self::Declined | Self::Terminal => 1,
        }
    }
}

impl ShownPreview {
    /// The terminal entry point for a preview written to stdout. Keep the
    /// question on stderr so structured stdout remains a single document.
    pub(super) fn confirm(self, yes: bool) -> Result<Answer, Refusal> {
        let input = io::stdin();
        let prompt = io::stderr();
        let interactive = input.is_terminal() && io::stdout().is_terminal() && prompt.is_terminal();
        self.answer(yes, interactive, &mut input.lock(), &mut prompt.lock())
    }

    /// `interactive` means the preview and question are shown at a terminal and
    /// the answer is read at that terminal. Even `--yes` needs a complete,
    /// flushed disclosure. The answer is for the backend's current plan only.
    fn answer(
        self,
        yes: bool,
        interactive: bool,
        input: &mut dyn BufRead,
        prompt: &mut dyn Write,
    ) -> Result<Answer, Refusal> {
        if yes {
            return Ok(Answer::Flag);
        }
        if !interactive {
            return Err(Refusal::NoTerminal);
        }
        write!(prompt, "Type {PHRASE:?} to proceed: ")?;
        prompt.flush()?;

        let mut line = Vec::new();
        // The longest acceptable line is the phrase and CRLF. Read one extra
        // byte to detect overflow, without consuming an unbounded answer.
        input
            .take((PHRASE.len() + 3) as u64)
            .read_until(b'\n', &mut line)?;
        let answer = line
            .strip_suffix(b"\r\n")
            .or_else(|| line.strip_suffix(b"\n"));
        if answer == Some(PHRASE.as_bytes()) {
            Ok(Answer::Typed)
        } else {
            Err(Refusal::Declined)
        }
    }
}

/// The offline form of `orch db restore`. Nothing dispatches to it: the group is
/// not registered.
pub(super) async fn run(cli: &crate::tree::Cli, args: &RestoreArgs, cwd: &Path) -> ExitCode {
    // R54: an agent context is refused before any path is read.
    if cli.agent.is_some()
        || std::env::var_os("ORCH_AGENT_ID").is_some()
        || std::env::var_os("ORCH_TASK_ID").is_some()
    {
        return usage("db restore is owner-only");
    }
    let request = match (&args.backup, args.continue_restore, args.abandon) {
        (Some(backup), false, false) => RestoreRequest::Restore {
            backup: cwd.join(backup),
            yes: args.yes,
            stop_runs: args.stop_runs,
            assume_stopped: args.assume_stopped.clone(),
        },
        (None, true, false) => RestoreRequest::Continue,
        (None, false, true) => RestoreRequest::Abandon,
        _ => return usage("db restore takes a backup, --continue or --abandon"),
    };
    let home = std::env::var_os("ORCH_DATA_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|p| PathBuf::from(p).join(".orchestry/daemons")));
    let Some(data_home) = home else {
        return usage("db restore needs HOME or ORCH_DATA_HOME");
    };
    let place = OfflinePlace {
        project: cwd.to_owned(),
        data_home,
        data_dir: std::env::var_os("ORCH_DATA_DIR").map(PathBuf::from),
        tmp_dir: std::env::temp_dir(),
        socket: std::env::var_os("ORCH_SOCKET").map(PathBuf::from),
    };

    let format = StructuredFormat::from_flags(cli.json, cli.yaml);
    let mut stdout = io::stdout();
    let mut disclosure = Disclosure::new(PreviewWriter::new(&mut stdout, format));
    let mut show = |preview: RestorePreview<'_>| disclosure.take(preview);
    let mut outcome = restore_offline(place, request, &mut show).await;
    if let Some(refusal) = disclosure.unasked {
        outcome.exit_code = refusal.exit_code();
        outcome.detail = refusal.to_string();
    }
    // A structured stdout stays the one document of the disclosure.
    let written = if format.is_some() || outcome.exit_code != 0 {
        report(&outcome, args.continue_restore, &mut io::stderr())
    } else {
        report(&outcome, args.continue_restore, &mut io::stdout())
    };
    match written {
        Ok(()) => ExitCode::from(outcome.exit_code),
        Err(_) => ExitCode::from(1),
    }
}

fn usage(reason: &str) -> ExitCode {
    eprintln!("{reason}");
    ExitCode::from(2)
}

/// The disclosure of one run and the answer to it.
pub(in crate::commands) struct Disclosure<'a> {
    writer: Option<PreviewWriter<'a>>,
    /// Set once the whole disclosure is written and flushed.
    shown: Option<ShownPreview>,
    /// Why the question could not be asked or its answer read.
    unasked: Option<Refusal>,
}

impl<'a> Disclosure<'a> {
    pub(in crate::commands) fn new(writer: PreviewWriter<'a>) -> Self {
        Self {
            writer: Some(writer),
            shown: None,
            unasked: None,
        }
    }

    /// For a caller that asks its own question: succeeds once, after the whole
    /// disclosure is written and flushed.
    pub(in crate::commands) fn shown(&mut self) -> io::Result<()> {
        self.shown.take().map(drop).ok_or_else(malformed)
    }

    /// True, but for a question that is not answered with the phrase.
    pub(in crate::commands) fn take(&mut self, preview: RestorePreview<'_>) -> io::Result<bool> {
        match preview {
            RestorePreview::Shown => {
                let writer = self.writer.take().ok_or_else(malformed)?;
                self.shown = Some(writer.finish()?);
            }
            RestorePreview::Question => {
                let shown = self.shown.take().ok_or_else(malformed)?;
                return match shown.confirm(false) {
                    Ok(_) => Ok(true),
                    Err(Refusal::Declined) => Ok(false),
                    Err(refusal) => {
                        let error = io::Error::other(refusal.to_string());
                        self.unasked = Some(refusal);
                        Err(error)
                    }
                };
            }
            event => self
                .writer
                .as_mut()
                .ok_or_else(malformed)?
                .show(row(event)?)?,
        }
        Ok(true)
    }
}

/// The front end's row for one row of the disclosure.
fn row(preview: RestorePreview<'_>) -> io::Result<Preview<'_>> {
    let mark = |marked_off: Option<bool>| match marked_off {
        Some(false) => HistoryMark::Unmarked,
        Some(true) => HistoryMark::DisabledOrRevoked,
        None => HistoryMark::Unknown,
    };
    Ok(match preview {
        RestorePreview::ReplacedRead => Preview::State {
            replaced: ReplacedState::Read,
        },
        RestorePreview::ReplacedAbsent => Preview::State {
            replaced: ReplacedState::Absent,
        },
        RestorePreview::ReplacedUnreadable => Preview::State {
            replaced: ReplacedState::Unreadable,
        },
        RestorePreview::Warning(message) => Preview::Warning { message },
        RestorePreview::Identity {
            id,
            kind,
            name,
            marked_off,
        } => Preview::Identity {
            id,
            kind,
            name,
            mark: mark(marked_off),
        },
        RestorePreview::Token {
            id,
            identity_id,
            label,
            allows_destructive,
            expires_at,
            marked_off,
        } => Preview::Token {
            id,
            identity_id,
            label,
            allows_destructive,
            expires_at,
            mark: mark(marked_off),
        },
        RestorePreview::Workspaces(names) => Preview::Workspaces {
            names,
            trust: TRUST,
            risk: RISK,
        },
        RestorePreview::Preapproval { restored, replaced } => Preview::Preapproval {
            restored,
            replaced,
            statement: restored.then_some(PREAPPROVAL),
        },
        RestorePreview::UncheckedRuns(runs) => Preview::UncheckedRuns { runs },
        RestorePreview::HeldFinishes(held_finishes) => Preview::HeldFinishes { held_finishes },
        RestorePreview::Shown | RestorePreview::Question => return Err(malformed()),
    })
}

/// `continued` says that the form was `--continue`.
fn report(outcome: &RestoreOutcome, continued: bool, output: &mut dyn Write) -> io::Result<()> {
    writeln!(output, "{}", escaped(&outcome.detail))?;
    for (name, value) in [
        ("lineage", &outcome.lineage),
        ("generation", &outcome.generation),
        ("replaced state", &outcome.pre_restore),
    ] {
        if let Some(value) = value {
            writeln!(output, "  {name}: {}", escaped(value))?;
        }
    }
    if let Some(ended) = outcome.ended_leases {
        writeln!(output, "  runs ended: {ended}")?;
    }
    if let Some(held) = &outcome.held_finishes {
        // D-1.3.
        if continued {
            writeln!(
                output,
                "Held finishes, recomputed from the replaced spool; not the record of what \
                 was shown before"
            )?;
        }
        show_held(output, held)?;
    }
    output.flush()
}

#[cfg(test)]
mod tests;
