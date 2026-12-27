//! Offline restore arguments and the R78 disclosure and consent front end.
//!
//! The offline owner boundary supplies the verified preview from the restore
//! backend. The backend owns the lock, the plan binding and its recheck before
//! staging. This module does not open a backup or grant that authority.

use super::{escaped, escaped_in_strings};
use crate::output::StructuredFormat;
use clap::Args;
use serde::Serialize;
use std::{
    fmt,
    io::{self, BufRead, IsTerminal, Read, Write},
    path::PathBuf,
};

const PHRASE: &str = "confirm restore";
const HISTORY_WARNING: &str =
    "Warning: the replaced database's disabling and revocation history could not be read.";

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
}

enum Phase {
    Start,
    FirstWarning,
    Rows(ReplacedState),
    LastWarning,
}

/// Writes one preview event at a time. JSON and YAML each form one sequence
/// document. A failed write or a malformed sequence cannot complete it.
pub(super) struct PreviewWriter<'a> {
    output: &'a mut dyn Write,
    format: Option<StructuredFormat>,
    phase: Option<Phase>,
}

impl<'a> PreviewWriter<'a> {
    pub(super) fn new(output: &'a mut dyn Write, format: Option<StructuredFormat>) -> Self {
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
            Some(Phase::Rows(ReplacedState::Read | ReplacedState::Absent) | Phase::LastWarning)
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
    }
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

#[cfg(test)]
mod tests;
