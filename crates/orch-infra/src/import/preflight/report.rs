//! The report of the check. Every text in it is escaped and bounded, because a path,
//! an id and an error message all come from the source (R112: at most 1,000 refusals
//! are listed, with a count of the rest).
use crate::import::memory::{Mechanism, Phase};
use serde::Serialize;

/// The stable rule of a refusal by the selected memory budget (ADR 0026 d3). Never
/// a legacy-event or source refusal.
pub const MEMORY_RULE: &str = "memory_budget";

/// The most refusals, and the most notes, a report lists; the rest are counted.
pub const REPORT_LIMIT: usize = 1000;

/// What one escaped, cut report text can hold: `names::escape` pushes into a `String`
/// that doubles, so its capacity is below twice the cut length (the cut keeps
/// `MAX_TEXT` bytes and one three-byte ellipsis), plus an allocator header.
const TEXT_BYTES: u64 = 2 * (super::names::MAX_TEXT as u64 + 3) + 16;
/// Capacity of the last growth of a list at its cap: 1,024 slots, the old 512 still live.
const LIST_SLOTS: u64 = 1024 + 512;
/// Everything one finding can own: the struct, the path copy (exact), the detail and the
/// observed value (each at most one escaped text).
const FINDING_BYTES: u64 = std::mem::size_of::<Finding>() as u64 + 3 * TEXT_BYTES;
const ENTITY_BYTES: u64 = std::mem::size_of::<OrderedEntity>() as u64 + TEXT_BYTES;
/// The three capped lists at their caps, `refusals`, `notes` and `order`. The check
/// grows them without a ledger, so the invocation reserves their bound before it starts.
const REPORT_LISTS_BYTES: u64 =
    2 * list_bytes(std::mem::size_of::<Finding>() as u64, FINDING_BYTES)
        + list_bytes(std::mem::size_of::<OrderedEntity>() as u64, ENTITY_BYTES);
const fn list_bytes(slot: u64, element: u64) -> u64 {
    // Elements own `element - slot` bytes of text each; slots are the vector's capacity.
    REPORT_LIMIT as u64 * (element - slot) + LIST_SLOTS * slot
}
/// Fixed text and numbers of the terminal diagnostic and its envelope: a finding, its
/// rendering, the outcome's detail and the `memory_budget` object. A bound with room.
const DIAGNOSTIC_BYTES: u64 = 65_536;
/// Reserved first by the importer, held to the end: the report lists and the one terminal
/// diagnostic, so a refusal can always be reported whatever filled the lists.
pub const TERMINAL_RESERVE_BYTES: u64 = REPORT_LISTS_BYTES + DIAGNOSTIC_BYTES;

/// One finding. `rule` is a rule of "Import bounds", or one of this check's own:
/// `file_kind`, `io`, `unreadable`, `id`, `in_flight_live`, `in_flight_remote`,
/// `assume_stopped_unknown`; notes use `not_imported`, `workspace_unclaimed`,
/// `run_event_gaps` and `assumed_stopped`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Finding {
    /// Escaped, relative to the project.
    pub path: String,
    pub rule: &'static str,
    pub limit: Option<u64>,
    /// The value at which the check stopped: the least the source holds. Escaped.
    pub observed: Option<String>,
    /// Escaped and cut; never a value copied whole from a document.
    pub detail: String,
    /// Only for `memory_budget`: the limiting work.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mechanism: Option<Mechanism>,
    /// Only for `memory_budget`: before or after this invocation's first destination write.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phase: Option<Phase>,
}

#[derive(Debug, Serialize)]
pub struct Capped<T> {
    pub listed: Vec<T>,
    /// How many more there were than `listed` holds.
    pub more: u64,
}

impl<T> Default for Capped<T> {
    fn default() -> Self {
        Self {
            listed: Vec::new(),
            more: 0,
        }
    }
}

impl<T> Capped<T> {
    pub(super) fn push(&mut self, item: T) {
        if self.listed.len() < REPORT_LIMIT {
            self.listed.push(item);
        } else {
            self.more = self.more.saturating_add(1);
        }
    }
    pub fn total(&self) -> u64 {
        self.listed.len() as u64 + self.more
    }
}

/// What the dry run counts. Documents are counted once they have passed every check.
#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct Counts {
    pub entries: u64,
    pub tasks: u64,
    pub agents: u64,
    pub goals: u64,
    pub teams: u64,
    pub messages: u64,
    pub context: u64,
    pub runs: u64,
    /// Later occurrences of an already counted source attempt (Q1).
    pub uncounted_runs: u64,
    pub run_event_files: u64,
    pub run_events: u64,
    /// Runs of events that were not stored: lines over their bound, too deep or not
    /// parsing, with the lines like them that follow counted once (R111).
    pub run_event_gaps: u64,
    pub templates: u64,
    pub attachment_dirs: u64,
    pub attachments: u64,
    pub attachment_bytes: u64,
    pub indexes: u64,
    pub workspaces_listed: u64,
    /// Entries of the source the table of R99 leaves in place for another program.
    pub left_in_place: u64,
    pub running: u64,
    pub claimed: u64,
    pub retry_entries: u64,
    pub retry_duplicate_entries: u64,
    pub retry_unparseable_deadlines: u64,
    pub retry_pre_epoch_deadlines: u64,
    pub retry_rounded_deadlines: u64,
    /// Running entries that the import would close in the database (R119).
    pub in_flight_to_close: u64,
}

/// A named run whose process or group still exists: the import goes on only on a typed
/// answer or `--yes` (R119). Not a refusal of the source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Confirmation {
    pub run_id: String,
    pub task_id: String,
    pub pid: u32,
    pub found: &'static str,
}

/// A bounded preview of the order the import would assign, never a load manifest.
#[derive(Debug, Serialize)]
pub struct OrderedEntity {
    pub store: &'static str,
    /// Escaped and bounded, like a finding. Never used as a path.
    pub id: String,
    pub position: u64,
}

#[derive(Debug, Default, Serialize)]
pub struct Report {
    pub counts: Counts,
    /// A preview only. The durable caller must repeat the checked reads under its lock.
    pub order: Capped<OrderedEntity>,
    /// Effective agent limit: the source's, or six when it sets none. Null if
    /// config checking did not finish.
    pub run_cap: Option<u64>,
    /// The source sets no agent limit: `run_cap` is the default six and no
    /// `run_cap` is stored. A field of its own, not a note, so that a full note
    /// list cannot drop it.
    pub run_cap_default: bool,
    /// Size of the compact JSON legacy object, not its potentially sensitive values.
    pub legacy_config_bytes: u64,
    /// Input never grants trust: the command must ask the owner before enabling it.
    pub preapproval_requires_confirmation: bool,
    /// A finding here means the check stops: exit 2 with nothing created (R112, R123).
    pub refusals: Capped<Finding>,
    /// Listed and not a stop: no rule for a path, an unclaimed workspace, event gaps.
    pub notes: Capped<Finding>,
    /// Not truncated by REPORT_LIMIT: every required confirmation is retained.
    /// Both run lists are bounded by the accepted state.json (16 MiB, depth 64,
    /// 1,000,000 JSON nodes). Escaped identities are separately cut at 1,024 bytes.
    pub confirmations: Vec<Confirmation>,
    /// Run ids the owner said have ended and that the check accepted.
    pub assumed_stopped: Vec<String>,
    /// The check's terminal memory failure, kept apart from `refusals` so that a full
    /// list cannot drop it (E26). One finding, its texts already escaped and bounded;
    /// the invocation's terminal reserve (`DIAGNOSTIC_BYTES`) covers it. Not rendered:
    /// the report's wire form is the lists above, exactly as before. Read it only through
    /// [`Report::memory_refusal`].
    #[serde(skip)]
    terminal_memory: Option<Finding>,
}

impl Report {
    pub fn refused(&self) -> bool {
        self.refusals.total() > 0
    }

    /// Records the selected budget's refusal. It takes its place in `refusals` as any
    /// finding does (ordering, and the count of the rest once the list is full), and
    /// the first one is also retained here whatever the list held.
    pub(super) fn refuse_memory(&mut self, finding: Finding) {
        debug_assert_eq!(finding.rule, MEMORY_RULE);
        self.refusals.push(finding.clone());
        self.terminal_memory.get_or_insert(finding);
    }

    /// The finding of the budget's refusal, if the check stopped on one, listed or not.
    /// A report built without `refuse_memory` is searched by rule in its listed refusals.
    pub fn memory_refusal(&self) -> Option<&Finding> {
        self.terminal_memory
            .as_ref()
            .or_else(|| self.refusals.listed.iter().find(|f| f.rule == MEMORY_RULE))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsStr;

    fn long_text() -> String {
        // Two-byte characters reach the cut, the worst case for the escaped copy.
        super::super::names::escape(OsStr::new(&"é".repeat(2000)))
    }

    /// The reserve is a bound, so build the lists at their caps from texts that
    /// `escape` really produced and add up what they really own.
    #[test]
    fn the_terminal_reserve_covers_the_listed_report_at_its_caps() {
        let mut report = Report::default();
        for _ in 0..REPORT_LIMIT + 7 {
            let finding = || Finding {
                path: long_text().to_owned(),
                rule: "unreadable",
                limit: Some(u64::MAX),
                observed: Some(long_text()),
                detail: long_text(),
                mechanism: None,
                phase: None,
            };
            report.refusals.push(finding());
            report.notes.push(finding());
            report.order.push(OrderedEntity {
                store: "tasks",
                id: long_text(),
                position: u64::MAX,
            });
        }
        assert_eq!(report.refusals.more, 7);
        let text = |s: &String| s.capacity() as u64 + 16;
        let findings = |list: &Capped<Finding>| {
            let strings: u64 = list
                .listed
                .iter()
                .map(|f| text(&f.path) + f.observed.iter().map(text).sum::<u64>() + text(&f.detail))
                .sum();
            // The last growth holds the old half beside the new block.
            strings
                + (list.listed.capacity() as u64 * 3 / 2) * std::mem::size_of::<Finding>() as u64
        };
        let ordered = report.order.listed.iter().map(|e| text(&e.id)).sum::<u64>()
            + (report.order.listed.capacity() as u64 * 3 / 2)
                * std::mem::size_of::<OrderedEntity>() as u64;
        let actual = findings(&report.refusals) + findings(&report.notes) + ordered;
        assert!(
            actual <= REPORT_LISTS_BYTES,
            "the lists own {actual} bytes, the reserve covers {REPORT_LISTS_BYTES}"
        );
        assert!(
            actual * 10 >= REPORT_LISTS_BYTES * 5,
            "the bound is not wildly loose: {actual}"
        );
        assert_eq!(
            TERMINAL_RESERVE_BYTES,
            REPORT_LISTS_BYTES + DIAGNOSTIC_BYTES
        );
    }
}
