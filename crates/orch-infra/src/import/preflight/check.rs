//! The blocking body of the check. See the module header for what it promises.
use super::names::{escape, fold, is_id, relative};
use super::probe::ProcessProbe;
use super::report::{Counts, Finding, OrderedEntity, Report};
use super::source::{Admission, Listing, Metadata, kind, list_bounded};
use super::{Options, PreflightError};
use crate::data_dir::confined::{ConfinedDir, ConfinedError, FileAccess};
use crate::import::document::{
    Expanded, Limits, Refusal, Shape, decode_checked_json, decode_checked_yaml, expand_yaml,
    read_admitted, shape_json,
};
use crate::import::event::{EventError, EventItem, EventStream};
use crate::import::memory::{Budget, ByteRadix, Catalogue, MemoryFailure, Phase, Reservation};
use serde::de::DeserializeOwned;
use serde_json::Value;
use sha2::{Digest, Sha256};
#[path = "compatibility.rs"]
mod compatibility;
use compatibility::{legacy_defaults, unknown_config};
#[path = "comparison.rs"]
mod comparison;
use comparison::DocumentContent;
use serde_json::value::RawValue;
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::{self, Read};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

struct CheckedDocument {
    content: DocumentContent,
    task_file: Option<super::TaskFile>,
    json_row: Option<(u64, u64)>,
    bytes: u64,
    /// The decoded UTF-8 byte length of a Run's Task ID. It exists only on a document
    /// that decoded, matched its own ID and kept its hash, so a refused Run never has it.
    task_bytes: Option<u64>,
}

/// "Import bounds": an attachment and a template.
const ATTACHMENT_BYTES: u64 = 67_108_864;
const TEMPLATE_BYTES: usize = 65_536;
/// A detail text keeps at most this many characters of what a parser said.
const DETAIL_CHARS: usize = 256;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Store {
    Tasks,
    Agents,
    Goals,
    Teams,
    Messages,
    Context,
    Runs,
    Templates,
}

impl Store {
    fn dir(self) -> &'static str {
        match self {
            Self::Tasks => "tasks",
            Self::Agents => "agents",
            Self::Goals => "goals",
            Self::Teams => "teams",
            Self::Messages => "messages",
            Self::Context => "context",
            Self::Runs => "runs",
            Self::Templates => "templates",
        }
    }
    /// The five directories whose files 1.0 keeps an `_index.json` for.
    fn has_index(self) -> bool {
        matches!(
            self,
            Self::Tasks | Self::Agents | Self::Goals | Self::Messages | Self::Context
        )
    }
}

/// What a name in the listing of the source's top level is, by the table of R99.
enum Top {
    Store(Store),
    State,
    Config,
    Attachments,
    Workspaces,
    /// Used in place by another program: not read, not entered, not judged.
    InPlace,
    Unknown,
}

fn top(name: &OsStr) -> Top {
    match name.as_bytes() {
        b"tasks" => Top::Store(Store::Tasks),
        b"agents" => Top::Store(Store::Agents),
        b"goals" => Top::Store(Store::Goals),
        b"teams" => Top::Store(Store::Teams),
        b"messages" => Top::Store(Store::Messages),
        b"context" => Top::Store(Store::Context),
        b"runs" => Top::Store(Store::Runs),
        b"templates" => Top::Store(Store::Templates),
        b"state.json" => Top::State,
        b"config.yml" => Top::Config,
        b"attachments" => Top::Attachments,
        b"workspaces" => Top::Workspaces,
        b"remotes"
        | b"remotes.yml"
        | b"peer-id"
        | b"run"
        | b"logs"
        | b"workspace-exclude"
        | b".gitignore"
        | b"orchestry.lock"
        | b".daemon-owner.lock"
        | b"daemon.json" => Top::InPlace,
        _ => Top::Unknown,
    }
}

enum Name<'a> {
    Index,
    Document(&'a [u8]),
    Events(&'a [u8]),
    Template,
    Other,
}

fn classify(store: Store, name: &OsStr) -> Name<'_> {
    let bytes = name.as_bytes();
    if store.has_index() && bytes == b"_index.json" {
        return Name::Index;
    }
    let ending = |suffix: &[u8]| bytes.strip_suffix(suffix);
    match store {
        Store::Tasks | Store::Agents | Store::Goals | Store::Teams => {
            ending(b".yml").map_or(Name::Other, Name::Document)
        }
        Store::Messages | Store::Context => ending(b".json").map_or(Name::Other, Name::Document),
        Store::Runs => match (ending(b".jsonl"), ending(b".json")) {
            (Some(stem), _) if stem.starts_with(b"run_") => Name::Events(stem),
            (_, Some(stem)) if stem.starts_with(b"run_") => Name::Document(stem),
            _ => Name::Other,
        },
        Store::Templates => {
            if ending(b".md").is_some() {
                Name::Template
            } else {
                Name::Other
            }
        }
    }
}

fn order_key(store: Store, name: &OsStr) -> &[u8] {
    match classify(store, name) {
        Name::Document(stem) => stem,
        _ => name.as_bytes(),
    }
}

/// Whether the listing of `tasks/`, sorted by [`order_key`], has the file of `id`.
fn listed_task(listed: &[&OsString], id: &str) -> bool {
    let id = id.as_bytes();
    let first = listed.partition_point(|name| order_key(Store::Tasks, name) < id);
    listed[first..]
        .iter()
        .take_while(|name| order_key(Store::Tasks, name) == id)
        .any(|name| matches!(classify(Store::Tasks, name), Name::Document(_)))
}

struct Level {
    dir: ConfinedDir,
    names: Vec<OsString>,
}

struct AttachDir {
    name: OsString,
    /// False when the entry was refused as not a directory: it is not entered.
    ok: bool,
    files: Vec<OsString>,
}

struct Plan {
    has_state: bool,
    has_config: bool,
    stores: Vec<(Store, Level)>,
    attachments: Option<(ConfinedDir, Vec<AttachDir>)>,
    workspaces: Vec<OsString>,
}

enum Listed {
    Names(Vec<OsString>),
    /// An error was recorded as a finding and the directory is not read.
    Skipped,
    /// The entry limit or the metadata maximum was passed and recorded; nothing more is
    /// listed or read.
    TooMany,
}

/// A reader that stops at the next call once the flag is set, so a long file or
/// attachment stops between reads. A read already blocked in the kernel must
/// return before the flag is observed; cancellation gives no shutdown deadline.
struct Cancelable<'a, R> {
    inner: R,
    flag: &'a AtomicBool,
}

impl<R: Read> Read for Cancelable<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.flag.load(Ordering::Relaxed) {
            return Err(io::Error::other("cancelled"));
        }
        #[cfg(test)]
        super::allocation_tests::read_request(buf.len());
        self.inner.read(buf)
    }
}

/// The length of the compact JSON text of `value`, counted without building it.
fn json_len(value: &Value) -> u64 {
    struct Count(u64);
    impl io::Write for Count {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0 += bytes.len() as u64;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    serde_json::to_writer(&mut count, value).expect("a JSON value serializes");
    count.0
}

/// Streams an event file to its end, holding one line at a time, and counts the events
/// and the gaps (R111).
fn count_events(reader: impl Read, budget: &Budget) -> Result<(u64, u64), EventError> {
    let (mut events, mut gaps) = (0u64, 0u64);
    for item in
        EventStream::<_, orch_domain::run::RunEvent>::with_budget(reader, Limits::EVENT, budget)?
    {
        // The row is only counted, so its charge is released with it.
        match item?.item {
            EventItem::Event { .. } => events += 1,
            EventItem::Gap { .. } => gaps += 1,
        }
    }
    Ok((events, gaps))
}

fn source_error(error: ConfinedError) -> PreflightError {
    match error {
        ConfinedError::Io(e) => PreflightError::Io(e),
        other => PreflightError::Source(phrase(&other).to_owned()),
    }
}

/// Fixed wording: the error's own text would carry the unescaped name.
fn phrase(error: &ConfinedError) -> &'static str {
    match error {
        ConfinedError::Symlink(_) => "a symbolic link",
        ConfinedError::WrongType(_) => "not the kind of entry that was expected",
        ConfinedError::HardLink(_) => "a file with more than one hard link",
        ConfinedError::InvalidName(_) => "not one path component",
        ConfinedError::Io(_) => "an input or output error",
    }
}

fn bounded(text: &str) -> String {
    let cut: String = text.chars().take(DETAIL_CHARS).collect();
    escape(OsStr::new(&cut))
}

pub(super) fn run(
    project: &Path,
    options: &Options,
    probe: &dyn ProcessProbe,
) -> Result<Report, PreflightError> {
    let root = ConfinedDir::open(project).map_err(source_error)?;
    let orch = match root.open_dir(".orchestry") {
        Ok(dir) => dir,
        Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => {
            return Err(PreflightError::NotInitialised);
        }
        Err(e) => return Err(source_error(e)),
    };
    let mut options = options.clone();
    options.scratch_exclusions.push(project.canonicalize()?);
    Ok(run_on(&orch, &options, probe)?.report)
}

pub(super) struct CheckedSources {
    pub(super) storage_admission: crate::sqlite::import_integrity::ImportAdmission,
    pub(super) legacy_pins: Vec<crate::import::completion::LegacyPin>,
    pub(super) report: Report,
    pub(super) events: Vec<super::events::EventSource>,
    pub(super) attachments: Vec<super::AttachmentSource>,
    pub(super) templates: Vec<super::TemplateSource>,
    pub(super) native: Vec<super::NativeSource>,
    pub(super) config: super::ConfigSource,
    pub(super) scratch: Option<std::sync::Arc<File>>,
    pub(super) state: Option<crate::import::state::StatePlan>,
    /// The listing metadata charge, held until the last owner of the listed names drops.
    pub(super) metadata: Option<crate::import::memory::Reservation>,
    /// The `StatePlan`'s collections, held until the plan drops.
    pub(super) state_hold: Option<Reservation>,
    /// The compatibility rows of `config`, held until they drop.
    pub(super) config_hold: Option<Reservation>,
}

pub(super) fn run_on(
    orch: &ConfinedDir,
    options: &Options,
    probe: &dyn ProcessProbe,
) -> Result<CheckedSources, PreflightError> {
    // The guarded legacy YAML reader parks its parse on a blocking thread and awaits it.
    // This thread is itself a worker of the caller's blocking pool, so a pool of one would
    // wait for itself. The decode therefore runs on a runtime of its own, whose blocking
    // pool the caller cannot exhaust.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .map_err(PreflightError::Io)?;
    let mut check = Check::new(options, probe, &runtime);
    match check.scan(orch) {
        Ok(()) => (),
        // The finding is already in the report, retained past a full list
        // (`Report::memory_refusal`). Nothing is built from a scan that
        // stopped, and the report is refused, so no caller writes from it.
        Err(PreflightError::Memory(_)) => return Ok(check.into_sources()),
        Err(error) => return Err(error),
    }
    check.event_auth.finish()?;
    let runs = check.run_plan.finish()?;
    check.report.counts.uncounted_runs =
        runs.iter().filter(|v| v.metadata.attempt.is_none()).count() as u64;
    // Planner descriptors and retained Run sources are admitted together in
    // filename order after the exact own-ID check. Transfer by that checked
    // source position; do not retain a second corpus of identity strings.
    let mut runs = runs.into_iter();
    for input in &mut check.native {
        if input.store == "runs" {
            input.run = runs.next();
        }
    }
    debug_assert!(runs.next().is_none());
    check.report.counts.entries = check.listed;
    // By (store, position), least significant first: both passes are stable and
    // linear. Their workspace is inside each row's listing metadata charge.
    ByteRadix::sort_by_u64(&mut check.native, |input| input.position);
    ByteRadix::sort(&mut check.native, |input| input.store.as_bytes());
    let mut family = "";
    let mut rank = 0;
    for row in &mut check.native {
        if row.store != family {
            family = row.store;
            rank = 0;
        }
        rank += 1;
        row.position = rank;
    }
    Ok(check.into_sources())
}

pub(super) struct Check<'a> {
    storage_admission: crate::sqlite::import_integrity::ImportAdmission,
    pub(super) legacy_pins: Vec<crate::import::completion::LegacyPin>,
    pub(super) options: &'a Options,
    pub(super) probe: &'a dyn ProcessProbe,
    runtime: &'a tokio::runtime::Runtime,
    pub(super) report: Report,
    pub(super) identities: crate::import::state::Identities,
    pub(super) state_plan: Option<crate::import::state::StatePlan>,
    /// The three identity catalogues' growth, charged entry by entry as they are filled.
    identity_tasks: super::admission::Identity,
    identity_runs: super::admission::Identity,
    identity_agents: super::admission::Identity,
    /// Admission for the collections of `state_plan`; it moves out with the plan.
    pub(super) state_hold: Option<Reservation>,
    /// Admission for `config.rows`; it moves out with them.
    config_hold: Option<Reservation>,
    listed: u64,
    metadata: Metadata,
    events: Vec<super::events::EventSource>,
    attachments: Vec<super::AttachmentSource>,
    /// Listed attachment names by directory name, each with the position of its
    /// first declaration. Exact bytes: a name need not be UTF-8.
    attachment_names: Catalogue<Vec<u8>, Catalogue<Vec<u8>, Option<usize>>>,
    event_auth: super::event_auth::Index,
    templates: Vec<super::TemplateSource>,
    native: Vec<super::NativeSource>,
    run_plan: crate::import::run_plan::Planner,
    pub(super) config: super::ConfigSource,
    /// One fold key for each task id of the listing (R117): fold key to the id.
    tasks: Catalogue<Vec<u8>, Vec<u8>>,
    auto_agent: bool,
    inherited_agent_policy: bool,
}

impl<'a> Check<'a> {
    /// A check with nothing read, on the invocation's ledger.
    pub(super) fn new(
        options: &'a Options,
        probe: &'a dyn ProcessProbe,
        runtime: &'a tokio::runtime::Runtime,
    ) -> Self {
        Check {
            storage_admission: Default::default(),
            options,
            probe,
            runtime,
            report: Report::default(),
            listed: 0,
            metadata: Metadata::new(options.budget.clone(), options.metadata_limit),
            tasks: Catalogue::new(),
            auto_agent: false,
            inherited_agent_policy: false,
            events: Vec::new(),
            attachments: Vec::new(),
            attachment_names: Catalogue::new(),
            event_auth: super::event_auth::Index::new(
                options.cancel.clone(),
                options.budget.clone(),
            ),
            templates: Vec::new(),
            native: Vec::new(),
            run_plan: crate::import::run_plan::Planner::new(
                options.scratch_exclusions.clone(),
                options.scratch_candidates.clone(),
            ),
            config: super::ConfigSource::default(),
            identities: Default::default(),
            identity_tasks: super::admission::Identity::new(
                &options.budget,
                std::mem::size_of::<(String, orch_domain::TaskStatus)>(),
            ),
            identity_runs: super::admission::Identity::new(
                &options.budget,
                std::mem::size_of::<(String, ([u8; 32], [u8; 32], orch_domain::RunStatus))>(),
            ),
            identity_agents: super::admission::Identity::new(
                &options.budget,
                std::mem::size_of::<(String, (Option<[u8; 32]>, bool))>(),
            ),
            state_plan: None,
            state_hold: None,
            config_hold: None,
            legacy_pins: Vec::new(),
        }
    }

    /// Admit one more entry of an identity catalogue before it is inserted. The guard is
    /// the overlap of a list that moves, and is dropped once the insert has returned.
    pub(super) fn identity(
        &mut self,
        path: &str,
        which: Identified,
        key: usize,
    ) -> Result<Reservation, PreflightError> {
        let charge = match which {
            Identified::Task => &mut self.identity_tasks,
            Identified::Run => &mut self.identity_runs,
            Identified::Agent => &mut self.identity_agents,
        };
        match charge.admit(key as u64, 0) {
            Ok(overlap) => Ok(overlap),
            Err(failure) => {
                self.memory_refusal(path, failure);
                Err(PreflightError::Memory(failure))
            }
        }
    }
}

/// Which identity catalogue an entry belongs to.
#[derive(Clone, Copy)]
pub(super) enum Identified {
    Task,
    Run,
    Agent,
}

impl Check<'_> {
    fn scan(&mut self, orch: &ConfinedDir) -> Result<(), PreflightError> {
        if let Some(plan) = self.plan(orch)? {
            self.examine(orch, plan)?;
        }
        Ok(())
    }

    fn into_sources(self) -> CheckedSources {
        CheckedSources {
            storage_admission: self.storage_admission,
            legacy_pins: self.legacy_pins,
            events: self.events,
            attachments: self.attachments,
            report: self.report,
            templates: self.templates,
            native: self.native,
            config: self.config,
            scratch: self.run_plan.file(),
            state: self.state_plan,
            metadata: self.metadata.into_reservation(),
            state_hold: self.state_hold,
            config_hold: self.config_hold,
        }
    }

    pub(super) fn cancelled(&self) -> Result<(), PreflightError> {
        if self.options.cancel.load(Ordering::Relaxed) {
            Err(PreflightError::Cancelled)
        } else {
            Ok(())
        }
    }

    pub(super) fn counts(&mut self) -> &mut Counts {
        &mut self.report.counts
    }

    pub(super) fn refuse(
        &mut self,
        path: &str,
        rule: &'static str,
        limit: Option<u64>,
        observed: Option<String>,
        detail: &str,
    ) {
        self.report.refusals.push(Finding {
            path: path.to_owned(),
            rule,
            limit,
            observed,
            detail: bounded(detail),
            mechanism: None,
            phase: None,
        });
    }

    /// A finding whose text the caller has already escaped and bounded part by part.
    pub(super) fn refuse_safe(&mut self, path: &str, rule: &'static str, detail: String) {
        self.report.refusals.push(Finding {
            path: path.to_owned(),
            rule,
            limit: None,
            observed: None,
            detail,
            mechanism: None,
            phase: None,
        });
    }

    pub(super) fn note(
        &mut self,
        path: &str,
        rule: &'static str,
        observed: Option<String>,
        detail: &str,
    ) {
        self.report.notes.push(Finding {
            path: path.to_owned(),
            rule,
            limit: None,
            observed,
            detail: bounded(detail),
            mechanism: None,
            phase: None,
        });
    }

    /// R65 and R97: one note for each text field of `value` that goes into a blob.
    /// `prefix` is the field path of `value` inside its file.
    pub(super) fn long_text_notes<T: serde::Serialize + ?Sized>(
        &mut self,
        path: &str,
        prefix: &str,
        value: &T,
    ) -> Result<(), PreflightError> {
        let found = super::long_text::long_texts(value)
            .map_err(|_| PreflightError::Source("a decoded value cannot be measured".into()))?;
        for text in found {
            let field = escape(OsStr::new(&format!("{prefix}{}", text.field)));
            self.report.notes.push(Finding {
                path: path.to_owned(),
                rule: "field_over_64_kib",
                limit: Some(super::long_text::INLINE_BYTES),
                observed: Some(text.bytes.to_string()),
                detail: format!("field {field} is stored as a blob"),
                mechanism: None,
                phase: None,
            });
        }
        Ok(())
    }

    pub(super) fn io(&mut self, path: &str, error: &io::Error) {
        self.refuse(path, "io", None, None, &error.to_string());
    }

    /// The selected budget refused a reservation before any write (preflight never
    /// writes). The detail is fixed text: no content, SQL or library message.
    pub(super) fn memory_refusal(&mut self, path: &str, failure: MemoryFailure) {
        self.report.refuse_memory(Finding {
            path: path.to_owned(),
            rule: super::report::MEMORY_RULE,
            limit: Some(failure.limit),
            observed: failure.observed.map(|bytes| bytes.to_string()),
            detail: "the selected import memory limit cannot admit this work; raise --memory-limit-bytes"
                .into(),
            mechanism: Some(failure.mechanism),
            phase: Some(Phase::PreWrite),
        });
    }

    pub(super) fn refusal(&mut self, path: &str, refusal: Refusal) {
        let (rule, limit, observed) = match refusal.rule {
            "parse" | "type" => ("unreadable", None, None),
            "io" => ("io", None, None),
            // The observed value is the physical line, a position and not content.
            crate::import::readback::RULE => (
                crate::import::readback::RULE,
                None,
                Some(refusal.observed.to_string()),
            ),
            rule => (
                rule,
                Some(refusal.limit),
                Some(refusal.observed.to_string()),
            ),
        };
        self.refuse(path, rule, limit, observed, &refusal.detail);
    }

    // ---- Listing: no document is read until every directory has been listed.

    fn list(&mut self, dir: &ConfinedDir, path: &str) -> Result<Listed, PreflightError> {
        let budget = self.options.entry_limit.saturating_sub(self.listed);
        match list_bounded(dir, budget, &mut self.metadata) {
            Ok(Listing {
                refused: Some(Admission::Memory(failure)),
                ..
            }) => {
                // The scan ends here: the report keeps what it has and says why. The
                // listing metadata is one aggregate ledger, so no single source item is
                // implicated and the finding carries the empty path (E26), not the
                // directory the scan happened to be listing.
                self.memory_refusal("", failure);
                Err(PreflightError::Memory(failure))
            }
            Ok(Listing {
                refused: Some(Admission::Maximum { observed }),
                ..
            }) => {
                self.refuse(
                    path,
                    "listing_metadata",
                    Some(self.options.metadata_limit),
                    observed.map(|bytes| bytes.to_string()),
                    "the listing metadata of the source exceeds its limit; no document was read",
                );
                Ok(Listed::TooMany)
            }
            Ok(listing) if listing.over => {
                let limit = self.options.entry_limit;
                self.refuse(
                    path,
                    "entries",
                    Some(limit),
                    Some(limit.saturating_add(1).to_string()),
                    "the listing of the source holds more entries than the limit; no document was read",
                );
                Ok(Listed::TooMany)
            }
            Ok(listing) => {
                self.listed += listing.names.len() as u64;
                Ok(Listed::Names(listing.names))
            }
            Err(e) => {
                self.io(path, &e);
                Ok(Listed::Skipped)
            }
        }
    }

    /// A listed directory entry that the table expects to be a directory.
    fn open_dir(&mut self, parent: &ConfinedDir, name: &OsStr, path: &str) -> Option<ConfinedDir> {
        match kind(parent, name) {
            Ok(k) => {
                if let Some(why) = k.why_not_directory() {
                    self.refuse(path, "file_kind", None, None, why);
                    return None;
                }
            }
            Err(e) => {
                self.io(path, &e);
                return None;
            }
        }
        match parent.open_dir(name) {
            Ok(dir) => Some(dir),
            Err(ConfinedError::Io(e)) => {
                self.io(path, &e);
                None
            }
            Err(other) => {
                self.refuse(path, "file_kind", None, None, phrase(&other));
                None
            }
        }
    }

    fn plan(&mut self, orch: &ConfinedDir) -> Result<Option<Plan>, PreflightError> {
        let names = match self.list(orch, ".")? {
            Listed::Names(names) => names,
            Listed::TooMany => return Ok(None),
            Listed::Skipped => {
                // The cause was recorded as a finding; the check cannot go on without it.
                let cause = self
                    .report
                    .refusals
                    .listed
                    .last()
                    .map_or_else(String::new, |f| f.detail.clone());
                return Err(PreflightError::Io(io::Error::other(format!(
                    "the source directory could not be listed: {cause}"
                ))));
            }
        };
        let mut plan = Plan {
            has_state: false,
            has_config: false,
            stores: Vec::new(),
            attachments: None,
            workspaces: Vec::new(),
        };
        for name in &names {
            self.cancelled()?;
            let path = relative(&[name]);
            match top(name) {
                Top::State => plan.has_state = true,
                Top::Config => plan.has_config = true,
                Top::InPlace => self.counts().left_in_place += 1,
                Top::Unknown => self.note(
                    &path,
                    "not_imported",
                    None,
                    "a path with no rule: not imported, and not entered if it is a directory",
                ),
                Top::Store(store) => {
                    let Some(dir) = self.open_dir(orch, name, &path) else {
                        continue;
                    };
                    match self.list(&dir, &path)? {
                        Listed::Names(names) => plan.stores.push((store, Level { dir, names })),
                        Listed::Skipped => {}
                        Listed::TooMany => return Ok(None),
                    }
                }
                Top::Workspaces => {
                    // R117: its names alone. No entry of it is opened, entered or judged.
                    let Some(dir) = self.open_dir(orch, name, &path) else {
                        continue;
                    };
                    match self.list(&dir, &path)? {
                        Listed::Names(names) => plan.workspaces = names,
                        Listed::Skipped => {}
                        Listed::TooMany => return Ok(None),
                    }
                }
                Top::Attachments => {
                    let Some(dir) = self.open_dir(orch, name, &path) else {
                        continue;
                    };
                    let tasks = match self.list(&dir, &path)? {
                        Listed::Names(tasks) => tasks,
                        Listed::Skipped => continue,
                        Listed::TooMany => return Ok(None),
                    };
                    let mut dirs = Vec::with_capacity(tasks.len());
                    for task in tasks {
                        self.cancelled()?;
                        let inner = relative(&[name, &task]);
                        let Some(sub) = self.open_dir(&dir, &task, &inner) else {
                            dirs.push(AttachDir {
                                name: task,
                                ok: false,
                                files: Vec::new(),
                            });
                            continue;
                        };
                        match self.list(&sub, &inner)? {
                            Listed::Names(files) => dirs.push(AttachDir {
                                name: task,
                                ok: true,
                                files,
                            }),
                            Listed::Skipped => dirs.push(AttachDir {
                                name: task,
                                ok: false,
                                files: Vec::new(),
                            }),
                            Listed::TooMany => return Ok(None),
                        }
                    }
                    plan.attachments = Some((dir, dirs));
                }
            }
        }
        Ok(Some(plan))
    }

    // ---- Reading: each document is measured on the bytes that are then decoded.

    pub(super) fn acquire(&mut self, dir: &ConfinedDir, name: &OsStr, path: &str) -> Option<File> {
        match kind(dir, name) {
            Ok(k) => {
                if let Some(why) = k.why_not_file() {
                    self.refuse(path, "file_kind", None, None, why);
                    return None;
                }
            }
            Err(e) => {
                self.io(path, &e);
                return None;
            }
        }
        match dir.open_file(name, FileAccess::Untrusted) {
            Ok(file) => Some(file),
            Err(ConfinedError::Io(e)) => {
                self.io(path, &e);
                None
            }
            // Replaced between the listing's stat and the open: still never read.
            Err(other) => {
                self.refuse(path, "file_kind", None, None, phrase(&other));
                None
            }
        }
    }

    #[cfg(test)]
    pub(super) fn read(
        &mut self,
        file: impl Read,
        limit: usize,
        path: &str,
    ) -> Result<Option<Vec<u8>>, PreflightError> {
        let reader = Cancelable {
            inner: file,
            flag: &self.options.cancel,
        };
        match crate::import::document::read_bounded(reader, limit) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(refusal) => {
                self.cancelled()?;
                self.refusal(path, refusal);
                Ok(None)
            }
        }
    }

    /// Reserve `bytes` on the selected ledger before the allocation they pay for. A
    /// refusal is recorded in the report and ends the scan, as an event file's does.
    pub(super) fn admit(
        &mut self,
        path: &str,
        bytes: Option<u64>,
    ) -> Result<Reservation, PreflightError> {
        match super::admission::reserve(&self.options.budget, bytes) {
            Ok(hold) => Ok(hold),
            Err(failure) => {
                self.memory_refusal(path, failure);
                Err(PreflightError::Memory(failure))
            }
        }
    }

    /// [`Check::read`] with the buffer admitted first. The file is measured and one block
    /// of that length is reserved and then allocated; the read may take no more than that,
    /// so a file that grows afterwards is refused at the admitted length instead of read
    /// toward the content limit. The guard lives as long as the bytes do.
    pub(super) fn read_admitted(
        &mut self,
        file: &File,
        limit: usize,
        path: &str,
    ) -> Result<Option<(Vec<u8>, Reservation)>, PreflightError> {
        let admitted = file.metadata()?.len().min(limit as u64);
        let hold = self.admit(path, Some(super::admission::block(admitted)))?;
        let ceiling = usize::try_from(admitted)
            .map_err(|_| PreflightError::Source("source size overflow".into()))?;
        let reader = Cancelable {
            inner: file,
            flag: &self.options.cancel,
        };
        match read_admitted(reader, ceiling) {
            Ok(bytes) => Ok(Some((bytes, hold))),
            Err(refusal) => {
                self.cancelled()?;
                self.refusal(path, refusal);
                Ok(None)
            }
        }
    }

    /// The structural pass of a JSON document, admitted first: it owns two small stacks and
    /// the text it validates. The shape it counts is what the decode is admitted from.
    pub(super) fn json_pass(
        &mut self,
        bytes: &[u8],
        path: &str,
    ) -> Result<Option<Shape>, PreflightError> {
        let pass = self.admit(path, super::admission::json_pass(bytes.len() as u64))?;
        let shape = shape_json(bytes, Limits::JSON);
        drop(pass);
        match shape {
            Ok(shape) => Ok(Some(shape)),
            Err(refusal) => {
                self.refusal(path, refusal);
                Ok(None)
            }
        }
    }

    /// A JSON document decoded into `T`, the tree admitted from its shape before it is built.
    /// The guard is the tree's, and the caller keeps it for as long as the value lives.
    pub(super) fn json<T: DeserializeOwned>(
        &mut self,
        bytes: &[u8],
        path: &str,
        need: impl FnOnce(&Shape) -> Option<u64>,
    ) -> Result<Option<(T, Reservation)>, PreflightError> {
        let Some(shape) = self.json_pass(bytes, path)? else {
            return Ok(None);
        };
        let hold = self.admit(path, need(&shape))?;
        match decode_checked_json::<T>(bytes) {
            Ok(value) => Ok(Some((value, hold))),
            Err(refusal) => {
                self.refusal(path, refusal);
                Ok(None)
            }
        }
    }

    /// The structural pass of a YAML document: its parser's events and anchors are admitted
    /// first, and what it counts is what the decode is admitted from. A refusal is returned
    /// for the caller to record, as config has words of its own for an empty stream.
    pub(super) fn yaml_pass(
        &mut self,
        bytes: &[u8],
        path: &str,
    ) -> Result<Result<Expanded, Refusal>, PreflightError> {
        // Every anchor is defined by an `&`: their number bounds what the pass keeps for them.
        let ampersands = bytes.iter().filter(|byte| **byte == b'&').count() as u64;
        let pass = self.admit(
            path,
            super::admission::yaml_pass(
                bytes.len() as u64,
                crate::import::document::flow_span(bytes),
                ampersands,
            ),
        )?;
        let outcome = expand_yaml(bytes, Limits::YAML);
        drop(pass);
        Ok(outcome)
    }

    /// R104: the document's own id is the stem of its file.
    fn own_id(&mut self, path: &str, own: &str, stem: &[u8]) -> bool {
        if own.as_bytes() == stem {
            return true;
        }
        self.refuse(
            path,
            "id",
            None,
            Some(escape(OsStr::new(own))),
            "the document's own id is not the stem of its file",
        );
        false
    }

    fn examine(&mut self, orch: &ConfinedDir, plan: Plan) -> Result<(), PreflightError> {
        if let Some((_, dirs)) = &plan.attachments {
            // Reserved exactly, within the listing metadata charge of these names.
            self.attachment_names.reserve(dirs.len());
            for dir in dirs.iter().filter(|dir| dir.ok) {
                let mut files = Catalogue::new();
                files.reserve(dir.files.len());
                for name in &dir.files {
                    files.insert(name.as_bytes().to_vec(), None);
                }
                self.attachment_names
                    .insert(dir.name.as_bytes().to_vec(), files);
            }
        }
        for (store, level) in plan.stores {
            self.store(store, level)?;
        }
        self.cancelled()?;
        self.config(orch, plan.has_config)?;
        self.state(orch, plan.has_state)?;
        // The retry validation reserves on the ledger; like an event file, a refusal
        // ends the scan here and the report keeps its finding.
        if self.report.refused()
            && let Some(failure) = self.options.budget.failure()
        {
            return Err(PreflightError::Memory(failure));
        }
        // State reconciliation is the last consumer of the source identities.
        drop(std::mem::take(&mut self.identities));
        if let Some((dir, attachments)) = &plan.attachments {
            self.attachments(dir, attachments)?;
        }
        self.workspaces(&plan.workspaces);
        Ok(())
    }

    fn store(&mut self, store: Store, level: Level) -> Result<(), PreflightError> {
        let mut index = if store.has_index() {
            Some(self.index_plan(store, &level)?)
        } else {
            None
        };
        if store == Store::Tasks {
            // Both take at most one key for each listed name; reserved exactly,
            // within that name's listing metadata charge.
            self.tasks.reserve(level.names.len());
            self.run_plan.reserve_branches(level.names.len());
        }
        let mut names: Vec<_> = level.names.iter().collect();
        if store.has_index() {
            // Removing the extension changes prefix order: a-b.json precedes
            // a.json as a file name, but the entity id a precedes a-b. The index
            // plan is matched in this order.
            ByteRadix::sort(&mut names, |name| order_key(store, name));
        }
        for (file_position, &name) in names.iter().enumerate() {
            self.cancelled()?;
            let path = relative(&[OsStr::new(store.dir()), name]);
            match classify(store, name) {
                Name::Other => self.note(
                    &path,
                    "not_imported",
                    None,
                    "a path with no rule: not imported",
                ),
                Name::Index => {}
                Name::Template => {
                    let Some(file) = self.acquire(&level.dir, name, &path) else {
                        continue;
                    };
                    if let Some((bytes, _read)) =
                        self.read_admitted(&file, TEMPLATE_BYTES, &path)?
                    {
                        if name.to_str().is_none() || std::str::from_utf8(&bytes).is_err() {
                            self.refuse(
                                &path,
                                "utf8",
                                None,
                                None,
                                "template stem and body must be UTF-8",
                            );
                            continue;
                        }
                        self.storage_admission
                            .observe(
                                &(
                                    name.to_str().expect("checked UTF-8"),
                                    std::str::from_utf8(&bytes).expect("checked UTF-8"),
                                ),
                                0,
                                name.len() as u64,
                                false,
                                &self.options.budget,
                            )
                            .map_err(PreflightError::Memory)?;
                        self.templates.push(super::TemplateSource {
                            bytes: bytes.len() as u64,
                            name: name.to_owned(),
                            hash: format!("{:x}", Sha256::digest(&bytes)),
                        });
                        self.counts().templates += 1;
                    }
                }
                Name::Events(stem) => {
                    if is_id(stem) {
                        self.events(&level.dir, name, &path)?;
                    } else {
                        self.bad_stem(&path);
                    }
                }
                Name::Document(stem) => {
                    if !is_id(stem) {
                        self.bad_stem(&path);
                        if let Some(index) = &mut index {
                            self.index_invalid_file(index, stem);
                        }
                        continue;
                    }
                    if store == Store::Tasks {
                        // R104: `workspaces/<task id>` is the one place an id still names a
                        // directory, and these two would name the directory itself or its parent.
                        if matches!(stem, b"." | b"..") {
                            self.refuse(
                                &path,
                                "id",
                                None,
                                None,
                                "a task id may not be `.` or `..`",
                            );
                            if let Some(index) = &mut index {
                                self.index_invalid_file(index, stem);
                            }
                            continue;
                        }
                        self.register_task(stem, &path);
                    }
                    let value = self.document(store, &level.dir, name, stem, &path, &names)?;
                    if let Some(index) = &mut index {
                        match value {
                            Some(value) => {
                                if let Some(position) =
                                    self.index_file(store.dir(), index, stem, &value.content)?
                                {
                                    self.native.push(super::NativeSource {
                                        store: store.dir(),
                                        name: name.to_owned(),
                                        id: String::from_utf8(stem.to_vec())
                                            .expect("validated stem"),
                                        hash: value.content.1,
                                        position,
                                        run: None,
                                        task_file: value.task_file,
                                        json_row: value.json_row,
                                        checked_bytes: value.bytes,
                                        task_bytes: value.task_bytes,
                                    });
                                }
                            }
                            None => self.index_invalid_file(index, stem),
                        }
                    } else if matches!(store, Store::Teams | Store::Runs)
                        && let Some(value) = value
                    {
                        // Teams have no index. Keep the listing's filename-byte
                        // order, including prefix pairs such as a-b.yml / a.yml.
                        self.native.push(super::NativeSource {
                            store: store.dir(),
                            name: name.to_owned(),
                            id: String::from_utf8(stem.to_vec()).expect("validated stem"),
                            hash: value.content.1,
                            position: file_position as u64,
                            run: None,
                            task_file: value.task_file,
                            json_row: value.json_row,
                            checked_bytes: value.bytes,
                            task_bytes: value.task_bytes,
                        });
                    }
                }
            }
        }
        if let Some(index) = index {
            self.finish_index(store.dir(), index);
        }
        Ok(())
    }

    fn bad_stem(&mut self, path: &str) {
        self.refuse(
            path,
            "id",
            None,
            None,
            "the stem of the file is outside the alphabet A-Z a-z 0-9 . _ -",
        );
    }

    /// R117: no two task ids with one fold key. Neither id is changed.
    fn register_task(&mut self, stem: &[u8], path: &str) {
        let key = fold(stem);
        match self.tasks.get(&key) {
            Some(first) if first != stem => {
                let first = escape(OsStr::from_bytes(first));
                self.refuse(
                    path,
                    "id_alias",
                    None,
                    Some(first),
                    "two task ids differ only in the case of ASCII letters",
                );
            }
            Some(_) => {}
            None => {
                self.tasks.insert(key, stem.to_vec());
            }
        }
    }

    fn document(
        &mut self,
        store: Store,
        dir: &ConfinedDir,
        name: &OsStr,
        stem: &[u8],
        path: &str,
        listed: &[&OsString],
    ) -> Result<Option<CheckedDocument>, PreflightError> {
        let Some(file) = self.acquire(dir, name, path) else {
            return Ok(None);
        };
        let yaml = matches!(
            store,
            Store::Tasks | Store::Agents | Store::Goals | Store::Teams
        );
        let limit = if yaml {
            Limits::YAML.bytes
        } else {
            Limits::JSON.bytes
        };
        let task_file = (store == Store::Tasks)
            .then(|| super::TaskFile::capture(dir, &file))
            .transpose()?;
        let Some((bytes, _bytes_hold)) = self.read_admitted(&file, limit, path)? else {
            return Ok(None);
        };
        if task_file
            .as_ref()
            .is_some_and(|pin| pin.bytes != bytes.len() as u64)
        {
            return Err(PreflightError::Source(
                "Task size changed during preflight".into(),
            ));
        }
        // Keep the native typed decoders: building a JSON Value first would
        // silently accept repeated known members of a JSON entity.
        let mut agent_policy = None;
        let len = bytes.len() as u64;
        let mut json_row = None;
        let mut task_bytes = None;
        let (own, value, nodes, view) = if yaml {
            // The structural pass says how large the tree will be; what the decode, the
            // JSON copy, its text and the typed value hold together is admitted from that
            // before any of it is built, and the part that outlives this call is split off.
            let expanded = match self.yaml_pass(&bytes, path)? {
                Ok(expanded) => expanded,
                Err(refusal) => {
                    self.refusal(path, refusal);
                    return Ok(None);
                }
            };
            let sizes = super::admission::yaml_document(len, &expanded);
            let mut hold = self.admit(path, sizes.map(|(working, _)| working))?;
            let view = hold.split_off(sizes.map_or(0, |(_, kept)| kept));
            let value = match self
                .runtime
                .block_on(decode_checked_yaml::<serde_yaml_ng::Value>(&bytes))
            {
                Ok(value) => value,
                Err(refusal) => {
                    self.refusal(path, refusal);
                    return Ok(None);
                }
            };
            // A YAML-only key cannot equal a JSON index entry. It is still legal
            // in an ignored entity field, as it was to 1.0's typed YAML reader.
            let comparison = serde_json::to_value(&value)
                .ok()
                .and_then(|v| serde_json::value::to_raw_value(&v).ok());
            let own = match store {
                Store::Tasks => {
                    let task = serde_yaml_ng::from_value::<orch_domain::Task>(value);
                    let _identity = match &task {
                        Ok(d) if d.id.as_bytes() == stem => {
                            Some(self.identity(path, Identified::Task, d.id.len())?)
                        }
                        _ => None,
                    };
                    if let Ok(d) = &task {
                        self.storage_admission.observe_task(d, &self.options.budget).map_err(PreflightError::Memory)?;
                    }
                    if let Ok(d) = &task
                        && d.id.as_bytes() == stem
                    {
                        for (position, declared) in d.attachments.iter().flatten().enumerate() {
                            if let Some(matched) = self.attachment_names.get_mut_key(d.id.as_bytes()).and_then(|names| names.get_mut_key(declared.as_bytes())) {
                                // The first declaration of a name; duplicates keep it.
                                matched.get_or_insert(position);
                            } else {
                                self.note(path, "dangling_reference", None, &format!("attachment name {declared:?} has no listed file; no reference is imported"));
                            }
                        }
                    }
                    if let Ok(d) = &task
                        && d.id.as_bytes() == stem
                    {
                        self.long_text_notes(path, "", d)?;
                        for missing in d.depends_on.iter().filter(|id| !listed_task(listed, id)) {
                            let missing = bounded(missing);
                            self.note(path, "dangling_reference", Some(missing), "depends_on names a task that has no file; the task is imported");
                        }
                    }
                    if let Ok(d) = &task
                        && d.id.as_bytes() == stem
                        && let Some(branch) =
                            d.proof.as_ref().and_then(|proof| proof.branch.as_ref())
                    {
                        self.run_plan.branch(&d.id, branch)?;
                    }
                    task.map(|d| {
                        if d.id.as_bytes() == stem {
                            self.identities.tasks.insert(d.id.clone(), d.status);
                        }
                        d.id
                    })
                }
                Store::Agents => {
                    let agent = serde_yaml_ng::from_value::<orch_domain::Agent>(value);
                    let _identity = match &agent {
                        Ok(d) if d.id.as_bytes() == stem => {
                            Some(self.identity(path, Identified::Agent, d.id.len())?)
                        }
                        _ => None,
                    };
                    if let Ok(d) = &agent {
                        self.storage_admission.observe(d, 0, d.id.len() as u64, false, &self.options.budget)
                            .map_err(PreflightError::Memory)?;
                    }
                    if let Ok(d) = &agent {
                        self.long_text_notes(path, "", d)?;
                    }
                    agent.map(|d| {
                    agent_policy = Some(d.config.approval_policy);
                    if d.id.as_bytes() == stem {
                        self.identities.agents.insert(
                            d.id.clone(),
                            (
                                d.current_task
                                    .as_deref()
                                    .map(crate::import::state::identity),
                                d.remote.is_some(),
                            ),
                        );
                    }
                    d.id
                    })
                }
                Store::Goals => {
                    let decoded = serde_yaml_ng::from_value::<orch_domain::Goal>(value);
                    if let Ok(d) = &decoded {
                        self.storage_admission.observe(d, 0, d.id.len() as u64, false, &self.options.budget)
                            .map_err(PreflightError::Memory)?;
                    }
                    if let Ok(d) = &decoded {
                        self.long_text_notes(path, "", d)?;
                    }
                    decoded.map(|d| d.id)
                }
                Store::Teams => {
                    let decoded = serde_yaml_ng::from_value::<orch_domain::Team>(value);
                    if let Ok(d) = &decoded {
                        self.storage_admission.observe(d, (d.members.len() + d.task_pool.len()) as u64,
                            d.id.len() as u64, false, &self.options.budget).map_err(PreflightError::Memory)?;
                    }
                    if let Ok(d) = &decoded {
                        self.long_text_notes(path, "", d)?;
                    }
                    decoded.map(|d| d.id)
                }
                _ => unreachable!("YAML store"),
            }
            .map_err(|e| e.to_string());
            (own, comparison, expanded.nodes, view)
        } else {
            let Some(shape) = self.json_pass(&bytes, path)? else {
                return Ok(None);
            };
            json_row = Some(
                super::admission::json_row(len, &shape, store == Store::Runs).ok_or_else(|| {
                    PreflightError::Memory(
                        self.options
                            .budget
                            .overflow(crate::import::memory::Mechanism::Orch),
                    )
                })?,
            );
            let sizes = super::admission::json_document(len, &shape, store == Store::Runs);
            let mut hold = self.admit(path, sizes.map(|(working, _)| working))?;
            let view = hold.split_off(sizes.map_or(0, |(_, kept)| kept));
            let own = match store {
                Store::Messages => {
                    let decoded = serde_json::from_slice::<orch_domain::Message>(&bytes);
                    if let Ok(d) = &decoded {
                        self.storage_admission.observe(d, 0, d.id.len() as u64, false, &self.options.budget)
                            .map_err(PreflightError::Memory)?;
                    }
                    if let Ok(d) = &decoded {
                        self.long_text_notes(path, "", d)?;
                    }
                    decoded.map(|d| d.id)
                }
                Store::Context => {
                    let decoded = serde_json::from_slice::<orch_core::storage::ContextEntry>(&bytes);
                    if let Ok(d) = &decoded {
                        self.storage_admission.observe(d, 0, d.key.len() as u64, false, &self.options.budget)
                            .map_err(PreflightError::Memory)?;
                    }
                    if let Ok(d) = &decoded {
                        self.long_text_notes(path, "", d)?;
                    }
                    decoded.map(|d| d.key)
                }
                Store::Runs => match crate::import::legacy_run::decode(&bytes) {
                    Ok((run, discarded)) => {
                        self.storage_admission.observe_run(&run, &self.options.budget)
                            .map_err(PreflightError::Memory)?;
                        task_bytes = Some(run.task_id.len() as u64);
                        if discarded {
                            self.note(path, "legacy_run_process_start", None,
                                "ignored legacy-unknown process_start; source identity grants no process authority");
                        }
                        if run.id.as_bytes() == stem {
                            self.long_text_notes(path, "", &run)?;
                            self.run_plan.run(&run)?;
                            let _identity = self.identity(path, Identified::Run, run.id.len())?;
                            self.identities.runs.insert(run.id.clone(), (crate::import::state::identity(&run.task_id), crate::import::state::identity(&run.agent_id), run.status));
                        }
                        Ok(run.id)
                    }
                    Err(refusal) => {
                        self.refusal(path, refusal);
                        return Ok(None);
                    }
                },
                _ => unreachable!("JSON store"),
            }
            .map_err(|e| e.to_string());
            let comparison = serde_json::from_slice::<Box<RawValue>>(&bytes)
                .expect("JSON budget pass checked the syntax");
            (own, Some(comparison), shape.nodes, view)
        };
        let own = match own {
            Ok(own) => own,
            Err(e) => {
                self.refusal(path, Refusal::invalid("type", e));
                return Ok(None);
            }
        };
        if !self.own_id(path, &own, stem) {
            return Ok(None);
        }
        match agent_policy {
            Some(Some(orch_domain::agent::ApprovalPolicy::Auto)) => self.auto_agent = true,
            Some(None) => self.inherited_agent_policy = true,
            _ => {}
        }
        let counts = self.counts();
        match store {
            Store::Tasks => counts.tasks += 1,
            Store::Agents => counts.agents += 1,
            Store::Goals => counts.goals += 1,
            Store::Teams => counts.teams += 1,
            Store::Messages => counts.messages += 1,
            Store::Context => counts.context += 1,
            Store::Runs => counts.runs += 1,
            Store::Templates => {}
        }
        Ok(Some(CheckedDocument {
            content: DocumentContent(value, format!("{:x}", Sha256::digest(&bytes)), nodes, view),
            task_file,
            json_row,
            bytes: len,
            task_bytes,
        }))
    }

    fn config(&mut self, orch: &ConfinedDir, present: bool) -> Result<(), PreflightError> {
        use super::admission::{json_of_yaml, yaml_config};
        let path = "config.yml";
        // Every guard below is released when this function returns, except the rows'.
        let (value, _json, document) = if present {
            let Some(file) = self.acquire(orch, OsStr::new(path), path) else {
                return Ok(());
            };
            let Some((bytes, read)) = self.read_admitted(&file, Limits::YAML.bytes, path)? else {
                return Ok(());
            };
            self.config.hash = Some(format!("{:x}", Sha256::digest(&bytes)));
            self.config.bytes = bytes.len() as u64;
            let expanded = match self.yaml_pass(&bytes, path)? {
                Ok(expanded) => expanded,
                Err(mut refusal) => {
                    if refusal.rule == "documents" && refusal.observed == 0 {
                        refusal.detail.push_str("; 1.0 read this file as its defaults; after taking a copy, write {} to keep those defaults");
                    }
                    self.refusal(path, refusal);
                    return Ok(());
                }
            };
            // The YAML tree, with the parser's events and the rebuild that applies the
            // merge keys, and the JSON copy made from it are live together.
            let json_bytes = json_of_yaml(&expanded);
            let mut trees = self.admit(path, yaml_config(bytes.len() as u64, &expanded))?;
            let value = match self
                .runtime
                .block_on(decode_checked_yaml::<serde_yaml_ng::Value>(&bytes))
            {
                Ok(value) => value,
                Err(refusal) => {
                    self.refusal(path, refusal);
                    return Ok(());
                }
            };
            let json = serde_json::to_value(&value);
            // The YAML tree and the bytes are done with: what stays is the JSON copy.
            drop(value);
            drop(bytes);
            drop(read);
            let json_hold = trees.split_off(json_bytes.unwrap_or(0));
            drop(trees);
            let value = match json {
                Ok(value) => value,
                Err(e) => {
                    self.refusal(path, Refusal::invalid("type", e));
                    return Ok(());
                }
            };
            if !value.is_object() {
                self.refusal(path, Refusal::invalid("type", "expected a mapping; 1.0 read this file as its defaults; after taking a copy, write {} to keep those defaults"));
                return Ok(());
            }
            (value, json_hold, Some(expanded))
        } else {
            (serde_json::json!({}), None, None)
        };
        // The unknown keys and the merged document are each a tree of their own, never
        // larger than the JSON value they are made from beside the defaults; the typed
        // configuration is read from the merged one by reference. A missing file decodes
        // nothing, and the defaults are not input.
        let derived = self.admit(
            path,
            match &document {
                Some(document) => json_of_yaml(document)
                    .and_then(|tree| tree.checked_mul(2))
                    .and_then(|trees| trees.checked_add(32_768)),
                None => Some(0),
            },
        )?;
        let defaults = legacy_defaults();
        let unknown = unknown_config(&value, &defaults);
        let size = json_len(&unknown);
        self.report.legacy_config_bytes = size;
        if size > 65_536 {
            self.refuse(
                path,
                "legacy_config_bytes",
                Some(65_536),
                Some(size.to_string()),
                "unknown configuration keys exceed the legacy.config byte limit",
            );
            return Ok(());
        }
        self.config_unknown_notes(path, &unknown, "");
        let merged = orch_domain::deep_merge(&defaults, &value);
        self.long_text_notes(path, "", &merged)?;
        let config =
            match <orch_domain::OrchestratorConfig as serde::Deserialize>::deserialize(&merged) {
                Ok(config) => config,
                Err(e) => {
                    self.refusal(path, Refusal::invalid("type", e));
                    return Ok(());
                }
            };
        // The rows keep the text of every leaf they hold and of the unknown keys, and
        // each text can have grown to twice its length. They stay for the prepared
        // import; the surplus of the bound is released once they exist. A missing file
        // makes the rows of the defaults, which are not input.
        let rows_hold = if document.is_some() {
            let bound = super::admission::config_rows(json_len(&merged), size);
            Some((self.admit(path, bound)?, bound))
        } else {
            None
        };
        let limit_set = value.pointer("/scheduling/max_concurrent_agents").is_some();
        let mut rows = compatibility::native_config(&merged, &defaults, &unknown);
        // A source that sets no agent limit stores none: 1.1 reads an absent
        // `run_cap` as six (T21-O1). A set one, six included, is copied.
        if !limit_set {
            rows.retain(|row| row.key != "run_cap");
        }
        let rows_hold = match rows_hold {
            None => None,
            Some((mut hold, bound)) => {
                let surplus = super::admission::config_rows_kept(&rows)
                    .zip(bound)
                    .and_then(|(kept, bound)| bound.checked_sub(kept))
                    .and_then(|surplus| hold.split_off(surplus));
                let Some(surplus) = surplus else {
                    // The bound did not cover what was built: refuse, never under-count.
                    let failure = self
                        .options
                        .budget
                        .overflow(crate::import::memory::Mechanism::Orch);
                    self.memory_refusal(path, failure);
                    return Err(PreflightError::Memory(failure));
                };
                drop(surplus);
                Some(hold)
            }
        };
        drop(derived);
        self.config.rows = rows;
        self.config_hold = rows_hold;
        self.report.run_cap = Some(config.scheduling.max_concurrent_agents as u64);
        self.report.run_cap_default = !limit_set;
        self.report.preapproval_requires_confirmation = self.auto_agent
            || (self.inherited_agent_policy
                && config.defaults.agent.approval_policy
                    == orch_domain::agent::ApprovalPolicy::Auto);
        if self.report.preapproval_requires_confirmation {
            self.note(path, "preapproval_confirmation", None, "the owner must confirm preapproval: auto agents are implicitly trusted to run unattended; source input alone never grants trust");
        }
        Ok(())
    }

    fn events(
        &mut self,
        dir: &ConfinedDir,
        name: &OsStr,
        path: &str,
    ) -> Result<(), PreflightError> {
        let Some(file) = self.acquire(dir, name, path) else {
            return Ok(());
        };
        let pin = super::TaskFile::capture(dir, &file)?;
        let start = self.event_auth.start()?;
        let mut reader = super::events::HashRead::new(super::event_auth::Recording::new(
            Cancelable {
                inner: file,
                flag: &self.options.cancel,
            },
            &mut self.event_auth,
        ));
        let (events, gaps) = match count_events(&mut reader, &self.options.budget) {
            Ok(counted) => counted,
            Err(EventError::Refusal(refusal)) => {
                self.cancelled()?;
                // An authentication record the ledger refused surfaces as a read
                // error; the ledger holds the typed failure.
                if refusal.rule == "io"
                    && let Some(failure) = self.options.budget.failure()
                {
                    self.memory_refusal(path, failure);
                    return Err(PreflightError::Memory(failure));
                }
                self.refusal(path, refusal);
                return Ok(());
            }
            Err(EventError::Memory(failure)) => {
                self.cancelled()?;
                // The scan ends here: the report keeps what it has and says why.
                self.memory_refusal(path, failure);
                return Err(PreflightError::Memory(failure));
            }
        };
        let hash = reader.hash();
        let authentication = self.event_auth.extent(start, pin.bytes)?;
        self.events.push(super::events::EventSource {
            name: name.to_owned(),
            run: name
                .to_str()
                .ok_or_else(|| PreflightError::Source("event name is not UTF-8".into()))?
                .strip_suffix(".jsonl")
                .ok_or_else(|| PreflightError::Source("event extension changed".into()))?
                .to_owned(),
            hash,
            authentication,
            pin,
        });
        let counts = self.counts();
        counts.run_event_files += 1;
        counts.run_events += events;
        counts.run_event_gaps += gaps;
        if gaps > 0 {
            self.note(
                path,
                "run_event_gaps",
                Some(gaps.to_string()),
                "lines that were not stored; lines like them that follow count once",
            );
        }
        Ok(())
    }

    fn attachments(
        &mut self,
        root: &ConfinedDir,
        dirs: &[AttachDir],
    ) -> Result<(), PreflightError> {
        for entry in dirs.iter().filter(|d| d.ok) {
            self.cancelled()?;
            let area = OsStr::new("attachments");
            let path = relative(&[area, &entry.name]);
            let Some(dir) = self.open_dir(root, &entry.name, &path) else {
                continue;
            };
            self.counts().attachment_dirs += 1;
            let key = fold(entry.name.as_bytes());
            if !self
                .tasks
                .get(&key)
                .is_some_and(|id| id.as_slice() == entry.name.as_bytes())
            {
                self.note(
                    &path,
                    "dangling_reference",
                    None,
                    "no task has this exact id",
                );
            }
            for name in &entry.files {
                self.cancelled()?;
                let path = relative(&[area, &entry.name, name]);
                let Some(file) = self.acquire(&dir, name, &path) else {
                    continue;
                };
                let pin = super::TaskFile::capture(&dir, &file)?;
                let matched = self
                    .attachment_names
                    .get_key(entry.name.as_bytes())
                    .and_then(|names| names.get_key(name.as_bytes()))
                    .copied()
                    .flatten();
                if let Some(hash) = self.measure(file, &path)? {
                    if let Some(declaration) = matched {
                        self.attachments.push(super::AttachmentSource {
                            task: entry.name.clone(),
                            name: name.clone(),
                            hash,
                            declaration,
                            pin,
                        });
                    } else {
                        self.note(&path, "dangling_reference", None, "file is not declared by an existing task; no attachment reference is imported");
                    }
                }
            }
        }
        Ok(())
    }

    /// An attachment is measured by reading it to the bound and one byte more, and is
    /// not parsed or kept: what the import reads, not what `fstat` says.
    fn measure(&mut self, file: File, path: &str) -> Result<Option<String>, PreflightError> {
        let mut reader = super::events::HashRead::new(Cancelable {
            inner: file,
            flag: &self.options.cancel,
        });
        match io::copy(
            &mut (&mut reader).take(ATTACHMENT_BYTES + 1),
            &mut io::sink(),
        ) {
            Ok(n) if n > ATTACHMENT_BYTES => self.refusal(
                path,
                Refusal {
                    rule: "bytes",
                    limit: ATTACHMENT_BYTES,
                    observed: n,
                    detail: format!("bytes: limit {ATTACHMENT_BYTES}, observed at least {n}"),
                },
            ),
            Ok(n) => {
                let counts = self.counts();
                counts.attachments += 1;
                counts.attachment_bytes += n;
                return Ok(Some(reader.hash()));
            }
            Err(e) => {
                self.cancelled()?;
                self.io(path, &e);
            }
        }
        Ok(None)
    }

    /// R117: the names of `workspaces/` against the task ids of the source.
    fn workspaces(&mut self, names: &[OsString]) {
        for name in names {
            self.counts().workspaces_listed += 1;
            let path = relative(&[OsStr::new("workspaces"), name]);
            match self.tasks.get(&fold(name.as_bytes())) {
                Some(id) if id.as_slice() == name.as_bytes() => {}
                Some(id) => {
                    let id = escape(OsStr::from_bytes(id));
                    self.refuse(
                        &path,
                        "workspace_alias",
                        None,
                        Some(id),
                        "this name differs only in ASCII case from a task's id and is not that id",
                    );
                }
                None => self.note(
                    &path,
                    "workspace_unclaimed",
                    None,
                    "no task names this workspace; it is left in place",
                ),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Fails(&'static [u8]);
    impl Read for Fails {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.0.is_empty() {
                return Err(io::Error::from(io::ErrorKind::PermissionDenied));
            }
            let n = self.0.len().min(buf.len());
            buf[..n].copy_from_slice(&self.0[..n]);
            self.0 = &self.0[n..];
            Ok(n)
        }
    }

    #[test]
    fn the_count_reserves_the_structural_working_set_before_it_checks_a_line() {
        use crate::import::document::check_json_working;
        use crate::import::event::charge;
        use crate::import::memory::{Mechanism, MemoryFailure, MemoryLimit};
        let fixed = charge::line_working(&Limits::EVENT).unwrap();
        let line = b"not json\n";
        let need = fixed + check_json_working(line.len() - 1, Limits::EVENT).unwrap();
        let budget = |bytes: u64| Budget::new(bytes.to_string().parse::<MemoryLimit>().unwrap());
        // The line is a gap at exactly the need, and everything is released.
        let b = budget(need);
        assert_eq!(count_events(&line[..], &b).unwrap(), (0, 1));
        assert_eq!(b.remaining().unwrap(), need);
        // One byte below it, the structural reservation is refused before the check runs:
        // a memory refusal, not a gap and not a refusal of the line.
        let b = budget(need - 1);
        let Err(EventError::Memory(failure)) = count_events(&line[..], &b) else {
            panic!("expected a memory refusal");
        };
        assert_eq!(
            failure,
            MemoryFailure {
                limit: need - 1,
                observed: Some(need),
                mechanism: Mechanism::Orch
            }
        );
        assert_eq!(b.remaining().unwrap(), need - 1, "released");
    }

    #[test]
    fn a_read_error_in_the_middle_of_an_event_file_is_an_error_and_not_a_gap() {
        let event = br#"{"timestamp":"t","type":"done","data":"x"}"#;
        let mut text = event.to_vec();
        text.extend_from_slice(b"\n");
        let leaked: &'static [u8] = Box::leak(text.into_boxed_slice());
        let budget = Budget::new(Default::default());
        let Err(EventError::Refusal(refusal)) = count_events(Fails(leaked), &budget) else {
            panic!("expected the read error as a refusal");
        };
        assert_eq!(refusal.rule, "io");
        assert_eq!(count_events(leaked, &budget).unwrap(), (1, 0));
        assert_eq!(
            budget.remaining().unwrap(),
            budget.limit().bytes(),
            "released"
        );
    }
}
