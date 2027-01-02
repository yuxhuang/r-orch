//! The check that comes before every write of `orch import` (spec R112): one read-only
//! pass over a 1.0 source that does everything a dry run does. The signed Run
//! planning and event-authentication decisions permit anonymous scratch, never source writes.
//!
//! The source is opened once, without following a link, and read only through the
//! confined-directory module by names that a listing gave (R103). Every document is
//! measured for its bytes and its parse events before anything is built from it
//! (R109), event files are streamed (R111), ids and the task and workspace names are
//! checked together (R104, R117), and recorded in-flight runs are asked about with the
//! existence test that delivers nothing (R119). All of it is blocking work, so it runs
//! on a blocking thread, and a flag stops it between reads. Report paths are relative to
//! the source `.orchestry/`; the layer that prints them adds the prefix the spec's
//! "relative to the project" asks for.
//!
//! A caller holds the 1.0 owner lock for as long as it relies on an answer of this
//! check (R119 means something only while no 1.0 daemon can rewrite `state.json`), and
//! stops a check by setting `Options::cancel` and awaiting the result: dropping the
//! future does not stop the blocking thread.
//!
//! `config.yml` and the five `_index.json` files are classified on the bytes already
//! measured, by the contract of C-V1 to C-V14 and X-V1 to X-V14. The report carries the
//! effective `run_cap` (stored only when the source sets it), a bounded preview of the
//! order, the size of the unknown keys, and
//! whether the owner must confirm preapproval. Each is a preview: input alone never grants
//! trust (R93, R133), and a durable caller repeats the checked reads under its own lock.
//!
//! Left to the slices that wire what they depend on, and listed here so that nothing
//! reads this module as a finished importer:
//! - preflight creates no destination database, blob, pointer or resume record.
//! - the offline facade retains these guards through native batches and completion;
//!   final integrated #146/#192 qualification remains a separate obligation.
mod admission;
/// The fixed-heap figures, for the test beside the native allocation keys that pins them to the
/// real cap and the real key lengths (`sqlite::agent_team_run`).
#[cfg(test)]
pub(crate) use admission::{SQLITE_HEAP_BYTES, fresh_key_heap_refusal};
mod check;
mod inflight;
mod legacy_change;
mod long_text;
mod names;
mod probe;
mod report;
mod source;
mod state_values;

pub(crate) use legacy_change::observe_legacy_files;
#[cfg(test)]
pub(crate) use legacy_change::set_observe_entry_hook;
#[cfg(target_os = "linux")]
pub use legacy_change::{BoundLegacyState, LegacyFileStatus, LegacyState, LegacyStatusError};
pub use legacy_change::{LegacyChangeError, changed_legacy_files};
pub use probe::{ProcessProbe, SystemProbe};
pub use report::{
    Capped, Confirmation, Counts, Finding, MEMORY_RULE, REPORT_LIMIT, Report,
    TERMINAL_RESERVE_BYTES,
};

mod attachments;
mod event_auth;
mod events;
pub use events::ImportEventStream;

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, OnceLock};

/// R111, "Import bounds": the listing of a source holds at most this many entries.
pub const ENTRY_LIMIT: u64 = 1_000_000;

#[derive(Debug, Clone)]
pub struct Options {
    /// Injectable so a test need not make a million entries (R111).
    pub entry_limit: u64,
    /// The aggregate listing-metadata maximum (escalation 19), injectable like the entry
    /// limit. It stays independent of the selected memory limit: a larger selection does
    /// not raise it, and a smaller one is enforced separately on the ledger.
    pub metadata_limit: u64,
    /// `--assume-stopped <run id>`: the owner's statement that a named run has ended.
    pub assume_stopped: BTreeSet<String>,
    /// The owner's confirmation (`--yes`) for the named local runs whose process or group
    /// still exists (R119). It names no run.
    pub confirmed: bool,
    /// Set from outside to stop the check between reads.
    pub cancel: Arc<AtomicBool>,
    /// Canonical destination boundaries excluded from anonymous planner scratch.
    /// The source/project boundary is always added by this module.
    pub scratch_exclusions: Vec<PathBuf>,
    /// Ordered candidate parents for the anonymous run planner file.
    pub scratch_candidates: [PathBuf; 3],
    /// The invocation's one selected ledger. Every owner the check and the event
    /// stream create is reserved on it before it allocates, and a clone of it
    /// reaches every site that will join (`Check`, `PreparedImport`, the stream).
    pub budget: super::memory::Budget,
}

/// The caller's preferred scratch directory, followed by the system fallbacks.
pub fn planning_scratch_candidates(preferred: PathBuf) -> [PathBuf; 3] {
    [preferred, "/var/tmp".into(), "/tmp".into()]
}

impl Options {
    /// The production constructor: the caller's ledger, never a new one.
    pub fn new(budget: super::memory::Budget) -> Self {
        Self {
            entry_limit: ENTRY_LIMIT,
            metadata_limit: source::METADATA_LIMIT,
            scratch_exclusions: Vec::new(),
            scratch_candidates: planning_scratch_candidates(std::env::temp_dir()),
            assume_stopped: BTreeSet::new(),
            confirmed: false,
            cancel: Arc::new(AtomicBool::new(false)),
            budget,
        }
    }
}

/// Only for callers that have no invocation (tests, integration checks): the
/// default 1 GiB selection on a ledger of its own. The offline importer never
/// uses it; it passes its own budget to `Options::new`.
impl Default for Options {
    fn default() -> Self {
        Self::new(super::memory::Budget::new(Default::default()))
    }
}

/// What ends the check without a report. A refusal of the source is a finding, not this.
#[derive(Debug, thiserror::Error)]
pub enum PreflightError {
    #[error("no .orchestry directory in the project directory")]
    NotInitialised,
    #[error("the source is not a plain directory: {0}")]
    Source(String),
    #[error("input or output error: {0}")]
    Io(#[from] std::io::Error),
    #[error("cannot create import planner scratch ({reason}: {kind})")]
    ScratchUnavailable {
        reason: &'static str,
        kind: std::io::ErrorKind,
    },
    #[error("the check was cancelled")]
    Cancelled,
    /// The invocation's selected memory budget refused a reservation. Distinct from
    /// every refusal of the source: the source may be fine and the limit too low.
    #[error("import memory budget exhausted")]
    Memory(super::memory::MemoryFailure),
}

/// Runs the whole-source check of the 1.0 project directory `project` on a blocking
/// thread. It never changes the source and opens no path built from a document
/// value. Run planning and event authentication may use admitted anonymous scratch.
pub async fn preflight(
    project: PathBuf,
    options: Options,
    probe: Arc<dyn ProcessProbe>,
) -> Result<Report, PreflightError> {
    tokio::task::spawn_blocking(move || check::run(&project, &options, probe.as_ref()))
        .await
        .map_err(|e| PreflightError::Io(std::io::Error::other(e)))?
}

#[cfg(test)]
mod admission_tests;
#[cfg(test)]
mod ledger_tests;
#[cfg(test)]
mod metadata_tests;
#[cfg(test)]
mod native_tests;
#[cfg(test)]
mod tests;

#[derive(Default)]
struct ConfigSource {
    hash: Option<String>,
    bytes: u64,
    rows: Vec<orch_core::store::ConfigEntry>,
}

/// The state plan and the admission for it (its fixed text and its two collections).
/// A check that stopped made no plan, and its report is refused: nothing uses the empty
/// one that stands in. The reservation covers the plan for as long as any handle to it
/// lives, so it is only ever dropped with the last one.
struct HeldState {
    plan: Arc<super::StatePlan>,
}

/// The compatibility rows of `config.yml` and the admission for them. The two live and
/// are released together: the reservation is the ledger's account of exactly these
/// allocations, so neither outlives the other.
struct ConfigRows {
    rows: Vec<orch_core::store::ConfigEntry>,
    _hold: Option<super::memory::Reservation>,
}

struct NativeSource {
    store: &'static str,
    name: std::ffi::OsString,
    id: String,
    hash: String,
    position: u64,
    run: Option<super::run_plan::Planned>,
    task_file: Option<TaskFile>,
    /// Frozen from the checked bytes; decode verifies their hash before using the shape.
    json_row: Option<(u64, u64)>,
    checked_bytes: u64,
    /// A Run's decoded Task ID length in UTF-8 bytes, from the authenticated check.
    task_bytes: Option<u64>,
}

/// The Run that [`PreparedImport::fixed_heap_refusal`] names. `lower_bound` is a proved lower
/// bound on the accounted SQLite heap that the Run's first allocation-key write needs, not a
/// measurement; it exceeds the fixed heap, which no memory limit raises.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FixedHeapRefusal {
    /// Relative to `.orchestry/`. Run stems are IDs, so this is short and plain.
    pub path: String,
    /// The Task ID's decoded UTF-8 byte length.
    pub task_bytes: u64,
    pub lower_bound: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct TaskFile {
    directory: (u64, u64),
    file: (u64, u64),
    bytes: u64,
}

fn identity(handle: &impl std::os::fd::AsFd) -> Result<(u64, u64), PreflightError> {
    let stat = nix::sys::stat::fstat(handle).map_err(std::io::Error::from)?;
    Ok((stat.st_dev, stat.st_ino))
}

impl TaskFile {
    fn capture(
        dir: &crate::data_dir::confined::ConfinedDir,
        file: &std::fs::File,
    ) -> Result<Self, PreflightError> {
        Ok(Self {
            directory: identity(dir)?,
            file: identity(file)?,
            bytes: file.metadata()?.len(),
        })
    }
}

struct AttachmentSource {
    task: std::ffi::OsString,
    name: std::ffi::OsString,
    hash: String,
    /// Position of the first declaration of `name` in the Task's list, found while
    /// matching the listing; the writer verifies it against the stored Task.
    declaration: usize,
    pin: TaskFile,
}

struct TemplateSource {
    bytes: u64,
    name: std::ffi::OsString,
    hash: String,
}

/// Source exclusion for pointer-only replay. It deliberately reads no legacy
/// payload, but retains and rechecks the same owner lock used by full imports.
pub struct RepairGuard {
    project: PathBuf,
    root: crate::data_dir::confined::ConfinedDir,
    orch: Option<crate::data_dir::confined::ConfinedDir>,
    legacy: Option<crate::data_dir::LegacyGuard>,
}
impl RepairGuard {
    pub fn acquire(project: PathBuf) -> Result<Self, PreflightError> {
        use crate::data_dir::confined::{ConfinedDir, ConfinedError};
        let root = ConfinedDir::open(&project)
            .map_err(|_| PreflightError::Source("source directory unavailable".into()))?;
        let orch = match root.open_dir(".orchestry") {
            Ok(dir) => Some(dir),
            Err(ConfinedError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(_) => {
                return Err(PreflightError::Source(
                    "source state directory unavailable".into(),
                ));
            }
        };
        let legacy = match &orch {
            Some(dir) => crate::data_dir::LegacyGuard::acquire_from(dir)
                .map_err(|_| PreflightError::Source("cannot acquire source owner lock".into()))?,
            None => None,
        };
        let guard = Self {
            project,
            root,
            orch,
            legacy,
        };
        guard.verify()?;
        Ok(guard)
    }
    pub fn root(&self) -> &crate::data_dir::confined::ConfinedDir {
        &self.root
    }
    pub fn procedural_exclusion(&self) -> bool {
        self.legacy.is_none()
    }
    pub fn verify(&self) -> Result<(), PreflightError> {
        use crate::data_dir::confined::{ConfinedDir, ConfinedError, FileAccess};
        let changed = || PreflightError::Source("source repair guard changed".into());
        let named = ConfinedDir::open(&self.project).map_err(|_| changed())?;
        if identity(&named)? != identity(&self.root)? {
            return Err(changed());
        }
        match (&self.orch, named.open_dir(".orchestry")) {
            (None, Err(ConfinedError::Io(e))) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            (Some(original), Ok(current)) if identity(original)? == identity(&current)? => {
                if let Some(legacy) = &self.legacy {
                    legacy.verify(&current).map_err(|_| changed())
                } else {
                    match current.open_file(".daemon-owner.lock", FileAccess::Untrusted) {
                        Err(ConfinedError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
                            Ok(())
                        }
                        _ => Err(changed()),
                    }
                }
            }
            _ => Err(changed()),
        }
    }
}

/// A check and its confined source, retained until all admitted work drains.
/// Templates, config, teams and the five indexed families are loadable one row at a time.
pub struct PreparedImport {
    storage_admission: crate::sqlite::import_integrity::ImportAdmission,
    legacy_pins: Vec<super::completion::LegacyPin>,
    pub report: Report,
    orch: crate::data_dir::confined::ConfinedDir,
    root: crate::data_dir::confined::ConfinedDir,
    project: PathBuf,
    legacy: Option<crate::data_dir::LegacyGuard>,
    events: Vec<events::EventSource>,
    attachments: Vec<AttachmentSource>,
    templates: Vec<TemplateSource>,
    native: Vec<NativeSource>,
    native_index:
        Option<super::memory::AdmittedCatalogue<(orch_core::store::EntityKind, String), usize>>,
    /// The source hash of `config.yml`, kept for the life of the prepared import.
    config_hash: Option<String>,
    /// Length observed when `config_hash` was computed.
    config_bytes: u64,
    /// How many compatibility rows `config.yml` makes. It is fixed when the check ends
    /// and stays when the rows are released, so the row numbering never shifts.
    config_count: usize,
    /// The rows with their admission, until [`PreparedImport::release_config_rows`].
    config: std::sync::Mutex<Option<ConfigRows>>,
    cancel: Arc<AtomicBool>,
    scratch: Option<Arc<std::fs::File>>,
    task_inventory: Vec<[u8; 32]>,
    /// Admission for `task_inventory`, held for as long as the vector lives.
    _task_inventory_hold: super::memory::Reservation,
    /// The plan with its admission, until [`PreparedImport::release_state_plan`].
    state: std::sync::Mutex<Option<HeldState>>,
    budget: super::memory::Budget,
    /// The listing metadata charge (`704 + 6 x name bytes` per listed entry). The names
    /// live on in the sources above, so the charge lives as long as this value does.
    _listing_metadata: Option<super::memory::Reservation>,
}
/// Conservative YAML envelopes (JSON rows use their checked shape instead): the
/// read buffer grows by doubling, so its old and new blocks coexist (twice the file);
/// decoding builds a tree at the shared per-byte rate plus the parser's scratch; the
/// row it returns keeps at most that tree. Returns the working set, released when
/// the load ends, and the retained custody, held until the last copy of the row drops.
fn row_charges(len: u64) -> Option<(u64, u64)> {
    use super::event::charge::{PARSE_SCRATCH, TREE_BYTES_PER_SOURCE_BYTE};
    let tree = len.checked_mul(TREE_BYTES_PER_SOURCE_BYTE)?;
    let working = len
        .checked_mul(2)?
        .checked_add(tree)?
        .checked_add(PARSE_SCRATCH)?;
    Some((working, tree))
}

// A planned branch comes from Task scratch, independently of the Run's JSON.
// Cover its loaded String, bootstrap clone and codec copies before read_text.
// The row's shared custody keeps this charge through queued worker ownership.
fn planned_branch_charge(planned: &super::run_plan::Planned) -> Option<u64> {
    match planned.branch_len() {
        Some(len) => u64::try_from(len).ok()?.checked_mul(128)?.checked_add(4096),
        None => Some(0),
    }
}

impl PreparedImport {
    /// Full source length for space admission, including on resume. All lengths
    /// come from preflight's observations. `None` means the sum overflowed.
    pub fn source_bytes(&self) -> Option<u64> {
        self.templates
            .iter()
            .map(|source| source.bytes)
            .chain(self.native.iter().map(|source| source.checked_bytes))
            .chain(self.events.iter().map(|source| source.pin.bytes))
            .chain(self.attachments.iter().map(|source| source.pin.bytes))
            .chain(self.legacy_pins.iter().map(|pin| pin.size))
            .try_fold(self.config_bytes, u64::checked_add)
    }

    /// Bytes admitted for the Task digest chain, its length and its capacity.
    #[cfg(test)]
    fn task_inventory_accounting(&self) -> (u64, usize, usize) {
        (
            self._task_inventory_hold.bytes(),
            self.task_inventory.len(),
            self.task_inventory.capacity(),
        )
    }
    pub(crate) fn belongs_to(&self, source: &str, budget: &super::memory::Budget) -> bool {
        self.project == std::path::Path::new(source) && self.budget.shares_ledger(budget)
    }

    pub fn legacy_pins(&self) -> Vec<super::completion::LegacyPin> {
        self.legacy_pins.clone()
    }
    pub fn project_identity(&self) -> Result<(u64, u64), PreflightError> {
        identity(&self.root)
    }
    /// Re-list fixed names through retained directory descriptors, never tuple paths.
    pub fn verify_legacy_sources(&self) -> Result<(), PreflightError> {
        use crate::data_dir::confined::{ConfinedError, FileAccess};
        self.verify_source()?;
        for (path, pin) in super::completion::LEGACY_PATHS
            .iter()
            .zip(&self.legacy_pins)
        {
            if identity(&self.root)? != pin.root {
                return Err(PreflightError::Source(
                    "legacy root identity changed".into(),
                ));
            }
            let (directory, name) = if *path == "state.json" {
                (None, "state.json")
            } else {
                let (directory, name) = path.split_once('/').expect("fixed legacy index path");
                (Some(directory), name)
            };
            let dir = match directory {
                Some(name) => match self.orch.open_dir(name) {
                    Ok(dir) => dir,
                    Err(ConfinedError::Io(e))
                        if e.kind() == std::io::ErrorKind::NotFound && pin.directory.is_none() =>
                    {
                        continue;
                    }
                    _ => return Err(PreflightError::Source("legacy directory changed".into())),
                },
                None => self
                    .root
                    .open_dir(".orchestry")
                    .map_err(|_| PreflightError::Source("legacy directory changed".into()))?,
            };
            if Some(identity(&dir)?) != pin.directory {
                return Err(PreflightError::Source(
                    "legacy directory identity changed".into(),
                ));
            }
            let (present, over) =
                source::contains_bounded(&dir, std::ffi::OsStr::new(name), ENTRY_LIMIT)?;
            if over || present != pin.file.is_some() {
                return Err(PreflightError::Source(
                    "legacy source inventory changed".into(),
                ));
            }
            match (pin.file, dir.open_file(name, FileAccess::Untrusted)) {
                (None, Err(ConfinedError::Io(e))) if e.kind() == std::io::ErrorKind::NotFound => (),
                (Some(id), Ok(file))
                    if identity(&file)? == id && file.metadata()?.len() == pin.size =>
                {
                    if *path == "state.json" {
                        // The whole document is read again: count it with the other
                        // state-source passes so the evidence stays honest.
                        super::work::add(super::work::Counter::StateSourceBytesHashed, pin.size);
                    }
                    use std::io::Read;
                    let mut reader = events::HashRead::new(CancelableRead {
                        inner: file,
                        cancel: &self.cancel,
                    });
                    let ceiling = super::document::Limits::JSON.bytes as u64;
                    let count = std::io::copy(
                        &mut (&mut reader).take(ceiling + 1),
                        &mut std::io::sink(),
                    )
                    .map_err(|_| PreflightError::Source("legacy source read refused".into()))?;
                    if count > ceiling || reader.hash() != pin.sha256 {
                        return Err(PreflightError::Source("legacy source bytes changed".into()));
                    }
                }
                _ => {
                    return Err(PreflightError::Source(
                        "legacy source presence or identity changed".into(),
                    ));
                }
            }
        }
        Ok(())
    }

    fn held_state(&self) -> std::sync::MutexGuard<'_, Option<HeldState>> {
        // The guarded value is replaced whole, so a panic elsewhere leaves it consistent.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn plan(&self) -> Result<Arc<super::StatePlan>, PreflightError> {
        self.held_state()
            .as_ref()
            .map(|held| held.plan.clone())
            .ok_or_else(|| PreflightError::Source("state plan released".into()))
    }

    /// The plan. A handle that outlives the import's use of it keeps the plan, and so its
    /// admission, on the ledger: [`Self::release_state_plan`] says whether it could go.
    pub fn state_plan(&self) -> Arc<super::StatePlan> {
        self.plan()
            .expect("the state plan is read before it is released")
    }

    /// Drop the state plan together with its admission once no other handle to the plan
    /// lives, and return whether it is gone. While a handle taken by [`Self::state_plan`]
    /// is alive nothing is released: the plan is still allocated, so it stays charged.
    /// Afterwards the state checks and group loads refuse and [`Self::state_plan`]
    /// panics.
    pub fn release_state_plan(&self) -> bool {
        let mut held = self.held_state();
        match held.as_ref() {
            Some(state) if Arc::strong_count(&state.plan) > 1 => false,
            _ => {
                drop(held.take());
                true
            }
        }
    }

    /// Recheck exact presence, descriptor identity, size and original bytes,
    /// including ignored former-daemon metadata. Never hash the effective view.
    pub fn verify_state_source(&self) -> Result<(), PreflightError> {
        self.verify_state_source_inner(true)
    }
    /// The locked invocation retains its authenticated state plan. Between full
    /// fixed-point checks, bind the file by descriptor identity and size only.
    pub fn verify_state_identity(&self) -> Result<(), PreflightError> {
        self.verify_state_source_inner(false)
    }
    fn verify_state_source_inner(&self, hash_bytes: bool) -> Result<(), PreflightError> {
        use crate::data_dir::confined::{ConfinedError, FileAccess};
        self.verify_source()?;
        let plan = self.plan()?;
        let pin = &plan.source;
        if identity(&self.root)? != pin.root || identity(&self.orch)? != pin.directory {
            return Err(PreflightError::Source(
                "state directory identity changed".into(),
            ));
        }
        match (
            pin.file,
            self.orch.open_file("state.json", FileAccess::Untrusted),
        ) {
            (None, Err(ConfinedError::Io(error)))
                if error.kind() == std::io::ErrorKind::NotFound =>
            {
                Ok(())
            }
            (Some(expected), Ok(file))
                if identity(&file)? == expected && file.metadata()?.len() == pin.bytes =>
            {
                if !hash_bytes {
                    return Ok(());
                }
                super::work::add(super::work::Counter::StateSourceBytesHashed, pin.bytes);
                let hash = hash_bounded(
                    CancelableRead {
                        inner: file,
                        cancel: &self.cancel,
                    },
                    super::document::Limits::JSON.bytes,
                )
                .map_err(|_| PreflightError::Source("state source load refused".into()))?;
                if hash == pin.sha256 {
                    Ok(())
                } else {
                    Err(PreflightError::Source("state source bytes changed".into()))
                }
            }
            _ => Err(PreflightError::Source(
                "state source presence, identity or size changed".into(),
            )),
        }
    }

    pub fn load_state_group(&self, group: usize) -> Result<Vec<super::ImportRow>, PreflightError> {
        self.verify_state_source()?;
        self.load_state_group_in_session(group)
    }
    pub fn load_state_group_in_session(
        &self,
        group: usize,
    ) -> Result<Vec<super::ImportRow>, PreflightError> {
        self.verify_state_identity()?;
        let plan = self.plan()?;
        plan.group_changes(group)
            .iter()
            .map(|change| {
                super::work::add(
                    super::work::Counter::StateIndexKeyBytes,
                    (change.id.len() + 2) as u64,
                );
                let index = self
                    .native_index
                    .as_ref()
                    .and_then(|index| index.get_key(&(change.kind, change.id.as_str())))
                    .copied()
                    .ok_or_else(|| PreflightError::Source("state group source missing".into()))?;
                self.load_row(self.templates.len() + index)
            })
            .collect()
    }

    /// Full checked inventory, independent of the bounded report preview.
    pub fn inventory(&self) -> super::ImportInventory {
        use orch_core::store::EntityKind;
        let mut result = super::ImportInventory::new();
        for input in &self.templates {
            if let Some(name) = input
                .name
                .to_str()
                .and_then(|name| name.strip_suffix(".md"))
            {
                result.insert(
                    (EntityKind::Template, name.to_owned()),
                    (input.hash.clone(), None),
                );
            }
        }
        let mut family = "";
        let mut rank = 0;
        for input in &self.native {
            if input.store != family {
                family = input.store;
                rank = 0;
            }
            rank += 1;
            result.insert(
                (native_kind(input.store), input.id.clone()),
                (input.hash.clone(), Some(rank)),
            );
        }
        let config = self.config_rows();
        let config = config
            .as_ref()
            .expect("the full inventory is read before the config rows are released");
        for row in &config.rows {
            result.insert(
                (EntityKind::Config, row.key.clone()),
                (self.config_hash(), None),
            );
        }
        result
    }

    fn config_rows(&self) -> std::sync::MutexGuard<'_, Option<ConfigRows>> {
        // The guarded value is replaced whole, so a panic elsewhere leaves it consistent.
        self.config
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Drop the compatibility rows of `config.yml` together with their admission on the
    /// ledger. Call it once the last consumer is done with them: the completion
    /// inventory copies the keys it needs, and nothing reads the rows after that.
    /// Afterwards [`Self::load_row`] of a config row and [`Self::inventory_with_budget`]
    /// refuse, and [`Self::inventory`] panics, since they would otherwise answer
    /// without the config rows.
    pub fn release_config_rows(&self) {
        drop(self.config_rows().take());
    }

    /// Catalogue-specific selected producer. Borrow authenticated source fields
    /// until complete node/entry/String admission; retain source owners separately.
    pub fn inventory_with_budget(
        &self,
        budget: &super::memory::Budget,
    ) -> Result<super::AdmittedImportInventory, super::memory::CatalogueError> {
        use orch_core::store::EntityKind;
        let templates = self.templates.iter().filter_map(|input| {
            input
                .name
                .to_str()
                .and_then(|name| name.strip_suffix(".md"))
                .map(|name| ((EntityKind::Template, name), (input.hash.as_str(), None)))
        });
        let native = self.native.iter().scan(("", 0u64), |state, input| {
            if input.store != state.0 {
                state.0 = input.store;
                state.1 = 0;
            }
            state.1 += 1;
            Some((
                (native_kind(input.store), input.id.as_str()),
                (input.hash.as_str(), Some(state.1)),
            ))
        });
        // SHA-256 of the fixed missing-config identity; no temporary String
        // allocation before the catalogue guard. The compatibility hash test
        // pins equality with the existing source authentication recipe.
        let hash = self
            .config_hash
            .as_deref()
            .unwrap_or("62dc47002a541d8a90c4d6b97b5b48ba026a1d3572752c4d83ee3f094d7348ba");
        let config = self.config_rows();
        // A released source has no config keys to authenticate; refuse as a key that
        // cannot be authenticated, never answer without them.
        let config = config
            .as_ref()
            .ok_or(super::memory::CatalogueError::InvalidKey)?;
        let config = config
            .rows
            .iter()
            .map(|row| ((EntityKind::Config, row.key.as_str()), (hash, None)));
        super::AdmittedImportInventory::build_projected(
            budget,
            templates.chain(native).chain(config),
        )
    }

    fn config_hash(&self) -> String {
        use sha2::{Digest, Sha256};
        self.config_hash
            .clone()
            .unwrap_or_else(|| format!("{:x}", Sha256::digest(b"missing config.yml")))
    }

    /// E104: the first accepted Run, in import order, whose Task ID is too long for the
    /// SQLite heap to hold the first write of its three allocation keys (see
    /// [`FixedHeapRefusal`]). It reads no source, writes nothing and reserves nothing; the
    /// answer depends on the authenticated source alone, so a dry run and an import agree
    /// and a destination, fresh or retained, cannot change it.
    pub fn fixed_heap_refusal(&self) -> Option<FixedHeapRefusal> {
        self.native
            .iter()
            .filter(|input| input.store == "runs")
            .filter_map(|input| {
                let task_bytes = input.task_bytes?;
                let lower_bound = admission::fresh_key_heap_refusal(task_bytes)?;
                // Import order is the planner's own numbering of the accepted Runs.
                let position = input
                    .run
                    .as_ref()
                    .map_or(input.position, |planned| planned.metadata.position);
                Some((
                    position,
                    FixedHeapRefusal {
                        path: format!("runs/{}", input.name.to_string_lossy()),
                        task_bytes,
                        lower_bound,
                    },
                ))
            })
            .min_by_key(|(position, _)| *position)
            .map(|(_, refusal)| refusal)
    }

    pub fn row_count(&self) -> usize {
        self.templates.len() + self.native.len() + self.config_count
    }

    /// Actual codec/recovery overlap, held by the caller until storage worker
    /// drain. This is a retained guard, not merely a predictive probe.
    pub fn reserve_storage_working(
        &self,
    ) -> Result<super::memory::Reservation, super::memory::MemoryFailure> {
        let bytes = self
            .storage_admission
            .codec
            .checked_add(self.max_branch_charge()?)
            .ok_or_else(|| self.budget.overflow(super::memory::Mechanism::Orch))?;
        self.budget.reserve(super::memory::Mechanism::Orch, bytes)
    }

    /// The largest custody any one row keeps from its load until its receipt drains.
    /// A staged row holds it beside a lease, so a caller probes the staging envelope
    /// beside this charge, and only that: no completion phase holds a loaded row.
    pub fn reserve_row_custody(
        &self,
    ) -> Result<super::memory::Reservation, super::memory::MemoryFailure> {
        use super::memory::Mechanism;
        let overflow = || self.budget.overflow(Mechanism::Orch);
        let mut peak = 0u64;
        for input in &self.templates {
            let custody = admission::template_row(input.bytes, input.name.len(), input.hash.len())
                .ok_or_else(overflow)?;
            peak = peak.max(custody);
        }
        for input in &self.native {
            let (_, retained) = input
                .json_row
                .or_else(|| row_charges(input.checked_bytes))
                .ok_or_else(overflow)?;
            let branch = input
                .run
                .as_ref()
                .map_or(Some(0), planned_branch_charge)
                .ok_or_else(overflow)?;
            peak = peak.max(retained.checked_add(branch).ok_or_else(overflow)?);
        }
        if let Some(config) = self.config_rows().as_ref() {
            for row in &config.rows {
                peak = peak.max(admission::config_row(row).ok_or_else(overflow)?);
            }
        }
        self.budget.reserve(Mechanism::Orch, peak)
    }

    /// The physical whole-get capacity the storage may read through. It is charged
    /// only inside a lease, and predicted with [`crate::sqlite::ImportReadWindow::hold`].
    pub fn storage_window(
        &self,
        fresh: bool,
    ) -> Result<crate::sqlite::ImportReadWindow, super::memory::MemoryFailure> {
        // A retained destination may contain corrupt physical references, even
        // when today's source is small. Never infer its read mode from source.
        let inline = fresh
            && !self.storage_admission.objects
            && self.native.is_empty()
            && self.events.is_empty()
            && self.attachments.is_empty()
            && self.state_plan().groups() == 0
            && self.state_plan().retries() == 0;
        if inline {
            Ok(crate::sqlite::ImportReadWindow::inline_only(&self.budget))
        } else {
            crate::sqlite::ImportReadWindow::new(&self.budget)
        }
    }

    fn max_branch_charge(&self) -> Result<u64, super::memory::MemoryFailure> {
        self.native
            .iter()
            .filter_map(|input| input.run.as_ref())
            .try_fold(0, |peak, planned| {
                planned_branch_charge(planned)
                    .map(|bytes| peak.max(bytes))
                    .ok_or_else(|| self.budget.overflow(super::memory::Mechanism::Orch))
            })
    }

    /// The Task staging owner reserves this envelope in its real path, while a loaded
    /// row and the read window are live. The caller probes it holding both, before either
    /// mode opens the destination.
    pub fn check_staging_admission(&self) -> Result<(), super::memory::MemoryFailure> {
        use super::memory::Mechanism;
        // A staged Task and its compiled plan die when the Task seals. Final
        // completion hydration starts only after that session has ended, so it is
        // probed on its own, by `check_completion_admission`.
        drop(
            self.budget
                .reserve(Mechanism::Orch, self.storage_admission.staging)?,
        );
        Ok(())
    }

    /// The final hydration and event owners reserve these same envelopes in their real
    /// paths. They run after the last row has been written and released, beside the read
    /// window's lease and the invocation's own custody but no loaded row: the caller
    /// probes them holding no row. Positions reserves two arrays over at most all rows.
    pub fn check_completion_admission(&self) -> Result<(), super::memory::MemoryFailure> {
        use super::memory::Mechanism;
        let positions = (self.row_count() as u64)
            .checked_mul(32)
            .and_then(|n| n.checked_add(4096))
            .ok_or_else(|| self.budget.overflow(Mechanism::Orch))?;
        // The physical Run bootstrap contains the exact Task-derived branch.
        // Its hydration is additional to the native Run value's frozen extent.
        let hydration = self
            .storage_admission
            .hydration
            .checked_add(self.max_branch_charge()?)
            .and_then(|n| n.checked_add(positions))
            .ok_or_else(|| self.budget.overflow(Mechanism::Orch))?;
        drop(self.budget.reserve(Mechanism::Orch, hydration)?);
        if self.report.counts.run_events > 0 {
            // One maximum encoded event, including a possible external payload,
            // is hydrated at a time during the final snapshot walk.
            let event =
                crate::sqlite::import_integrity::hydration_working_bytes(1_048_576 + 256, false)
                    .and_then(|n| n.checked_add(positions))
                    .ok_or_else(|| self.budget.overflow(Mechanism::Orch))?;
            drop(self.budget.reserve(Mechanism::Orch, event)?);
            let slots = (std::mem::size_of::<super::ImportEvent<orch_domain::RunEvent>>() as u64)
                .checked_mul(64)
                .ok_or_else(|| self.budget.overflow(Mechanism::Orch))?;
            let batch = events::event_worst()
                .and_then(|n| n.checked_add(events::WRITER_STEP_BYTES))
                .and_then(|n| n.checked_add(slots))
                .ok_or_else(|| self.budget.overflow(Mechanism::Orch))?;
            drop(self.budget.reserve(Mechanism::Orch, batch)?);
        }
        Ok(())
    }

    /// Probe each row load's frozen charge beside the caller's workers, without reading
    /// the source again or changing fault/read boundaries. A load runs outside any read
    /// lease and while no earlier row is held, so the caller probes it holding neither
    /// the read window nor the first row it loaded.
    pub fn check_row_admission(&self) -> Result<(), super::memory::MemoryFailure> {
        use super::memory::Mechanism;
        let admit = |bytes: Option<u64>| {
            let bytes = bytes.ok_or_else(|| self.budget.overflow(Mechanism::Orch))?;
            drop(self.budget.reserve(Mechanism::Orch, bytes)?);
            Ok(())
        };
        for input in &self.templates {
            admit(admission::template_row(
                input.bytes,
                input.name.len(),
                input.hash.len(),
            ))?;
        }
        for input in &self.native {
            let total = input
                .json_row
                .or_else(|| row_charges(input.checked_bytes))
                .and_then(|(working, retained)| working.checked_add(retained));
            let branch = input.run.as_ref().map_or(Some(0), planned_branch_charge);
            admit(total.and_then(|n| n.checked_add(branch?)))?;
        }
        if let Some(config) = self.config_rows().as_ref() {
            for row in &config.rows {
                admit(admission::config_row(row))?;
            }
        }
        Ok(())
    }

    /// One descriptor-relative, bounded second read. Never load report paths.
    pub fn load_row(&self, index: usize) -> Result<super::ImportRow, PreflightError> {
        use super::document::{Limits, decode_json, decode_yaml, read_bounded};
        use crate::data_dir::confined::FileAccess;
        use orch_core::store::Entity;
        use sha2::{Digest, Sha256};
        use std::sync::atomic::Ordering;
        if index < self.templates.len() {
            return self.load_template(index);
        }
        if self.cancel.load(Ordering::Relaxed) {
            return Err(PreflightError::Cancelled);
        }
        self.verify_source()?;
        let native_index = index - self.templates.len();
        if native_index >= self.native.len() {
            // Held across the load: the release waits for the row to be cloned.
            let rows = self.config_rows();
            let rows = rows
                .as_ref()
                .ok_or_else(|| PreflightError::Source("config rows released".into()))?;
            let row = rows
                .rows
                .get(native_index - self.native.len())
                .ok_or_else(|| PreflightError::Source("config index out of range".into()))?;
            // The row is cloned and its source hash written out below: both stay with the
            // returned row, so their admission does too.
            let custody = admission::config_row(row)
                .map(|bytes| self.budget.reserve(super::memory::Mechanism::Orch, bytes))
                .unwrap_or_else(|| Err(self.budget.overflow(super::memory::Mechanism::Orch)))
                .map_err(PreflightError::Memory)?;
            let file = self
                .orch
                .open_file(std::ffi::OsStr::new("config.yml"), FileAccess::Untrusted);
            match (&self.config_hash, file) {
                (None, Err(crate::data_dir::confined::ConfinedError::Io(e)))
                    if e.kind() == std::io::ErrorKind::NotFound => {}
                (Some(expected), Ok(file)) => {
                    let hash = hash_bounded(
                        CancelableRead {
                            inner: file,
                            cancel: &self.cancel,
                        },
                        Limits::YAML.bytes,
                    )
                    .map_err(|_| PreflightError::Source("config load refused".into()))?;
                    if hash != *expected {
                        return Err(PreflightError::Source(
                            "config changed since preflight".into(),
                        ));
                    }
                }
                _ => {
                    return Err(PreflightError::Source(
                        "config changed since preflight".into(),
                    ));
                }
            }
            if self.cancel.load(Ordering::Relaxed) {
                return Err(PreflightError::Cancelled);
            }
            return Ok(super::ImportRow {
                _custody: Some(std::sync::Arc::new(custody)),
                entity: Entity::Config(row.clone()),
                source_sha256: self.config_hash(),
                run: None,
                task_source: None,
            });
        }
        let input = self
            .native
            .get(native_index)
            .ok_or_else(|| PreflightError::Source("row index out of range".into()))?;
        let dir = self
            .orch
            .open_dir(input.store)
            .map_err(|_| PreflightError::Source("entity directory changed".into()))?;
        let file = dir
            .open_file(&input.name, FileAccess::Untrusted)
            .map_err(|_| PreflightError::Source("entity file changed".into()))?;
        if let Some(pin) = &input.task_file
            && &TaskFile::capture(&dir, &file)? != pin
        {
            return Err(PreflightError::Source(
                "Task source identity or size changed".into(),
            ));
        }
        let yaml = matches!(input.store, "tasks" | "agents" | "goals" | "teams");
        let limits = if yaml { Limits::YAML } else { Limits::JSON };
        // Admit the read buffer and the decode working set, and the retained row, on
        // the selected ledger before the first byte is read. The working set is
        // released when this function returns; the custody travels with the row.
        let size = file.metadata()?.len();
        let admitted = size.min(input.checked_bytes).min(limits.bytes as u64);
        let (working, retained) = input
            .json_row
            .or_else(|| row_charges(admitted))
            .ok_or_else(|| PreflightError::Source("entity size overflow".into()))?;
        // The read may take no more than was admitted, whatever the file has grown to
        // since: the reservation covers `admitted` bytes, not the content ceiling.
        let ceiling = usize::try_from(admitted)
            .map_err(|_| PreflightError::Source("entity size overflow".into()))?;
        let _working = self
            .budget
            .reserve(super::memory::Mechanism::Orch, working)
            .map_err(PreflightError::Memory)?;
        let branch = input
            .run
            .as_ref()
            .map_or(Some(0), planned_branch_charge)
            .ok_or_else(|| {
                PreflightError::Memory(self.budget.overflow(super::memory::Mechanism::Orch))
            })?;
        let retained = retained.checked_add(branch).ok_or_else(|| {
            PreflightError::Memory(self.budget.overflow(super::memory::Mechanism::Orch))
        })?;
        let custody = self
            .budget
            .reserve(super::memory::Mechanism::Orch, retained)
            .map_err(PreflightError::Memory)?;
        let bytes = read_bounded(
            CancelableRead {
                inner: file,
                cancel: &self.cancel,
            },
            ceiling,
        )
        .map_err(|refusal| {
            // Bytes beyond what was admitted, from a file that was within its limit when
            // it was measured, are a changed source, as a mismatch of the hash would say.
            if refusal.rule == "bytes" && size <= limits.bytes as u64 {
                PreflightError::Source("entity changed since preflight".into())
            } else {
                PreflightError::Source("entity load exceeded bound".into())
            }
        })?;
        let hash = format!("{:x}", Sha256::digest(&bytes));
        if hash != input.hash {
            return Err(PreflightError::Source(
                "entity changed since preflight".into(),
            ));
        }
        let entity = if yaml {
            // Only YAML needs an executor for its guarded decoder. Keep that
            // runtime local to this row; the JSON decoders are synchronous.
            #[cfg(test)]
            allocation_tests::row_runtime_created();
            let runtime = tokio::runtime::Builder::new_current_thread().build()?;
            match input.store {
                "tasks" => runtime
                    .block_on(decode_yaml(&bytes, limits))
                    .map(|v| Entity::Task(Box::new(v))),
                "agents" => runtime
                    .block_on(decode_yaml(&bytes, limits))
                    .map(|v| Entity::Agent(Box::new(v))),
                "goals" => runtime
                    .block_on(decode_yaml(&bytes, limits))
                    .map(|v| Entity::Goal(Box::new(v))),
                "teams" => runtime
                    .block_on(decode_yaml(&bytes, limits))
                    .map(|v| Entity::Team(Box::new(v))),
                _ => unreachable!("YAML source family"),
            }
        } else {
            match input.store {
                "runs" => super::legacy_run::decode(&bytes).map(|(v, _)| Entity::Run(Box::new(v))),
                "messages" => decode_json(&bytes, limits).map(|v| Entity::Message(Box::new(v))),
                "context" => decode_json(&bytes, limits).map(Entity::Context),
                _ => unreachable!("JSON source family"),
            }
        }
        .map_err(|_| PreflightError::Source("entity no longer decodes".into()))?;
        if entity.id() != input.id {
            return Err(PreflightError::Source("entity identity changed".into()));
        }
        if self.cancel.load(Ordering::Relaxed) {
            return Err(PreflightError::Cancelled);
        }
        let run = input
            .run
            .as_ref()
            .map(|planned| {
                let mut metadata = planned.metadata.clone();
                if let Some(branch) = planned.branch {
                    metadata.branch = Some(super::run_plan::read_text(
                        self.scratch
                            .as_ref()
                            .ok_or_else(|| std::io::Error::other("missing planner scratch"))?,
                        branch,
                    )?);
                }
                Ok::<_, std::io::Error>(metadata)
            })
            .transpose()?;
        let task_source = input
            .task_file
            .as_ref()
            .map(|pin| {
                Ok::<_, PreflightError>(super::TaskSource {
                    root: identity(&self.root)?,
                    state: identity(&self.orch)?,
                    directory: pin.directory,
                    file: pin.file,
                    bytes: pin.bytes,
                    rank: input.position,
                    inventory: self.task_inventory[input.position as usize]
                        .iter()
                        .map(|byte| format!("{byte:02x}"))
                        .collect(),
                    previous_inventory: self.task_inventory[input.position as usize - 1]
                        .iter()
                        .map(|byte| format!("{byte:02x}"))
                        .collect(),
                })
            })
            .transpose()?;
        Ok(super::ImportRow {
            entity,
            source_sha256: hash,
            run,
            task_source,
            _custody: Some(std::sync::Arc::new(custody)),
        })
    }

    /// Recheck identities between stages without multiplying document reads.
    /// The bounded verified Task value stays retained until its receipt drains.
    pub fn verify_task_source(&self, index: usize) -> Result<(), PreflightError> {
        use crate::data_dir::confined::FileAccess;
        self.verify_source()?;
        let input = index
            .checked_sub(self.templates.len())
            .and_then(|index| self.native.get(index))
            .ok_or_else(|| PreflightError::Source("Task index out of range".into()))?;
        let pin = input
            .task_file
            .as_ref()
            .ok_or_else(|| PreflightError::Source("Task pin missing".into()))?;
        let directory = self
            .orch
            .open_dir(input.store)
            .map_err(|_| PreflightError::Source("Task directory changed".into()))?;
        let file = directory
            .open_file(&input.name, FileAccess::Untrusted)
            .map_err(|_| PreflightError::Source("Task file changed".into()))?;
        if &TaskFile::capture(&directory, &file)? != pin {
            return Err(PreflightError::Source(
                "Task source identity or size changed".into(),
            ));
        }
        Ok(())
    }

    pub fn procedural_exclusion(&self) -> bool {
        self.legacy.is_none()
    }

    /// A by-name replacement must not detach the check from its owner guard.
    pub fn verify_source(&self) -> Result<(), PreflightError> {
        use crate::data_dir::confined::ConfinedDir;
        use nix::sys::stat::fstat;
        let same = |a: &ConfinedDir, b: &ConfinedDir| -> Result<(), PreflightError> {
            let a = fstat(a).map_err(std::io::Error::from)?;
            let b = fstat(b).map_err(std::io::Error::from)?;
            if (a.st_dev, a.st_ino) != (b.st_dev, b.st_ino) {
                return Err(PreflightError::Source("source directory changed".into()));
            }
            Ok(())
        };
        let named = ConfinedDir::open(&self.project)
            .map_err(|_| PreflightError::Source("source directory changed".into()))?;
        same(&self.root, &named)?;
        let orch = named
            .open_dir(".orchestry")
            .map_err(|_| PreflightError::Source("source state directory changed".into()))?;
        same(&self.orch, &orch)?;
        if let Some(legacy) = &self.legacy {
            legacy
                .verify(&self.orch)
                .map_err(|_| PreflightError::Source("source owner lock changed".into()))?;
        }
        Ok(())
    }

    /// Bounded names and hashes already measured by whole-source preflight.
    pub fn template_inventory(&self) -> super::memory::Catalogue<String, String> {
        #[cfg(test)]
        allocation_tests::template_map();
        self.templates
            .iter()
            .filter_map(|input| {
                input
                    .name
                    .to_str()
                    .and_then(|name| name.strip_suffix(".md"))
                    .map(|name| (name.to_owned(), input.hash.clone()))
            })
            .collect()
    }

    pub fn template_count(&self) -> usize {
        self.templates.len()
    }

    /// Blocking descriptor-relative second read, with the preflight hash.
    /// Never call this on the async runtime and never drop its blocking waiter.
    pub fn load_template(&self, index: usize) -> Result<super::ImportRow, PreflightError> {
        use crate::data_dir::confined::FileAccess;
        use sha2::{Digest, Sha256};
        use std::sync::atomic::Ordering;
        const LIMIT: u64 = 65_536;
        if self.cancel.load(Ordering::Relaxed) {
            return Err(PreflightError::Cancelled);
        }
        self.verify_source()?;
        let input = self
            .templates
            .get(index)
            .ok_or_else(|| PreflightError::Source("template index out of range".into()))?;
        let dir = self
            .orch
            .open_dir("templates")
            .map_err(|_| PreflightError::Source("template directory changed".into()))?;
        let file = dir
            .open_file(&input.name, FileAccess::Untrusted)
            .map_err(|_| {
                PreflightError::Source("template is no longer a plain singly linked file".into())
            })?;
        // The block the file is read into, and the row that keeps it as its body, are
        // admitted before the first byte is read. The read may take no more than was
        // admitted.
        let size = file.metadata()?.len();
        let admitted = size.min(LIMIT);
        let need = admission::template_row(admitted, input.name.len(), input.hash.len())
            .ok_or_else(|| PreflightError::Source("template size overflow".into()))?;
        let custody = self
            .budget
            .reserve(super::memory::Mechanism::Orch, need)
            .map_err(PreflightError::Memory)?;
        let ceiling = usize::try_from(admitted)
            .map_err(|_| PreflightError::Source("template size overflow".into()))?;
        let bytes = super::document::read_admitted(
            CancelableRead {
                inner: file,
                cancel: &self.cancel,
            },
            ceiling,
        )
        .map_err(|refusal| {
            // As for a native row: more than was admitted from a file that was within its
            // limit when measured is a source that changed.
            if refusal.rule == "bytes" && size <= LIMIT {
                PreflightError::Source("template changed since preflight".into())
            } else {
                PreflightError::Source("template load exceeded its bound".into())
            }
        })?;
        let hash = format!("{:x}", Sha256::digest(&bytes));
        if hash != input.hash {
            return Err(PreflightError::Source(
                "template changed since preflight".into(),
            ));
        }
        let name = input
            .name
            .to_str()
            .and_then(|s| s.strip_suffix(".md"))
            .ok_or_else(|| PreflightError::Source("template stem is not UTF-8".into()))?;
        let body = String::from_utf8(bytes)
            .map_err(|_| PreflightError::Source("template body is not UTF-8".into()))?;
        if self.cancel.load(Ordering::Relaxed) {
            return Err(PreflightError::Cancelled);
        }
        Ok(super::ImportRow {
            _custody: Some(std::sync::Arc::new(custody)),
            entity: orch_core::store::Entity::Template(orch_core::store::TemplateEntry {
                name: name.into(),
                body,
            }),
            source_sha256: hash,
            run: None,
            task_source: None,
        })
    }
}

/// Run the same whole-source preflight while retaining the source descriptor and
/// hashes of the bytes measured there. No destination is opened or created.
pub async fn prepare(
    project: PathBuf,
    options: Options,
    probe: Arc<dyn ProcessProbe>,
) -> Result<PreparedImport, PreflightError> {
    prepare_inner(project, options, probe, None).await
}

/// The genuine offline caller acquires the legacy guard from the same pinned
/// state directory that the check and all subsequent loads use.
pub async fn prepare_offline(
    project: PathBuf,
    options: Options,
    probe: Arc<dyn ProcessProbe>,
) -> Result<PreparedImport, PreflightError> {
    prepare_offline_observed(project, options, probe)
        .await
        .map_err(|(error, _)| error)
}

/// [`prepare_offline`], with a refusal also carrying what its own guard saw, as
/// [`PreparedImport::procedural_exclusion`] would report it: `Some(true)` for no
/// lock, `Some(false)` for a lock it held, `None` when preparation ended before it
/// saw either. It is copied at acquisition and never looked up again.
pub async fn prepare_offline_observed(
    project: PathBuf,
    options: Options,
    probe: Arc<dyn ProcessProbe>,
) -> Result<PreparedImport, (PreflightError, Option<bool>)> {
    let observed = Arc::new(OnceLock::new());
    prepare_inner(project, options, probe, Some(observed.clone()))
        .await
        .map_err(|error| (error, observed.get().copied()))
}

/// A caller that asks for the guard passes the slot for what it observes.
async fn prepare_inner(
    project: PathBuf,
    options: Options,
    probe: Arc<dyn ProcessProbe>,
    guarded: Option<Arc<OnceLock<bool>>>,
) -> Result<PreparedImport, PreflightError> {
    tokio::task::spawn_blocking(move || {
        use crate::data_dir::confined::ConfinedDir;
        let root = ConfinedDir::open(&project)
            .map_err(|_| PreflightError::Source("source is not a plain directory".into()))?;
        let orch = root
            .open_dir(".orchestry")
            .map_err(|_| PreflightError::NotInitialised)?;
        let legacy = match guarded {
            Some(observed) => {
                let legacy = crate::data_dir::LegacyGuard::acquire_from(&orch).map_err(|_| {
                    PreflightError::Source("cannot acquire source owner lock".into())
                })?;
                let _ = observed.set(legacy.is_none());
                legacy
            }
            None => None,
        };
        let mut options = options;
        options.scratch_exclusions.push(project.canonicalize()?);
        let check::CheckedSources {
            mut storage_admission,
            mut legacy_pins,
            mut report,
            templates,
            events,
            attachments,
            native,
            config,
            scratch,
            state,
            metadata,
            state_hold,
            config_hold,
        } = check::run_on(&orch, &options, probe.as_ref())?;
        // Completion names the project's catalogue row from this setting and
        // refuses a blank one: say so before anything is written.
        let blank_name = config.rows.iter().any(|row| {
            row.key == "project.name"
                && serde_json::from_str::<String>(&row.value)
                    .is_ok_and(|name| name.trim().is_empty())
        });
        if blank_name {
            report.refusals.push(Finding {
                path: "config.yml".into(),
                rule: "project_name",
                limit: None,
                observed: None,
                detail: "project.name is blank; 1.1 needs a name to register the project".into(),
                mechanism: None,
                phase: None,
            });
        }
        use sha2::{Digest, Sha256};
        let mut digest = Sha256::new();
        digest.update(b"orch confined Task inventory v1");
        for directory in [&root, &orch] {
            let (device, inode) = identity(directory)?;
            digest.update(device.to_be_bytes());
            digest.update(inode.to_be_bytes());
        }
        // One 32-byte link per Task plus the root, allocated once and exactly:
        // the size is known here, so no amortised growth capacity is retained.
        // The selected ledger admits those bytes before the allocation.
        let links = native
            .iter()
            .filter(|row| row.store == "tasks")
            .count()
            .saturating_add(1);
        let task_inventory_hold = u64::try_from(links)
            .ok()
            .and_then(|links| links.checked_mul(32))
            .ok_or_else(|| PreflightError::Source("Task inventory size overflow".into()))
            .and_then(|bytes| {
                options
                    .budget
                    .reserve(super::memory::Mechanism::Orch, bytes)
                    .map_err(PreflightError::Memory)
            })?;
        let mut task_inventory = Vec::new();
        task_inventory
            .try_reserve_exact(links)
            .map_err(|_| PreflightError::Source("Task inventory allocation refused".into()))?;
        task_inventory.push(digest.clone().finalize().into());
        for row in native.iter().filter(|row| row.store == "tasks") {
            let pin = row
                .task_file
                .as_ref()
                .ok_or_else(|| PreflightError::Source("Task identity missing".into()))?;
            digest.update((row.id.len() as u64).to_be_bytes());
            digest.update(row.id.as_bytes());
            digest.update(row.hash.as_bytes());
            digest.update(row.position.to_be_bytes());
            for value in [
                pin.directory.0,
                pin.directory.1,
                pin.file.0,
                pin.file.1,
                pin.bytes,
            ] {
                digest.update(value.to_be_bytes());
            }
            task_inventory.push(digest.clone().finalize().into());
        }
        let mut state = state.unwrap_or_else(|| super::StatePlan {
            fingerprint: None,
            index: None,
            source: super::StateSource {
                root: (0, 0),
                directory: (0, 0),
                file: None,
                bytes: 0,
                sha256: String::new(),
            },
            changes: Vec::new(),
            groups: 0,
            retries: Vec::new(),
            totals: std::array::from_fn(|_| (String::new(), 0)),
            onboarding: false,
            onboarding_position: 1,
        });
        state.source.root = identity(&root)?;
        let catalogue_error = |error| match error {
            super::memory::CatalogueError::Memory(failure) => PreflightError::Memory(failure),
            _ => PreflightError::Source("invalid state/native index".into()),
        };
        state
            .index_selected(&options.budget, state_hold)
            .map_err(catalogue_error)?;
        let native_index = if native.is_empty() || report.refused() {
            None
        } else {
            Some(
                super::memory::AdmittedCatalogue::build_projected(
                    &options.budget,
                    native
                        .iter()
                        .enumerate()
                        .map(|(i, n)| ((native_kind(n.store), n.id.as_str()), i)),
                )
                .map_err(catalogue_error)?,
            )
        };
        for path in super::completion::LEGACY_PATHS {
            if path == "state.json" {
                legacy_pins.push(super::completion::LegacyPin {
                    path: path.into(),
                    root: identity(&root)?,
                    directory: Some(state.source.directory),
                    file: state.source.file,
                    size: state.source.bytes,
                    sha256: if state.source.file.is_some() {
                        state.source.sha256.clone()
                    } else {
                        String::new()
                    },
                });
            } else if !legacy_pins.iter().any(|pin| pin.path == path) {
                let directory = path.split_once('/').expect("fixed legacy index path").0;
                let directory = match orch.open_dir(directory) {
                    Ok(dir) => Some(identity(&dir)?),
                    Err(crate::data_dir::confined::ConfinedError::Io(e))
                        if e.kind() == std::io::ErrorKind::NotFound =>
                    {
                        None
                    }
                    Err(_) if report.refused() => None,
                    Err(_) => {
                        return Err(PreflightError::Source("legacy directory changed".into()));
                    }
                };
                legacy_pins.push(super::completion::LegacyPin {
                    path: path.into(),
                    root: identity(&root)?,
                    directory,
                    file: None,
                    size: 0,
                    sha256: String::new(),
                });
            }
        }
        for pin in &mut legacy_pins {
            pin.root = identity(&root)?;
        }
        // At most one pin for each of the six fixed legacy paths, whatever the
        // source holds: one listed store per index, `state.json` once, and the
        // loop above only fills what is missing. The sort is constant work.
        debug_assert!(legacy_pins.len() <= super::completion::LEGACY_PATHS.len());
        legacy_pins.sort_by(|a, b| a.path.cmp(&b.path));
        for row in &config.rows {
            storage_admission
                .observe_config(row, &options.budget)
                .map_err(PreflightError::Memory)?;
        }
        for retry in &state.retries {
            storage_admission
                .observe(
                    &(&retry.task, retry.attempt, retry.due_at, &retry.error),
                    0,
                    retry.task.len() as u64,
                    false,
                    &options.budget,
                )
                .map_err(PreflightError::Memory)?;
        }
        Ok(PreparedImport {
            storage_admission,
            legacy_pins,
            state: std::sync::Mutex::new(Some(HeldState {
                plan: Arc::new(state),
            })),
            task_inventory,
            native_index,
            _task_inventory_hold: task_inventory_hold,
            report,
            orch,
            root,
            project,
            legacy,
            templates,
            events,
            attachments,
            native,
            config_hash: config.hash,
            config_bytes: config.bytes,
            config_count: config.rows.len(),
            config: std::sync::Mutex::new(Some(ConfigRows {
                rows: config.rows,
                _hold: config_hold,
            })),
            cancel: options.cancel,
            scratch,
            budget: options.budget,
            _listing_metadata: metadata,
        })
    })
    .await
    .map_err(|e| PreflightError::Io(std::io::Error::other(e)))?
}

fn native_kind(store: &str) -> orch_core::store::EntityKind {
    use orch_core::store::EntityKind;
    match store {
        "tasks" => EntityKind::Task,
        "agents" => EntityKind::Agent,
        "goals" => EntityKind::Goal,
        "teams" => EntityKind::Team,
        "runs" => EntityKind::Run,
        "messages" => EntityKind::Message,
        "context" => EntityKind::Context,
        _ => unreachable!("native source family"),
    }
}

/// Hash-only reloads keep no source payload. Each read requests at most 8 KiB,
/// with a separate one-byte probe so an exact-limit input needs no growth.
fn hash_bounded(mut reader: impl std::io::Read, limit: usize) -> std::io::Result<String> {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    let mut buffer = [0; 8192];
    let mut remaining = limit;
    while remaining > 0 {
        let request = remaining.min(buffer.len());
        match reader.read(&mut buffer[..request]) {
            Ok(0) => return Ok(format!("{:x}", hash.finalize())),
            Ok(count) => {
                hash.update(&buffer[..count]);
                remaining -= count;
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    loop {
        match reader.read(&mut buffer[..1]) {
            Ok(0) => return Ok(format!("{:x}", hash.finalize())),
            Ok(_) => return Err(std::io::Error::other("source exceeded byte bound")),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
}

/// A load retains its blocking waiter even when a read cannot yet return.
struct CancelableRead<'a, R> {
    inner: R,
    cancel: &'a AtomicBool,
}
impl<R: std::io::Read> std::io::Read for CancelableRead<'_, R> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        if self.cancel.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(std::io::Error::other("cancelled"));
        }
        #[cfg(test)]
        allocation_tests::read_request(buffer.len());
        self.inner.read(buffer)
    }
}

#[cfg(test)]
mod allocation_tests {
    use super::*;
    use std::cell::Cell;
    use std::fs;

    // Thread-local observations cover only the synchronous operation under test.
    thread_local! {
        static MAX_READ: Cell<usize> = const { Cell::new(0) };
        static TEMPLATE_MAPS: Cell<usize> = const { Cell::new(0) };
        static GROW_AT_READ: std::cell::RefCell<Option<(std::path::PathBuf, usize)>> =
            const { std::cell::RefCell::new(None) };
        static ROW_RUNTIMES: Cell<usize> = const { Cell::new(0) };
    }
    pub(super) fn row_runtime_created() {
        ROW_RUNTIMES.set(ROW_RUNTIMES.get() + 1);
    }
    pub(super) fn read_request(bytes: usize) {
        MAX_READ.set(MAX_READ.get().max(bytes));
        // A source that grows after it was measured: append before the read sees it.
        if let Some((path, extra)) = GROW_AT_READ.take() {
            use std::io::Write;
            let mut file = fs::OpenOptions::new().append(true).open(path).unwrap();
            file.write_all(&vec![b' '; extra]).unwrap();
        }
    }
    /// Append `extra` bytes to `path` when this thread next reads, which is after
    /// `load_row` has measured the file and reserved for it.
    pub(super) fn grow_at_next_read(path: std::path::PathBuf, extra: usize) {
        GROW_AT_READ.set(Some((path, extra)));
    }
    pub(super) fn reset_largest_read() {
        MAX_READ.set(0);
    }
    pub(super) fn largest_read() -> usize {
        MAX_READ.get()
    }
    pub(super) fn template_map() {
        TEMPLATE_MAPS.set(TEMPLATE_MAPS.get() + 1);
    }
    async fn prepared(path: &std::path::Path) -> PreparedImport {
        prepared_within(path, Options::default().budget).await
    }
    async fn prepared_within(
        path: &std::path::Path,
        budget: super::super::memory::Budget,
    ) -> PreparedImport {
        let value = prepare(path.into(), Options::new(budget), Arc::new(SystemProbe))
            .await
            .unwrap();
        assert!(!value.report.refused(), "{:?}", value.report);
        value
    }

    #[tokio::test]
    async fn planned_branch_is_admitted_before_load_and_shared_until_last_row() {
        use super::super::memory::{Budget, Mechanism};
        let root = tempfile::tempdir().unwrap();
        let orch = root.path().join(".orchestry");
        fs::create_dir_all(orch.join("tasks")).unwrap();
        fs::create_dir_all(orch.join("runs")).unwrap();
        let branch = "é".repeat(40_000);
        fs::write(orch.join("tasks/task_a.yml"), format!(
            "id: task_a\ntitle: synthetic\ndescription: synthetic\nattempts: 0\nmax_attempts: 3\nstatus: todo\npriority: 3\ncreated_at: '2025-01-01T00:00:00Z'\nupdated_at: '2025-01-01T00:00:00Z'\nproof:\n  files_changed: []\n  branch: {branch}\n"
        )).unwrap();
        fs::write(orch.join("runs/run_a.json"), serde_json::json!({
            "id":"run_a", "task_id":"task_a", "agent_id":"missing", "attempt":0,
            "status":"succeeded", "started_at":"opaque", "workspace_path":"/never/open", "prompt":"x"
        }).to_string()).unwrap();
        let budget = Budget::new(Default::default());
        let value = prepared_within(root.path(), budget.clone()).await;
        let index = value
            .native
            .iter()
            .position(|input| input.store == "runs")
            .unwrap();
        let input = &value.native[index];
        let extra = planned_branch_charge(input.run.as_ref().unwrap()).unwrap();
        assert_eq!(extra, 128 * branch.len() as u64 + 4096);
        let (working, retained) = input.json_row.unwrap();
        let before = budget.remaining().unwrap();
        let blocked = budget
            .reserve(Mechanism::Orch, before - working - retained - extra + 1)
            .unwrap();
        let refused = std::thread::scope(|scope| {
            scope
                .spawn(|| value.load_row(value.templates.len() + index))
                .join()
                .unwrap()
        });
        assert!(matches!(refused, Err(PreflightError::Memory(_))));
        drop(blocked);
        let row = std::thread::scope(|scope| {
            scope
                .spawn(|| value.load_row(value.templates.len() + index))
                .join()
                .unwrap()
        })
        .unwrap();
        assert_eq!(
            row.run.as_ref().unwrap().branch.as_deref(),
            Some(branch.as_str())
        );
        assert_eq!(budget.remaining().unwrap(), before - retained - extra);
        let copy = row.clone();
        drop(row);
        assert_eq!(budget.remaining().unwrap(), before - retained - extra);
        drop(copy);
        assert_eq!(budget.remaining().unwrap(), before);
    }

    #[tokio::test]
    async fn json_row_uses_the_checked_shape_and_refuses_before_reading() {
        use super::super::memory::{Budget, Mechanism};
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join(".orchestry/context");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("a.json");
        let bytes = serde_json::to_vec(&serde_json::json!({
            "key": "a", "value": "x".repeat(3_000_000),
            "created_at": "2025-01-01T00:00:00Z",
            "updated_at": "2025-01-01T00:00:00Z"
        }))
        .unwrap();
        fs::write(&path, &bytes).unwrap();
        let budget = Budget::new(Default::default());
        let value = prepared_within(root.path(), budget.clone()).await;
        let (working, retained) = value.native[0].json_row.unwrap();
        assert!(working + retained < bytes.len() as u64 * 10);
        let before = budget.remaining().unwrap();
        let blocked = budget
            .reserve(Mechanism::Orch, before - working - retained + 1)
            .unwrap();
        reset_largest_read();
        let refused = std::thread::scope(|scope| scope.spawn(|| value.load_row(0)).join().unwrap());
        assert!(matches!(refused, Err(PreflightError::Memory(_))));
        assert_eq!(largest_read(), 0);
        drop(blocked);
        let row =
            std::thread::scope(|scope| scope.spawn(|| value.load_row(0)).join().unwrap()).unwrap();
        assert_eq!(budget.remaining().unwrap(), before - retained);
        drop(row);
        assert_eq!(budget.remaining().unwrap(), before);
        // A same-length replacement cannot borrow the old document's shape for decoding.
        let mut changed = bytes;
        changed[0] = b' ';
        fs::write(path, changed).unwrap();
        let refused = std::thread::scope(|scope| scope.spawn(|| value.load_row(0)).join().unwrap());
        assert!(matches!(refused, Err(PreflightError::Source(_))));
        assert_eq!(budget.remaining().unwrap(), before);
    }

    #[tokio::test]
    async fn source_rows_construct_runtimes_only_for_yaml() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join(".orchestry");
        for name in ["tasks", "runs", "agents"] {
            fs::create_dir_all(dir.join(name)).unwrap();
        }
        for (path, value) in [
            (
                "agents/synthetic_agent.yml",
                serde_json::json!({
                    "id":"synthetic_agent", "name":"synthetic", "adapter":"shell",
                    "status":"idle", "config":{"approval_policy":"manual"},
                    "stats":{"tasks_completed":0,"tasks_failed":0,"total_runs":0,"total_runtime_ms":0}
                }),
            ),
            (
                "tasks/task_run_local_0000.yml",
                serde_json::json!({
                    "id":"task_run_local_0000","title":"synthetic","description":"synthetic",
                    "status":"done","priority":2,"attempts":1,"max_attempts":3,
                    "created_at":"2025-01-01T00:00:00.000Z","updated_at":"2025-01-01T00:00:00.000Z"
                }),
            ),
            (
                "runs/run_local_0000.json",
                serde_json::json!({
                    "id":"run_local_0000","task_id":"task_run_local_0000","agent_id":"synthetic_agent",
                    "attempt":1,"status":"succeeded","started_at":"2025-01-01T00:00:00.000Z",
                    "workspace_path":"/never/open","prompt":"synthetic"
                }),
            ),
        ] {
            fs::write(dir.join(path), value.to_string()).unwrap();
        }
        let prepared = Arc::new(prepared(root.path()).await);
        assert_eq!(prepared.native.len(), 3);
        for index in 0..prepared.native.len() {
            let input = prepared.clone();
            let worker = tokio::task::spawn_blocking(move || {
                assert!(tokio::runtime::Handle::try_current().is_ok());
                ROW_RUNTIMES.set(0);
                let row = input.load_row(index).unwrap();
                let yaml = matches!(
                    row.entity,
                    orch_core::store::Entity::Task(_) | orch_core::store::Entity::Agent(_)
                );
                assert_eq!(
                    ROW_RUNTIMES.get(),
                    usize::from(yaml),
                    "JSON has no async decoder"
                );
                row
            })
            .await
            .unwrap();
            let input = prepared.clone();
            let cold = std::thread::spawn(move || {
                assert!(tokio::runtime::Handle::try_current().is_err());
                ROW_RUNTIMES.set(0);
                let row = input.load_row(index).unwrap();
                let yaml = matches!(
                    row.entity,
                    orch_core::store::Entity::Task(_) | orch_core::store::Entity::Agent(_)
                );
                assert_eq!(
                    ROW_RUNTIMES.get(),
                    usize::from(yaml),
                    "JSON has no async decoder"
                );
                row
            })
            .join()
            .unwrap();
            assert_eq!(worker.entity, cold.entity);
            assert_eq!(worker.source_sha256, cold.source_sha256);
            assert_eq!(worker.task_source, cold.task_source);
        }
    }

    #[tokio::test]
    async fn state_hash_reload_has_fixed_read_requests() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join(".orchestry");
        fs::create_dir(&dir).unwrap();
        let mut bytes = b"{}".to_vec();
        bytes.resize(super::super::document::Limits::JSON.bytes, b' ');
        fs::write(dir.join("state.json"), &bytes).unwrap();
        // A document at the byte ceiling is charged at the per-byte rates of its read,
        // its Literal tree and its typed copy, as a dense one would be: more than the
        // default selection, so the selection is the largest the ledger can state.
        let largest = super::super::memory::Budget::new(i64::MAX.to_string().parse().unwrap());
        let value = prepared_within(root.path(), largest).await;
        MAX_READ.set(0);
        value.verify_state_source().unwrap();
        assert!(MAX_READ.get() > 0);
        assert!(MAX_READ.get() <= 8192, "request {}", MAX_READ.get());
        bytes[0] = b' ';
        fs::write(dir.join("state.json"), &bytes).unwrap();
        assert!(value.verify_state_source().is_err());
    }

    #[tokio::test]
    async fn config_hash_reload_has_fixed_read_requests() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join(".orchestry");
        fs::create_dir(&dir).unwrap();
        let mut bytes = b"{} #".to_vec();
        bytes.resize(super::super::document::Limits::YAML.bytes, b' ');
        fs::write(dir.join("config.yml"), &bytes).unwrap();
        let value = prepared(root.path()).await;
        MAX_READ.set(0);
        let row = value.load_row(0).unwrap();
        assert!(matches!(row.entity, orch_core::store::Entity::Config(_)));
        assert!(MAX_READ.get() > 0);
        assert!(MAX_READ.get() <= 8192, "request {}", MAX_READ.get());
        bytes[0] = b' ';
        fs::write(dir.join("config.yml"), &bytes).unwrap();
        assert!(value.load_row(0).is_err());
    }

    #[tokio::test]
    async fn combined_inventory_builds_no_intermediate_template_map() {
        use orch_core::store::EntityKind;
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join(".orchestry")).unwrap();
        let mut value = prepared(root.path()).await;
        // Include duplicate stems and rejected names to preserve the old map semantics.
        value.templates = vec![
            TemplateSource {
                bytes: 0,
                name: "b.md".into(),
                hash: "first".into(),
            },
            TemplateSource {
                bytes: 0,
                name: "a.md".into(),
                hash: "a hash".into(),
            },
            TemplateSource {
                bytes: 0,
                name: "b.md".into(),
                hash: "last".into(),
            },
            TemplateSource {
                bytes: 0,
                name: "ignored.txt".into(),
                hash: "ignored".into(),
            },
        ];
        let expected: std::collections::BTreeMap<_, _> =
            value.template_inventory().into_iter().collect();
        assert_eq!(
            expected,
            [("a", "a hash"), ("b", "last")]
                .map(|(name, hash)| (name.to_owned(), hash.to_owned()))
                .into(),
            "one entry for each stem, the last of a repeated one"
        );
        TEMPLATE_MAPS.set(0);
        let all = value.inventory();
        assert_eq!(TEMPLATE_MAPS.get(), 0, "intermediate template map");
        let actual: std::collections::BTreeMap<_, _> = all
            .into_iter()
            .filter_map(|((kind, id), (hash, rank))| {
                if kind == EntityKind::Template {
                    assert_eq!(rank, None);
                    Some((id, hash))
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(actual, expected);
    }

    #[test]
    fn hash_stream_matches_digest_at_boundaries_and_reads_only_one_probe() {
        use sha2::{Digest, Sha256};
        use std::io::{Cursor, Read};
        for limit in [0, 1, 8191, 8192, 8193, 65536] {
            for size in [0, limit, limit + 1, limit + 2] {
                let bytes = vec![b'x'; size];
                let mut reader = Cursor::new(&bytes);
                let result = hash_bounded(&mut reader, limit);
                assert_eq!(reader.position() as usize, size.min(limit + 1));
                if size <= limit {
                    assert_eq!(result.unwrap(), format!("{:x}", Sha256::digest(&bytes)));
                } else {
                    assert!(result.is_err());
                }
            }
        }
        struct InterruptedShort<'a> {
            bytes: &'a [u8],
            interrupt: bool,
        }
        impl Read for InterruptedShort<'_> {
            fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
                self.interrupt = !self.interrupt;
                if self.interrupt {
                    return Err(std::io::ErrorKind::Interrupted.into());
                }
                let count = out.len().min(3);
                self.bytes.read(&mut out[..count])
            }
        }
        let bytes = b"short reads and interrupted probe";
        for limit in [bytes.len(), bytes.len() + 1] {
            assert_eq!(
                hash_bounded(
                    InterruptedShort {
                        bytes,
                        interrupt: false
                    },
                    limit
                )
                .unwrap(),
                format!("{:x}", Sha256::digest(bytes))
            );
        }
    }

    #[test]
    fn hash_stream_propagates_io_and_midstream_cancellation() {
        use std::io::Read;
        struct Failed;
        impl Read for Failed {
            fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
                Err(std::io::ErrorKind::PermissionDenied.into())
            }
        }
        for limit in [0, 8192] {
            assert_eq!(
                hash_bounded(Failed, limit).unwrap_err().kind(),
                std::io::ErrorKind::PermissionDenied
            );
        }
        struct CancelAfterRead<'a>(&'a AtomicBool);
        impl Read for CancelAfterRead<'_> {
            fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
                out.fill(b'x');
                self.0.store(true, std::sync::atomic::Ordering::Relaxed);
                Ok(out.len())
            }
        }
        for limit in [8192, 16384] {
            let cancel = AtomicBool::new(false);
            let reader = CancelableRead {
                inner: CancelAfterRead(&cancel),
                cancel: &cancel,
            };
            assert!(hash_bounded(reader, limit).is_err());
            assert!(cancel.load(std::sync::atomic::Ordering::Relaxed));
        }
    }
}
