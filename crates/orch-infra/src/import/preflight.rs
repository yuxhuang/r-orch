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
//! effective `run_cap`, a bounded preview of the order, the size of the unknown keys, and
//! whether the owner must confirm preapproval. Each is a preview: input alone never grants
//! trust (R93, R133), and a durable caller repeats the checked reads under its own lock.
//!
//! Left to the slices that wire what they depend on, and listed here so that nothing
//! reads this module as a finished importer:
//! - preflight creates no destination database, blob, pointer or resume record.
//! - the offline facade retains these guards through native batches and completion;
//!   final integrated #146/#192 qualification remains a separate obligation.
mod check;
mod inflight;
mod names;
mod probe;
mod report;
mod source;
mod state_values;

pub use probe::{ProcessProbe, SystemProbe};
pub use report::{Capped, Confirmation, Counts, Finding, REPORT_LIMIT, Report};

mod attachments;
mod event_auth;
mod events;
pub use events::ImportEventStream;

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

/// R111, "Import bounds": the listing of a source holds at most this many entries.
pub const ENTRY_LIMIT: u64 = 1_000_000;

#[derive(Debug, Clone)]
pub struct Options {
    /// Injectable so a test need not make a million entries (R111).
    pub entry_limit: u64,
    /// `--assume-stopped <run id>`: the owner's statement that a named run has ended.
    pub assume_stopped: BTreeSet<String>,
    /// Set from outside to stop the check between reads.
    pub cancel: Arc<AtomicBool>,
    /// Canonical destination boundaries excluded from anonymous planner scratch.
    /// The source/project boundary is always added by this module.
    pub scratch_exclusions: Vec<PathBuf>,
    /// Catalogue admission ledger; the offline facade binds its selected ledger
    /// when the memory integration slice is composed.
    pub budget: super::memory::Budget,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            budget: super::memory::Budget::new(Default::default()),
            entry_limit: ENTRY_LIMIT,
            scratch_exclusions: Vec::new(),
            assume_stopped: BTreeSet::new(),
            cancel: Arc::new(AtomicBool::new(false)),
        }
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
    #[error("the check was cancelled")]
    Cancelled,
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
mod native_tests;
#[cfg(test)]
mod tests;

#[derive(Default)]
struct ConfigSource {
    hash: Option<String>,
    rows: Vec<orch_core::store::ConfigEntry>,
}

struct NativeSource {
    store: &'static str,
    name: std::ffi::OsString,
    id: String,
    hash: String,
    position: u64,
    run: Option<super::run_plan::Planned>,
    task_file: Option<TaskFile>,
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
    config: ConfigSource,
    cancel: Arc<AtomicBool>,
    scratch: Option<Arc<std::fs::File>>,
    task_inventory: Vec<[u8; 32]>,
    state: Arc<super::StatePlan>,
}
impl PreparedImport {
    pub fn legacy_pins(&self) -> Vec<super::completion::LegacyPin> {
        self.legacy_pins.clone()
    }
    pub fn project_identity(&self) -> Result<(u64, u64), PreflightError> {
        identity(&self.root)
    }
    /// Re-list fixed names through retained directory descriptors, never tuple paths.
    pub fn verify_legacy_sources(&self) -> Result<(), PreflightError> {
        use crate::data_dir::confined::{ConfinedError, FileAccess};
        use sha2::{Digest, Sha256};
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
            let listing = source::list_bounded(&dir, ENTRY_LIMIT)?;
            if listing.over || listing.names.iter().any(|entry| entry == name) != pin.file.is_some()
            {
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
                    let bytes = super::document::read_bounded(
                        CancelableRead {
                            inner: file,
                            cancel: &self.cancel,
                        },
                        super::document::Limits::JSON.bytes,
                    )
                    .map_err(|_| PreflightError::Source("legacy source read refused".into()))?;
                    if format!("{:x}", Sha256::digest(&bytes)) != pin.sha256 {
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

    pub fn state_plan(&self) -> Arc<super::StatePlan> {
        self.state.clone()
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
        let pin = &self.state.source;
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
        self.state
            .group_changes(group)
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
        let mut result: super::ImportInventory = self
            .template_inventory()
            .into_iter()
            .map(|(id, hash)| ((EntityKind::Template, id), (hash, None)))
            .collect();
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
        for row in &self.config.rows {
            result.insert(
                (EntityKind::Config, row.key.clone()),
                (self.config_hash(), None),
            );
        }
        result
    }

    fn config_hash(&self) -> String {
        use sha2::{Digest, Sha256};
        self.config
            .hash
            .clone()
            .unwrap_or_else(|| format!("{:x}", Sha256::digest(b"missing config.yml")))
    }

    pub fn row_count(&self) -> usize {
        self.templates.len() + self.native.len() + self.config.rows.len()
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
            let row = self
                .config
                .rows
                .get(native_index - self.native.len())
                .ok_or_else(|| PreflightError::Source("config index out of range".into()))?;
            let file = self
                .orch
                .open_file(std::ffi::OsStr::new("config.yml"), FileAccess::Untrusted);
            match (&self.config.hash, file) {
                (None, Err(crate::data_dir::confined::ConfinedError::Io(e)))
                    if e.kind() == std::io::ErrorKind::NotFound => {}
                (Some(expected), Ok(file)) => {
                    let bytes = read_bounded(
                        CancelableRead {
                            inner: file,
                            cancel: &self.cancel,
                        },
                        Limits::YAML.bytes,
                    )
                    .map_err(|_| PreflightError::Source("config load refused".into()))?;
                    if format!("{:x}", Sha256::digest(&bytes)) != *expected {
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
        let bytes = read_bounded(
            CancelableRead {
                inner: file,
                cancel: &self.cancel,
            },
            limits.bytes,
        )
        .map_err(|_| PreflightError::Source("entity load exceeded bound".into()))?;
        let hash = format!("{:x}", Sha256::digest(&bytes));
        if hash != input.hash {
            return Err(PreflightError::Source(
                "entity changed since preflight".into(),
            ));
        }
        // YAML uses its guarded decoder on a separate runtime, as preflight does.
        let runtime = tokio::runtime::Builder::new_current_thread().build()?;
        let entity = match input.store {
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
            "runs" => super::legacy_run::decode(&bytes).map(|(v, _)| Entity::Run(Box::new(v))),
            "messages" => decode_json(&bytes, limits).map(|v| Entity::Message(Box::new(v))),
            "context" => decode_json(&bytes, limits).map(Entity::Context),
            _ => unreachable!("native source family"),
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
    pub fn template_inventory(&self) -> std::collections::BTreeMap<String, String> {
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
        let bytes = super::document::read_bounded(file, 65_536)
            .map_err(|_| PreflightError::Source("template load exceeded its bound".into()))?;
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
    prepare_inner(project, options, probe, false).await
}

/// The genuine offline caller acquires the legacy guard from the same pinned
/// state directory that the check and all subsequent loads use.
pub async fn prepare_offline(
    project: PathBuf,
    options: Options,
    probe: Arc<dyn ProcessProbe>,
) -> Result<PreparedImport, PreflightError> {
    prepare_inner(project, options, probe, true).await
}

async fn prepare_inner(
    project: PathBuf,
    options: Options,
    probe: Arc<dyn ProcessProbe>,
    guarded: bool,
) -> Result<PreparedImport, PreflightError> {
    tokio::task::spawn_blocking(move || {
        use crate::data_dir::confined::ConfinedDir;
        let root = ConfinedDir::open(&project)
            .map_err(|_| PreflightError::Source("source is not a plain directory".into()))?;
        let orch = root
            .open_dir(".orchestry")
            .map_err(|_| PreflightError::NotInitialised)?;
        let legacy = if guarded {
            crate::data_dir::LegacyGuard::acquire_from(&orch)
                .map_err(|_| PreflightError::Source("cannot acquire source owner lock".into()))?
        } else {
            None
        };
        let mut options = options;
        options.scratch_exclusions.push(project.canonicalize()?);
        let check::CheckedSources {
            mut legacy_pins,
            report,
            templates,
            events,
            attachments,
            native,
            config,
            scratch,
            state,
        } = check::run_on(&orch, &options, probe.as_ref())?;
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
        let mut task_inventory = Vec::new();
        task_inventory
            .try_reserve_exact(
                native
                    .iter()
                    .filter(|row| row.store == "tasks")
                    .count()
                    .saturating_add(1),
            )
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
            .index_selected(&options.budget)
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
        legacy_pins.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(PreparedImport {
            legacy_pins,
            state: Arc::new(state),
            task_inventory,
            native_index,
            report,
            orch,
            root,
            project,
            legacy,
            templates,
            events,
            attachments,
            native,
            config,
            cancel: options.cancel,
            scratch,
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
        self.inner.read(buffer)
    }
}
