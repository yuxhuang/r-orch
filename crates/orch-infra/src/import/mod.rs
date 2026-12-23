//! The one-way importer: whole-source preflight, confined verified second reads,
//! and typed inputs for native batches and durable completion.
pub mod completion;
pub mod content;
pub(crate) mod document;
pub(crate) mod event;
#[allow(
    dead_code,
    reason = "T23 activation owns the export reader and its wiring"
)]
mod export;
#[allow(
    dead_code,
    reason = "T23 activation owns the export reader and its wiring"
)]
mod export_chunks;
mod legacy_run;
mod literal;
pub mod memory;
pub mod preflight;
mod readback;
mod run_plan;
mod shape;
mod state;
pub use state::{StateChange, StatePlan, StateSource};

#[cfg(test)]
mod tests;

/// Deterministic work counters for scaling tests; no import authority.
#[doc(hidden)]
pub mod work;

#[allow(
    dead_code,
    reason = "Index reconciliation awaits the #146 config and index wiring"
)]
pub(crate) mod index;

/// One bounded, checked source document and its native mapping input.
/// The caller revalidates descriptor-relative bytes before constructing this row.
#[derive(Debug, Clone)]
pub struct ImportRow {
    pub entity: orch_core::store::Entity,
    pub source_sha256: String,
    /// Directory bootstrap metadata; absent for other native families.
    pub run: Option<ImportRun>,
    /// Opaque confined-source identity for initial Task staging.
    pub task_source: Option<TaskSource>,
    /// The selected ledger's charge for this decoded row, taken by `load_row` before
    /// the source was read and shared by every clone, so a queued or dropped waiter
    /// cannot release it while another holder still retains the row.
    pub(crate) _custody: Option<std::sync::Arc<memory::Reservation>>,
}

/// Immutable input retained until the writer's durability receipt has been drained.
/// Source is the canonical project directory, never a destination filename.
#[derive(Debug, Clone)]
pub struct ImportBatch {
    pub source: String,
    pub rows: Vec<ImportRow>,
}

/// Checked source hashes and, for indexed families, their dense source-order rank.
/// A resume may append after retained rows, but may not silently reorder them.
/// In an indexed family, unlisted IDs follow listed rows in ID order: inserting
/// an unlisted ID before a retained one changes its rank and refuses resume.
/// Preserving ranks is necessary, not sufficient; baseline and payload checks
/// must also accept the source. Completed replay does not append source rows.
pub type ImportInventory =
    memory::Catalogue<(orch_core::store::EntityKind, String), (String, Option<u64>)>;

/// Q1 bootstrap metadata, separate from the unchanged source Run payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportRun {
    pub number: u64,
    pub position: u64,
    pub attempt: Option<u32>,
    pub branch: Option<String>,
}

/// Verified descriptor identities and original size/order. SQL never reopens a
/// source filename. Only confined preflight/load produces this opaque value.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskSource {
    root: (u64, u64),
    state: (u64, u64),
    directory: (u64, u64),
    file: (u64, u64),
    bytes: u64,
    pub(crate) rank: u64,
    pub(crate) inventory: String,
    pub(crate) previous_inventory: String,
}

/// One physical event or contiguous rejected-line interval from checked JSONL.
pub use event::EventItem as ImportEvent;
/// A bounded event step; the caller retains the source guards until receipt.
#[derive(Debug)]
pub struct ImportEventBatch {
    pub source: String,
    pub run: String,
    pub sha256: String,
    pub offset: u64,
    pub items: Vec<ImportEvent<orch_domain::RunEvent>>,
    pub eof: bool,
}

/// One entire bounded attachment, verified before a writer can name its bytes.
#[derive(Debug)]
pub struct ImportAttachment {
    pub source: String,
    pub task: String,
    pub name: String,
    pub sha256: String,
    /// Position of the first declaration of `name` in the Task's attachment list
    /// (from the source preflight). The writer refuses the attachment unless the
    /// stored Task lists exactly `name` there, so no search is needed.
    pub declaration: usize,
    pub bytes: Vec<u8>,
    /// The selected ledger's charge for these bytes and names, taken by
    /// `load_attachment` before the source was read and held until the attachment
    /// drops, wherever it is queued or consumed.
    pub(crate) _custody: Option<memory::Reservation>,
}

/// Exact hashes keyed by the task and its matched, listed attachment name.
pub type AttachmentInventory = memory::Catalogue<(String, String), String>;

/// Run ID to authenticated event-source hash, with deterministic byte-key work.
pub type EventInventory = memory::Catalogue<String, String>;
/// Immutable selected catalogues retain their invocation guard through clones.
pub type AdmittedImportInventory =
    memory::AdmittedCatalogue<(orch_core::store::EntityKind, String), (String, Option<u64>)>;
pub type AdmittedEventInventory = memory::AdmittedCatalogue<String, String>;
pub type AdmittedAttachmentInventory = memory::AdmittedCatalogue<(String, String), String>;
