//! The one-way importer: whole-source preflight, confined verified second reads,
//! and typed inputs for native unfinished batches. Completion remains unimplemented.
pub(crate) mod document;
pub(crate) mod event;
mod legacy_run;
pub mod memory;
pub mod preflight;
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
pub type ImportInventory =
    std::collections::BTreeMap<(orch_core::store::EntityKind, String), (String, Option<u64>)>;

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
