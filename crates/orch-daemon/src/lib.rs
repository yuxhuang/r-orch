//! The per-project orch daemon (design D1–D3, spec R1–R7).
//!
//! Exactly one process per project owns `.orchestry/`: its stores, its agent
//! processes, dispatch, expiry and the peer runtime. Every other entry point
//! is a client over the local socket using `orch-proto`.
//!
//! The public surface is deliberately narrow: [`prepare_start`] (and its
//! async wrapper [`start`]), [`initialize`], the runtime `.gitignore` entries
//! `orch init` shares ([`RUNTIME_GITIGNORE_ENTRIES`]) and, behind the `testing`
//! feature, [`testing::DaemonHarness`]. [`import_offline`] is the typed offline
//! importer operation; its request and outcome carry no storage handle.
//! [`restore_offline`] is the typed offline restore and [`vacuum_offline`] the
//! typed offline vacuum, which no command reaches yet. Nothing here re-exports a
//! store implementation or an arbitrary execute closure.
//!

// Stricter than the workspace lints, for library code only (integration tests are separate crates and
// `clippy.toml` allows unwrap and print inside `#[cfg(test)]`). See AGENTS.md, "Rust coding standards".
#![deny(
    unreachable_pub,
    clippy::unwrap_used,
    clippy::print_stdout,
    clippy::print_stderr
)]

mod bootstrap;
#[cfg(target_os = "linux")]
pub use bootstrap::initialize_offline;
pub use bootstrap::is_initialized;

#[cfg(target_os = "linux")]
#[allow(
    dead_code,
    reason = "inactive until the T24 startup and stop boundaries are wired"
)]
mod composition;
pub mod coordinator;
mod detach;
mod diagnostics;
mod discovery;
mod dispatch;
mod env;
mod error;
mod gitignore;
mod guard;
mod hub;
mod import;
pub use import::{ImportOutcome, ImportRequest, import_offline};
// Public only so an integration test can hand the check to the joined build.
#[doc(hidden)]
pub mod legacy_change;
pub mod lifecycle;
mod listener;
// Public only so the hosted native peer integration tests exercise the wrapper directly.
#[cfg(target_os = "linux")]
#[doc(hidden)]
pub mod native_peer {
    pub use crate::peer::native::{
        InstalledNativePeer, NativePeerBinding, NativePeerError, NativePeerShutdown,
        NativePeerSpec, PeerInstall, PreparedNativePeer, RunningNativePeer,
    };
}
pub mod ops;
mod peer;
mod restore;
pub use restore::{
    HeldEffect, HeldFinish, HeldFinishes, OfflinePlace, RestoreOutcome, RestorePreview,
    RestoreRequest, restore_offline,
};
#[allow(
    dead_code,
    reason = "inactive until T23 wires the restore preconditions"
)]
mod restore_listener;
mod session;
#[allow(dead_code, reason = "inactive until T24 wires the daemon start")]
mod start_locks;
mod vacuum;
pub use vacuum::{VacuumOutcome, VacuumPlace, vacuum_offline};
#[cfg(all(test, not(feature = "testing")))]
#[path = "testing/output.rs"]
mod test_output;
#[cfg(feature = "testing")]
pub mod testing;

pub use discovery::select_project_root;
pub use error::DaemonError;
pub use gitignore::{
    GitignoreError, GitignoreErrorCode, RUNTIME_GITIGNORE_ENTRIES, RUNTIME_GITIGNORE_HEADER,
    ensure_runtime_gitignore,
};
pub use lifecycle::{
    DaemonExit, DispatchMode, InitOptions, InitOutcome, PreparedStart, StartOptions, initialize,
    prepare_start, start,
};
