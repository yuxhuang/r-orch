//! T21 reset: ordinary-CI scaling and resume coverage for the offline importer.
//!
//! Evidence kinds are kept apart. *Work* evidence is the importer's own counters
//! (`orch_infra::import::work`): deterministic, machine independent, and the only
//! thing the scaling assertions compare. *Elapsed* time is recorded beside it for
//! humans and never asserted here (the E55 timing bound has its own test in
//! `import_stopped_report.rs`).
#![cfg(target_os = "linux")]

mod fixture;
mod linearity;
mod resume;
mod scaling;
