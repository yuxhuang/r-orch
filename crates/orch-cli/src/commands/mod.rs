//! One module per command group.
//!
//! WP-0b implemented `init`, `agent add`, `task add` and `task list`. WP-5
//! fills in the rest.

pub mod agent;
#[cfg(test)]
pub(crate) mod apply_transfer_tests;
pub mod attention;
pub mod config;
pub mod context;
pub mod daemon;
pub mod db;
pub mod goal;
pub mod init;
pub mod msg;
pub mod org;
pub mod org_template;
pub mod rpc;
pub mod run;
pub mod status;
pub mod task;
pub mod team;

pub mod remote;

pub mod import;
